//! 提权常驻服务：以 SYSTEM 身份执行 `AddonPackages/link-packages` 的符号链接同步。
//!
//! 普通权限下创建符号链接需要管理员权限或开发者模式。这里照 Rove 的做法：
//! 第一次需要时用 `runas` 弹一次提权把服务装上（服务 exe 拷到
//! `%ProgramFiles%\vvr`），之后主程序通过命名管道派活，不再需要提权。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use windows_sys::Win32::Foundation::{
    CloseHandle, GetLastError, INVALID_HANDLE_VALUE, LocalFree, HANDLE,
    ERROR_SERVICE_ALREADY_RUNNING,
};

use crate::link_sync;
use crate::usn;

pub const SERVICE_NAME: &str = "VvrLinkSync";
const SERVICE_DISPLAY: &str = "vvr Link Sync";
const SERVICE_DESCRIPTION: &str = "为 vvr 在 AddonPackages 中创建/清理 .var 符号链接。";
const PIPE_NAME: &str = r"\\.\pipe\vvr_linksync";
const IDLE_EXIT: Duration = Duration::from_secs(600);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);
const MAX_FRAME: usize = 8 * 1024 * 1024;

const SC_MANAGER_CONNECT: u32 = 0x0001;
const SERVICE_QUERY_STATUS: u32 = 0x0004;
const SERVICE_START: u32 = 0x0010;
const SERVICE_STOP: u32 = 0x0020;
const SERVICE_CHANGE_CONFIG: u32 = 0x0002;
const SERVICE_WIN32_OWN_PROCESS: u32 = 0x0010;
const SERVICE_CONTROL_STOP: u32 = 0x0001;
const SERVICE_CONTROL_INTERROGATE: u32 = 0x0004;
const SERVICE_STOPPED: u32 = 0x0001;
const SERVICE_START_PENDING: u32 = 0x0002;
const SERVICE_RUNNING: u32 = 0x0004;
const SERVICE_ACCEPT_STOP: u32 = 0x0001;
const SC_STATUS_PROCESS_INFO: i32 = 0;
const DACL_SECURITY_INFORMATION: u32 = 0x0004;
const SDDL_REVISION_1: u32 = 1;
const TOKEN_QUERY: u32 = 0x0008;

fn wide(s: &str) -> Vec<u16> {
    s.encode_utf16().chain([0]).collect()
}

#[derive(Serialize, Deserialize, Default)]
struct Request {
    /// 空 = 符号链接同步；"usn" = 读 NTFS 变更日志。
    #[serde(default)]
    kind: String,
    #[serde(default)]
    root: String,
    #[serde(default)]
    selected: Vec<String>,
    #[serde(default)]
    roots: Vec<String>,
    #[serde(default)]
    volumes: Vec<usn::VolRequest>,
}

#[derive(Serialize, Deserialize, Default)]
struct Reply {
    code: u8,
    cleared: bool,
    added: usize,
    removed: usize,
    skipped: usize,
    dir_removed: bool,
    message: String,
    #[serde(default)]
    usn: Vec<usn::VolResult>,
}

fn install_dir() -> Option<PathBuf> {
    use windows_sys::Win32::UI::Shell::{FOLDERID_ProgramFiles, SHGetKnownFolderPath};
    let mut path: *mut u16 = std::ptr::null_mut();
    let hr = unsafe {
        SHGetKnownFolderPath(
            &FOLDERID_ProgramFiles,
            0,
            std::ptr::null_mut(),
            &mut path,
        )
    };
    if hr < 0 || path.is_null() {
        return None;
    }
    let mut len = 0usize;
    while unsafe { *path.add(len) } != 0 {
        len += 1;
    }
    let dir = String::from_utf16_lossy(unsafe { std::slice::from_raw_parts(path, len) });
    unsafe { LocalFree(path as _) };
    Some(PathBuf::from(dir).join("vvr"))
}

fn installed_exe() -> Option<PathBuf> {
    Some(install_dir()?.join("vvr.exe"))
}

fn current_user_sid() -> Option<String> {
    use windows_sys::Win32::Security::Authorization::ConvertSidToStringSidW;
    use windows_sys::Win32::Security::{GetTokenInformation, TokenUser, TOKEN_USER};
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

    let mut token: HANDLE = std::ptr::null_mut();
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
        return None;
    }
    let mut needed = 0u32;
    unsafe {
        GetTokenInformation(token, TokenUser, std::ptr::null_mut(), 0, &mut needed);
    }
    if needed == 0 {
        unsafe { CloseHandle(token) };
        return None;
    }
    let mut buf = vec![0u8; needed as usize];
    let ok = unsafe {
        GetTokenInformation(
            token,
            TokenUser,
            buf.as_mut_ptr().cast(),
            needed,
            &mut needed,
        )
    };
    unsafe { CloseHandle(token) };
    if ok == 0 {
        return None;
    }
    let user = unsafe { &*(buf.as_ptr() as *const TOKEN_USER) };
    let mut str_sid: *mut u16 = std::ptr::null_mut();
    if unsafe { ConvertSidToStringSidW(user.User.Sid, &mut str_sid) } == 0 {
        return None;
    }
    let mut len = 0usize;
    while unsafe { *str_sid.add(len) } != 0 {
        len += 1;
    }
    let sid = String::from_utf16_lossy(unsafe { std::slice::from_raw_parts(str_sid, len) });
    unsafe { LocalFree(str_sid as _) };
    Some(sid)
}

fn sddl_to_sd(sddl: &str) -> Option<*mut std::ffi::c_void> {
    use windows_sys::Win32::Security::Authorization::ConvertStringSecurityDescriptorToSecurityDescriptorW;
    let w = wide(sddl);
    let mut sd: *mut std::ffi::c_void = std::ptr::null_mut();
    let ok = unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            w.as_ptr(),
            SDDL_REVISION_1,
            &mut sd,
            std::ptr::null_mut(),
        )
    };
    (ok != 0).then_some(sd)
}

struct Scm(HANDLE);
impl Drop for Scm {
    fn drop(&mut self) {
        if !self.0.is_null() && self.0 != INVALID_HANDLE_VALUE {
            unsafe { CloseHandle(self.0) };
        }
    }
}

fn open_manager(access: u32) -> Option<Scm> {
    use windows_sys::Win32::System::Services::OpenSCManagerW;
    let h = unsafe { OpenSCManagerW(std::ptr::null(), std::ptr::null(), access) };
    if h.is_null() || h == INVALID_HANDLE_VALUE {
        None
    } else {
        Some(Scm(h))
    }
}

fn open_service(scm: HANDLE, access: u32) -> Option<Scm> {
    use windows_sys::Win32::System::Services::OpenServiceW;
    let name = wide(SERVICE_NAME);
    let h = unsafe { OpenServiceW(scm, name.as_ptr(), access) };
    if h.is_null() || h == INVALID_HANDLE_VALUE {
        None
    } else {
        Some(Scm(h))
    }
}

fn query_state(service: HANDLE) -> Option<u32> {
    use windows_sys::Win32::System::Services::{QueryServiceStatusEx, SERVICE_STATUS_PROCESS};
    let mut status: SERVICE_STATUS_PROCESS = unsafe { std::mem::zeroed() };
    let mut needed = 0u32;
    let ok = unsafe {
        QueryServiceStatusEx(
            service,
            SC_STATUS_PROCESS_INFO,
            (&mut status as *mut SERVICE_STATUS_PROCESS).cast(),
            std::mem::size_of::<SERVICE_STATUS_PROCESS>() as u32,
            &mut needed,
        )
    };
    (ok != 0).then_some(status.dwCurrentState)
}

pub fn is_installed() -> bool {
    if !installed_exe().map(|p| p.is_file()).unwrap_or(false) {
        return false;
    }
    let Some(scm) = open_manager(SC_MANAGER_CONNECT) else {
        return false;
    };
    const SERVICE_QUERY_CONFIG: u32 = 0x0001;
    let Some(svc) = open_service(scm.0, SERVICE_QUERY_CONFIG | SERVICE_QUERY_STATUS) else {
        return false;
    };
    use windows_sys::Win32::System::Services::QueryServiceConfigW;
    let mut needed = 0u32;
    let ok = unsafe { QueryServiceConfigW(svc.0, std::ptr::null_mut(), 0, &mut needed) };
    if ok == 0
        && unsafe { GetLastError() }
            != windows_sys::Win32::Foundation::ERROR_INSUFFICIENT_BUFFER
    {
        return false;
    }
    let words = (needed as usize).div_ceil(8).max(1);
    let mut buf = vec![0u64; words];
    let mut got = 0u32;
    let ok = unsafe {
        QueryServiceConfigW(
            svc.0,
            buf.as_mut_ptr().cast(),
            (words * 8) as u32,
            &mut got,
        )
    };
    ok != 0
}

pub fn install() -> Result<(), String> {
    let me = std::env::current_exe().map_err(|e| format!("找不到自己的 exe：{e}"))?;
    let dir = install_dir().ok_or("找不到 Program Files")?;
    let target = dir.join("vvr.exe");

    stop_service();
    std::fs::create_dir_all(&dir).map_err(|e| format!("建目录失败：{e}"))?;
    if me != target {
        copy_with_retry(&me, &target).map_err(|e| format!("复制 exe 失败：{e}"))?;
    }

    let sid = current_user_sid().ok_or("拿不到当前用户的 SID")?;
    let bin = format!("\"{}\" --link-service --owner {sid}", target.display());

    let (configured, _) = run_sc(&[
        "config",
        SERVICE_NAME,
        "binPath=",
        &bin,
        "start=",
        "demand",
        "DisplayName=",
        SERVICE_DISPLAY,
    ]);
    if !configured {
        let (ok, text) = run_sc(&[
            "create",
            SERVICE_NAME,
            "binPath=",
            &bin,
            "type=",
            "own",
            "start=",
            "demand",
            "error=",
            "normal",
            "DisplayName=",
            SERVICE_DISPLAY,
        ]);
        if !ok {
            return Err(format!("注册服务失败：{text}"));
        }
    }
    let _ = run_sc(&["description", SERVICE_NAME, SERVICE_DESCRIPTION]);

    // 服务对象只授予当前用户「启动 + 查询」，别的普通用户连启动都不行。
    let sddl = format!("D:(A;;CCLCSWRPWPDTLOCRRC;;;SY)(A;;CCDCLCSWRPWPDTLOCRSDRCWDWO;;;BA)(A;;RPCCLCSWLOCRRC;;;{sid})S:(AU;FA;CCDCLCSWRPWPDTLOCRSDRCWDWO;;;WD)");
    if let Some(sd) = sddl_to_sd(&sddl) {
        const WRITE_DAC: u32 = 0x0004_0000;
        const READ_CONTROL: u32 = 0x0002_0000;
        if let Some(scm) = open_manager(SC_MANAGER_CONNECT)
            && let Some(svc) = open_service(scm.0, WRITE_DAC | READ_CONTROL) {
                unsafe {
                    windows_sys::Win32::System::Services::SetServiceObjectSecurity(
                        svc.0,
                        DACL_SECURITY_INFORMATION,
                        sd,
                    );
                }
            }
        unsafe { LocalFree(sd as _) };
    }

    restrict_privileges();

    if !is_installed() {
        return Err("服务注册后查不到（需要管理员权限）".to_string());
    }
    Ok(())
}

/// 服务只需要遍历目录，其余特权一律丢掉。
fn restrict_privileges() {
    use windows_sys::Win32::System::Services::{
        ChangeServiceConfig2W, SERVICE_CONFIG_REQUIRED_PRIVILEGES_INFO,
        SERVICE_REQUIRED_PRIVILEGES_INFOW,
    };

    // 创建符号链接必须保留 SeCreateSymbolicLinkPrivilege；遍历目录用
    // SeChangeNotifyPrivilege。其余特权收掉。
    let mut list: Vec<u16> = Vec::new();
    for name in ["SeChangeNotifyPrivilege", "SeCreateSymbolicLinkPrivilege"] {
        list.extend(name.encode_utf16());
        list.push(0);
    }
    list.push(0);
    let info = SERVICE_REQUIRED_PRIVILEGES_INFOW {
        pmszRequiredPrivileges: list.as_mut_ptr(),
    };
    let Some(scm) = open_manager(SC_MANAGER_CONNECT) else {
        return;
    };
    let Some(svc) = open_service(scm.0, SERVICE_CHANGE_CONFIG) else {
        return;
    };
    unsafe {
        ChangeServiceConfig2W(
            svc.0,
            SERVICE_CONFIG_REQUIRED_PRIVILEGES_INFO,
            (&info as *const SERVICE_REQUIRED_PRIVILEGES_INFOW).cast(),
        );
    }
}

fn run_sc(args: &[&str]) -> (bool, String) {
    use std::os::windows::process::CommandExt;
    let output = std::process::Command::new("sc.exe")
        .args(args)
        .creation_flags(0x0800_0000)
        .output();
    match output {
        Ok(out) => {
            let mut text = String::from_utf8_lossy(&out.stdout).trim().to_string();
            let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
            if !err.is_empty() {
                text.push(' ');
                text.push_str(&err);
            }
            (out.status.success(), text)
        }
        Err(e) => (false, format!("cannot run sc.exe: {e}")),
    }
}

fn kill_service_process() {
    use windows_sys::Win32::System::Services::{QueryServiceStatusEx, SERVICE_STATUS_PROCESS};
    use windows_sys::Win32::System::Threading::{
        OpenProcess, WaitForSingleObject, PROCESS_TERMINATE, TerminateProcess,
    };

    let Some(scm) = open_manager(SC_MANAGER_CONNECT) else {
        return;
    };
    let Some(svc) = open_service(scm.0, SERVICE_QUERY_STATUS) else {
        return;
    };
    let mut status: SERVICE_STATUS_PROCESS = unsafe { std::mem::zeroed() };
    let mut needed = 0u32;
    let ok = unsafe {
        QueryServiceStatusEx(
            svc.0,
            SC_STATUS_PROCESS_INFO,
            (&mut status as *mut SERVICE_STATUS_PROCESS).cast(),
            std::mem::size_of::<SERVICE_STATUS_PROCESS>() as u32,
            &mut needed,
        )
    };
    if ok == 0 || status.dwProcessId == 0 {
        return;
    }
    const PROCESS_SYNCHRONIZE: u32 = 0x0010_0000;
    let process = unsafe {
        OpenProcess(
            PROCESS_TERMINATE | PROCESS_SYNCHRONIZE,
            0,
            status.dwProcessId,
        )
    };
    if process.is_null() || process == INVALID_HANDLE_VALUE {
        return;
    }
    unsafe {
        TerminateProcess(process, 1);
        WaitForSingleObject(process, 5000);
        CloseHandle(process);
    }
}

fn stop_service() {
    use windows_sys::Win32::System::Services::{ControlService, SERVICE_STATUS};

    if let Some(scm) = open_manager(SC_MANAGER_CONNECT)
        && let Some(svc) = open_service(scm.0, SERVICE_STOP | SERVICE_QUERY_STATUS)
            && query_state(svc.0).is_some_and(|s| s != SERVICE_STOPPED) {
                let mut status: SERVICE_STATUS = unsafe { std::mem::zeroed() };
                unsafe { ControlService(svc.0, SERVICE_CONTROL_STOP, &mut status) };
                if !wait_stopped(svc.0, Duration::from_secs(5)) {
                    kill_service_process();
                }
            }
}

fn copy_with_retry(from: &Path, to: &Path) -> std::io::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match std::fs::copy(from, to) {
            Ok(_) => return Ok(()),
            Err(e) => {
                if Instant::now() >= deadline {
                    return Err(e);
                }
                kill_service_process();
                std::thread::sleep(Duration::from_millis(200));
            }
        }
    }
}

fn wait_stopped(service: HANDLE, limit: Duration) -> bool {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        match query_state(service) {
            Some(s) if s == SERVICE_STOPPED => return true,
            None => return false,
            _ => std::thread::sleep(Duration::from_millis(120)),
        }
    }
    false
}

fn ensure_started() -> bool {
    use windows_sys::Win32::System::Services::StartServiceW;

    let Some(scm) = open_manager(SC_MANAGER_CONNECT) else {
        return false;
    };
    let Some(svc) = open_service(scm.0, SERVICE_START | SERVICE_QUERY_STATUS) else {
        return false;
    };
    if query_state(svc.0) == Some(SERVICE_RUNNING) {
        return true;
    }
    if unsafe { StartServiceW(svc.0, 0, std::ptr::null()) } != 0 {
        return true;
    }
    let code = unsafe { GetLastError() };
    // NOT_ACTIVE（1062）通常意味着服务被禁用 / 不可用，不能当成「已启动」。
    code == ERROR_SERVICE_ALREADY_RUNNING
}

fn pipe_connect() -> Option<HANDLE> {
    use windows_sys::Win32::Storage::FileSystem::{
        CreateFileW, FILE_SHARE_NONE, OPEN_EXISTING,
    };
    const GENERIC_READ: u32 = 0x8000_0000;
    const GENERIC_WRITE: u32 = 0x4000_0000;
    let name = wide(PIPE_NAME);
    let h = unsafe {
        CreateFileW(
            name.as_ptr(),
            GENERIC_READ | GENERIC_WRITE,
            FILE_SHARE_NONE,
            std::ptr::null(),
            OPEN_EXISTING,
            0,
            std::ptr::null_mut(),
        )
    };
    if h.is_null() || h == INVALID_HANDLE_VALUE {
        None
    } else {
        Some(h)
    }
}

fn write_all(handle: HANDLE, bytes: &[u8]) -> bool {
    use windows_sys::Win32::Storage::FileSystem::{FlushFileBuffers, WriteFile};
    let mut at = 0usize;
    while at < bytes.len() {
        let mut written = 0u32;
        let ok = unsafe {
            WriteFile(
                handle,
                bytes[at..].as_ptr(),
                (bytes.len() - at) as u32,
                &mut written,
                std::ptr::null_mut(),
            )
        };
        if ok == 0 || written == 0 {
            return false;
        }
        at += written as usize;
    }
    unsafe { FlushFileBuffers(handle) };
    true
}

fn read_exact(handle: HANDLE, mut need: usize) -> Option<Vec<u8>> {
    use windows_sys::Win32::Storage::FileSystem::ReadFile;
    let mut out = Vec::with_capacity(need);
    let mut buf = vec![0u8; 8192];
    while need > 0 {
        let want = need.min(buf.len());
        let mut got = 0u32;
        let ok = unsafe {
            ReadFile(
                handle,
                buf.as_mut_ptr(),
                want as u32,
                &mut got,
                std::ptr::null_mut(),
            )
        };
        if ok == 0 || got == 0 {
            return None;
        }
        out.extend_from_slice(&buf[..got as usize]);
        need -= got as usize;
    }
    Some(out)
}

fn read_frame(handle: HANDLE) -> Option<Vec<u8>> {
    let head = read_exact(handle, 4)?;
    let len = u32::from_le_bytes(head[..4].try_into().ok()?) as usize;
    if len > MAX_FRAME {
        return None;
    }
    read_exact(handle, len)
}

fn write_frame(handle: HANDLE, body: &[u8]) -> bool {
    let mut frame = Vec::with_capacity(4 + body.len());
    frame.extend_from_slice(&(body.len() as u32).to_le_bytes());
    frame.extend_from_slice(body);
    write_all(handle, &frame)
}

fn run_elevated_wait(params: &str, limit: Duration) -> Option<u32> {
    use windows_sys::Win32::Foundation::{ERROR_CANCELLED, WAIT_OBJECT_0, WAIT_TIMEOUT};
    use windows_sys::Win32::System::Threading::{GetExitCodeProcess, TerminateProcess, WaitForSingleObject};
    use windows_sys::Win32::UI::Shell::{
        SEE_MASK_FLAG_NO_UI, SEE_MASK_NOCLOSEPROCESS, SHELLEXECUTEINFOW, ShellExecuteExW,
    };

    // ShellExecuteExW 在没初始化 COM 的后台线程上会卡住不返回，先初始化 STA。
    let hr = unsafe {
        windows_sys::Win32::System::Com::CoInitializeEx(
            std::ptr::null(),
            windows_sys::Win32::System::Com::COINIT_APARTMENTTHREADED as u32,
        )
    };
    let exe = match std::env::current_exe() {
        Ok(e) => e,
        Err(_) => {
            if hr >= 0 {
                unsafe { windows_sys::Win32::System::Com::CoUninitialize() };
            }
            return None;
        }
    };
    let mut params: Vec<u16> = params.encode_utf16().chain([0]).collect();
    let verb: Vec<u16> = "runas".encode_utf16().chain([0]).collect();
    let file: Vec<u16> = exe
        .as_os_str()
        .to_string_lossy()
        .encode_utf16()
        .chain([0])
        .collect();
    let mut info: SHELLEXECUTEINFOW = unsafe { std::mem::zeroed() };
    info.cbSize = std::mem::size_of::<SHELLEXECUTEINFOW>() as u32;
    info.fMask = SEE_MASK_NOCLOSEPROCESS | SEE_MASK_FLAG_NO_UI;
    info.lpVerb = verb.as_ptr();
    info.lpFile = file.as_ptr();
    info.lpParameters = params.as_mut_ptr();
    info.nShow = windows_sys::Win32::UI::WindowsAndMessaging::SW_HIDE;
    if unsafe { ShellExecuteExW(&mut info) } == 0 {
        let code = unsafe { GetLastError() };
        if hr >= 0 {
            unsafe { windows_sys::Win32::System::Com::CoUninitialize() };
        }
        if code != ERROR_CANCELLED {
            eprintln!("elevate: ShellExecuteExW failed ({code})");
        }
        return None;
    }
    let handle = info.hProcess;
    if handle.is_null() {
        if hr >= 0 {
            unsafe { windows_sys::Win32::System::Com::CoUninitialize() };
        }
        return None;
    }
    let deadline = Instant::now() + limit;
    let mut exit_code: u32 = 1;
    loop {
        let wait = unsafe { WaitForSingleObject(handle, 250) };
        if wait == WAIT_OBJECT_0 {
            unsafe { GetExitCodeProcess(handle, &mut exit_code) };
            break;
        }
        if wait != WAIT_TIMEOUT || Instant::now() > deadline {
            unsafe { TerminateProcess(handle, 1) };
            break;
        }
    }
    unsafe { CloseHandle(handle) };
    if hr >= 0 {
        unsafe { windows_sys::Win32::System::Com::CoUninitialize() };
    }
    eprintln!("elevate: {params_echo} exited with {exit_code}", params_echo = String::from_utf16_lossy(&params[..params.len().saturating_sub(1)]));
    Some(exit_code)
}

/// 用户拒绝过一次提权之后，这一轮不再弹窗。
static DECLINED: AtomicBool = AtomicBool::new(false);
/// 连续失败两次就放弃，避免每次同步都弹一次 UAC。
static FAILS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// 用户又主动点了「同步」：允许再弹一次提权（之前拒绝过 / 失败过）。
pub fn allow_again() {
    DECLINED.store(false, Ordering::SeqCst);
    FAILS.store(0, Ordering::SeqCst);
}

fn ensure_installed() -> Result<(), String> {
    let needs_install = {
        let installed = installed_exe();
        let exe_ok = installed.as_ref().map(|p| p.is_file()).unwrap_or(false);
        let same = match (&installed, std::env::current_exe().ok()) {
            (Some(a), Some(b)) => {
                let sz = |p: &Path| std::fs::metadata(p).map(|m| m.len()).unwrap_or(0);
                sz(a) == sz(&b)
            }
            _ => false,
        };
        !exe_ok || !same || !is_installed()
    };

    if needs_install {
        if DECLINED.load(Ordering::SeqCst) {
            return Err("已取消安装同步服务".to_string());
        }
        if FAILS.load(Ordering::SeqCst) >= 2 {
            return Err("安装同步服务连续失败，请以管理员身份运行 vvr".to_string());
        }
        match run_elevated_wait("--link-service-install", Duration::from_secs(180)) {
            None => {
                DECLINED.store(true, Ordering::SeqCst);
                return Err("安装同步服务需要管理员权限（提权被取消）".to_string());
            }
            Some(0) => {}
            Some(code) => {
                FAILS.fetch_add(1, Ordering::SeqCst);
                return Err(format!("安装同步服务失败（退出码 {code}）"));
            }
        }
        if !is_installed() {
            FAILS.fetch_add(1, Ordering::SeqCst);
            return Err("同步服务装好之后仍然不可用".to_string());
        }
    }
    if !is_installed() {
        return Err("同步服务不可用".to_string());
    }
    Ok(())
}

/// 通过服务执行一次同步。返回（是否清空操作，统计）。
pub fn sync(
    root: &Path,
    selected: &[PathBuf],
) -> Result<(bool, link_sync::Report), String> {
    ensure_installed()?;
    if !ensure_started() {
        return Err("无法启动同步服务".to_string());
    }

    let request = Request {
        root: root.to_string_lossy().to_string(),
        selected: selected
            .iter()
            .map(|p| p.to_string_lossy().to_string())
            .collect(),
        ..Request::default()
    };
    let reply = call_service(&request)?;
    Ok((
        reply.cleared,
        link_sync::Report {
            added: reply.added,
            removed: reply.removed,
            skipped: reply.skipped,
            dir_removed: reply.dir_removed,
        },
    ))
}

/// USN 需要服务：没装就现在装（会弹一次 UAC），装的那份 exe 旧了也重装。
///
/// 用户不需要先点「同步」：启动扫描线程里直接准备服务；拒绝提权就这一次
/// 退回普通扫描，本轮不再重复弹。
pub fn usn_ready() -> bool {
    if ensure_installed().is_err() {
        return false;
    }
    ensure_started()
}

/// 启动时读各卷 USN 日志的增量（服务端执行，需要 SYSTEM 权限）。
pub fn usn_scan(
    roots: &[String],
    volumes: &[usn::VolRequest],
) -> Result<Vec<usn::VolResult>, String> {
    if !is_installed() {
        return Err("同步服务未安装".to_string());
    }
    if !ensure_started() {
        return Err("无法启动同步服务".to_string());
    }
    let request = Request {
        kind: "usn".to_string(),
        roots: roots.to_vec(),
        volumes: volumes.to_vec(),
        ..Request::default()
    };
    let reply = call_service(&request)?;
    Ok(reply.usn)
}

fn call_service(request: &Request) -> Result<Reply, String> {
    let body = serde_json::to_vec(request).map_err(|e| format!("编码请求失败: {e}"))?;
    let deadline = Instant::now() + CONNECT_TIMEOUT;
    let handle = loop {
        if let Some(h) = pipe_connect() {
            break h;
        }
        if Instant::now() > deadline {
            return Err("等待同步服务超时".to_string());
        }
        std::thread::sleep(Duration::from_millis(100));
    };

    let ok = write_frame(handle, &body);
    let reply = if ok { read_frame(handle) } else { None };
    unsafe { CloseHandle(handle) };
    let reply = reply.ok_or("同步服务没有响应")?;
    let reply: Reply =
        serde_json::from_slice(&reply).map_err(|e| format!("解析服务响应失败: {e}"))?;
    if reply.code != 0 {
        return Err(if reply.message.is_empty() {
            "同步服务执行失败".to_string()
        } else {
            reply.message
        });
    }
    Ok(reply)
}

// ---------------------------------------------------------------------------
// 服务端
// ---------------------------------------------------------------------------

static OWNER_SID: std::sync::OnceLock<String> = std::sync::OnceLock::new();
static STOP: AtomicBool = AtomicBool::new(false);
static STATUS_HANDLE: std::sync::OnceLock<isize> = std::sync::OnceLock::new();
static LAST_ACTIVE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn mark_active() {
    LAST_ACTIVE.store(now_ms(), Ordering::Relaxed);
}

fn idle_for() -> Duration {
    let last = LAST_ACTIVE.load(Ordering::Relaxed);
    if last == 0 {
        return Duration::ZERO;
    }
    Duration::from_millis(now_ms().saturating_sub(last))
}

fn now_ms() -> u64 {
    use windows_sys::Win32::System::SystemInformation::GetTickCount64;
    unsafe { GetTickCount64() }
}

fn report_status(state: u32) {
    use windows_sys::Win32::System::Services::{SetServiceStatus, SERVICE_STATUS};
    let Some(handle) = STATUS_HANDLE.get() else {
        return;
    };
    let status = SERVICE_STATUS {
        dwServiceType: SERVICE_WIN32_OWN_PROCESS,
        dwCurrentState: state,
        dwControlsAccepted: if state == SERVICE_RUNNING {
            SERVICE_ACCEPT_STOP
        } else {
            0
        },
        dwWin32ExitCode: 0,
        dwServiceSpecificExitCode: 0,
        dwCheckPoint: 0,
        dwWaitHint: 0,
    };
    unsafe { SetServiceStatus(*handle as HANDLE, &status) };
}

unsafe extern "system" fn control_handler(
    control: u32,
    _event: u32,
    _data: *mut std::ffi::c_void,
    _ctx: *mut std::ffi::c_void,
) -> u32 {
    match control {
        SERVICE_CONTROL_STOP => {
            STOP.store(true, Ordering::Relaxed);
            report_status(SERVICE_STOPPED);
            std::process::exit(0);
        }
        SERVICE_CONTROL_INTERROGATE => {}
        _ => {}
    }
    0
}

unsafe extern "system" fn service_main(_argc: u32, _argv: *mut *mut u16) {
    use windows_sys::Win32::System::Services::RegisterServiceCtrlHandlerExW;
    let name = wide(SERVICE_NAME);
    let handle = unsafe {
        RegisterServiceCtrlHandlerExW(name.as_ptr(), Some(control_handler), std::ptr::null_mut())
    };
    if handle.is_null() {
        return;
    }
    let _ = STATUS_HANDLE.set(handle as isize);
    report_status(SERVICE_START_PENDING);
    report_status(SERVICE_RUNNING);
    mark_active();

    std::thread::spawn(|| loop {
        std::thread::sleep(Duration::from_secs(30));
        if idle_for() > IDLE_EXIT {
            report_status(SERVICE_STOPPED);
            std::process::exit(0);
        }
    });

    serve_loop();
    report_status(SERVICE_STOPPED);
}

/// 服务入口（`--link-service`）。返回进程退出码。
pub fn run_service() -> i32 {
    use windows_sys::Win32::System::Services::{StartServiceCtrlDispatcherW, SERVICE_TABLE_ENTRYW};

    if let Some(i) = std::env::args().position(|a| a == "--owner")
        && let Some(sid) = std::env::args().nth(i + 1) {
            let _ = OWNER_SID.set(sid);
        }
    if std::env::args().any(|a| a == "--probe") {
        eprintln!("service: probe mode, serving on {PIPE_NAME}");
        serve_loop();
        return 0;
    }
    let name = wide(SERVICE_NAME);
    let table = [
        SERVICE_TABLE_ENTRYW {
            lpServiceName: name.as_ptr() as *mut u16,
            lpServiceProc: Some(service_main),
        },
        SERVICE_TABLE_ENTRYW {
            lpServiceName: std::ptr::null_mut(),
            lpServiceProc: None,
        },
    ];
    let ok = unsafe { StartServiceCtrlDispatcherW(table.as_ptr()) };
    if ok == 0 {
        let code = unsafe { GetLastError() };
        eprintln!("service: StartServiceCtrlDispatcher failed ({code})");
        return 1;
    }
    0
}

fn serve_loop() {
    use windows_sys::Win32::Foundation::ERROR_PIPE_CONNECTED;
    use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;
    use windows_sys::Win32::Storage::FileSystem::PIPE_ACCESS_DUPLEX;
    use windows_sys::Win32::System::Pipes::{
        ConnectNamedPipe, CreateNamedPipeW, DisconnectNamedPipe, PIPE_READMODE_BYTE, PIPE_TYPE_BYTE,
        PIPE_UNLIMITED_INSTANCES, PIPE_WAIT,
    };

    let name = wide(PIPE_NAME);
    let sid = OWNER_SID.get().cloned().unwrap_or_default();
    let sddl = if sid.is_empty() {
        "D:(A;;GA;;;SY)(A;;GA;;;BA)".to_string()
    } else {
        format!("D:(A;;GA;;;SY)(A;;GA;;;BA)(A;;GA;;;{sid})")
    };
    let sd = sddl_to_sd(&sddl);
    let sa = SECURITY_ATTRIBUTES {
        nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: sd.unwrap_or(std::ptr::null_mut()),
        bInheritHandle: 0,
    };

    loop {
        if STOP.load(Ordering::Relaxed) {
            return;
        }
        let handle = unsafe {
            CreateNamedPipeW(
                name.as_ptr(),
                PIPE_ACCESS_DUPLEX,
                PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT,
                PIPE_UNLIMITED_INSTANCES,
                64 * 1024,
                64 * 1024,
                0,
                &sa,
            )
        };
        if handle.is_null() || handle == INVALID_HANDLE_VALUE {
            std::thread::sleep(Duration::from_millis(200));
            continue;
        }

        let connected = unsafe { ConnectNamedPipe(handle, std::ptr::null_mut()) } != 0
            || unsafe { GetLastError() } == ERROR_PIPE_CONNECTED;

        if connected {
            if let Some(body) = read_frame(handle) {
                mark_active();
                let reply = handle_request(&body);
                if let Ok(bytes) = serde_json::to_vec(&reply) {
                    write_frame(handle, &bytes);
                }
            }
            unsafe { DisconnectNamedPipe(handle) };
        }
        unsafe {
            windows_sys::Win32::Foundation::CloseHandle(handle);
        }
    }
}

fn handle_request(body: &[u8]) -> Reply {
    let request: Request = match serde_json::from_slice(body) {
        Ok(r) => r,
        Err(e) => {
            return Reply {
                code: 1,
                message: format!("请求格式错误: {e}"),
                ..Reply::default()
            }
        }
    };
    if request.kind == "usn" {
        return Reply {
            code: 0,
            usn: usn::scan(&request.roots, &request.volumes),
            ..Reply::default()
        };
    }
    let root = PathBuf::from(&request.root);
    // 服务是 SYSTEM：只接受本地磁盘上的 AddonPackages，避免被用来在
    // 网络共享或任意目录里创建/删除链接。
    let local_root = root.is_absolute()
        && matches!(
            root.components().next(),
            Some(std::path::Component::Prefix(p))
                if matches!(
                    p.kind(),
                    std::path::Prefix::Disk(_) | std::path::Prefix::VerbatimDisk(_)
                )
        );
    let named_addon_packages = root
        .file_name()
        .map(|n| n.to_string_lossy().eq_ignore_ascii_case("AddonPackages"))
        .unwrap_or(false);
    if !local_root || !named_addon_packages {
        return Reply {
            code: 1,
            message: "同步目录必须是本地磁盘上的 AddonPackages".to_string(),
            ..Reply::default()
        };
    }
    let selected: Vec<PathBuf> = request.selected.iter().map(PathBuf::from).collect();
    match link_sync::sync(&root, &selected) {
        link_sync::Outcome::Synced(r) => Reply {
            code: 0,
            cleared: false,
            added: r.added,
            removed: r.removed,
            skipped: r.skipped,
            dir_removed: r.dir_removed,
            message: String::new(),
            ..Reply::default()
        },
        link_sync::Outcome::Cleared(r) => Reply {
            code: 0,
            cleared: true,
            added: r.added,
            removed: r.removed,
            skipped: r.skipped,
            dir_removed: r.dir_removed,
            message: String::new(),
            ..Reply::default()
        },
        link_sync::Outcome::RootMissing => Reply {
            code: 1,
            message: "同步目录不存在".to_string(),
            ..Reply::default()
        },
        link_sync::Outcome::Failed(e) => Reply {
            code: 1,
            message: e,
            ..Reply::default()
        },
    }
}
