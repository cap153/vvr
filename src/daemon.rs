//! 单实例守护与更新重启交接：基于命名管道 `\\.\pipe\vvr_ipc`。
//!
//! - 首个实例创建管道服务端，收到唤醒消息后在 UI 线程显示主窗口；
//! - 后续实例把唤醒消息写入管道后立即退出；
//! - 更新重启时新进程带 `--await-pipe --await-pid <pid>` 启动：先写 `restart.ok`
//!   交接标记，等旧进程退出释放管道，再接管单实例服务。

use std::path::PathBuf;

/// IPC 管道名。
pub const PIPE_NAME: &str = "\\\\.\\pipe\\vvr_ipc";

/// 静默重启的交接标记文件。
pub fn restart_marker_path() -> PathBuf {
    crate::paths::data_dir().join("restart.ok")
}

/// 把“抢前台”的许可移交给已运行的守护进程。
///
/// 第二个实例由资源管理器拉起时带有前台权限，真正要显示窗口的是已有进程；
/// 必须在转发前把许可交出去，否则任务栏按钮只会闪黄。
#[cfg(windows)]
pub fn hand_over_foreground() {
    unsafe {
        windows_sys::Win32::UI::WindowsAndMessaging::AllowSetForegroundWindow(u32::MAX);
    }
}

#[cfg(not(windows))]
pub fn hand_over_foreground() {}

/// 尝试唤醒已运行的实例。返回 `true` 表示管道存在且消息已送达。
pub fn try_wake() -> bool {
    send_payload(b"w")
}

/// 启动单实例管道服务线程。每收到一条唤醒消息回调一次 `on_wake`。
/// 回调在管道线程执行，UI 操作须经 `slint::invoke_from_event_loop`。
pub fn spawn_server(on_wake: impl Fn() + Send + 'static) -> bool {
    spawn_server_impl(on_wake)
}

#[cfg(windows)]
mod imp {
    use super::PIPE_NAME;
    use windows_sys::Win32::Foundation::{
        CloseHandle, GetLastError, ERROR_MORE_DATA, ERROR_PIPE_CONNECTED, HANDLE, INVALID_HANDLE_VALUE,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        CreateFileW, FlushFileBuffers, ReadFile, WriteFile, FILE_FLAG_FIRST_PIPE_INSTANCE,
        FILE_SHARE_NONE, OPEN_EXISTING, PIPE_ACCESS_INBOUND,
    };
    use windows_sys::Win32::System::Pipes::{
        ConnectNamedPipe, CreateNamedPipeW, DisconnectNamedPipe, PIPE_READMODE_MESSAGE,
        PIPE_TYPE_MESSAGE, PIPE_UNLIMITED_INSTANCES, PIPE_WAIT,
    };

    const GENERIC_WRITE: u32 = 0x4000_0000;

    fn wide(s: &str) -> Vec<u16> {
        s.encode_utf16().chain([0]).collect()
    }

    /// 创建服务端管道实例。`first` 带 `FILE_FLAG_FIRST_PIPE_INSTANCE`，用于
    /// 单实例竞态裁决：同名管道已存在时创建失败。
    pub fn create_server_instance(first: bool) -> Result<HANDLE, ()> {
        let mut flags = PIPE_ACCESS_INBOUND;
        if first {
            flags |= FILE_FLAG_FIRST_PIPE_INSTANCE;
        }
        let name = wide(PIPE_NAME);
        let handle = unsafe {
            CreateNamedPipeW(
                name.as_ptr(),
                flags,
                PIPE_TYPE_MESSAGE | PIPE_READMODE_MESSAGE | PIPE_WAIT,
                PIPE_UNLIMITED_INSTANCES,
                4096,
                4096,
                0,
                std::ptr::null(),
            )
        };
        if handle.is_null() || handle == INVALID_HANDLE_VALUE {
            return Err(());
        }
        Ok(handle)
    }

    /// 客户端：连接守护管道并写入一条消息。服务端只收不写，客户端只申请写权限。
    pub fn send_payload(payload: &[u8]) -> bool {
        let name = wide(PIPE_NAME);
        let handle = unsafe {
            CreateFileW(
                name.as_ptr(),
                GENERIC_WRITE,
                FILE_SHARE_NONE,
                std::ptr::null(),
                OPEN_EXISTING,
                0,
                std::ptr::null_mut(),
            )
        };
        if handle.is_null() || handle == INVALID_HANDLE_VALUE {
            return false;
        }
        let mut written = 0u32;
        let ok = unsafe {
            WriteFile(handle, payload.as_ptr(), payload.len() as u32, &mut written, std::ptr::null_mut())
        };
        if ok != 0 {
            unsafe {
                FlushFileBuffers(handle);
            }
        }
        unsafe {
            CloseHandle(handle);
        }
        ok != 0
    }

    /// 服务端：阻塞读取一条完整消息（message 模式，可能分多次到达）。
    fn read_message(handle: HANDLE) -> Option<Vec<u8>> {
        let mut buf = vec![0u8; 4096];
        let mut message = Vec::new();
        loop {
            let mut read = 0u32;
            let ok = unsafe {
                ReadFile(handle, buf.as_mut_ptr(), buf.len() as u32, &mut read, std::ptr::null_mut())
            };
            if ok != 0 {
                message.extend_from_slice(&buf[..read as usize]);
                break;
            }
            if unsafe { GetLastError() } == ERROR_MORE_DATA {
                message.extend_from_slice(&buf[..read as usize]);
                continue;
            }
            return None;
        }
        Some(message)
    }

    /// 跨线程传递的原始句柄（HANDLE 本身非 Send）。
    pub struct SendHandle(pub HANDLE);
    unsafe impl Send for SendHandle {}

    /// 服务端主循环：`first_handle` 是带 FIRST_PIPE_INSTANCE 的首个实例。
    pub fn server_loop(mut first_handle: Option<SendHandle>, on_wake: Box<dyn Fn() + Send>) {
        loop {
            let handle = match first_handle.take() {
                Some(h) => h.0,
                None => match create_server_instance(false) {
                    Ok(h) => h,
                    Err(()) => return,
                },
            };
            let connected = unsafe { ConnectNamedPipe(handle, std::ptr::null_mut()) };
            if connected == 0 {
                let err = unsafe { GetLastError() };
                if err != ERROR_PIPE_CONNECTED {
                    unsafe {
                        CloseHandle(handle);
                    }
                    continue;
                }
            }
            if read_message(handle).is_some() {
                on_wake();
            }
            unsafe {
                DisconnectNamedPipe(handle);
                CloseHandle(handle);
            }
        }
    }
}

#[cfg(windows)]
fn send_payload(payload: &[u8]) -> bool {
    imp::send_payload(payload)
}

#[cfg(windows)]
fn spawn_server_impl(on_wake: impl Fn() + Send + 'static) -> bool {
    // 竞态裁决：首个实例创建带 FILE_FLAG_FIRST_PIPE_INSTANCE 的管道；
    // 失败说明已有实例，由调用方转为客户端。
    let probe = match imp::create_server_instance(true) {
        Ok(h) => imp::SendHandle(h),
        Err(()) => return false,
    };
    let on_wake: Box<dyn Fn() + Send> = Box::new(on_wake);
    std::thread::Builder::new()
        .name("vvr-ipc".into())
        .spawn(move || {
            imp::server_loop(Some(probe), on_wake);
        })
        .expect("spawn vvr-ipc");
    true
}

#[cfg(not(windows))]
fn send_payload(_payload: &[u8]) -> bool {
    false
}

#[cfg(not(windows))]
fn spawn_server_impl(_on_wake: impl Fn() + Send + 'static) -> bool {
    false
}

/// 等目标进程真的退出（最多 `timeout`）。返回 `true` = 已退出（拿不到句柄也算）。
#[cfg(windows)]
pub fn wait_for_pid_exit(pid: u32, timeout: std::time::Duration) -> bool {
    use windows_sys::Win32::Foundation::{CloseHandle, WAIT_OBJECT_0};
    use windows_sys::Win32::System::Threading::{
        OpenProcess, WaitForSingleObject, PROCESS_SYNCHRONIZE,
    };
    unsafe {
        let handle = OpenProcess(PROCESS_SYNCHRONIZE, 0, pid);
        if handle.is_null() {
            return true;
        }
        let waited =
            WaitForSingleObject(handle, timeout.as_millis().min(u32::MAX as u128) as u32);
        CloseHandle(handle);
        waited == WAIT_OBJECT_0
    }
}

#[cfg(not(windows))]
pub fn wait_for_pid_exit(_pid: u32, _timeout: std::time::Duration) -> bool {
    true
}
