//! 库目录的文件变更监视。
//!
//! 每个库根目录开一棵递归的 `ReadDirectoryChangesW`，把「新增 / 删除 / 改名」
//! 的路径交给界面线程，由它做增量更新：只重新读取变动过的 `.var`，不为一个
//! 新文件把整个库重扫一遍。缓冲区溢出时上报 `Overflow`，退回一次全量扫描。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};

pub struct Change {
    pub path: PathBuf,
    pub removed: bool,
}

#[derive(Clone, Copy)]
pub enum WatchScope {
    Library,
    Presets,
}

pub enum WatchMsg {
    Changes(Vec<Change>),
    /// 系统丢过事件，增量已不可信。
    Overflow,
    PresetChanged,
    PresetOverflow,
}

pub struct Watchers {
    stop: Arc<AtomicBool>,
    handles: Arc<Mutex<Vec<usize>>>,
}

impl Drop for Watchers {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Ok(mut g) = self.handles.lock() {
            for raw in g.drain(..) {
                let h = raw as windows_sys::Win32::Foundation::HANDLE;
                unsafe {
                    windows_sys::Win32::System::IO::CancelIoEx(h, std::ptr::null_mut());
                    windows_sys::Win32::Foundation::CloseHandle(h);
                }
            }
        }
    }
}

pub fn start(roots: Vec<(PathBuf, WatchScope)>, tx: Sender<WatchMsg>) -> Option<Watchers> {
    let stop = Arc::new(AtomicBool::new(false));
    let handles: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));

    for (root, scope) in roots {
        let Some(handle) = open_dir(&root) else {
            continue;
        };
        if let Ok(mut g) = handles.lock() {
            g.push(handle as usize);
        }
        let stop = stop.clone();
        let tx = tx.clone();
        let root_for_thread = root.clone();
        let handle_bits = handle as usize;
        let _ = std::thread::Builder::new()
            .name(format!("vvr-watch-{}", root.display()))
            .spawn(move || {
                watch_root(handle_bits, &root_for_thread, scope, &stop, &tx);
            });
    }

    let count = handles.lock().map(|g| g.len()).unwrap_or(0);
    if count == 0 {
        None
    } else {
        Some(Watchers { stop, handles })
    }
}

#[cfg(windows)]
fn open_dir(root: &Path) -> Option<windows_sys::Win32::Foundation::HANDLE> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
    use windows_sys::Win32::Storage::FileSystem::{
        CreateFileW, FILE_FLAG_BACKUP_SEMANTICS, FILE_LIST_DIRECTORY, FILE_SHARE_DELETE,
        FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING,
    };

    let wide: Vec<u16> = root.as_os_str().encode_wide().chain([0]).collect();
    let handle = unsafe {
        CreateFileW(
            wide.as_ptr(),
            FILE_LIST_DIRECTORY,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            std::ptr::null(),
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS,
            std::ptr::null_mut(),
        )
    };
    (handle != INVALID_HANDLE_VALUE).then_some(handle)
}

#[cfg(not(windows))]
fn open_dir(_root: &Path) -> Option<usize> {
    None
}

#[cfg(windows)]
fn watch_root(
    handle_bits: usize,
    root: &Path,
    scope: WatchScope,
    stop: &AtomicBool,
    tx: &Sender<WatchMsg>,
) {
    use windows_sys::Win32::Foundation::{ERROR_NOTIFY_ENUM_DIR, ERROR_OPERATION_ABORTED};
    use windows_sys::Win32::Storage::FileSystem::{
        ReadDirectoryChangesW, FILE_NOTIFY_CHANGE_DIR_NAME, FILE_NOTIFY_CHANGE_FILE_NAME,
        FILE_NOTIFY_CHANGE_LAST_WRITE, FILE_NOTIFY_CHANGE_SIZE,
    };

    let handle = handle_bits as windows_sys::Win32::Foundation::HANDLE;
    let mut buf = vec![0u8; 64 * 1024];
    let filter = FILE_NOTIFY_CHANGE_FILE_NAME
        | FILE_NOTIFY_CHANGE_DIR_NAME
        | FILE_NOTIFY_CHANGE_SIZE
        | FILE_NOTIFY_CHANGE_LAST_WRITE;

    loop {
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let mut got = 0u32;
        let ok = unsafe {
            ReadDirectoryChangesW(
                handle,
                buf.as_mut_ptr().cast(),
                buf.len() as u32,
                1,
                filter,
                &mut got,
                std::ptr::null_mut(),
                None,
            )
        };
        if ok == 0 {
            let err = unsafe { windows_sys::Win32::Foundation::GetLastError() };
            if err == ERROR_OPERATION_ABORTED {
                break;
            }
            if err == ERROR_NOTIFY_ENUM_DIR {
                let _ = tx.send(match scope {
                    WatchScope::Library => WatchMsg::Overflow,
                    WatchScope::Presets => WatchMsg::PresetOverflow,
                });
                break;
            }
            // 盘暂时不可访问（休眠 / 拔了）：等一会儿再来。
            std::thread::sleep(std::time::Duration::from_millis(800));
            continue;
        }
        if got == 0 {
            continue;
        }
        let changes = parse(root, &buf[..got as usize]);
        if !changes.is_empty() {
            let msg = match scope {
                WatchScope::Library => WatchMsg::Changes(changes),
                WatchScope::Presets => WatchMsg::PresetChanged,
            };
            if tx.send(msg).is_err() {
                break;
            }
        }
    }
}

#[cfg(windows)]
fn parse(root: &Path, buf: &[u8]) -> Vec<Change> {
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_ACTION_ADDED, FILE_ACTION_MODIFIED, FILE_ACTION_REMOVED,
        FILE_ACTION_RENAMED_NEW_NAME, FILE_ACTION_RENAMED_OLD_NAME,
    };

    const HEADER: usize = 12;
    let mut out = Vec::new();
    let mut at = 0usize;
    while at + HEADER <= buf.len() {
        let next = u32::from_le_bytes(buf[at..at + 4].try_into().unwrap()) as usize;
        let action = u32::from_le_bytes(buf[at + 4..at + 8].try_into().unwrap());
        let len = u32::from_le_bytes(buf[at + 8..at + 12].try_into().unwrap()) as usize;
        let name_at = at + HEADER;
        if len == 0 || name_at + len > buf.len() {
            break;
        }
        let units: Vec<u16> = buf[name_at..name_at + len]
            .as_chunks::<2>().0.iter()
            .map(|c| u16::from_le_bytes([c[0], c[1]]))
            .collect();
        let name = String::from_utf16_lossy(&units);
        let lower = name.to_ascii_lowercase();
        let interesting = lower.ends_with(".var")
            || lower.ends_with(".vap")
            || [".jpg", ".jpeg", ".png", ".webp", ".bmp"]
                .iter()
                .any(|ext| lower.ends_with(ext));
        let path = root.join(name.trim_end_matches('\\'));
        if action == FILE_ACTION_MODIFIED && !interesting {
            // 只关心包和封面图的原地修改，别为其它文件反复触发刷新。
            if next == 0 {
                break;
            }
            at += next;
            if at >= buf.len() {
                break;
            }
            continue;
        }
        match action {
            FILE_ACTION_REMOVED | FILE_ACTION_RENAMED_OLD_NAME => out.push(Change {
                path,
                removed: true,
            }),
            // 原地覆盖（重新下载同名包）只会报 MODIFIED；不处理的话
            // 卡片会一直显示旧的大小 / 预览。
            FILE_ACTION_ADDED | FILE_ACTION_MODIFIED | FILE_ACTION_RENAMED_NEW_NAME => {
                out.push(Change {
                    path,
                    removed: false,
                })
            }
            _ => {}
        }
        if next == 0 {
            break;
        }
        at += next;
        if at >= buf.len() {
            break;
        }
    }
    out
}

#[cfg(not(windows))]
fn watch_root(
    _handle_bits: usize,
    _root: &Path,
    _scope: WatchScope,
    _stop: &AtomicBool,
    _tx: &Sender<WatchMsg>,
) {
}
