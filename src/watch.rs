//! 库目录的文件变更监视。
//!
//! 每个库根目录开一棵递归的 `ReadDirectoryChangesW`，把「新增 / 删除 / 改名」
//! 的路径交给界面线程，由它做增量更新：只重新读取变动过的 `.var`，不为一个
//! 新文件把整个库重扫一遍。缓冲区溢出时上报 `Overflow`，退回一次全量扫描。

use std::path::{Path, PathBuf};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender, TryRecvError};
#[cfg(windows)]
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub struct Change {
    pub path: PathBuf,
    pub removed: bool,
}

#[derive(Clone, Copy, PartialEq)]
enum WatchScope {
    Library,
    Presets,
}

pub enum WatchMsg {
    Changes(Vec<Change>),
    /// 系统丢过事件，增量已不可信。
    Overflow,
    PresetChanged,
    PresetOverflow,
    Roots {
        revision: u64,
        missing: Vec<PathBuf>,
        new_library: bool,
        presets_changed: bool,
    },
}

struct Target {
    path: PathBuf,
    scope: WatchScope,
    // 新配置的目录已有初次扫描；沿用旧监视的目录仍需识别这一拍的离线或重连。
    present: Option<bool>,
    watcher: Option<Watcher>,
}

impl Target {
    fn new(path: PathBuf, scope: WatchScope) -> Self {
        Self { path, scope, present: None, watcher: None }
    }

    /// 目录存在不代表监视已经就绪。打开失败、线程没启动或读取中断都在下一拍重试。
    fn ensure_watch(&mut self, tx: &Sender<WatchMsg>) -> bool {
        if self.watcher.as_ref().is_some_and(|w| !w.worker.is_finished()) {
            return false;
        }
        self.watcher = start(&self.path, self.scope, tx.clone());
        self.watcher.is_some()
    }
}

enum Command {
    Restart(u64, Vec<Target>),
    Tray(bool),
}

/// 只用一个后台线程核对根目录、打开监视句柄。普通文件变化仍由系统实时通知。
pub struct Monitor {
    commands: Sender<Command>,
    events: Receiver<WatchMsg>,
    revision: u64,
}

impl Monitor {
    pub fn new() -> Self {
        let (commands, rx) = channel();
        let (tx, events) = channel();
        std::thread::spawn(move || monitor_roots(rx, tx));
        Self { commands, events, revision: 0 }
    }

    pub fn restart(&mut self, libraries: impl Iterator<Item = PathBuf>, preset: Option<PathBuf>) {
        let mut targets: Vec<_> = libraries
            .map(|path| Target::new(path, WatchScope::Library))
            .collect();
        if let Some(path) = preset {
            targets.push(Target::new(path, WatchScope::Presets));
        }
        self.revision = self.revision.wrapping_add(1);
        let _ = self.commands.send(Command::Restart(self.revision, targets));
    }

    pub fn try_recv(&self) -> Result<WatchMsg, TryRecvError> {
        loop {
            let msg = self.events.try_recv()?;
            // 只丢旧配置的目录快照。排队的文件变化仍要交给增量任务按当前库过滤。
            if !matches!(msg, WatchMsg::Roots { revision, .. } if revision != self.revision) {
                return Ok(msg);
            }
        }
    }

    pub fn set_tray(&self, tray: bool) {
        let _ = self.commands.send(Command::Tray(tray));
    }
}

fn monitor_roots(rx: Receiver<Command>, tx: Sender<WatchMsg>) {
    let mut targets: Vec<Target> = Vec::new();
    let mut revision = 0;
    let mut tray = false;
    loop {
        let interval = Duration::from_secs(if tray { 15 } else { 2 });
        let restart = match rx.recv_timeout(interval) {
            Ok(Command::Restart(id, mut roots)) => {
                revision = id;
                // 修改一个库或切换游戏时，其他目录不应出现监视空窗。
                for root in &mut roots {
                    if let Some(i) = targets.iter()
                        .position(|t| t.scope == root.scope && t.path == root.path)
                    {
                        *root = targets.swap_remove(i);
                    }
                }
                targets = roots;
                true
            }
            Ok(Command::Tray(hidden)) => {
                if tray == hidden {
                    continue;
                }
                tray = hidden;
                if tray {
                    continue;
                }
                false // 唤醒时立即补查，不等待上一个托盘周期。
            }
            Err(RecvTimeoutError::Timeout) => false,
            Err(RecvTimeoutError::Disconnected) => break,
        };
        if let Some(msg) = check_roots(&mut targets, revision, restart, Path::is_dir, |t| {
            t.ensure_watch(&tx)
        }) {
            let _ = tx.send(msg);
        }
    }
}

fn check_roots(
    targets: &mut [Target],
    revision: u64,
    restart: bool,
    is_dir: impl Fn(&Path) -> bool,
    mut ensure_watch: impl FnMut(&mut Target) -> bool,
) -> Option<WatchMsg> {
    let mut changed = restart;
    let mut new_library = false;
    let mut presets_changed = false;
    for target in targets.iter_mut() {
        let present = is_dir(&target.path);
        let connected = if present {
            ensure_watch(target)
        } else {
            target.watcher = None;
            false
        };
        if let Some(previous) = target.present.replace(present)
            && (previous != present || connected)
        {
            changed = true;
            match target.scope {
                WatchScope::Library => new_library |= present,
                WatchScope::Presets => presets_changed = true,
            }
        }
    }
    // 无变化的一拍不用分配路径、发送消息或重开监视句柄。
    if !changed {
        return None;
    }
    let missing = targets.iter()
        .filter(|t| t.scope == WatchScope::Library && t.present == Some(false))
        .map(|t| t.path.clone())
        .collect();
    Some(WatchMsg::Roots {
        revision,
        missing,
        new_library,
        presets_changed,
    })
}

struct Watcher {
    worker: std::thread::JoinHandle<()>,
    #[cfg(windows)]
    dir: Arc<WatchDir>,
}

#[cfg(windows)]
struct WatchDir {
    file: std::fs::File,
    stopped: Mutex<bool>,
}

#[cfg(windows)]
impl Drop for Watcher {
    fn drop(&mut self) {
        use std::os::windows::io::AsRawHandle;
        // 与提交读取互斥，防止取消后又发出新的读取。最后一个引用在读取完成后才关闭句柄。
        *self.dir.stopped.lock().unwrap() = true;
        unsafe {
            windows_sys::Win32::System::IO::CancelIoEx(self.dir.file.as_raw_handle(), std::ptr::null());
        }
    }
}

#[cfg(windows)]
fn start(root: &Path, scope: WatchScope, tx: Sender<WatchMsg>) -> Option<Watcher> {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OVERLAPPED, FILE_LIST_DIRECTORY,
    };

    let file = std::fs::File::options()
        .access_mode(FILE_LIST_DIRECTORY)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OVERLAPPED)
        .open(root).ok()?;
    let dir = Arc::new(WatchDir { file, stopped: Mutex::new(false) });
    let reader = dir.clone();
    let root = root.to_owned();
    let (ready, started) = std::sync::mpsc::sync_channel(1);
    let worker = std::thread::Builder::new()
        .name(format!("vvr-watch-{}", root.display()))
        .spawn(move || watch_root(&reader, &root, scope, &tx, ready)).ok()?;
    // 只在监视管理线程等待首次提交，不等目录发生变化，也不阻塞界面。
    started.recv().ok()?;
    Some(Watcher { dir, worker })
}

#[cfg(not(windows))]
fn start(_root: &Path, _scope: WatchScope, _tx: Sender<WatchMsg>) -> Option<Watcher> {
    None
}

#[cfg(windows)]
fn watch_root(
    dir: &WatchDir,
    root: &Path,
    scope: WatchScope,
    tx: &Sender<WatchMsg>,
    ready: std::sync::mpsc::SyncSender<()>,
) {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::{ERROR_IO_PENDING, ERROR_NOTIFY_ENUM_DIR, GetLastError};
    use windows_sys::Win32::System::IO::{GetOverlappedResult, OVERLAPPED};
    use windows_sys::Win32::Storage::FileSystem::{
        ReadDirectoryChangesW, FILE_NOTIFY_CHANGE_DIR_NAME, FILE_NOTIFY_CHANGE_FILE_NAME,
        FILE_NOTIFY_CHANGE_LAST_WRITE, FILE_NOTIFY_CHANGE_SIZE,
    };

    let handle = dir.file.as_raw_handle();
    let mut ready = Some(ready);
    // Windows 要求缓冲区按 DWORD 对齐。
    #[repr(align(4))]
    struct Buffer([u8; 64 * 1024]);
    let mut buf = Box::new(Buffer([0; 64 * 1024]));
    let filter = FILE_NOTIFY_CHANGE_FILE_NAME
        | FILE_NOTIFY_CHANGE_DIR_NAME
        | FILE_NOTIFY_CHANGE_SIZE
        | FILE_NOTIFY_CHANGE_LAST_WRITE;

    loop {
        let mut op: OVERLAPPED = unsafe { std::mem::zeroed() };
        let stopped = dir.stopped.lock().unwrap();
        if *stopped {
            break;
        }
        let submitted = unsafe {
            ReadDirectoryChangesW(
                handle,
                buf.0.as_mut_ptr().cast(),
                buf.0.len() as u32,
                1,
                filter,
                std::ptr::null_mut(),
                &raw mut op,
                None,
            ) != 0 || GetLastError() == ERROR_IO_PENDING
        };
        drop(stopped);
        if !submitted {
            break;
        }
        if let Some(ready) = ready.take() {
            let _ = ready.send(());
        }
        // 每个句柄只有这一个请求。即使取消，也必须等内核用完 op 和 buf。
        let mut got = 0;
        if unsafe { GetOverlappedResult(handle, &raw const op, &mut got, 1) } == 0 {
            if unsafe { GetLastError() } != ERROR_NOTIFY_ENUM_DIR {
                break;
            }
            got = 0;
        }
        if let Some(msg) = notification(root, scope, &buf.0[..got as usize])
            && tx.send(msg).is_err()
        {
            break;
        }
    }
}

#[cfg(windows)]
fn notification(root: &Path, scope: WatchScope, bytes: &[u8]) -> Option<WatchMsg> {
    // 成功但返回零字节同样表示系统丢过通知，不能当作没有变化。
    if bytes.is_empty() {
        return Some(match scope {
            WatchScope::Library => WatchMsg::Overflow,
            WatchScope::Presets => WatchMsg::PresetOverflow,
        });
    }
    let changes = parse(root, bytes);
    (!changes.is_empty()).then_some(match scope {
        WatchScope::Library => WatchMsg::Changes(changes),
        WatchScope::Presets => WatchMsg::PresetChanged,
    })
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tray_root_reappearance_rescans_once_without_losing_file_events() {
        let mut roots = [
            Target::new("lib".into(), WatchScope::Library),
            Target::new("presets".into(), WatchScope::Presets),
        ];
        let mut check = |restart, online| check_roots(&mut roots, 1, restart, |_| online, |_| false);
        let initial = check(true, true).unwrap();
        assert!(matches!(initial, WatchMsg::Roots {
            new_library: false, presets_changed: false, ..
        }));
        assert!(check(false, true).is_none());
        let removed = check(false, false).unwrap();
        assert!(matches!(removed, WatchMsg::Roots {
            ref missing, new_library: false, presets_changed: true, ..
        } if missing == &[PathBuf::from("lib")]));
        // 恢复的同时用户修改了另一处配置，旧目标仍需补扫。
        let restored = check(true, true).unwrap();
        assert!(matches!(restored, WatchMsg::Roots {
            new_library: true, presets_changed: true, ..
        }));
        assert!(check(false, true).is_none());

        let (tx, events) = channel();
        let (commands, _rx) = channel();
        let mut monitor = Monitor { commands, events, revision: 1 };
        tx.send(restored).unwrap();
        tx.send(WatchMsg::Changes(Vec::new())).unwrap();
        monitor.restart(std::iter::empty(), None);
        assert!(matches!(monitor.try_recv(), Ok(WatchMsg::Changes(_))));
        assert!(matches!(monitor.try_recv(), Err(TryRecvError::Empty)));
    }

    #[cfg(windows)]
    #[test]
    fn tray_watch_retries_a_failed_open_and_reports_lost_events() {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_BACKUP_SEMANTICS;

        let root = std::env::temp_dir().join(format!(".tmp_vvr_watch_{}", std::process::id()));
        std::fs::create_dir(&root).unwrap();
        let held = std::fs::File::options().read(true).share_mode(0)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS).open(&root).unwrap();
        let (tx, rx) = channel();
        let mut roots = [Target::new(root.clone(), WatchScope::Library)];
        let mut check = |restart| check_roots(&mut roots, 1, restart, |_| true, |t| t.ensure_watch(&tx));
        assert!(matches!(check(true), Some(WatchMsg::Roots { new_library: false, .. })));
        assert!(check(false).is_none());
        drop(held);
        assert!(matches!(check(false), Some(WatchMsg::Roots { new_library: true, .. })));
        assert!(check(false).is_none());

        let child = root.join("new");
        std::fs::create_dir(&child).unwrap();
        assert!(matches!(rx.recv_timeout(Duration::from_secs(5)), Ok(WatchMsg::Changes(list))
            if list.iter().any(|c| c.path == child && !c.removed)));
        drop(roots);
        drop(tx);
        assert!(matches!(rx.recv_timeout(Duration::from_secs(5)), Err(RecvTimeoutError::Disconnected)));
        std::fs::remove_dir(child).unwrap();
        std::fs::remove_dir(&root).unwrap();

        assert!(matches!(notification(&root, WatchScope::Library, &[]), Some(WatchMsg::Overflow)));
        assert!(matches!(notification(&root, WatchScope::Presets, &[]), Some(WatchMsg::PresetOverflow)));
    }
}
