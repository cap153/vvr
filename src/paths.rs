//! 配置/数据目录。
//!
//! 默认是 `%APPDATA%/vvr`（用户真实配置）。
//! 开发/测试时用环境变量 `VVR_DATA_DIR` 指向临时目录，
//! 这样测试永远不会碰到用户的实际配置。

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};

pub fn data_dir() -> PathBuf {
    if let Some(dir) = std::env::var_os("VVR_DATA_DIR")
        && !dir.is_empty() {
            return PathBuf::from(dir);
        }
    let base = std::env::var_os("APPDATA")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("."));
    base.join("vvr")
}

/// 先写临时文件再替换：程序被强杀时不会留下半截 JSON。
pub fn write_atomic(path: &std::path::Path, text: &str) {
    if let Some(dir) = path.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let tmp = path.with_extension("tmp");
    if std::fs::write(&tmp, text).is_ok() {
        let _ = std::fs::rename(&tmp, path);
    }
}

type Render = Box<dyn FnOnce() -> Option<String> + Send + 'static>;

static WRITE_QUEUE: OnceLock<Mutex<HashMap<PathBuf, Render>>> = OnceLock::new();
static WRITING: AtomicBool = AtomicBool::new(false);

fn write_queue() -> &'static Mutex<HashMap<PathBuf, Render>> {
    WRITE_QUEUE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn start_writer() {
    if WRITING
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_err()
    {
        return;
    }
    std::thread::spawn(|| loop {
        let batch = {
            let Ok(mut queue) = write_queue().lock() else {
                WRITING.store(false, Ordering::SeqCst);
                return;
            };
            if queue.is_empty() {
                None
            } else {
                Some(std::mem::take(&mut *queue))
            }
        };
        if let Some(batch) = batch {
            for (path, render) in batch {
                if let Some(text) = render() {
                    write_atomic(&path, &text);
                }
            }
            continue;
        }
        WRITING.store(false, Ordering::SeqCst);
        let again = write_queue()
            .lock()
            .map(|queue| !queue.is_empty())
            .unwrap_or(false);
        if again
            && WRITING
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            continue;
        }
        break;
    });
}

/// 后台合并写：同一路径只保留最后一次序列化和内容，避免 UI 线程做磁盘 IO。
pub fn write_async<F>(path: PathBuf, render: F)
where
    F: FnOnce() -> Option<String> + Send + 'static,
{
    if let Ok(mut queue) = write_queue().lock() {
        queue.insert(path, Box::new(render));
    }
    start_writer();
}

/// 退出事件循环前调用，确保最后一次设置/库清单已经落盘。
pub fn flush_async_writes() {
    start_writer();
    while WRITING.load(Ordering::SeqCst) {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn async_write_keeps_last_value() {
        let dir = std::env::temp_dir().join(format!("vvr-paths-test-{}", std::process::id()));
        let path = dir.join("settings.json");
        write_async(path.clone(), || Some("first".to_string()));
        write_async(path.clone(), || Some("last".to_string()));
        flush_async_writes();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "last");
        let _ = std::fs::remove_dir_all(dir);
    }
}
