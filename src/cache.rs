//! 包元数据缓存：启动时不必为每个 `.var` 重新打开 zip 读 meta.json。
//!
//! 缓存键是「路径 + 文件大小 + 修改时间 + 外挂封面图状态」，所以文件一改就会
//! 自然失效，不会把旧的作者/依赖/预览信息带到界面上。

use std::collections::HashMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::var_pkg::VarPackage;

const VERSION: u32 = 2;

#[derive(Serialize, Deserialize)]
struct Store {
    version: u32,
    packages: Vec<VarPackage>,
}

fn file() -> PathBuf {
    crate::paths::data_dir().join("packages.json")
}

pub fn load() -> HashMap<u64, VarPackage> {
    let path = file();
    let Ok(text) = std::fs::read_to_string(&path) else {
        return HashMap::new();
    };
    let Ok(store) = serde_json::from_str::<Store>(&text) else {
        let _ = std::fs::remove_file(&path);
        return HashMap::new();
    };
    if store.version != VERSION {
        return HashMap::new();
    }
    let map: HashMap<u64, VarPackage> = store
        .packages
        .into_iter()
        .map(|p| (p.key, p))
        .collect();
    #[cfg(debug_assertions)]
    eprintln!("package cache: {} entries", map.len());
    map
}

/// 同步落盘：启动扫描必须先把包缓存写好，再写 USN 检查点。
/// 否则进程被强杀时会出现「检查点已前进、缓存还是旧的」，下次启动就漏包。
static WRITE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub fn save_now(cache: &HashMap<u64, VarPackage>) {
    // 同步保存和后台保存可能同时发生：共用一把锁，避免两边写同一个 tmp 文件。
    let _guard = WRITE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let store = Store {
        version: VERSION,
        packages: cache.values().cloned().collect(),
    };
    let Ok(text) = serde_json::to_string(&store) else {
        return;
    };
    let path = file();
    if let Some(dir) = path.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let tmp = path.with_extension("json.tmp");
    if std::fs::write(&tmp, text).is_ok() {
        let _ = std::fs::rename(&tmp, &path);
    }
}

static PENDING: std::sync::Mutex<Option<HashMap<u64, VarPackage>>> = std::sync::Mutex::new(None);
static SAVING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// 后台写缓存：大库（10 万包）在 UI 线程序列化会卡顿，这里合并连续变更，
/// 只保留最新一份，由一个后台线程落盘。
/// 已经有一份独占的 map 时用它，省掉一次全量克隆。
pub fn save_owned(cache: HashMap<u64, VarPackage>) {
    if let Ok(mut slot) = PENDING.lock() {
        *slot = Some(cache);
    }
    if SAVING
        .compare_exchange(
            false,
            true,
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
        )
        .is_ok()
    {
        std::thread::spawn(|| loop {
            let next = PENDING.lock().ok().and_then(|mut g| g.take());
            match next {
                Some(map) => save_now(&map),
                None => {
                    SAVING.store(false, std::sync::atomic::Ordering::SeqCst);
                    // 退出前又来了新数据：接着写，别丢最后一次。
                    let again = PENDING
                        .lock()
                        .map(|g| g.is_some())
                        .unwrap_or(false);
                    if again
                        && SAVING
                            .compare_exchange(
                                false,
                                true,
                                std::sync::atomic::Ordering::SeqCst,
                                std::sync::atomic::Ordering::SeqCst,
                            )
                            .is_ok()
                    {
                        continue;
                    }
                    break;
                }
            }
        });
    }
}

/// 每个卷的 USN 位置：下次启动只读这之后的变化。
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct UsnCheckpoint {
    pub journal_id: u64,
    pub usn: i64,
}

fn usn_file() -> PathBuf {
    crate::paths::data_dir().join("usn.json")
}

pub fn load_usn() -> HashMap<String, UsnCheckpoint> {
    let Ok(text) = std::fs::read_to_string(usn_file()) else {
        return HashMap::new();
    };
    serde_json::from_str(&text).unwrap_or_default()
}

pub fn save_usn(map: &HashMap<String, UsnCheckpoint>) {
    if let Ok(text) = serde_json::to_string(map) {
        let path = usn_file();
        let tmp = path.with_extension("json.tmp");
        if std::fs::write(&tmp, text).is_ok() {
            let _ = std::fs::rename(&tmp, &path);
        }
    }
}
