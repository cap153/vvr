//! 库目录的持久化：每个库 = 名称 + 本地目录。
//!
//! 存放于 `%APPDATA%/vvr/libraries.json`。删除库只改动这份清单，
//! 绝不会碰磁盘上的 .var 文件。

use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Library {
    pub id: u64,
    pub name: String,
    pub path: PathBuf,
}

#[derive(Default, Serialize, Deserialize)]
struct Store {
    libraries: Vec<Library>,
}

pub fn store_path() -> PathBuf {
    let base = std::env::var_os("APPDATA")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("."));
    base.join("vvr").join("libraries.json")
}

pub fn load() -> Vec<Library> {
    let path = store_path();
    let Ok(text) = std::fs::read_to_string(&path) else {
        return Vec::new();
    };
    match serde_json::from_str::<Store>(&text) {
        Ok(s) => s.libraries,
        Err(e) => {
            eprintln!("读取库清单失败 {}: {e}", path.display());
            Vec::new()
        }
    }
}

pub fn save(libs: &[Library]) {
    let path = store_path();
    if let Some(dir) = path.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let store = Store {
        libraries: libs.to_vec(),
    };
    match serde_json::to_string_pretty(&store) {
        Ok(text) => {
            if let Err(e) = std::fs::write(&path, text) {
                eprintln!("写入库清单失败 {}: {e}", path.display());
            }
        }
        Err(e) => eprintln!("序列化库清单失败: {e}"),
    }
}
