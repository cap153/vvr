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
    /// 自定义封面：包（`.var`）路径；None = 自动取第一个有预览的包。
    #[serde(default)]
    pub cover: Option<String>,
}

#[derive(Default, Serialize, Deserialize)]
struct Store {
    libraries: Vec<Library>,
}

pub fn store_path() -> PathBuf {
    crate::paths::data_dir().join("libraries.json")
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
    let store = Store {
        libraries: libs.to_vec(),
    };
    crate::paths::write_async(path, move || match serde_json::to_string_pretty(&store) {
        Ok(text) => Some(text),
        Err(e) => {
            eprintln!("序列化库清单失败: {e}");
            None
        }
    });
}
