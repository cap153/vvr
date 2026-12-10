//! 配置/数据目录。
//!
//! 默认是 `%APPDATA%/vvr`（用户真实配置）。
//! 开发/测试时用环境变量 `VVR_DATA_DIR` 指向临时目录，
//! 这样测试永远不会碰到用户的实际配置。

use std::path::PathBuf;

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
