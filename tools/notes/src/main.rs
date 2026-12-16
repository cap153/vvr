//! `just notes`：把「当前版本」的更新日志写进 `docs/releases/<版本>.md`。
//!
//! 生成器与构建脚本共用同一份代码（`src/release_notes.rs`），这里只是个
//! 「读参数 → 算 → 写文件」的壳。
//!
//! 用法：`vvr-notes [<版本>] [<输出文件>]`
//! 不传版本时读取仓库根目录 `Cargo.toml` 的版本；不传输出文件时写入
//! `docs/releases/<版本>.md`。

use std::path::{Path, PathBuf};

#[path = "../../../src/release_notes.rs"]
mod release_notes;

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."))
}

fn default_version(root: &Path) -> String {
    let Ok(text) = std::fs::read_to_string(root.join("Cargo.toml")) else {
        return String::new();
    };
    for line in text.lines() {
        let line = line.trim();
        let Some(rest) = line.strip_prefix("version") else {
            continue;
        };
        let Some(rest) = rest.trim_start().strip_prefix('=') else {
            continue;
        };
        let rest = rest.trim();
        if let Some(value) = rest.strip_prefix('"').and_then(|v| v.strip_suffix('"')) {
            return value.to_string();
        }
    }
    String::new()
}

fn main() {
    let root = repo_root();
    let _ = std::env::set_current_dir(&root);

    let mut args = std::env::args().skip(1);
    let version = args
        .next()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default_version(&root));
    if version.is_empty() {
        eprintln!("读取 Cargo.toml 版本失败");
        std::process::exit(1);
    }
    let out = args
        .next()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| format!("docs/releases/{version}.md"));

    let notes = release_notes::generate(&version);
    let text = notes.current_text();
    if let Some(parent) = Path::new(&out).parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Err(err) = std::fs::write(&out, text) {
        eprintln!("写入 {out} 失败: {err}");
        std::process::exit(1);
    }
    let count = text.lines().filter(|line| line.starts_with("- ")).count();
    println!("写入 {out}（{count} 条）");
}
