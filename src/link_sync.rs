//! 把选中的 .var 以符号链接的方式同步到 `AddonPackages/link-packages`。
//!
//! 规则：
//! - 有选中：`link-packages` 里的符号链接与选区一一对应（多退少补）。
//! - 没有选中：删掉 `link-packages` 里所有符号链接；目录空了就把目录删掉。
//! - 只动符号链接。用户手动放进去的普通文件/文件夹一律不碰；
//!   同名普通文件挡住了目标名时跳过，绝不删文件。

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

pub const LINK_DIR: &str = "link-packages";

#[derive(Debug, Default)]
pub struct Report {
    pub added: usize,
    pub removed: usize,
    pub skipped: usize,
    pub dir_removed: bool,
}

pub enum Outcome {
    Synced(Report),
    Cleared(Report),
    RootMissing,
    Failed(String),
}

pub fn sync(root: &Path, selected: &[PathBuf]) -> Outcome {
    if !root.is_dir() {
        return Outcome::RootMissing;
    }
    let link_dir = root.join(LINK_DIR);
    if is_reparse_point(&link_dir) {
        return Outcome::Failed(
            "link-packages 本身是符号链接或目录联接，拒绝在里面操作".to_string(),
        );
    }

    if selected.is_empty() {
        return match clear(&link_dir) {
            Ok(r) => Outcome::Cleared(r),
            Err(e) => Outcome::Failed(e),
        };
    }

    // 第一次同步时 link-packages 是我们刚建的：失败（例如没有符号链接权限）
    // 就不要留下一个空目录。
    let created_dir = !link_dir.exists();
    match reconcile(&link_dir, selected) {
        Ok(r) => Outcome::Synced(r),
        Err(e) => {
            if created_dir && is_empty_dir(&link_dir).unwrap_or(false) {
                let _ = fs::remove_dir(&link_dir);
            }
            Outcome::Failed(e)
        }
    }
}

fn clear(link_dir: &Path) -> Result<Report, String> {
    let mut report = Report::default();
    if !link_dir.is_dir() {
        return Ok(report);
    }
    remove_all_links(link_dir, &mut report)?;
    if is_empty_dir(link_dir)? {
        fs::remove_dir(link_dir).map_err(|e| format!("删除 link-packages 失败: {e}"))?;
        report.dir_removed = true;
    }
    Ok(report)
}

fn reconcile(link_dir: &Path, selected: &[PathBuf]) -> Result<Report, String> {
    let mut report = Report::default();

    // 目标：文件名（小写，Windows 不区分大小写）-> 源路径。
    let mut desired: HashMap<String, (String, PathBuf)> = HashMap::new();
    for p in selected {
        if !p.is_file() && !p.is_dir() {
            continue;
        }
        let Some(name) = p.file_name() else { continue };
        let name = name.to_string_lossy().to_string();
        desired
            .entry(name.to_lowercase())
            .or_insert_with(|| (name, p.clone()));
    }
    if desired.is_empty() {
        return Ok(report);
    }

    fs::create_dir_all(link_dir).map_err(|e| format!("创建 link-packages 失败: {e}"))?;

    // 扫描现有内容：只处理符号链接，普通文件留原样。
    let mut present: HashSet<String> = HashSet::new();
    let mut to_remove: Vec<PathBuf> = Vec::new();
    let mut to_replace: Vec<(String, PathBuf)> = Vec::new();

    let entries = fs::read_dir(link_dir).map_err(|e| format!("读取 link-packages 失败: {e}"))?;
    for entry in entries {
        let entry = entry.map_err(|e| format!("读取 link-packages 失败: {e}"))?;
        let name = entry.file_name().to_string_lossy().to_string();
        let key = name.to_lowercase();
        let is_link = entry
            .file_type()
            .map(|t| t.is_symlink())
            .unwrap_or(false);

        match desired.get(&key) {
            Some((_, target)) => {
                if is_link {
                    let same = fs::read_link(entry.path())
                        .map(|cur| same_path(&cur, target))
                        .unwrap_or(false);
                    if same {
                        present.insert(key);
                    } else {
                        to_replace.push((key, target.clone()));
                    }
                } else {
                    // 同名普通文件挡住了：不删，跳过。
                    report.skipped += 1;
                    present.insert(key);
                }
            }
            None => {
                if is_link {
                    to_remove.push(entry.path());
                }
            }
        }
    }

    // 先建新链接（失败时尽量少破坏现状），再处理替换和多余项。
    for (key, (name, target)) in &desired {
        if present.contains(key) {
            continue;
        }
        if to_replace.iter().any(|(k, _)| k == key) {
            continue;
        }
        create_symlink(target, &link_dir.join(name))?;
        report.added += 1;
    }

    for (key, target) in to_replace {
        let Some((name, _)) = desired.get(&key) else {
            continue;
        };
        let link = link_dir.join(name);
        remove_link(&link)?;
        report.removed += 1;
        create_symlink(&target, &link)?;
        report.added += 1;
    }

    for link in to_remove {
        remove_link(&link)?;
        report.removed += 1;
    }

    Ok(report)
}

fn create_symlink(target: &Path, link: &Path) -> Result<(), String> {
    // 不能用 link.exists()：断掉的符号链接 exists() 是 false，随后创建会
    // 因已存在而失败，同步就永远卡住。symlink_metadata 能看到链接本身。
    if fs::symlink_metadata(link).is_ok() {
        remove_link(link)?;
    }
    #[cfg(windows)]
    {
        let res = if target.is_dir() {
            std::os::windows::fs::symlink_dir(target, link)
        } else {
            std::os::windows::fs::symlink_file(target, link)
        };
        res.map_err(|e| {
            format!(
                "创建符号链接失败（需要管理员权限或开启开发者模式）: {e}"
            )
        })
    }
    #[cfg(not(windows))]
    {
        std::os::unix::fs::symlink(target, link).map_err(|e| format!("创建符号链接失败: {e}"))
    }
}

fn remove_link(path: &Path) -> Result<(), String> {
    // 只允许删链接/目录联接。否则并发情况下可能把用户刚放进去的普通目录删掉。
    let meta = fs::symlink_metadata(path).map_err(|e| format!("读取 {} 失败: {e}", path.display()))?;
    if !meta.file_type().is_symlink() && !is_reparse_meta(&meta) {
        return Err(format!("{} 不是符号链接，拒绝删除", path.display()));
    }
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(_) => fs::remove_dir(path).map_err(|e| format!("删除符号链接失败: {e}")),
    }
}

fn is_reparse_point(path: &Path) -> bool {
    fs::symlink_metadata(path)
        .map(|m| m.file_type().is_symlink() || is_reparse_meta(&m))
        .unwrap_or(false)
}

#[cfg(windows)]
fn is_reparse_meta(meta: &fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    meta.file_attributes() & 0x400 != 0
}

#[cfg(not(windows))]
fn is_reparse_meta(_meta: &fs::Metadata) -> bool {
    false
}

fn remove_all_links(dir: &Path, report: &mut Report) -> Result<(), String> {
    let entries = fs::read_dir(dir).map_err(|e| format!("读取 link-packages 失败: {e}"))?;
    for entry in entries {
        let entry = entry.map_err(|e| format!("读取 link-packages 失败: {e}"))?;
        if entry
            .file_type()
            .map(|t| t.is_symlink())
            .unwrap_or(false)
        {
            remove_link(&entry.path())?;
            report.removed += 1;
        }
    }
    Ok(())
}

fn is_empty_dir(dir: &Path) -> Result<bool, String> {
    let mut it = fs::read_dir(dir).map_err(|e| format!("读取 link-packages 失败: {e}"))?;
    Ok(it.next().is_none())
}

fn same_path(a: &Path, b: &Path) -> bool {
    let na = fs::canonicalize(a).unwrap_or_else(|_| a.to_path_buf());
    let nb = fs::canonicalize(b).unwrap_or_else(|_| b.to_path_buf());
    na == nb || na.to_string_lossy().eq_ignore_ascii_case(&nb.to_string_lossy())
}
