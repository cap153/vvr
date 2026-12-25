//! 重复包扫描：按「文件大小 + 文件名」分组，与 Krokiet 的 SizeName 模式一致。
//!
//! 只扫描当前范围内勾选的包；同组内至少两个文件才算重复。

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use crate::deps::path_key;
use crate::var_pkg::VarPackage;

#[derive(Clone, Debug)]
pub struct DuplicateGroup {
    pub name: String,
    pub size: u64,
    pub paths: Vec<PathBuf>,
}

pub fn find_duplicates(packages: &[VarPackage], scope: &HashSet<PathBuf>) -> Vec<DuplicateGroup> {
    if packages.is_empty() || scope.is_empty() {
        return Vec::new();
    }
    let scope_keys: HashSet<String> = scope.iter().map(|p| path_key(p)).collect();
    let mut grouped: HashMap<(u64, String), Vec<usize>> = HashMap::new();
    for (idx, pkg) in packages.iter().enumerate() {
        if !scope_keys.contains(&path_key(&pkg.path)) {
            continue;
        }
        let file_name = pkg
            .path
            .file_name()
            .map(|n| n.to_string_lossy().to_lowercase())
            .unwrap_or_default();
        grouped
            .entry((pkg.size, file_name))
            .or_default()
            .push(idx);
    }
    let mut groups: Vec<DuplicateGroup> = grouped
        .into_iter()
        .filter(|(_, idxs)| idxs.len() > 1)
        .map(|((size, _), mut idxs)| {
            idxs.sort_by(|&a, &b| packages[a].path.cmp(&packages[b].path));
            let first = &packages[idxs[0]];
            let name = first
                .path
                .file_stem()
                .map(|s| s.to_string_lossy().to_string())
                .unwrap_or_else(|| first.package.clone());
            DuplicateGroup {
                name,
                size,
                paths: idxs.into_iter().map(|i| packages[i].path.clone()).collect(),
            }
        })
        .collect();
    groups.sort_by(|a, b| {
        crate::sort::natural_cmp(&a.name, &b.name)
            .then_with(|| a.paths.first().cmp(&b.paths.first()))
    });
    groups
}
