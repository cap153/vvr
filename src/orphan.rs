//! 孤儿包扫描：不被其他本地 VAR 包依赖、且位于当前扫描范围内的包。
//!
//! 扫描范围外的包一律保留，它们直接或间接依赖到的扫描内包也会被保留。
//! 预设不是 VAR 包，不会成为孤儿或删除对象；但预设引用的包及其依赖链同样保留。
//! 因此在同一扫描范围内只互相依赖（或只被彼此依赖）的一组包，
//! 在没有范围外依赖和预设引用时会整体判定为孤儿。

use std::collections::{HashSet, VecDeque};
use std::path::PathBuf;

use crate::deps::{dependency_graph, path_key};
use crate::var_pkg::VarPackage;

pub fn find_orphans(
    packages: &[VarPackage],
    libraries: &[PathBuf],
    scope: &HashSet<PathBuf>,
    preset_deps: &[String],
) -> Vec<PathBuf> {
    if packages.is_empty() || scope.is_empty() {
        return Vec::new();
    }
    let scope_keys: HashSet<String> = scope.iter().map(|p| path_key(p)).collect();
    let (edges, preset_targets) = dependency_graph(packages, libraries, preset_deps);
    let mut kept = vec![false; packages.len()];
    let mut queue = VecDeque::new();
    for (idx, pkg) in packages.iter().enumerate() {
        if !scope_keys.contains(&path_key(&pkg.path)) {
            kept[idx] = true;
            queue.push_back(idx);
        }
    }
    // 预设不是 VAR 包，不会成为孤儿或被删除；但它直接引用到的包及其依赖链必须保留。
    for idx in preset_targets {
        if !kept[idx] {
            kept[idx] = true;
            queue.push_back(idx);
        }
    }
    while let Some(idx) = queue.pop_front() {
        for &dep in &edges[idx] {
            if !kept[dep] {
                kept[dep] = true;
                queue.push_back(dep);
            }
        }
    }
    let mut out: Vec<PathBuf> = packages
        .iter()
        .enumerate()
        .filter(|(idx, pkg)| !kept[*idx] && scope_keys.contains(&path_key(&pkg.path)))
        .map(|(_, pkg)| pkg.path.clone())
        .collect();
    out.sort();
    out
}
