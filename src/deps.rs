//! 同步时计算依赖闭包：只读已扫描的包，不碰磁盘。
//!
//! 规则：
//! - 精确版本：只认那一个版本。
//! - `.latest`：同一“作者.包名”下取版本最高的。
//! - `.min.N`：取版本 >= N 里最高的。
//! - 同一个“作者.包名.版本”在多个库：库列表顺序靠前的优先。
//! - 每个包只展开一次；依赖解析结果也缓存，多个包依赖同一个包不会重复计算。

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};

use crate::var_pkg::VarPackage;

#[derive(Default)]
pub struct Resolved {
    /// 所有“被别的包依赖到”的包路径（包括同时被手动勾选的那些，用来画粉框）。
    pub paths: Vec<PathBuf>,
}

struct Candidate {
    idx: usize,
    version: String,
}

/// 按库顺序建立的三套索引，依赖解析和预设同步共用。
struct Index {
    exact: HashMap<String, usize>,
    by_base: HashMap<String, Vec<Candidate>>,
    by_path: HashMap<String, usize>,
}

impl Index {
    fn new(packages: &[VarPackage], libraries: &[PathBuf]) -> Self {
        // 按库顺序、路径排序后再建索引，保证“先命中先用”。
        let mut keyed: Vec<(usize, String, usize)> = packages
            .iter()
            .enumerate()
            .map(|(i, p)| (order_of(&p.path, libraries), path_key(&p.path), i))
            .collect();
        keyed.sort();

        let mut index = Index {
            exact: HashMap::new(),
            by_base: HashMap::new(),
            by_path: HashMap::new(),
        };

        for (_, _, idx) in keyed {
            let p = &packages[idx];
            index.by_path.entry(path_key(&p.path)).or_insert(idx);
            for base in identity_bases(p) {
                let exact_key = format!("{base}.{}", p.version.to_lowercase());
                index.exact.entry(exact_key).or_insert(idx);
                let list = index.by_base.entry(base).or_default();
                if !list.iter().any(|c| c.idx == idx) {
                    list.push(Candidate {
                        idx,
                        version: p.version.clone(),
                    });
                }
            }
        }
        // 每个“作者.包名”内部：版本高的在前，同版本按库顺序/路径（上面的 order）。
        for list in index.by_base.values_mut() {
            list.sort_by(|a, b| version_cmp(&b.version, &a.version));
        }
        index
    }

    fn resolve_one(&self, key: &str) -> Option<usize> {
        if let Some(base) = key.strip_suffix(".latest") {
            return self.by_base.get(base).and_then(|list| list.first()).map(|c| c.idx);
        }
        if let Some((base, min)) = key.rsplit_once(".min.") {
            let list = self.by_base.get(base)?;
            return list
                .iter()
                .find(|c| version_cmp(&c.version, min) != std::cmp::Ordering::Less)
                .map(|c| c.idx);
        }
        self.exact.get(key).copied()
    }

    fn dep(&self, cache: &mut HashMap<String, Option<usize>>, dep: &str) -> Option<usize> {
        let key = dep.trim().to_lowercase();
        if key.is_empty() {
            return None;
        }
        if let Some(hit) = cache.get(&key) {
            return *hit;
        }
        let result = self.resolve_one(&key);
        cache.insert(key, result);
        result
    }
}

/// 已安装包之间的依赖边，以及预设直接引用到的本地包下标。
/// 解析规则与同步闭包一致；包自身依赖自己时不记入依赖边。
pub(crate) fn dependency_graph(
    packages: &[VarPackage],
    libraries: &[PathBuf],
    preset_deps: &[String],
) -> (Vec<Vec<usize>>, Vec<usize>) {
    let mut edges = vec![Vec::new(); packages.len()];
    let mut preset_targets = Vec::new();
    if packages.is_empty() {
        return (edges, preset_targets);
    }
    let index = Index::new(packages, libraries);
    let mut cache: HashMap<String, Option<usize>> = HashMap::new();
    for (i, p) in packages.iter().enumerate() {
        for dep in &p.dependencies {
            if let Some(hit) = index.dep(&mut cache, dep)
                && hit != i
            {
                edges[i].push(hit);
            }
        }
        edges[i].sort_unstable();
        edges[i].dedup();
    }
    for dep in preset_deps {
        if let Some(hit) = index.dep(&mut cache, dep) {
            preset_targets.push(hit);
        }
    }
    preset_targets.sort_unstable();
    preset_targets.dedup();
    (edges, preset_targets)
}

pub fn resolve(
    selected: &HashSet<PathBuf>,
    packages: &[VarPackage],
    libraries: &[PathBuf],
) -> Resolved {
    if selected.is_empty() || packages.is_empty() || libraries.is_empty() {
        return Resolved::default();
    }

    let index = Index::new(packages, libraries);
    let mut cache: HashMap<String, Option<usize>> = HashMap::new();

    let mut queue: VecDeque<usize> = VecDeque::new();
    for p in selected {
        if let Some(&idx) = index.by_path.get(&path_key(p)) {
            queue.push_back(idx);
        }
    }

    let mut processed: HashSet<String> = HashSet::new();
    let mut marks: HashSet<String> = HashSet::new();

    while let Some(idx) = queue.pop_front() {
        let key = path_key(&packages[idx].path);
        if !processed.insert(key) {
            continue;
        }
        for dep in &packages[idx].dependencies {
            let Some(hit) = index.dep(&mut cache, dep) else { continue };
            let hit_key = path_key(&packages[hit].path);
            marks.insert(hit_key);
            queue.push_back(hit);
        }
    }

    collect(index, packages, marks)
}

/// 从一组包 ID（预设里引用的 `作者.包名.版本`）出发算依赖闭包。
/// `recursive` 为假时只取直接引用到的包，不展开它们自己的依赖。
pub fn resolve_dependencies(
    deps: &[String],
    packages: &[VarPackage],
    libraries: &[PathBuf],
    recursive: bool,
) -> Resolved {
    if deps.is_empty() || packages.is_empty() || libraries.is_empty() {
        return Resolved::default();
    }

    let index = Index::new(packages, libraries);
    let mut cache: HashMap<String, Option<usize>> = HashMap::new();
    let mut marks: HashSet<String> = HashSet::new();
    let mut queue: VecDeque<usize> = VecDeque::new();

    for dep in deps {
        let Some(hit) = index.dep(&mut cache, dep) else { continue };
        marks.insert(path_key(&packages[hit].path));
        queue.push_back(hit);
    }

    if recursive {
        let mut processed: HashSet<String> = HashSet::new();
        while let Some(idx) = queue.pop_front() {
            if !processed.insert(path_key(&packages[idx].path)) {
                continue;
            }
            for dep in &packages[idx].dependencies {
                let Some(hit) = index.dep(&mut cache, dep) else { continue };
                marks.insert(path_key(&packages[hit].path));
                queue.push_back(hit);
            }
        }
    }

    collect(index, packages, marks)
}

fn collect(index: Index, packages: &[VarPackage], marks: HashSet<String>) -> Resolved {
    let mut paths: Vec<PathBuf> = marks
        .iter()
        .filter_map(|k| index.by_path.get(k))
        .map(|&idx| packages[idx].path.clone())
        .collect();
    paths.sort();
    Resolved { paths }
}

fn normalized_identity(creator: &str, package: &str) -> Option<String> {
    if creator.is_empty() || package.is_empty() {
        None
    } else {
        Some(format!(
            "{}.{}",
            creator.to_lowercase(),
            package.to_lowercase()
        ))
    }
}

pub(crate) fn identity_bases(p: &VarPackage) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(base) = normalized_identity(p.creator.trim(), p.package.trim()) {
        out.push(base);
    }
    if let Some(base) = normalized_identity(p.meta_creator.trim(), p.meta_package.trim())
        && !out.contains(&base)
    {
        out.push(base);
    }
    out
}

fn order_of(path: &Path, libraries: &[PathBuf]) -> usize {
    libraries
        .iter()
        .position(|root| is_under(path, root))
        .unwrap_or(usize::MAX)
}

fn is_under(path: &Path, root: &Path) -> bool {
    let key = path_key(path);
    let root = path_key(root);
    let root = root.trim_end_matches('\\');
    key == root || key.starts_with(&(root.to_string() + "\\"))
}

pub(crate) fn path_key(path: &Path) -> String {
    path.to_string_lossy()
        .replace('/', "\\")
        .to_lowercase()
}

#[derive(Debug, PartialEq, Eq)]
enum Token {
    Num(u64),
    Text(String),
}

fn tokens(version: &str) -> Vec<Token> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut numeric = None::<bool>;

    let flush = |current: &mut String, numeric: &mut Option<bool>, out: &mut Vec<Token>| {
        if current.is_empty() {
            return;
        }
        if *numeric == Some(true) {
            out.push(Token::Num(current.parse().unwrap_or(u64::MAX)));
        } else {
            out.push(Token::Text(current.to_ascii_lowercase()));
        }
        current.clear();
        *numeric = None;
    };

    for ch in version.chars() {
        if ch == '.' || ch == '_' || ch == '-' {
            flush(&mut current, &mut numeric, &mut out);
            continue;
        }
        let is_num = ch.is_ascii_digit();
        if numeric.is_some() && numeric != Some(is_num) {
            flush(&mut current, &mut numeric, &mut out);
        }
        numeric = Some(is_num);
        current.push(ch);
    }
    flush(&mut current, &mut numeric, &mut out);
    out
}

pub(crate) fn version_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    use std::cmp::Ordering;

    let ta = tokens(a);
    let tb = tokens(b);
    let common = ta.len().min(tb.len());
    for (x, y) in ta.iter().zip(tb.iter()) {
        let ord = match (x, y) {
            (Token::Num(x), Token::Num(y)) => x.cmp(y),
            (Token::Text(x), Token::Text(y)) => x.cmp(y),
            (Token::Num(_), Token::Text(_)) => Ordering::Less,
            (Token::Text(_), Token::Num(_)) => Ordering::Greater,
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    // 2 和 2.0 是同一个版本；.min.2.0 不应该把 2 排除掉。
    let (longer, is_a) = if ta.len() >= tb.len() {
        (&ta[common..], true)
    } else {
        (&tb[common..], false)
    };
    if longer.is_empty() {
        return Ordering::Equal;
    }
    if longer.iter().all(|t| matches!(t, Token::Num(0))) {
        return Ordering::Equal;
    }
    if is_a { Ordering::Greater } else { Ordering::Less }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::var_pkg::{VarKind, VarPackage};

    fn pkg(root: &str, creator: &str, package: &str, version: &str, deps: &[&str]) -> VarPackage {
        VarPackage {
            path: PathBuf::from(root).join(format!("{creator}.{package}.{version}.var")),
            creator: creator.to_string(),
            package: package.to_string(),
            version: version.to_string(),
            kind: VarKind::Other,
            size: 0,
            modified: None,
            dependencies: deps.iter().map(|s| s.to_string()).collect(),
            pinyin: Default::default(),
            creator_pinyin: Default::default(),
            meta_creator: String::new(),
            meta_package: String::new(),
            preview: None,
            key: 0,
        }
    }

    #[test]
    fn exact_does_not_take_another_version() {
        let libs = vec![PathBuf::from("C:/lib")];
        let pkgs = vec![
            pkg("C:/lib", "A", "P", "1", &[]),
            pkg("C:/lib", "A", "P", "2", &[]),
        ];
        let selected = HashSet::from([pkgs[0].path.clone()]);
        // A.P.3 不存在，不能退到 1 或 2。
        let mut roots = pkgs.clone();
        roots[0].dependencies = vec!["A.P.3".into()];
        let r = resolve(&selected, &roots, &libs);
        assert!(r.paths.is_empty());
    }

    #[test]
    fn latest_and_min_pick_highest() {
        let libs = vec![PathBuf::from("C:/lib")];
        let pkgs = vec![
            pkg("C:/lib", "A", "Root", "1", &["A.P.latest", "A.M.min.2"]),
            pkg("C:/lib", "A", "P", "1", &[]),
            pkg("C:/lib", "A", "P", "3", &[]),
            pkg("C:/lib", "A", "M", "1", &[]),
            pkg("C:/lib", "A", "M", "2", &[]),
            pkg("C:/lib", "A", "M", "4", &[]),
        ];
        let selected = HashSet::from([pkgs[0].path.clone()]);
        let r = resolve(&selected, &pkgs, &libs);
        assert_eq!(r.paths.len(), 2);
        assert!(r.paths.contains(&pkgs[2].path)); // P.3
        assert!(r.paths.contains(&pkgs[5].path)); // M.4
    }

    #[test]
    fn recursive_and_cycle() {
        let libs = vec![PathBuf::from("C:/lib")];
        let pkgs = vec![
            pkg("C:/lib", "A", "Root", "1", &["A.B.1"]),
            pkg("C:/lib", "A", "B", "1", &["A.C.latest", "A.Root.1"]),
            pkg("C:/lib", "A", "C", "1", &[]),
        ];
        let selected = HashSet::from([pkgs[0].path.clone()]);
        let r = resolve(&selected, &pkgs, &libs);
        // B、C 被自动加入；B 又依赖回 Root，Root 也要画粉框。
        assert_eq!(r.paths.len(), 3);
    }

    #[test]
    fn shared_dependency_is_resolved_once() {
        let libs = vec![PathBuf::from("C:/lib")];
        let pkgs = vec![
            pkg("C:/lib", "A", "Root", "1", &["A.B.1", "A.C.1"]),
            pkg("C:/lib", "A", "B", "1", &["A.D.1"]),
            pkg("C:/lib", "A", "C", "1", &["A.D.1"]),
            pkg("C:/lib", "A", "D", "1", &[]),
        ];
        let selected = HashSet::from([pkgs[0].path.clone()]);
        let r = resolve(&selected, &pkgs, &libs);
        assert_eq!(r.paths.len(), 3); // B、C、D 各一次
    }

    #[test]
    fn first_library_wins_for_same_identity() {
        let libs = vec![PathBuf::from("C:/first"), PathBuf::from("D:/second")];
        let pkgs = vec![
            pkg("D:/second", "A", "P", "1", &[]),
            pkg("C:/first", "A", "P", "1", &[]),
        ];
        let roots = vec![pkg("C:/first", "A", "Root", "1", &["A.P.1"])];
        let selected = HashSet::from([pkgs[0].path.clone(), roots[0].path.clone()]);
        let mut all = pkgs;
        all.extend(roots);
        let r = resolve(&selected, &all, &libs);
        assert!(r.paths.contains(&all[1].path));
        assert!(!r.paths.contains(&all[0].path));
    }

    #[test]
    fn selected_package_can_also_be_a_dependency() {
        let libs = vec![PathBuf::from("C:/lib")];
        let pkgs = vec![
            pkg("C:/lib", "A", "Root", "1", &["A.B.1"]),
            pkg("C:/lib", "A", "B", "1", &[]),
        ];
        let selected = HashSet::from([pkgs[0].path.clone(), pkgs[1].path.clone()]);
        let r = resolve(&selected, &pkgs, &libs);
        assert!(r.paths.contains(&pkgs[1].path));
    }

    #[test]
    fn version_compare_handles_dots_and_underscores() {
        use std::cmp::Ordering::*;
        assert_eq!(version_cmp("3", "3_1"), Less);
        assert_eq!(version_cmp("1.10", "1.9"), Greater);
        assert_eq!(version_cmp("2", "2.0"), Equal);
        assert_eq!(version_cmp("2", "2.0.0"), Equal);
        assert_eq!(version_cmp("2", "2.1"), Less);
        assert_eq!(version_cmp("1.2", "1.2"), Equal);
    }
}
