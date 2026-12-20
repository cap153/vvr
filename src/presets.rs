//! 人物预设（Preset）扫描：游戏目录下 `Custom/Atom/Person` 的四类预设。
//!
//! VaM 的人物预设是 `Preset_<名字>.vap`，旁边通常有一张同名预览图。
//! 这里按文件名配对，并解析 `.vap` 里引用的「作者.包名.版本」得到依赖数。

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

/// 侧栏「预设」下的分类，顺序固定。
pub const CATEGORIES: [Category; 4] = [
    Category {
        key: "skin",
        folder: "Skin",
    },
    Category {
        key: "hair",
        folder: "Hair",
    },
    Category {
        key: "clothing",
        folder: "Clothing",
    },
    Category {
        key: "appearance",
        folder: "Appearance",
    },
];

#[derive(Clone, Copy)]
pub struct Category {
    /// 设置/树行里用的稳定键（`preset:<key>`）。
    pub key: &'static str,
    /// 磁盘上的目录名。
    pub folder: &'static str,
}

#[derive(Clone)]
pub struct PresetItem {
    /// 显示名：去掉 `Preset_` 前缀与扩展名。
    pub name: String,
    /// 预设文件本身。
    pub vap: PathBuf,
    /// 同名预览图；没有就是 None（卡片显示「无预览」）。
    pub image: Option<PathBuf>,
    /// 缩略图缓存键：有预览图用图，否则用 `.vap` 自身。
    pub key: u64,
    /// 预设文件的修改时间；卡片按它最新在前排序。
    pub modified: Option<SystemTime>,
    /// 名称的预计算拼音，搜索用。
    pub pinyin: crate::search::PinyinFields,
    /// `.vap` 里引用的包（作者.包名.版本），已去重排序。
    pub deps: Vec<String>,
}

impl Category {
    pub fn find(key: &str) -> Option<&'static Category> {
        CATEGORIES.iter().find(|c| c.key == key)
    }
}

/// 游戏目录下全部预设直接引用到的包（用于孤儿包判断）。
pub fn all_dependency_refs(game_root: &Path) -> Vec<String> {
    let mut deps = Vec::new();
    for cat in CATEGORIES {
        for item in scan(&category_dir(game_root, &cat)) {
            deps.extend(item.deps);
        }
    }
    deps.sort();
    deps.dedup();
    deps
}

/// 游戏根目录 -> `Custom/Atom/Person`。
pub fn person_dir(game_root: &Path) -> PathBuf {
    game_root.join("Custom").join("Atom").join("Person")
}

/// 游戏根目录 + 分类 -> 分类目录。
pub fn category_dir(game_root: &Path, cat: &Category) -> PathBuf {
    person_dir(game_root).join(cat.folder)
}

/// 递归扫描一个分类目录，按名字排序。
pub fn scan(dir: &Path) -> Vec<PresetItem> {
    if !dir.is_dir() {
        return Vec::new();
    }
    let mut vaps = Vec::new();
    let mut images: HashMap<String, (u8, PathBuf)> = HashMap::new();
    collect(dir, 0, &mut vaps, &mut images);

    let mut items: Vec<PresetItem> = vaps
        .into_iter()
        .map(|vap| {
            let stem = vap
                .file_stem()
                .map(|s| s.to_string_lossy().to_string())
                .unwrap_or_default();
            let image = images.get(&asset_key(&vap)).map(|(_, path)| path.clone());
            let key = crate::var_pkg::cache_key(image.as_deref().unwrap_or(&vap));
            let modified = std::fs::metadata(&vap).ok().and_then(|m| m.modified().ok());
            let name = preset_name(&stem);
            let pinyin = crate::search::pinyin_fields(&name);
            let deps = read_dependencies(&vap);
            PresetItem {
                name,
                vap,
                image,
                key,
                modified,
                pinyin,
                deps,
            }
        })
        .collect();
    items.sort_by(|a, b| {
        crate::sort::modified_desc(a.modified, b.modified)
            .then_with(|| crate::sort::natural_cmp(&a.name, &b.name))
            .then_with(|| a.vap.cmp(&b.vap))
    });
    items
}

fn collect(
    dir: &Path,
    depth: usize,
    vaps: &mut Vec<PathBuf>,
    images: &mut HashMap<String, (u8, PathBuf)>,
) {
    if depth > 8 {
        return;
    }
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in rd.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with('.') {
            continue;
        }
        let path = entry.path();
        let Ok(ft) = entry.file_type() else { continue };
        let meta = || entry.metadata().ok();
        let is_dir = ft.is_dir() || (ft.is_symlink() && meta().is_some_and(|m| m.is_dir()));
        if is_dir {
            collect(&path, depth + 1, vaps, images);
            continue;
        }
        let is_file = ft.is_file() || (ft.is_symlink() && meta().is_some_and(|m| m.is_file()));
        if !is_file {
            continue;
        }
        let lower = name.to_ascii_lowercase();
        if lower.ends_with(".vap") {
            vaps.push(path);
        } else if let Some(rank) = image_rank(&lower) {
            // 同名 jpg/png/webp 只保留优先级最高的一张；按整条路径配对，
            // 避免不同子目录里的同名预设串用同一张预览图。
            images
                .entry(asset_key(&path))
                .and_modify(|(r, p)| {
                    if rank < *r {
                        *r = rank;
                        *p = path.clone();
                    }
                })
                .or_insert((rank, path));
        }
    }
}

/// 去掉扩展名后的整条路径，用作预设和预览图的配对键（大小写不敏感）。
fn asset_key(path: &Path) -> String {
    path.with_extension("")
        .to_string_lossy()
        .to_lowercase()
}

/// 预览图扩展名优先级：数值越小越优先。
fn image_rank(name: &str) -> Option<u8> {
    [(".jpg", 0), (".jpeg", 1), (".png", 2), (".webp", 3)]
        .into_iter()
        .find_map(|(ext, rank)| name.ends_with(ext).then_some(rank))
}

/// `Preset_frk.snow` -> `frk.snow`；没有该前缀就原样返回。
pub fn preset_name(stem: &str) -> String {
    match stem.get(..7) {
        Some(prefix) if prefix.eq_ignore_ascii_case("preset_") => stem[7..].to_string(),
        _ => stem.to_string(),
    }
}

/// 读取 `.vap` 里引用到的所有包（作者.包名.版本），大小写不敏感去重。
fn read_dependencies(path: &Path) -> Vec<String> {
    let Ok(meta) = std::fs::metadata(path) else {
        return Vec::new();
    };
    // 预设一般只有几十 KB；异常大的文件直接跳过，避免一次扫描吃满内存。
    if meta.len() > 16 * 1024 * 1024 {
        return Vec::new();
    }
    let Ok(text) = std::fs::read_to_string(path) else {
        return Vec::new();
    };
    // 有些预设被编辑器另存为带 BOM 的 UTF-8，serde_json 不认 BOM。
    let text = text.strip_prefix('\u{feff}').unwrap_or(&text);
    let Ok(value) = serde_json::from_str::<serde_json::Value>(text) else {
        return Vec::new();
    };
    let mut seen = HashSet::new();
    let mut deps = Vec::new();
    collect_refs(&value, &mut seen, &mut deps);
    deps.sort();
    deps
}

fn collect_refs(value: &serde_json::Value, seen: &mut HashSet<String>, out: &mut Vec<String>) {
    match value {
        serde_json::Value::String(text) => {
            if let Some(uid) = package_uid(text)
                && seen.insert(uid.to_lowercase())
            {
                out.push(uid.to_string());
            }
        }
        serde_json::Value::Array(list) => {
            for item in list {
                collect_refs(item, seen, out);
            }
        }
        serde_json::Value::Object(map) => {
            for item in map.values() {
                collect_refs(item, seen, out);
            }
        }
        _ => {}
    }
}

/// `FRK.Snow1.1:/Custom/...` -> `FRK.Snow1.1`；不是包引用就返回 None。
fn package_uid(value: &str) -> Option<&str> {
    let (uid, rest) = value.split_once(':')?;
    if !rest.starts_with('/') && !rest.starts_with('\\') {
        return None;
    }
    let mut parts = uid.splitn(3, '.');
    let creator = parts.next()?;
    let package = parts.next()?;
    let version = parts.next()?;
    if creator.is_empty() || package.is_empty() || !version_like(version) {
        return None;
    }
    Some(uid)
}

/// 版本可以是 `latest`、`min.N` 或数字（`1.1`、`3_1`）。
fn version_like(version: &str) -> bool {
    if version.eq_ignore_ascii_case("latest") {
        return true;
    }
    if let Some(min) = version.strip_prefix("min.")
        && min.starts_with(|c: char| c.is_ascii_digit())
    {
        return min
            .chars()
            .all(|c| c.is_ascii_digit() || c == '.' || c == '_');
    }
    version.starts_with(|c: char| c.is_ascii_digit())
        && version
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-')
}
