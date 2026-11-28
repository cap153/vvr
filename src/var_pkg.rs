//! .var 包扫描与预览图提取。
//!
//! VaM 的 `.var` 本质是一个 zip：根目录有 `meta.json`，场景预览图放在
//! `Saves/scene/<名字>.jpg`，人物放在 `Saves/Person/`，其余资源在 `Custom/`。
//! 这里只读取 zip 的中央目录（不解压整体），再按需取出预览图字节。

use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum VarKind {
    Scene,
    Look,
    Clothing,
    Plugin,
    Asset,
    Other,
}

impl VarKind {
    pub fn label(self) -> &'static str {
        match self {
            VarKind::Scene => "场景",
            VarKind::Look => "人物",
            VarKind::Clothing => "服装",
            VarKind::Plugin => "插件",
            VarKind::Asset => "资源",
            VarKind::Other => "其它",
        }
    }

    pub fn rgb(self) -> (u8, u8, u8) {
        match self {
            VarKind::Scene => (242, 106, 27),
            VarKind::Look => (59, 130, 246),
            VarKind::Clothing => (236, 72, 153),
            VarKind::Plugin => (20, 184, 166),
            VarKind::Asset => (139, 92, 246),
            VarKind::Other => (107, 114, 128),
        }
    }
}

/// 预览图来源：zip 内条目，或包旁边同名的 jpg/png。
#[derive(Clone, Debug)]
pub enum Preview {
    Entry(String),
    File(PathBuf),
}

#[derive(Clone, Debug)]
pub struct VarPackage {
    pub path: PathBuf,
    pub creator: String,
    pub package: String,
    pub version: String,
    pub kind: VarKind,
    pub size: u64,
    pub deps: usize,
    pub preview: Option<Preview>,
    /// 缩略图缓存键：路径 + 大小 + 修改时间。
    pub key: u64,
}

/// 递归扫描 root 下所有 `.var` 文件。
pub fn scan(root: &Path) -> Vec<VarPackage> {
    let mut files = Vec::new();
    collect_vars(root, 0, &mut files);
    files.sort();
    files.into_iter().map(|p| inspect(&p)).collect()
}

fn collect_vars(dir: &Path, depth: usize, out: &mut Vec<PathBuf>) {
    if depth > 16 {
        return;
    }
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in rd.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.') {
            continue;
        }
        let Ok(ft) = entry.file_type() else { continue };
        if ft.is_dir() {
            collect_vars(&path, depth + 1, out);
        } else if ft.is_file() && name.to_ascii_lowercase().ends_with(".var") {
            out.push(path);
        }
    }
}

fn inspect(path: &Path) -> VarPackage {
    let size = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
    let key = cache_key(path);
    let stem = path
        .file_stem()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default();
    let (mut creator, mut package, version) = parse_stem(&stem);

    let mut kind = VarKind::Other;
    let mut preview = None;
    let mut deps = 0usize;

    if let Ok(file) = File::open(path) {
        if let Ok(mut zip) = zip::ZipArchive::new(file) {
            let names: Vec<String> = zip.file_names().map(|s| s.to_string()).collect();

            kind = classify(&names);
            preview = pick_preview(&names).map(Preview::Entry);

            if let Ok(mut meta) = zip.by_name("meta.json") {
                let mut buf = Vec::new();
                if meta.read_to_end(&mut buf).is_ok() {
                    if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&buf) {
                        if let Some(s) = v.get("creatorName").and_then(|x| x.as_str()) {
                            if !s.is_empty() {
                                creator = s.to_string();
                            }
                        }
                        if let Some(s) = v.get("packageName").and_then(|x| x.as_str()) {
                            if !s.is_empty() {
                                package = s.to_string();
                            }
                        }
                        if let Some(d) = v.get("dependencies").and_then(|x| x.as_object()) {
                            deps = d.len();
                        }
                    }
                }
            }
        }
    }

    if preview.is_none() {
        for ext in ["jpg", "jpeg", "png", "webp"] {
            let p = path.with_extension(ext);
            if p.is_file() {
                preview = Some(Preview::File(p));
                break;
            }
        }
    }

    VarPackage {
        path: path.to_path_buf(),
        creator,
        package,
        version,
        kind,
        size,
        deps,
        preview,
        key,
    }
}

/// `Creator.Package.Version`：第一段是作者，最后一段是版本，中间都算包名。
fn parse_stem(stem: &str) -> (String, String, String) {
    match stem.split('.').collect::<Vec<_>>().as_slice() {
        [] => (String::new(), stem.to_string(), String::new()),
        [only] => (String::new(), only.to_string(), String::new()),
        [creator, package] => (creator.to_string(), package.to_string(), String::new()),
        parts => {
            let creator = parts[0].to_string();
            let version = parts[parts.len() - 1].to_string();
            let package = parts[1..parts.len() - 1].join(".");
            (creator, package, version)
        }
    }
}

fn classify(names: &[String]) -> VarKind {
    let has = |prefix: &str| names.iter().any(|n| n.starts_with(prefix));
    if has("Saves/scene/") {
        VarKind::Scene
    } else if has("Saves/Person/") {
        VarKind::Look
    } else if has("Custom/Clothing/") {
        VarKind::Clothing
    } else if has("AddonPackages/") && !has("Saves/") && !has("Custom/") {
        VarKind::Plugin
    } else if has("Custom/") || has("Saves/") {
        VarKind::Asset
    } else {
        VarKind::Other
    }
}

fn is_image(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    [".jpg", ".jpeg", ".png", ".webp", ".bmp"]
        .iter()
        .any(|e| lower.ends_with(e))
}

fn pick_preview(names: &[String]) -> Option<String> {
    let find = |prefix: &str| {
        names
            .iter()
            .find(|n| n.starts_with(prefix) && is_image(n))
            .cloned()
    };
    find("Saves/scene/")
        .or_else(|| find("Saves/Person/"))
        .or_else(|| find("Saves/"))
        .or_else(|| find("Custom/Images/"))
        .or_else(|| {
            names
                .iter()
                .find(|n| {
                    is_image(n)
                        && !n.contains("/Textures/")
                        && !n.starts_with("Custom/Atom/")
                        && !n.starts_with("Custom/Clothing/")
                })
                .cloned()
        })
}

fn cache_key(path: &Path) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    path.hash(&mut h);
    if let Ok(m) = std::fs::metadata(path) {
        m.len().hash(&mut h);
        if let Ok(t) = m.modified() {
            t.duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis())
                .unwrap_or(0)
                .hash(&mut h);
        }
    }
    h.finish()
}

/// 解出预览图并缩放到 max 范围内，返回 RGBA8。
pub fn load(var: &Path, p: &Preview, max_w: u32, max_h: u32) -> Result<(u32, u32, Vec<u8>), String> {
    let bytes = match p {
        Preview::File(path) => {
            std::fs::read(path).map_err(|e| format!("读取 {} 失败: {e}", path.display()))?
        }
        Preview::Entry(entry) => {
            let file = File::open(var).map_err(|e| format!("打开 {} 失败: {e}", var.display()))?;
            let mut zip = zip::ZipArchive::new(file).map_err(|e| format!("解析 zip 失败: {e}"))?;
            let mut zf = zip
                .by_name(entry)
                .map_err(|e| format!("读取条目 {entry} 失败: {e}"))?;
            let mut buf = Vec::with_capacity(zf.size() as usize);
            zf.read_to_end(&mut buf)
                .map_err(|e| format!("解压 {entry} 失败: {e}"))?;
            buf
        }
    };
    decode(&bytes, max_w, max_h)
}

fn decode(bytes: &[u8], max_w: u32, max_h: u32) -> Result<(u32, u32, Vec<u8>), String> {
    let img = image::load_from_memory(bytes).map_err(|e| format!("解码图片失败: {e}"))?;
    let thumb = img.thumbnail(max_w, max_h);
    let rgba = thumb.to_rgba8();
    let (w, h) = rgba.dimensions();
    Ok((w, h, rgba.into_raw()))
}

/// 大小显示：MB / KB。
pub fn human_size(bytes: u64) -> String {
    const MB: f64 = 1024.0 * 1024.0;
    if bytes as f64 >= MB {
        format!("{:.1} MB", bytes as f64 / MB)
    } else {
        format!("{:.0} KB", bytes as f64 / 1024.0)
    }
}
