//! .var 包扫描与预览图提取。
//!
//! VaM 的 `.var` 本质是一个 zip：根目录有 `meta.json`，场景预览图放在
//! `Saves/scene/<名字>.jpg`，人物放在 `Saves/Person/`，其余资源在 `Custom/`。
//! 这里只读取 zip 的中央目录（不解压整体），再按需取出预览图字节。

use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

#[derive(Clone, Copy, PartialEq, Eq, Debug, serde::Serialize, serde::Deserialize)]
pub enum VarKind {
    Scene,
    Look,
    Hair,
    Clothing,
    Appearance,
    Asset,
    Plugin,
    Other,
    Broken,
}

impl VarKind {
    /// 与 `ui/i18n.slint` 的 package-kinds 下标一致。
    pub fn index(self) -> i32 {
        match self {
            VarKind::Scene => 0,
            VarKind::Look => 1,
            VarKind::Hair => 2,
            VarKind::Clothing => 3,
            VarKind::Appearance => 4,
            VarKind::Asset => 5,
            VarKind::Plugin => 6,
            VarKind::Other => 7,
            VarKind::Broken => 8,
        }
    }

    pub fn rgb(self) -> (u8, u8, u8) {
        match self {
            VarKind::Scene => (242, 106, 27),
            VarKind::Look => (59, 130, 246),
            VarKind::Hair => (56, 189, 248),
            VarKind::Clothing => (236, 72, 153),
            VarKind::Appearance => (16, 185, 129),
            VarKind::Asset => (139, 92, 246),
            VarKind::Plugin => (20, 184, 166),
            VarKind::Other => (107, 114, 128),
            VarKind::Broken => (220, 38, 38),
        }
    }
}

/// 预览图来源：zip 内条目，或包旁边同名的 jpg/png。
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum Preview {
    Entry(String),
    File(PathBuf),
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct VarPackage {
    pub path: PathBuf,
    pub creator: String,
    pub package: String,
    pub version: String,
    pub kind: VarKind,
    pub size: u64,
    /// 文件修改时间；卡片按它最新在前排序。读不到时排到最后。
    #[serde(default)]
    pub modified: Option<SystemTime>,
    /// meta.json 里声明的依赖（作者.包名.版本 / .latest / .min.N）。
    pub dependencies: Vec<String>,
    /// 名称 / 作者的预计算拼音，搜索用；旧缓存会自动补齐。
    #[serde(default)]
    pub pinyin: crate::search::PinyinFields,
    #[serde(default)]
    pub creator_pinyin: crate::search::PinyinFields,
    /// meta.json 里的作者/包名（仅用于兼容依赖别名；显示/搜索以文件名为准）。
    #[serde(default)]
    pub meta_creator: String,
    #[serde(default)]
    pub meta_package: String,
    pub preview: Option<Preview>,
    /// 缩略图缓存键：路径 + 大小 + 修改时间。
    pub key: u64,
}

/// 递归扫描 root 下所有 `.var` 文件。
pub fn scan(root: &Path) -> Vec<VarPackage> {
    let mut files = Vec::new();
    let mut seen = std::collections::HashSet::new();
    collect_vars(root, 0, &mut files, &mut seen);
    files.sort();
    files.into_iter().map(|p| inspect_file(&p)).collect()
}

/// 带元数据缓存的全量扫描：没变过的包直接复用上次读到的结果，
/// 只有新增/改动过的 `.var` 才去打开 zip。
pub fn scan_cached(root: &Path, cache: &std::collections::HashMap<u64, VarPackage>) -> Vec<VarPackage> {
    let mut files = Vec::new();
    let mut seen = std::collections::HashSet::new();
    collect_vars(root, 0, &mut files, &mut seen);

    // 新库通常是几千个未进缓存的包，ZIP 检查是主要耗时。
    // 小目录没必要起线程；大目录按 CPU 核数并行检查，结果顺序不变。
    let threads = scan_thread_count().min(files.len());
    if files.len() < 16 || threads <= 1 {
        let mut out: Vec<VarPackage> = files.iter().map(|path| load_package(path, cache)).collect();
        out.sort_by(|a, b| a.path.cmp(&b.path));
        return out;
    }

    use std::sync::atomic::{AtomicUsize, Ordering};
    let next = AtomicUsize::new(0);
    let results: std::sync::Mutex<Vec<Option<VarPackage>>> =
        std::sync::Mutex::new((0..files.len()).map(|_| None).collect());
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                let Some(path) = files.get(i) else {
                    break;
                };
                let pkg = load_package(path, cache);
                if let Ok(mut slots) = results.lock() {
                    slots[i] = Some(pkg);
                }
            });
        }
    });
    let mut out: Vec<VarPackage> = results
        .into_inner()
        .unwrap_or_else(|e| e.into_inner())
        .into_iter()
        .map(|pkg| pkg.expect("package scan slot filled"))
        .collect();
    out.sort_by(|a, b| a.path.cmp(&b.path));
    out
}

/// 线程数随 CPU 核数自适应：扫描主要等磁盘，留 1 个逻辑核给 UI。
/// 实测机械盘冷读时线程越多反而越快，热扫描在 12–16 线程附近到顶。
fn scan_thread_count() -> usize {
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    cores.saturating_sub(1).clamp(2, 16)
}

fn load_package(path: &Path, cache: &std::collections::HashMap<u64, VarPackage>) -> VarPackage {
    let (key, meta) = cache_key_parts(path);
    match cache.get(&key) {
        // 旧缓存没有修改时间 / 拼音：重新补齐后再用。
        Some(pkg) if pkg.modified.is_some() => {
            let mut pkg = pkg.clone();
            pkg.ensure_pinyin();
            pkg
        }
        _ => inspect_file_with(path, key, meta),
    }
}

fn collect_vars(
    dir: &Path,
    depth: usize,
    out: &mut Vec<PathBuf>,
    seen: &mut std::collections::HashSet<PathBuf>,
) {
    if depth > 16 {
        return;
    }
    // 库目录里可能有指向别处的目录链接；用 canonicalize 去重防循环。
    let canon = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    if !seen.insert(canon) {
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
        let is_dir = ft.is_dir()
            || (ft.is_symlink()
                && entry.metadata().map(|m| m.is_dir()).unwrap_or(false));
        if is_dir {
            collect_vars(&path, depth + 1, out, seen);
        } else if name.to_ascii_lowercase().ends_with(".var") {
            // VaM 用户经常把 .var 链接到别的盘；符号链接文件也算。
            let is_file = ft.is_file()
                || (ft.is_symlink()
                    && entry.metadata().map(|m| m.is_file()).unwrap_or(false));
            if is_file {
                out.push(path);
            }
        }
    }
}

/// 只读取单个 `.var`（增量刷新用）。
pub fn inspect_file(path: &Path) -> VarPackage {
    let (key, meta) = cache_key_parts(path);
    inspect_file_with(path, key, meta)
}

fn inspect_file_with(
    path: &Path,
    key: u64,
    meta: Option<std::fs::Metadata>,
) -> VarPackage {
    let size = meta.as_ref().map(|m| m.len()).unwrap_or(0);
    let modified = meta.as_ref().and_then(|m| m.modified().ok());
    let stem = path
        .file_stem()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default();
    let (creator, package, version) = parse_stem(&stem);
    let mut meta_creator = String::new();
    let mut meta_package = String::new();

    let mut kind = VarKind::Other;
    let mut preview = None;
    let mut dependencies = Vec::new();

    let mut zip_ok = false;
    if let Ok(file) = File::open(path)
        && let Ok(mut zip) = zip::ZipArchive::new(file) {
            zip_ok = true;
            let (zip_kind, zip_preview) = classify_and_preview(&mut zip);
            kind = zip_kind;
            preview = zip_preview.map(Preview::Entry);

            if let Ok(mut meta) = zip.by_name("meta.json") {
                // meta.json 正常只有几 KB；限制一下，避免恶意/损坏的包把内存吃光。
                let mut buf = Vec::new();
                if meta.size() <= 1024 * 1024
                    && meta.by_ref().take(1024 * 1024).read_to_end(&mut buf).is_ok()
                    && let Ok(v) = serde_json::from_slice::<serde_json::Value>(&buf) {
                        if let Some(s) = v.get("creatorName").and_then(|x| x.as_str())
                            && !s.is_empty() {
                                meta_creator = s.to_string();
                            }
                        if let Some(s) = v.get("packageName").and_then(|x| x.as_str())
                            && !s.is_empty() {
                                meta_package = s.to_string();
                            }
                        if let Some(d) = v.get("dependencies").and_then(|x| x.as_object()) {
                            dependencies = d.keys().cloned().collect();
                            dependencies.sort();
                        }
                    }
            }
        }
    if !zip_ok {
        kind = VarKind::Broken;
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

    let pinyin = crate::search::pinyin_fields(&package);
    let creator_pinyin = crate::search::pinyin_fields(&creator);
    VarPackage {
        path: path.to_path_buf(),
        creator,
        package,
        version,
        kind,
        size,
        modified,
        dependencies,
        pinyin,
        creator_pinyin,
        meta_creator,
        meta_package,
        preview,
        key,
    }
}

impl VarPackage {
    /// 补齐旧缓存里缺失的拼音字段，并把旧缓存里的元数据身份迁移为文件名身份。
    pub fn ensure_pinyin(&mut self) {
        if let Some(stem) = self.path.file_stem().map(|s| s.to_string_lossy()) {
            let (creator, package, _) = parse_stem(&stem);
            if !creator.is_empty()
                && !package.is_empty()
                && (self.creator != creator || self.package != package)
            {
                if self.meta_creator.is_empty() && self.meta_package.is_empty() {
                    self.meta_creator = std::mem::take(&mut self.creator);
                    self.meta_package = std::mem::take(&mut self.package);
                }
                self.creator = creator;
                self.package = package;
                self.pinyin = crate::search::pinyin_fields(&self.package);
                self.creator_pinyin = crate::search::pinyin_fields(&self.creator);
            }
        }
        if self.pinyin.full.is_empty() && !self.package.is_empty() {
            self.pinyin = crate::search::pinyin_fields(&self.package);
        }
        if self.creator_pinyin.full.is_empty() && !self.creator.is_empty() {
            self.creator_pinyin = crate::search::pinyin_fields(&self.creator);
        }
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

fn classify_and_preview<R: Read + std::io::Seek>(
    zip: &mut zip::ZipArchive<R>,
) -> (VarKind, Option<String>) {
    let mut has_scene = false;
    let mut has_look = false;
    let mut has_hair = false;
    let mut has_clothing = false;
    let mut has_appearance = false;
    let mut has_asset = false;
    let mut has_plugin = false;
    let mut has_addon = false;
    let mut has_saves = false;
    let mut has_custom = false;
    let mut previews: [Option<String>; 5] = Default::default();
    let mut clothing_preview: Option<(u8, String)> = None;

    for name in zip.file_names() {
        has_scene |= name.starts_with("Saves/scene/");
        has_look |= name.starts_with("Saves/Person/");
        has_hair |= name.starts_with("Custom/Hair/");
        has_clothing |= name.starts_with("Custom/Clothing/");
        has_appearance |= name.starts_with("Custom/Atom/Person/");
        has_asset |= name.starts_with("Custom/Assets/");
        has_plugin |= name.starts_with("Custom/Scripts/");
        has_addon |= name.starts_with("AddonPackages/");
        has_saves |= name.starts_with("Saves/");
        has_custom |= name.starts_with("Custom/");

        if is_image(name) {
            // 服饰包的封面通常紧跟物品目录，例如
            // Custom/Clothing/.../Horns_Baleful Spikes/Horns_Baleful Spikes.jpg。
            // 同一个目录里的 B/N/O 等贴图不能当作预览图，按目录名和贴图后缀筛选。
            if name.starts_with("Custom/Clothing/") {
                if let Some(score) = clothing_preview_score(name)
                    && clothing_preview
                        .as_ref()
                        .is_none_or(|(best, _)| score < *best)
                {
                    clothing_preview = Some((score, name.to_string()));
                }
                continue;
            }
            let slot = if name.starts_with("Saves/scene/") {
                0
            } else if name.starts_with("Saves/Person/") {
                1
            } else if name.starts_with("Saves/") {
                2
            } else if name.starts_with("Custom/Images/") {
                3
            } else if !name.contains("/Textures/") && !name.starts_with("Custom/Atom/") {
                4
            } else {
                continue;
            };
            if previews[slot].is_none() {
                previews[slot] = Some(name.to_string());
            }
        }
    }

    let kind = if has_scene {
        VarKind::Scene
    } else if has_look {
        VarKind::Look
    } else if has_hair {
        VarKind::Hair
    } else if has_clothing {
        VarKind::Clothing
    } else if has_appearance {
        VarKind::Appearance
    } else if has_asset {
        VarKind::Asset
    } else if has_plugin || (has_addon && !has_saves && !has_custom) {
        VarKind::Plugin
    } else if has_custom || has_saves {
        VarKind::Asset
    } else {
        VarKind::Other
    };
    let preview = previews[0]
        .take()
        .or_else(|| previews[1].take())
        .or_else(|| previews[2].take())
        .or_else(|| previews[3].take())
        .or_else(|| clothing_preview.map(|(_, name)| name))
        .or_else(|| previews[4].take());
    (kind, preview)
}

/// 服饰预览图的优先级：优先选与目录同名的图，其次选目录名的前后缀匹配；
/// 贴图（B/N/O、Diffuse、Normal 等）直接排除。
fn clothing_preview_score(name: &str) -> Option<u8> {
    let lower = name.to_ascii_lowercase();
    if lower.contains("/textures/") || lower.contains("/tex/") {
        return None;
    }
    let mut parts = name.rsplit('/');
    let file = parts.next()?;
    let parent = parts.next()?;
    let stem = file.rsplit_once('.')?.0.to_ascii_lowercase();
    let parent = parent.to_ascii_lowercase();
    if is_texture_stem(&stem) {
        return None;
    }
    Some(if stem == parent {
        0
    } else if parent.starts_with(&stem) || stem.starts_with(&parent) {
        1
    } else {
        2
    })
}

fn is_texture_stem(stem: &str) -> bool {
    const TOKENS: [&str; 11] = [
        "diffuse",
        "normal",
        "specular",
        "gloss",
        "height",
        "alpha",
        "bump",
        "displacement",
        "roughness",
        "metallic",
        "occlusion",
    ];
    if TOKENS.iter().any(|token| stem.contains(token)) {
        return true;
    }
    const SUFFIXES: [&str; 9] = ["_n", "_b", "_s", "_o", "_d", "_t", "_nm", "_ao", "_m"];
    if SUFFIXES.iter().any(|suffix| stem.ends_with(suffix)) {
        return true;
    }
    ["_n_", "_b_", "_s_", "_o_", "_d_", "_nm_", "_ao_"]
        .iter()
        .any(|part| stem.contains(part))
}

fn is_image(name: &str) -> bool {
    let Some((_, ext)) = name.rsplit_once('.') else {
        return false;
    };
    ext.eq_ignore_ascii_case("jpg")
        || ext.eq_ignore_ascii_case("jpeg")
        || ext.eq_ignore_ascii_case("png")
        || ext.eq_ignore_ascii_case("webp")
        || ext.eq_ignore_ascii_case("bmp")
}

pub fn cache_key(path: &Path) -> u64 {
    cache_key_parts(path).0
}

/// 同时返回缓存键和主文件元数据，避免扫描时对同一个 `.var` 重复 `metadata`。
fn cache_key_parts(path: &Path) -> (u64, Option<std::fs::Metadata>) {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    path.hash(&mut h);
    let meta = std::fs::metadata(path).ok();
    if let Some(m) = &meta {
        m.len().hash(&mut h);
        if let Ok(t) = m.modified() {
            t.duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis())
                .unwrap_or(0)
                .hash(&mut h);
        }
    }
    // 外挂封面图也是这个包的一部分：换了图不能继续用旧缩略图。
    for ext in ["jpg", "jpeg", "png", "webp", "bmp"] {
        let side = path.with_extension(ext);
        if let Ok(m) = std::fs::metadata(&side) {
            ext.hash(&mut h);
            m.len().hash(&mut h);
            if let Ok(t) = m.modified() {
                t.duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis())
                    .unwrap_or(0)
                    .hash(&mut h);
            }
        }
    }
    (h.finish(), meta)
}

/// 单张预览图字节数上限（外挂图 / zip 条目）。
const MAX_PREVIEW: u64 = 64 * 1024 * 1024;
/// 解码前的尺寸 / 像素硬上限，避免畸形图片把内存撑爆。
const MAX_IMAGE_DIM: u32 = 16_384;
const MAX_IMAGE_PIXELS: u64 = 24 * 1024 * 1024;
const MAX_DECODE_ALLOC: u64 = 160 * 1024 * 1024;
const PNG_SIGNATURE: &[u8; 8] = b"\x89PNG\r\n\x1a\n";

/// 解出预览图并缩放到 max 范围内，返回 RGBA8；可在解码途中轮询取消标记。
pub fn load_with_cancel<F: Fn() -> bool>(
    var: &Path,
    p: &Preview,
    max_w: u32,
    max_h: u32,
    canceled: F,
) -> Result<(u32, u32, Vec<u8>), String> {
    if canceled() {
        return Err("已取消".into());
    }
    let bytes = match p {
        Preview::File(path) => {
            let size = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
            if size > MAX_PREVIEW {
                return Err(format!("预览图过大（{size} 字节）"));
            }
            std::fs::read(path).map_err(|e| format!("读取 {} 失败: {e}", path.display()))?
        }
        Preview::Entry(entry) => {
            let file = File::open(var).map_err(|e| format!("打开 {} 失败: {e}", var.display()))?;
            let mut zip = zip::ZipArchive::new(file).map_err(|e| format!("解析 zip 失败: {e}"))?;
            let zf = zip
                .by_name(entry)
                .map_err(|e| format!("读取条目 {entry} 失败: {e}"))?;
            if zf.size() > MAX_PREVIEW {
                return Err(format!("预览图过大（{} 字节）", zf.size()));
            }
            let mut buf = Vec::with_capacity(zf.size() as usize);
            zf.take(MAX_PREVIEW)
                .read_to_end(&mut buf)
                .map_err(|e| format!("解压 {entry} 失败: {e}"))?;
            buf
        }
    };
    decode(&bytes, max_w, max_h, &canceled)
}

fn check_dimensions(w: u32, h: u32) -> Result<(), String> {
    if w == 0 || h == 0 {
        return Err("图片尺寸无效".into());
    }
    if w > MAX_IMAGE_DIM || h > MAX_IMAGE_DIM {
        return Err(format!("图片尺寸过大（{w}×{h}）"));
    }
    if u64::from(w) * u64::from(h) > MAX_IMAGE_PIXELS {
        return Err(format!("图片像素过多（{w}×{h}）"));
    }
    Ok(())
}

fn fit_dimensions(w: u32, h: u32, max_w: u32, max_h: u32) -> (u32, u32) {
    if w <= max_w && h <= max_h {
        return (w, h);
    }
    let sw = u64::from(max_w) * u64::from(h);
    let sh = u64::from(max_h) * u64::from(w);
    if sw <= sh {
        let th = ((u64::from(h) * u64::from(max_w) + u64::from(w) / 2) / u64::from(w))
            .max(1) as u32;
        (max_w, th)
    } else {
        let tw = ((u64::from(w) * u64::from(max_h) + u64::from(h) / 2) / u64::from(h))
            .max(1) as u32;
        (tw, max_h)
    }
}

fn decode<F: Fn() -> bool>(
    bytes: &[u8],
    max_w: u32,
    max_h: u32,
    canceled: &F,
) -> Result<(u32, u32, Vec<u8>), String> {
    if bytes.starts_with(PNG_SIGNATURE)
        && let Some(result) = decode_png_streaming(bytes, max_w, max_h, canceled)?
    {
        return Ok(result);
    }
    decode_limited(bytes, max_w, max_h, canceled)
}

/// 非隔行 PNG 逐行解码并直接缩到目标尺寸，只保留一行输入和输出缓冲。
/// 返回 `None` 表示格式/隔行情况交给通用解码器处理。
fn decode_png_streaming<F: Fn() -> bool>(
    bytes: &[u8],
    max_w: u32,
    max_h: u32,
    canceled: &F,
) -> Result<Option<(u32, u32, Vec<u8>)>, String> {
    use png::{BitDepth, ColorType, Decoder, Limits, Transformations};
    let mut decoder = Decoder::new(std::io::Cursor::new(bytes));
    decoder.set_limits(Limits {
        bytes: 16 * 1024 * 1024,
    });
    decoder.set_transformations(
        Transformations::EXPAND | Transformations::STRIP_16 | Transformations::ALPHA,
    );
    let (w, h, interlaced) = {
        let info = decoder
            .read_header_info()
            .map_err(|e| format!("解码图片失败: {e}"))?;
        (info.width, info.height, info.interlaced)
    };
    check_dimensions(w, h)?;
    if interlaced {
        return Ok(None);
    }
    let mut reader = decoder
        .read_info()
        .map_err(|e| format!("解码图片失败: {e}"))?;
    let (color, depth) = reader.output_color_type();
    if depth != BitDepth::Eight
        || !matches!(color, ColorType::Rgba | ColorType::GrayscaleAlpha)
    {
        return Ok(None);
    }
    let (tw, th) = fit_dimensions(w, h, max_w, max_h);
    let mut out = vec![0u8; (tw as usize) * (th as usize) * 4];
    let spans: Vec<(u32, u32)> = (0..tw)
        .map(|x| {
            let left = (u64::from(x) * u64::from(w) / u64::from(tw)) as u32;
            let right = (((u64::from(x) + 1) * u64::from(w) + u64::from(tw) - 1)
                / u64::from(tw))
            .min(u64::from(w)) as u32;
            (left.min(w - 1), right.max(left + 1).min(w))
        })
        .collect();
    let mut acc = vec![0u32; tw as usize * 4];
    let mut cur_dy = 0u32;
    let mut rows_in_group = 0u32;
    let mut y = 0u32;
    let flush = |dy: u32, count: u32, acc: &[u32], out: &mut [u8]| {
        if count == 0 {
            return;
        }
        let base = (dy as usize) * (tw as usize) * 4;
        for (i, sum) in acc.iter().enumerate() {
            out[base + i] = (sum / count) as u8;
        }
    };
    while let Some(row) = reader
        .next_row()
        .map_err(|e| format!("解码图片失败: {e}"))?
    {
        if canceled() {
            return Err("已取消".into());
        }
        let data = row.data();
        let dy = ((u64::from(y) * u64::from(th)) / u64::from(h)) as u32;
        if dy != cur_dy {
            flush(cur_dy, rows_in_group, &acc, &mut out);
            cur_dy = dy;
            rows_in_group = 0;
            acc.fill(0);
        }
        let samples = if color == ColorType::Rgba { 4 } else { 2 };
        for (tx, &(left, right)) in spans.iter().enumerate() {
            let mut sum = [0u32; 4];
            for sx in left..right {
                let o = sx as usize * samples;
                if color == ColorType::Rgba {
                    sum[0] += u32::from(data[o]);
                    sum[1] += u32::from(data[o + 1]);
                    sum[2] += u32::from(data[o + 2]);
                    sum[3] += u32::from(data[o + 3]);
                } else {
                    let g = u32::from(data[o]);
                    sum[0] += g;
                    sum[1] += g;
                    sum[2] += g;
                    sum[3] += u32::from(data[o + 1]);
                }
            }
            let n = (right - left).max(1);
            let base = tx * 4;
            for c in 0..4 {
                acc[base + c] += sum[c] / n;
            }
        }
        rows_in_group += 1;
        y += 1;
    }
    if y != h {
        return Err(format!("PNG 数据不完整（{y}/{h} 行）"));
    }
    flush(cur_dy, rows_in_group, &acc, &mut out);
    Ok(Some((tw, th, out)))
}

fn limited_reader(
    bytes: &[u8],
) -> Result<image::ImageReader<std::io::Cursor<&[u8]>>, String> {
    let reader = image::ImageReader::new(std::io::Cursor::new(bytes))
        .with_guessed_format()
        .map_err(|e| format!("解码图片失败: {e}"))?;
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(MAX_IMAGE_DIM);
    limits.max_image_height = Some(MAX_IMAGE_DIM);
    limits.max_alloc = Some(MAX_DECODE_ALLOC);
    let mut reader = reader;
    reader.limits(limits);
    Ok(reader)
}

fn decode_limited<F: Fn() -> bool>(
    bytes: &[u8],
    max_w: u32,
    max_h: u32,
    canceled: &F,
) -> Result<(u32, u32, Vec<u8>), String> {
    let (w, h) = limited_reader(bytes)?
        .into_dimensions()
        .map_err(|e| format!("解码图片失败: {e}"))?;
    check_dimensions(w, h)?;
    if canceled() {
        return Err("已取消".into());
    }
    let img = limited_reader(bytes)?
        .decode()
        .map_err(|e| format!("解码图片失败: {e}"))?;
    if canceled() {
        return Err("已取消".into());
    }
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

/// 依赖补全对话框使用：超过 1 GB 时改用 GB 显示。
pub fn human_size_gb(bytes: u64) -> String {
    const GB: f64 = 1024.0 * 1024.0 * 1024.0;
    if bytes as f64 >= GB {
        format!("{:.2} GB", bytes as f64 / GB)
    } else {
        human_size(bytes)
    }
}
