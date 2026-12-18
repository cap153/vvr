//! 下载临时目录、分块状态和完整性校验。

use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

use serde::{Deserialize, Serialize};

pub const STATE_VERSION: u32 = 1;
pub const CHUNK_SIZE: u64 = 10 * 1024 * 1024;

#[derive(Clone, Serialize, Deserialize)]
pub struct TempState {
    pub version: u32,
    pub filename: String,
    pub expected_size: u64,
    pub total: u64,
    pub chunk_size: u64,
    pub completed: Vec<bool>,
    pub complete: bool,
    pub source_key: String,
    #[serde(default)]
    pub etag: String,
    #[serde(default)]
    pub last_modified: String,
}

impl TempState {
    pub fn chunk_range(&self, idx: usize) -> (u64, u64) {
        let start = idx as u64 * self.chunk_size;
        let end = (start + self.chunk_size).min(self.total);
        (start, end)
    }

    pub fn completed_bytes(&self) -> u64 {
        self.completed
            .iter()
            .enumerate()
            .filter(|(_, done)| **done)
            .map(|(idx, _)| {
                let (start, end) = self.chunk_range(idx);
                end - start
            })
            .sum()
    }

    pub fn all_done(&self) -> bool {
        self.complete
            || (!self.completed.is_empty() && self.completed.iter().all(|done| *done))
    }
}

#[derive(Clone)]
pub struct TempSlot {
    pub root: PathBuf,
    pub dir: PathBuf,
    pub part: PathBuf,
    pub state_path: PathBuf,
}

#[derive(Clone)]
pub struct TempCandidate {
    pub slot: TempSlot,
    pub state: TempState,
}

pub fn source_key(download_url: &str) -> String {
    let text = download_url.trim();
    let text = text.split('#').next().unwrap_or(text);
    let text = text.split('?').next().unwrap_or(text);
    text.to_ascii_lowercase()
}

fn fingerprint(filename: &str, expected_size: u64) -> String {
    let mut hash = 0xcbf29ce484222325u64;
    let mut mix = |bytes: &[u8]| {
        for byte in bytes {
            hash ^= *byte as u64;
            hash = hash.wrapping_mul(0x100000001b3);
        }
    };
    mix(filename.to_ascii_lowercase().as_bytes());
    mix(&expected_size.to_le_bytes());
    let mut safe: String = filename
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '.' || ch == '-' || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .take(48)
        .collect();
    if safe.is_empty() {
        safe.push_str("file");
    }
    format!("{hash:016x}-{safe}")
}

fn slot_for_root(root: &Path, filename: &str, expected_size: u64) -> TempSlot {
    let dir = root.join(fingerprint(filename, expected_size));
    TempSlot {
        root: root.to_path_buf(),
        part: dir.join("data.part"),
        state_path: dir.join("state.json"),
        dir,
    }
}

fn override_root() -> Option<PathBuf> {
    std::env::var_os("VVR_TEMP_ROOT")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

fn local_temp_root() -> PathBuf {
    if let Some(root) = override_root() {
        return root;
    }
    let base = std::env::var_os("LOCALAPPDATA")
        .map(PathBuf::from)
        .unwrap_or_else(|| crate::paths::data_dir().join("local"));
    base.join("vvr").join("temp")
}

#[cfg(windows)]
fn volume_root(path: &Path) -> Option<PathBuf> {
    use std::path::{Component, Prefix};
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::path::absolute(path).ok()?
    };
    let component = abs.components().next()?;
    let Component::Prefix(prefix) = component else {
        return None;
    };
    match prefix.kind() {
        Prefix::Disk(letter) | Prefix::VerbatimDisk(letter) => Some(PathBuf::from(format!(
            "{}:\\",
            char::from(letter).to_ascii_uppercase()
        ))),
        _ => None,
    }
}

#[cfg(not(windows))]
fn volume_root(_path: &Path) -> Option<PathBuf> {
    Some(PathBuf::from("/"))
}

pub fn same_volume(a: &Path, b: &Path) -> bool {
    match (volume_root(a), volume_root(b)) {
        (Some(left), Some(right)) => {
            path_key(&left.to_string_lossy()) == path_key(&right.to_string_lossy())
        }
        _ => false,
    }
}

fn path_key(path: &str) -> String {
    path.trim_end_matches(['\\', '/']).to_ascii_lowercase()
}

fn roots_file() -> PathBuf {
    crate::paths::data_dir().join("temp_roots.json")
}

fn roots_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

fn read_remembered_roots() -> Vec<PathBuf> {
    let Ok(text) = fs::read_to_string(roots_file()) else {
        return Vec::new();
    };
    serde_json::from_str::<Vec<String>>(&text)
        .unwrap_or_default()
        .into_iter()
        .map(PathBuf::from)
        .collect()
}

pub fn remember_root(root: &Path) {
    if override_root().is_some() {
        return;
    }
    let _guard = roots_lock().lock().unwrap_or_else(|err| err.into_inner());
    let mut roots = read_remembered_roots();
    let key = path_key(&root.to_string_lossy());
    if roots.iter().any(|existing| path_key(&existing.to_string_lossy()) == key) {
        return;
    }
    roots.push(root.to_path_buf());
    let list: Vec<String> = roots
        .into_iter()
        .map(|path| path.to_string_lossy().to_string())
        .collect();
    if let Ok(text) = serde_json::to_string(&list) {
        crate::paths::write_atomic(&roots_file(), &text);
    }
}

#[cfg(windows)]
fn drive_temp_roots() -> Vec<PathBuf> {
    use windows_sys::Win32::Storage::FileSystem::{GetDriveTypeW, GetLogicalDrives};
    const DRIVE_REMOVABLE: u32 = 2;
    const DRIVE_FIXED: u32 = 3;
    const DRIVE_RAMDISK: u32 = 6;
    let mask = unsafe { GetLogicalDrives() };
    let mut roots = Vec::new();
    for i in 0..26u32 {
        if mask & (1 << i) == 0 {
            continue;
        }
        let letter = b'A' + i as u8;
        if letter == b'C' {
            continue;
        }
        let wide = [letter as u16, b':' as u16, b'\\' as u16, 0];
        let kind = unsafe { GetDriveTypeW(wide.as_ptr()) };
        if matches!(kind, DRIVE_FIXED | DRIVE_REMOVABLE | DRIVE_RAMDISK) {
            roots.push(PathBuf::from(format!("{}:\\vvr-temp", char::from(letter))));
        }
    }
    roots
}

#[cfg(not(windows))]
fn drive_temp_roots() -> Vec<PathBuf> {
    Vec::new()
}

pub fn target_temp_root(target_dir: &Path) -> Result<PathBuf, String> {
    let target_dir = std::path::absolute(target_dir).unwrap_or_else(|_| target_dir.to_path_buf());
    fs::create_dir_all(&target_dir).map_err(|err| format!("创建下载目录失败：{err}"))?;
    if let Some(root) = override_root() {
        fs::create_dir_all(&root).map_err(|err| format!("创建临时目录失败：{err}"))?;
        return Ok(root);
    }
    if let Some(volume) = volume_root(&target_dir) {
        let is_c = path_key(&volume.to_string_lossy()) == "c:";
        if is_c {
            let root = local_temp_root();
            fs::create_dir_all(&root).map_err(|err| format!("创建临时目录失败：{err}"))?;
            return Ok(root);
        }
        let root = volume.join("vvr-temp");
        if fs::create_dir_all(&root).is_ok() {
            return Ok(root);
        }
        let fallback = target_dir.join(".vvr-temp");
        if fs::create_dir_all(&fallback).is_ok() {
            remember_root(&fallback);
            return Ok(fallback);
        }
    }
    let root = local_temp_root();
    fs::create_dir_all(&root).map_err(|err| format!("创建临时目录失败：{err}"))?;
    Ok(root)
}

pub fn search_roots(target_root: &Path, target_dir: &Path) -> Vec<PathBuf> {
    let mut seen = HashSet::new();
    let mut roots = Vec::new();
    let mut push = |root: PathBuf| {
        let key = path_key(&root.to_string_lossy());
        if !key.is_empty() && seen.insert(key) {
            roots.push(root);
        }
    };
    push(target_root.to_path_buf());
    if override_root().is_some() {
        return roots;
    }
    push(local_temp_root());
    for root in read_remembered_roots() {
        push(root);
    }
    if let Ok(absolute) = std::path::absolute(target_dir) {
        push(absolute.join(".vvr-temp"));
    }
    for root in drive_temp_roots() {
        push(root);
    }
    roots
}

pub fn prepare_target(
    target_dir: &Path,
    filename: &str,
    expected_size: u64,
) -> Result<(TempSlot, Vec<PathBuf>), String> {
    let root = target_temp_root(target_dir)?;
    let slot = slot_for_root(&root, filename, expected_size);
    let roots = search_roots(&root, target_dir);
    Ok((slot, roots))
}

fn state_matches(
    state: &TempState,
    filename: &str,
    expected_size: u64,
    source_key: &str,
) -> bool {
    if state.version != STATE_VERSION
        || !state.filename.eq_ignore_ascii_case(filename)
        || state.expected_size != expected_size
        || state.source_key != source_key
        || state.chunk_size != CHUNK_SIZE
        || state.total == 0
    {
        return false;
    }
    let count = state.total.div_ceil(state.chunk_size) as usize;
    state.completed.len() == count
}

pub fn load_state(slot: &TempSlot) -> Option<TempState> {
    let text = fs::read_to_string(&slot.state_path).ok()?;
    serde_json::from_str::<TempState>(&text).ok()
}

pub fn save_state(slot: &TempSlot, state: &TempState) -> Result<(), String> {
    let text =
        serde_json::to_string(state).map_err(|err| format!("保存下载状态失败：{err}"))?;
    fs::create_dir_all(&slot.dir).map_err(|err| format!("创建临时目录失败：{err}"))?;
    let tmp = slot.dir.join("state.tmp");
    fs::write(&tmp, text).map_err(|err| format!("保存下载状态失败：{err}"))?;
    fs::rename(&tmp, &slot.state_path).map_err(|err| format!("保存下载状态失败：{err}"))?;
    Ok(())
}

pub fn clear_slot(slot: &TempSlot) {
    let _ = fs::remove_dir_all(&slot.dir);
}

pub fn find_candidates(
    roots: &[PathBuf],
    filename: &str,
    expected_size: u64,
    source_key: &str,
) -> Vec<TempCandidate> {
    let mut out = Vec::new();
    for root in roots {
        let slot = slot_for_root(root, filename, expected_size);
        if !slot.dir.is_dir() {
            continue;
        }
        let Some(state) = load_state(&slot) else {
            continue;
        };
        if !state_matches(&state, filename, expected_size, source_key) {
            continue;
        }
        let Ok(meta) = fs::metadata(&slot.part) else {
            continue;
        };
        if meta.len() != state.total {
            continue;
        }
        out.push(TempCandidate { slot, state });
    }
    out
}

pub fn prepare_part(slot: &TempSlot, total: u64) -> Result<File, String> {
    fs::create_dir_all(&slot.dir).map_err(|err| format!("创建临时目录失败：{err}"))?;
    let needs_resize = fs::metadata(&slot.part)
        .map(|meta| meta.len() != total)
        .unwrap_or(true);
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&slot.part)
        .map_err(|err| format!("创建下载临时文件失败：{err}"))?;
    if needs_resize {
        file.set_len(total)
            .map_err(|err| format!("创建下载临时文件失败：{err}"))?;
    }
    Ok(file)
}

pub fn adopt_partial(candidate: &TempCandidate, target: &TempSlot) -> Result<(), String> {
    if same_dir(&candidate.slot.dir, &target.dir) {
        return Ok(());
    }
    clear_slot(target);
    let total = candidate.state.total;
    let dst = prepare_part(target, total)?;
    let mut src = File::open(&candidate.slot.part)
        .map_err(|err| format!("读取旧临时文件失败：{err}"))?;
    let mut buf = vec![0u8; 512 * 1024];
    for idx in 0..candidate.state.completed.len() {
        if !candidate.state.completed[idx] {
            continue;
        }
        let (start, end) = candidate.state.chunk_range(idx);
        src.seek(SeekFrom::Start(start))
            .map_err(|err| format!("读取旧临时文件失败：{err}"))?;
        let mut left = end - start;
        let mut pos = start;
        while left > 0 {
            let want = (left as usize).min(buf.len());
            let read = src
                .read(&mut buf[..want])
                .map_err(|err| format!("读取旧临时文件失败：{err}"))?;
            if read == 0 {
                return Err("旧临时文件内容不完整".into());
            }
            write_at(&dst, pos, &buf[..read])
                .map_err(|err| format!("复制旧临时分块失败：{err}"))?;
            pos += read as u64;
            left -= read as u64;
        }
    }
    drop(dst);
    let state = candidate.state.clone();
    save_state(target, &state)?;
    Ok(())
}

pub fn install_complete(
    source: &Path,
    dest: &Path,
    target_slot: &TempSlot,
) -> Result<(), String> {
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent).map_err(|err| format!("创建下载目录失败：{err}"))?;
    }
    if dest.exists() {
        return Err(format!("目标文件已存在：{}", dest.display()));
    }
    if fs::rename(source, dest).is_ok() {
        return Ok(());
    }
    let stage = if same_volume(&target_slot.root, dest) {
        fs::create_dir_all(&target_slot.dir).map_err(|err| format!("创建临时目录失败：{err}"))?;
        target_slot.dir.join("ready.part")
    } else {
        dest.with_extension("part")
    };
    fs::copy(source, &stage).map_err(|err| {
        let _ = fs::remove_file(&stage);
        format!("复制下载文件失败：{err}")
    })?;
    fs::rename(&stage, dest).map_err(|err| {
        let _ = fs::remove_file(&stage);
        format!("保存下载文件失败：{err}")
    })?;
    Ok(())
}

fn existing_temp_roots(target_dir: Option<&Path>) -> Vec<PathBuf> {
    let local = local_temp_root();
    let local_key = path_key(&local.to_string_lossy());
    let mut candidates = vec![local];
    candidates.extend(read_remembered_roots());
    if let Some(dir) = target_dir {
        candidates.push(dir.join(".vvr-temp"));
    }
    candidates.extend(drive_temp_roots());
    if override_root().is_some() {
        candidates = vec![local_temp_root()];
        if let Some(dir) = target_dir {
            candidates.push(dir.join(".vvr-temp"));
        }
    }
    let mut seen = HashSet::new();
    let mut roots = Vec::new();
    for root in candidates {
        if !is_safe_temp_root(&root, &local_key) {
            continue;
        }
        let key = path_key(&root.to_string_lossy());
        if !seen.insert(key) || !root.is_dir() {
            continue;
        }
        roots.push(root);
    }
    roots
}

pub fn cleanup_targets(target_dir: Option<&Path>) -> (Vec<PathBuf>, bool) {
    let mut roots = existing_temp_roots(target_dir);
    roots.sort_by(|left, right| {
        left.to_string_lossy()
            .to_ascii_lowercase()
            .cmp(&right.to_string_lossy().to_ascii_lowercase())
    });
    let has_files = roots.iter().any(|root| {
        fs::read_dir(root)
            .map(|mut entries| entries.next().is_some())
            .unwrap_or(false)
    });
    (roots, has_files)
}

pub fn recycle_all_temp_roots(target_dir: Option<&Path>) -> Result<usize, String> {
    let local_key = path_key(&local_temp_root().to_string_lossy());
    let roots = existing_temp_roots(target_dir);
    let mut moved = 0usize;
    let mut failed = Vec::new();
    for root in roots {
        if recycle_dir(&root).is_err() && fs::remove_dir_all(&root).is_err() {
            failed.push(root.to_string_lossy().to_string());
            continue;
        }
        moved += 1;
        if path_key(&root.to_string_lossy()) == local_key
            && let Some(parent) = root.parent()
            && parent
                .file_name()
                .map(|name| name.to_string_lossy().eq_ignore_ascii_case("vvr"))
                .unwrap_or(false)
            && dir_is_empty(parent)
        {
            let _ = fs::remove_dir(parent);
        }
    }
    prune_remembered_roots();
    if failed.is_empty() {
        Ok(moved)
    } else {
        Err(format!("部分临时文件夹清理失败：{}", failed.join("；")))
    }
}

fn is_safe_temp_root(root: &Path, local_key: &str) -> bool {
    if path_key(&root.to_string_lossy()) == local_key {
        return true;
    }
    let Some(name) = root.file_name() else {
        return false;
    };
    let name = name.to_string_lossy().to_ascii_lowercase();
    name == "vvr-temp" || name == ".vvr-temp"
}

pub fn cleanup_after_success(roots: &[PathBuf], filename: &str, expected_size: u64) {
    for root in roots {
        let slot = slot_for_root(root, filename, expected_size);
        cleanup_temp_dir(&slot.dir);
    }
    for root in roots {
        let Ok(entries) = fs::read_dir(root) else {
            continue;
        };
        for entry in entries.flatten() {
            let dir = entry.path();
            if !dir.is_dir() {
                continue;
            }
            let state_path = dir.join("state.json");
            let Ok(text) = fs::read_to_string(&state_path) else {
                continue;
            };
            let Ok(state) = serde_json::from_str::<TempState>(&text) else {
                continue;
            };
            if state.filename.eq_ignore_ascii_case(filename) {
                cleanup_temp_dir(&dir);
            }
        }
    }
    let local_root = local_temp_root();
    for root in roots {
        if !dir_is_empty(root) {
            continue;
        }
        if fs::remove_dir(root).is_ok()
            && path_key(&root.to_string_lossy()) == path_key(&local_root.to_string_lossy())
            && let Some(parent) = root.parent()
            && parent
                .file_name()
                .map(|name| name.to_string_lossy().eq_ignore_ascii_case("vvr"))
                .unwrap_or(false)
            && dir_is_empty(parent)
        {
            let _ = fs::remove_dir(parent);
        }
    }
    prune_remembered_roots();
}

pub fn cleanup_existing_target(target_dir: &Path, filename: &str, expected_size: u64) {
    let Ok(root) = target_temp_root(target_dir) else {
        return;
    };
    let roots = search_roots(&root, target_dir);
    cleanup_after_success(&roots, filename, expected_size);
}

fn cleanup_temp_dir(dir: &Path) {
    if !dir.is_dir() {
        return;
    }
    if dir.join("data.part").is_file() {
        if recycle_dir(dir).is_err() {
            let _ = fs::remove_dir_all(dir);
        }
    } else {
        let _ = fs::remove_dir_all(dir);
    }
}

fn dir_is_empty(path: &Path) -> bool {
    path.is_dir()
        && fs::read_dir(path)
            .map(|mut entries| entries.next().is_none())
            .unwrap_or(false)
}

fn prune_remembered_roots() {
    if override_root().is_some() {
        return;
    }
    let _guard = roots_lock().lock().unwrap_or_else(|err| err.into_inner());
    let roots = read_remembered_roots();
    let total = roots.len();
    let kept: Vec<PathBuf> = roots.into_iter().filter(|root| root.is_dir()).collect();
    if kept.len() == total {
        return;
    }
    let list: Vec<String> = kept
        .into_iter()
        .map(|path| path.to_string_lossy().to_string())
        .collect();
    if let Ok(text) = serde_json::to_string(&list) {
        crate::paths::write_atomic(&roots_file(), &text);
    }
}

#[cfg(windows)]
fn recycle_dir(path: &Path) -> Result<(), String> {
    use windows_sys::Win32::System::Com::{
        COINIT_APARTMENTTHREADED, COINIT_DISABLE_OLE1DDE, CoInitializeEx, CoUninitialize,
    };
    use windows_sys::Win32::UI::Shell::{
        FOF_ALLOWUNDO, FOF_NOCONFIRMATION, FOF_NOERRORUI, FOF_SILENT, FO_DELETE,
        SHFILEOPSTRUCTW, SHFileOperationW,
    };
    let abs = std::path::absolute(path).map_err(|err| format!("获取路径失败：{err}"))?;
    let mut wide: Vec<u16> = abs
        .to_string_lossy()
        .replace('/', "\\")
        .encode_utf16()
        .collect();
    wide.push(0);
    wide.push(0);
    let init = unsafe {
        CoInitializeEx(
            std::ptr::null(),
            (COINIT_APARTMENTTHREADED | COINIT_DISABLE_OLE1DDE) as u32,
        )
    };
    let should_uninit = init >= 0;
    let mut op: SHFILEOPSTRUCTW = unsafe { std::mem::zeroed() };
    op.wFunc = FO_DELETE;
    op.pFrom = wide.as_ptr();
    op.fFlags = (FOF_ALLOWUNDO | FOF_NOCONFIRMATION | FOF_SILENT | FOF_NOERRORUI) as u16;
    let result = unsafe { SHFileOperationW(&mut op) };
    if should_uninit {
        unsafe { CoUninitialize() };
    }
    if result == 0 && op.fAnyOperationsAborted == 0 {
        Ok(())
    } else {
        Err(format!("移动到回收站失败：{result}"))
    }
}

#[cfg(not(windows))]
fn recycle_dir(path: &Path) -> Result<(), String> {
    fs::remove_dir_all(path).map_err(|err| format!("删除临时文件失败：{err}"))
}

pub fn verify_var_file(path: &Path, expected_size: u64) -> Result<(), String> {
    let meta = fs::metadata(path).map_err(|err| format!("读取文件信息失败：{err}"))?;
    if expected_size > 0 && meta.len() != expected_size {
        return Err(format!(
            "文件大小不匹配（实际 {} 字节，期望 {} 字节）",
            meta.len(),
            expected_size
        ));
    }
    if meta.len() == 0 {
        return Err("文件为空".into());
    }
    let file = File::open(path).map_err(|err| format!("打开文件失败：{err}"))?;
    let mut archive = zip::ZipArchive::new(file).map_err(|err| format!("ZIP 校验失败：{err}"))?;
    let meta_name = archive
        .file_names()
        .find(|name| name.eq_ignore_ascii_case("meta.json"))
        .map(str::to_string);
    if let Some(name) = meta_name {
        let mut entry = archive
            .by_name(&name)
            .map_err(|err| format!("ZIP 校验失败：{err}"))?;
        let mut buf = [0u8; 256];
        if entry.size() > 0 {
            let read = entry
                .read(&mut buf)
                .map_err(|err| format!("ZIP 校验失败：{err}"))?;
            if read == 0 {
                return Err("ZIP 内容损坏".into());
            }
        }
    }
    Ok(())
}

fn same_dir(a: &Path, b: &Path) -> bool {
    path_key(&a.to_string_lossy()) == path_key(&b.to_string_lossy())
}

#[cfg(windows)]
pub fn write_at(file: &File, offset: u64, data: &[u8]) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut offset = offset;
    let mut rest = data;
    while !rest.is_empty() {
        let written = file.seek_write(rest, offset)?;
        if written == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "写入下载文件失败",
            ));
        }
        offset += written as u64;
        rest = &rest[written..];
    }
    Ok(())
}

#[cfg(unix)]
pub fn write_at(file: &File, offset: u64, data: &[u8]) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    let mut offset = offset;
    let mut rest = data;
    while !rest.is_empty() {
        let written = file.write_at(rest, offset)?;
        if written == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "写入下载文件失败",
            ));
        }
        offset += written as u64;
        rest = &rest[written..];
    }
    Ok(())
}

#[cfg(not(any(windows, unix)))]
pub fn write_at(_file: &File, _offset: u64, _data: &[u8]) -> std::io::Result<()> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "不支持在当前平台写入分块下载文件",
    ))
}
