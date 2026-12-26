//! NTFS USN 日志增量：服务端实现。
//!
//! 启动时不必遍历整棵库目录：读上次记下的 USN 之后的变更，只处理新增/删除/
//! 改名的 `.var`。路径由文件引用号反查（`OpenFileById` + `GetFinalPathNameByHandleW`），
//! 不建全盘 MFT。日志回绕 / 非 NTFS / 服务没权限时返回 `rebuild`，由主程序退回
//! 一次普通扫描。

use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Clone, Default)]
pub struct VolRequest {
    pub volume: String,
    pub journal_id: u64,
    pub usn: i64,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct Change {
    pub path: String,
    pub removed: bool,
}

#[derive(Serialize, Deserialize, Clone, Default)]
pub struct VolResult {
    pub volume: String,
    /// 日志不连续（第一次运行 / 回绕 / 非 NTFS）：这个卷要整卷重扫。
    pub rebuild: bool,
    /// 有变更解析不出来，增量不完整，同样退回重扫。
    pub incomplete: bool,
    pub journal_id: u64,
    pub usn: i64,
    pub changes: Vec<Change>,
    pub message: String,
}

/// 解析 `FILE_NOTIFY_INFORMATION` 之后的那段 USN 记录缓冲区。
/// 独立出来方便测试；返回（下一条 USN，变更列表）。
#[cfg(windows)]
fn parse_records(
    buf: &[u8],
    volume: &mut Volume,
    roots: &[String],
    out: &mut Vec<Change>,
) -> Option<(i64, bool)> {
    use windows_sys::Win32::System::Ioctl::{
        USN_REASON_FILE_DELETE, USN_REASON_RENAME_NEW_NAME, USN_REASON_RENAME_OLD_NAME,
    };

    if buf.len() < 8 {
        return None;
    }
    let next = i64::from_le_bytes(buf[0..8].try_into().ok()?);
    let mut at = 8usize;
    let mut renamed = false;
    while at + 60 <= buf.len() {
        let record_len = u32::from_le_bytes(buf[at..at + 4].try_into().ok()?) as usize;
        let major = u16::from_le_bytes(buf[at + 4..at + 6].try_into().ok()?);
        if record_len < 60 || at + record_len > buf.len() {
            break;
        }
        if major != 2 {
            // V3/V4（ReFS / 范围跟踪）这里解析不了，别静默漏掉变更。
            return None;
        }
        if major == 2 {
            let frn = u64::from_le_bytes(buf[at + 8..at + 16].try_into().ok()?);
            let parent = u64::from_le_bytes(buf[at + 16..at + 24].try_into().ok()?);
            let reason = u32::from_le_bytes(buf[at + 40..at + 44].try_into().ok()?);
            let attrs = u32::from_le_bytes(buf[at + 52..at + 56].try_into().ok()?);
            let name_len = u16::from_le_bytes(buf[at + 56..at + 58].try_into().ok()?) as usize;
            let name_off = u16::from_le_bytes(buf[at + 58..at + 60].try_into().ok()?) as usize;
            if name_len.is_multiple_of(2) && at + name_off + name_len <= buf.len() {
                let units: Vec<u16> = buf[at + name_off..at + name_off + name_len]
                    .as_chunks::<2>().0.iter()
                    .map(|c| u16::from_le_bytes([c[0], c[1]]))
                    .collect();
                let name = String::from_utf16_lossy(&units);
                let is_dir = attrs & 0x10 != 0;
                let is_var = name.to_ascii_lowercase().ends_with(".var");
                if is_dir || is_var {
                    let deleted = reason & USN_REASON_FILE_DELETE != 0;
                    let old_rename = reason & USN_REASON_RENAME_OLD_NAME != 0;
                    let new_rename = reason & USN_REASON_RENAME_NEW_NAME != 0;
                    let removed = deleted || (old_rename && !new_rename);
                    if let Some(path) = volume.resolve(frn, parent, &name, removed) {
                        let text = path.to_string_lossy().to_string();
                        if under_any_root(&text, roots) {
                            // 改名记录只带新名字，旧路径拿不到 —— 让主程序整卷重扫。
                            // 只对库目录里的改名这么做，系统临时目录的改名与我们无关。
                            if old_rename || new_rename {
                                renamed = true;
                            }
                            out.push(Change {
                                path: text,
                                removed,
                            });
                        }
                    }
                    // 解析不了（父目录也一起删/改名）就跳过：树顶那条变更的父目录
                    // 还在，能按前缀处理整棵树。若这里退回整卷重扫，系统临时目录
                    // 的删除天天触发，USN 就白读了。
                }
            }
        }
        at += record_len;
    }
    Some((next, renamed))
}

fn norm(p: &str) -> String {
    p.replace('/', "\\").to_lowercase()
}

fn under_any_root(path: &str, roots: &[String]) -> bool {
    let path = norm(path);
    roots.iter().any(|r| {
        let root = norm(r);
        let root = root.trim_end_matches('\\');
        path == root || path.starts_with(&(root.to_string() + "\\"))
    })
}

#[cfg(windows)]
struct Volume {
    handle: windows_sys::Win32::Foundation::HANDLE,
    dirs: std::collections::HashMap<u64, std::path::PathBuf>,
}

#[cfg(windows)]
impl Volume {
    fn open(letter: &str) -> Option<Self> {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
        use windows_sys::Win32::Storage::FileSystem::{
            CreateFileW, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING,
        };
        const GENERIC_READ: u32 = 0x8000_0000;

        let path = format!("\\\\.\\{letter}");
        let wide: Vec<u16> = std::ffi::OsStr::new(&path)
            .encode_wide()
            .chain([0])
            .collect();
        let handle = unsafe {
            CreateFileW(
                wide.as_ptr(),
                GENERIC_READ,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                std::ptr::null(),
                OPEN_EXISTING,
                0,
                std::ptr::null_mut(),
            )
        };
        if handle == INVALID_HANDLE_VALUE || handle.is_null() {
            return None;
        }
        Some(Self {
            handle,
            dirs: std::collections::HashMap::new(),
        })
    }

    fn by_id(&mut self, frn: u64) -> Option<std::path::PathBuf> {
        use windows_sys::Win32::Storage::FileSystem::{
            GetFinalPathNameByHandleW, OpenFileById, FILE_FLAG_BACKUP_SEMANTICS,
            FILE_ID_DESCRIPTOR, FILE_ID_DESCRIPTOR_0, FILE_SHARE_DELETE, FILE_SHARE_READ,
            FILE_SHARE_WRITE, FileIdType,
        };
        const FILE_READ_ATTRIBUTES: u32 = 0x80;
        const SYNCHRONIZE: u32 = 0x0010_0000;

        let desc = FILE_ID_DESCRIPTOR {
            dwSize: std::mem::size_of::<FILE_ID_DESCRIPTOR>() as u32,
            Type: FileIdType,
            Anonymous: FILE_ID_DESCRIPTOR_0 { FileId: frn as i64 },
        };
        let h = unsafe {
            OpenFileById(
                self.handle,
                &desc,
                FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                std::ptr::null(),
                FILE_FLAG_BACKUP_SEMANTICS,
            )
        };
        if h.is_null() || h == windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE {
            return None;
        }
        // 最大路径长度是 32767 个 UTF-16 单元；缓冲区小了会让长路径包退回整卷扫描。
        let mut buf = vec![0u16; 32768];
        let n = unsafe {
            GetFinalPathNameByHandleW(h, buf.as_mut_ptr(), buf.len() as u32, 0)
        };
        unsafe { windows_sys::Win32::Foundation::CloseHandle(h) };
        if n == 0 || n as usize >= buf.len() {
            return None;
        }
        let text = String::from_utf16_lossy(&buf[..n as usize]);
        let text = text.strip_prefix(r"\\?\").unwrap_or(&text);
        Some(std::path::PathBuf::from(text))
    }

    fn resolve(
        &mut self,
        frn: u64,
        parent: u64,
        name: &str,
        removed: bool,
    ) -> Option<std::path::PathBuf> {
        if !removed
            && let Some(p) = self.by_id(frn) {
                return Some(p);
            }
        // 删除 / 改名旧名：文件本身可能已经打不开了，用父目录 + 名字还原。
        if let Some(dir) = self.dirs.get(&parent).cloned() {
            return Some(dir.join(name));
        }
        let dir = self.by_id(parent)?;
        self.dirs.insert(parent, dir.clone());
        Some(dir.join(name))
    }
}

#[cfg(windows)]
impl Drop for Volume {
    fn drop(&mut self) {
        unsafe { windows_sys::Win32::Foundation::CloseHandle(self.handle) };
    }
}

#[cfg(windows)]
fn query_journal(handle: windows_sys::Win32::Foundation::HANDLE) -> Option<windows_sys::Win32::System::Ioctl::USN_JOURNAL_DATA_V0> {
    use windows_sys::Win32::System::Ioctl::{
        FSCTL_QUERY_USN_JOURNAL, USN_JOURNAL_DATA_V0,
    };
    use windows_sys::Win32::System::IO::DeviceIoControl;
    let mut data: USN_JOURNAL_DATA_V0 = unsafe { std::mem::zeroed() };
    let mut got = 0u32;
    let ok = unsafe {
        DeviceIoControl(
            handle,
            FSCTL_QUERY_USN_JOURNAL,
            std::ptr::null(),
            0,
            (&mut data as *mut USN_JOURNAL_DATA_V0).cast(),
            std::mem::size_of::<USN_JOURNAL_DATA_V0>() as u32,
            &mut got,
            std::ptr::null_mut(),
        )
    };
    (ok != 0).then_some(data)
}

/// 服务端入口：逐个卷读日志。
pub fn scan(roots: &[String], requests: &[VolRequest]) -> Vec<VolResult> {
    #[cfg(not(windows))]
    {
        let _ = (roots, requests);
        Vec::new()
    }
    #[cfg(windows)]
    {
        let mut out = Vec::new();
        for req in requests {
            out.push(scan_volume(&req.volume, roots, req));
        }
        out
    }
}

#[cfg(windows)]
fn scan_volume(letter: &str, roots: &[String], req: &VolRequest) -> VolResult {
    use windows_sys::Win32::System::Ioctl::{
        FSCTL_READ_USN_JOURNAL, READ_USN_JOURNAL_DATA_V0,
    };
    use windows_sys::Win32::System::IO::DeviceIoControl;

    let mut result = VolResult {
        volume: letter.to_string(),
        ..VolResult::default()
    };
    let Some(mut volume) = Volume::open(letter) else {
        result.rebuild = true;
        result.message = "无法打开卷（需要管理员权限）".into();
        return result;
    };
    let Some(journal) = query_journal(volume.handle) else {
        result.rebuild = true;
        result.message = "该卷没有 USN 日志（可能不是 NTFS）".into();
        return result;
    };
    result.journal_id = journal.UsnJournalID;
    result.usn = journal.NextUsn;

    if req.journal_id == 0
        || req.journal_id != journal.UsnJournalID
        || req.usn < journal.FirstUsn
        || req.usn > journal.NextUsn
    {
        result.rebuild = true;
        return result;
    }

    if journal.NextUsn.saturating_sub(req.usn) > 16 * 1024 * 1024 {
        result.incomplete = true;
        return result;
    }

    let mut start = req.usn;
    let mut buf = vec![0u8; 256 * 1024];
    let mut changes = Vec::new();
    let mut rounds = 0;
    while start < journal.NextUsn {
        rounds += 1;
        if rounds > 512 || changes.len() > 20_000 {
            result.incomplete = true;
            break;
        }
        let data = READ_USN_JOURNAL_DATA_V0 {
            StartUsn: start,
            ReasonMask: u32::MAX,
            // 不能设 1：文件被别的进程（例如 VaM）占用时，变更要等关闭才返回，
            // 我们在这次启动就会把检查点推过去，之后永远看不到这个包。
            ReturnOnlyOnClose: 0,
            Timeout: 0,
            BytesToWaitFor: 0,
            UsnJournalID: journal.UsnJournalID,
        };
        let mut got = 0u32;
        let ok = unsafe {
            DeviceIoControl(
                volume.handle,
                FSCTL_READ_USN_JOURNAL,
                (&data as *const READ_USN_JOURNAL_DATA_V0).cast(),
                std::mem::size_of::<READ_USN_JOURNAL_DATA_V0>() as u32,
                buf.as_mut_ptr().cast(),
                buf.len() as u32,
                &mut got,
                std::ptr::null_mut(),
            )
        };
        if ok == 0 || got < 8 {
            result.incomplete = true;
            break;
        }
        let Some((next, renamed)) =
            parse_records(&buf[..got as usize], &mut volume, roots, &mut changes)
        else {
            result.incomplete = true;
            break;
        };
        if renamed {
            result.incomplete = true;
        }
        if next <= start {
            break;
        }
        start = next;
        result.usn = next;
    }

    // 合并同路径的重复事件，保留最后一次。
    let mut dedup: std::collections::HashMap<String, bool> = std::collections::HashMap::new();
    for c in changes {
        dedup.insert(c.path, c.removed);
    }
    result.changes = dedup
        .into_iter()
        .map(|(path, removed)| Change { path, removed })
        .collect();
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn root_prefix_match_is_case_insensitive() {
        let roots = vec!["C:\\VaM\\AddonPackages".to_string()];
        assert!(under_any_root("c:\\vam\\addonpackages\\a.var", &roots));
        assert!(under_any_root("C:\\VaM\\AddonPackages", &roots));
        assert!(!under_any_root("C:\\VaM2\\a.var", &roots));
    }
}
