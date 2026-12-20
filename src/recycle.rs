//! 把文件或文件夹移到 Windows 回收站；不提供永久删除回退。

use std::path::Path;

#[cfg(windows)]
pub fn send_to_recycle_bin(path: &Path) -> Result<(), String> {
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
pub fn send_to_recycle_bin(_path: &Path) -> Result<(), String> {
    Err("仅支持 Windows 回收站".into())
}
