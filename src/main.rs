#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod app;
mod library;
mod thumbs;
mod var_pkg;

fn main() {
    // 声明 Per-Monitor V2 DPI 感知：否则 Windows 会把整个窗口按系统缩放位图放大，
    // 界面模糊、逻辑分辨率减半（高分屏上看起来像被裁掉一块）。
    #[cfg(windows)]
    unsafe {
        use windows_sys::Win32::UI::HiDpi::{
            SetProcessDpiAwarenessContext, DPI_AWARENESS_CONTEXT_PER_MONITOR_AWARE_V2,
        };
        let _ = SetProcessDpiAwarenessContext(DPI_AWARENESS_CONTEXT_PER_MONITOR_AWARE_V2);
    }
    app::run();
}
