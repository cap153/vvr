#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod about;
mod app;
mod cache;
mod complete;
mod daemon;
mod deps;
mod duplicate;
mod hub;
mod i18n;
mod link_sync;
mod paths;
mod presets;
mod search;
mod service;
mod settings;
mod sort;
mod library;
mod orphan;
mod recycle;
mod thumbs;
mod tmp_store;
mod tray;
mod update;
mod var_pkg;
mod usn;
mod watch;

fn main() {
    // 服务模式：由 SCM 启动（安装时写进服务命令行的参数），不初始化界面。
    if std::env::args().any(|a| a == "--link-service") {
        std::process::exit(service::run_service());
    }
    if std::env::args().any(|a| a == "--link-service-install") {
        let code = match service::install() {
            Ok(()) => 0,
            Err(e) => {
                eprintln!("安装同步服务失败: {e}");
                1
            }
        };
        std::process::exit(code);
    }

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
