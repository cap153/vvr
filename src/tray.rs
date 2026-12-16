//! 系统托盘：左键单击唤醒主窗口，右键菜单打开/退出。

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use tray_icon::menu::{Menu, MenuEvent, MenuItem};
use tray_icon::{MouseButton, MouseButtonState, TrayIcon, TrayIconBuilder, TrayIconEvent};

const ID_OPEN: &str = "vvr-open";
const ID_QUIT: &str = "vvr-quit";

#[cfg(windows)]
const WM_TRAY_REFRESH: u32 = 0x8001;

static STARTED: AtomicBool = AtomicBool::new(false);
static TRAY_VISIBLE: AtomicBool = AtomicBool::new(false);
static TRAY_THREAD_ID: AtomicU32 = AtomicU32::new(0);

/// 显示或隐藏托盘图标；首次显示时再创建托盘线程。
pub fn set_visible(visible: bool) {
    TRAY_VISIBLE.store(visible, Ordering::Release);
    if !visible {
        refresh_host();
        return;
    }
    if !STARTED.swap(true, Ordering::SeqCst) {
        let spawned = std::thread::Builder::new()
            .name("vvr-tray-host".into())
            .spawn(|| {
                #[cfg(windows)]
                TRAY_THREAD_ID.store(
                    unsafe { windows_sys::Win32::System::Threading::GetCurrentThreadId() },
                    Ordering::Release,
                );
                let tray = create();
                if let Some(tray) = &tray {
                    let _ = tray.set_visible(TRAY_VISIBLE.load(Ordering::Acquire));
                }
                run_message_loop(tray);
            });
        if let Err(e) = spawned {
            STARTED.store(false, Ordering::SeqCst);
            eprintln!("tray host thread spawn failed: {e}");
        }
    } else {
        refresh_host();
    }
}

fn refresh_host() {
    #[cfg(windows)]
    {
        let tid = TRAY_THREAD_ID.load(Ordering::Acquire);
        if tid != 0 {
            unsafe {
                let _ = windows_sys::Win32::UI::WindowsAndMessaging::PostThreadMessageW(
                    tid,
                    WM_TRAY_REFRESH,
                    0,
                    0,
                );
            }
        }
    }
}

#[cfg(windows)]
fn run_message_loop(tray: Option<TrayIcon>) {
    use windows_sys::Win32::UI::WindowsAndMessaging::{
        DispatchMessageW, GetMessageW, TranslateMessage, MSG,
    };
    unsafe {
        let mut msg: MSG = std::mem::zeroed();
        while GetMessageW(&mut msg, std::ptr::null_mut(), 0, 0) > 0 {
            if msg.hwnd.is_null() && msg.message == WM_TRAY_REFRESH {
                if let Some(tray) = &tray {
                    let _ = tray.set_visible(TRAY_VISIBLE.load(Ordering::Acquire));
                }
                continue;
            }
            let _ = TranslateMessage(&msg);
            DispatchMessageW(&msg);
        }
    }
}

#[cfg(not(windows))]
fn run_message_loop(_tray: Option<TrayIcon>) {}

fn create() -> Option<TrayIcon> {
    let menu = Menu::new();
    let _ = menu.append_items(&[
        &MenuItem::with_id(ID_OPEN, "打开 VVR", true, None),
        &MenuItem::with_id(ID_QUIT, "退出", true, None),
    ]);

    let mut builder = TrayIconBuilder::new()
        .with_menu(Box::new(menu))
        .with_tooltip("VVR")
        .with_menu_on_left_click(false);
    if let Ok(icon) = load_icon() {
        builder = builder.with_icon(icon);
    }
    match builder.build() {
        Ok(tray) => {
            #[cfg(windows)]
            apply_tray_theme();
            start_event_forwarder();
            Some(tray)
        }
        Err(e) => {
            eprintln!("tray build failed: {e}");
            None
        }
    }
}

fn load_icon() -> Result<tray_icon::Icon, String> {
    const DATA: &[u8] = include_bytes!("../assets/tray.rgba");
    if DATA.len() < 8 {
        return Err("tray.rgba truncated".into());
    }
    let w = u32::from_le_bytes(DATA[0..4].try_into().unwrap());
    let h = u32::from_le_bytes(DATA[4..8].try_into().unwrap());
    let pixels = &DATA[8..];
    if pixels.len() != (w * h * 4) as usize {
        return Err("tray.rgba size mismatch".into());
    }
    tray_icon::Icon::from_rgba(pixels.to_vec(), w, h).map_err(|e| e.to_string())
}

fn start_event_forwarder() {
    let _ = std::thread::Builder::new()
        .name("vvr-tray-menu".into())
        .spawn(move || {
            let rx = MenuEvent::receiver();
            while let Ok(ev) = rx.recv() {
                match ev.id.as_ref() {
                    ID_QUIT => {
                        let _ = slint::invoke_from_event_loop(|| {
                            let _ = slint::quit_event_loop();
                        });
                    }
                    ID_OPEN => wake_on_ui_thread(),
                    _ => {}
                }
            }
        });
    let _ = std::thread::Builder::new()
        .name("vvr-tray-click".into())
        .spawn(move || {
            let rx = TrayIconEvent::receiver();
            while let Ok(ev) = rx.recv() {
                if let TrayIconEvent::Click {
                    button: MouseButton::Left,
                    button_state: MouseButtonState::Up,
                    ..
                } = ev
                {
                    wake_on_ui_thread();
                }
            }
        });
}

fn wake_on_ui_thread() {
    let _ = slint::invoke_from_event_loop(crate::app::wake_from_tray);
}

/// 界面固定为暗色，进程级菜单也强制使用暗色；需在创建任何窗口前调用。
pub fn init_process_theme() {
    #[cfg(windows)]
    force_dark_mode();
}

#[cfg(windows)]
fn uxtheme_export(ordinal: usize) -> Option<unsafe extern "system" fn() -> isize> {
    use windows_sys::Win32::System::LibraryLoader::{
        GetModuleHandleW, GetProcAddress, LoadLibraryW,
    };
    let name: Vec<u16> = "uxtheme.dll\0".encode_utf16().collect();
    unsafe {
        let mut module = GetModuleHandleW(name.as_ptr());
        if module.is_null() {
            module = LoadLibraryW(name.as_ptr());
        }
        if module.is_null() {
            return None;
        }
        GetProcAddress(module, ordinal as *const u8)
    }
}

#[cfg(windows)]
fn force_dark_mode() {
    if let Some(export) = uxtheme_export(135) {
        let set_mode: unsafe extern "system" fn(i32) -> i32 =
            unsafe { std::mem::transmute(export) };
        unsafe {
            set_mode(2);
        }
        flush_menu_themes();
    }
}

#[cfg(windows)]
fn flush_menu_themes() {
    if let Some(export) = uxtheme_export(136) {
        let flush: unsafe extern "system" fn() = unsafe { std::mem::transmute(export) };
        unsafe {
            flush();
        }
    }
}

#[cfg(windows)]
fn find_own_tray_window() -> Option<windows_sys::Win32::Foundation::HWND> {
    use windows_sys::Win32::Foundation::{BOOL, HWND, LPARAM};
    use windows_sys::Win32::System::Threading::GetCurrentProcessId;
    use windows_sys::Win32::UI::WindowsAndMessaging::{
        EnumWindows, GetClassNameW, GetWindowThreadProcessId,
    };

    struct Ctx {
        pid: u32,
        found: HWND,
    }
    let mut ctx = Ctx {
        pid: unsafe { GetCurrentProcessId() },
        found: std::ptr::null_mut(),
    };
    unsafe extern "system" fn each(hwnd: HWND, lp: LPARAM) -> BOOL {
        let ctx = unsafe { &mut *(lp as *mut Ctx) };
        let mut pid = 0u32;
        unsafe {
            GetWindowThreadProcessId(hwnd, &mut pid);
        }
        if pid != ctx.pid {
            return 1;
        }
        let mut buf = [0u16; 32];
        let n = unsafe { GetClassNameW(hwnd, buf.as_mut_ptr(), buf.len() as i32) };
        if n > 0
            && buf[..n as usize]
                .iter()
                .copied()
                .eq("tray_icon_app".encode_utf16())
        {
            ctx.found = hwnd;
            return 0;
        }
        1
    }
    unsafe {
        EnumWindows(Some(each), &mut ctx as *mut Ctx as LPARAM);
    }
    (!ctx.found.is_null()).then_some(ctx.found)
}

#[cfg(windows)]
fn apply_tray_theme() {
    use windows_sys::Win32::UI::Controls::SetWindowTheme;
    let Some(hwnd) = find_own_tray_window() else {
        return;
    };
    unsafe {
        if let Some(export) = uxtheme_export(133) {
            let allow: unsafe extern "system" fn(
                windows_sys::Win32::Foundation::HWND,
                i32,
            ) -> i32 = std::mem::transmute(export);
            allow(hwnd, 1);
        }
        let dark_theme: Vec<u16> = "DarkMode_Explorer\0".encode_utf16().collect();
        let _ = SetWindowTheme(hwnd, dark_theme.as_ptr(), std::ptr::null());
    }
    flush_menu_themes();
}
