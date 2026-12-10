//! 显示语言：跟随系统 / 简体中文 / English。
//!
//! UI 文案全部在 `ui/i18n.slint` 的 I18n 全局里，这里只负责把设置里的
//! 语言代码解析成实际语言并告诉界面。

/// 下拉框顺序，与设置页选项一致。
pub const OPTION_CODES: [&str; 3] = ["system", "zh-CN", "en"];

pub fn index_of(code: &str) -> i32 {
    OPTION_CODES
        .iter()
        .position(|c| c.eq_ignore_ascii_case(code))
        .unwrap_or(0) as i32
}

pub fn code_of(index: i32) -> &'static str {
    OPTION_CODES
        .get(index.max(0) as usize)
        .copied()
        .unwrap_or("system")
}

/// 返回界面使用的语言标记："zh" 或 "en"。
pub fn resolve(code: &str) -> &'static str {
    match code {
        c if c.eq_ignore_ascii_case("zh-CN") => "zh",
        c if c.eq_ignore_ascii_case("en") => "en",
        _ => {
            if system_is_chinese() {
                "zh"
            } else {
                "en"
            }
        }
    }
}

#[cfg(windows)]
fn system_is_chinese() -> bool {
    use windows_sys::Win32::Globalization::GetUserDefaultUILanguage;
    unsafe { (GetUserDefaultUILanguage() & 0x3ff) == 0x04 }
}

#[cfg(not(windows))]
fn system_is_chinese() -> bool {
    true
}
