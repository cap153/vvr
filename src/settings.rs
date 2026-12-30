//! 应用设置的持久化：显示语言、侧栏宽度、游戏本体（AddonPackages）列表。

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Game {
    /// 游戏别名（下拉列表里显示的名字）。
    pub name: String,
    /// 游戏根目录（AddonPackages 的上一级）。
    pub path: String,
}

/// 用户自定义的网络代理。别名为空时下拉框直接显示代理地址。
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Proxy {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub url: String,
}

impl Proxy {
    pub fn display_name(&self) -> String {
        let name = self.name.trim();
        if name.is_empty() {
            self.url.trim().to_string()
        } else {
            name.to_string()
        }
    }
}

/// 当前生效的代理设置；版本更新与后续依赖补全共用。
#[derive(Clone, Debug)]
pub enum ProxyMode {
    None,
    System,
    Custom(String),
}

/// 规则里的一条条件。
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RuleCondition {
    /// 0 名称 / 1 路径
    #[serde(default)]
    pub kind: u8,
    #[serde(default)]
    pub value: String,
}

/// 用户配置的一条包规则；多条条件命中任一即可。
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PackageRule {
    #[serde(default)]
    pub id: u64,
    #[serde(default)]
    pub name: String,
    /// 规则分组；空字符串表示不分组。
    #[serde(default)]
    pub group: String,
    #[serde(default)]
    pub conditions: Vec<RuleCondition>,
    /// 手动加入规则的 VAR 包路径。
    #[serde(default)]
    pub manual_vars: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Settings {
    /// "system" / "zh-CN" / "en"
    #[serde(default)]
    pub language: String,
    /// 预览页左侧目录树宽度（逻辑像素）。
    #[serde(default = "default_sidebar_width")]
    pub sidebar_width: f32,
    /// 多个游戏本体（各自的 AddonPackages）。
    #[serde(default)]
    pub games: Vec<Game>,
    /// 当前选中的游戏下标。
    #[serde(default)]
    pub game_index: usize,
    /// 自定义代理列表。
    #[serde(default)]
    pub proxies: Vec<Proxy>,
    /// 代理下拉选择：0 不使用代理 / 1 使用系统代理 / 2+ 自定义代理。
    #[serde(default = "default_proxy_index")]
    pub proxy_index: usize,
    /// 每个游戏各自记住的预览页勾选：游戏路径 -> .var 路径列表。
    #[serde(default)]
    pub selections: HashMap<String, Vec<String>>,
    /// 每个游戏各自记住的预设勾选：游戏路径 -> .vap 路径列表。
    #[serde(default)]
    pub preset_selections: HashMap<String, Vec<String>>,
    /// 依赖补全模式各自记住的 .var 勾选：游戏路径 -> .var 路径列表。
    #[serde(default)]
    pub complete_selections: HashMap<String, Vec<String>>,
    /// 依赖补全模式各自记住的预设勾选：游戏路径 -> .vap 路径列表。
    #[serde(default)]
    pub complete_preset_selections: HashMap<String, Vec<String>>,
    /// 孤儿包模式各自记住的 .var 勾选：游戏路径 -> .var 路径列表。
    #[serde(default)]
    pub orphan_selections: HashMap<String, Vec<String>>,
    /// 重复包模式各自记住的 .var 勾选：游戏路径 -> .var 路径列表。
    #[serde(default)]
    pub duplicate_selections: HashMap<String, Vec<String>>,
    /// 依赖补全上次使用的下载目录。
    #[serde(default)]
    pub complete_download_path: String,
    /// 上次同步算出的依赖包（路径键），重启后继续画粉框。
    #[serde(default)]
    pub sync_deps: HashMap<String, Vec<String>>,
    /// 旧版单一路径；仅用于从旧配置迁移，保存时跟选中游戏保持一致。
    #[serde(default)]
    pub sync_root: String,
    /// 启动 VAM 后自动关闭 vvr 窗口（默认开）。
    #[serde(default = "default_true")]
    pub close_after_launch: bool,
    /// 同步时自动把依赖的包一起链接过去（默认开）。
    #[serde(default = "default_auto_dependencies")]
    pub auto_dependencies: bool,
    /// 关闭窗口时保留托盘图标并隐藏到托盘；关闭则直接退出（默认关）。
    #[serde(default)]
    pub tray_icon: bool,
    /// 低内存模式：隐藏到托盘时释放缩略图内存并清理工作集（默认开）。
    #[serde(default = "default_true")]
    pub low_memory_mode: bool,
    /// 无图模式：不加载预览图和库封面（默认关）。
    #[serde(default)]
    pub no_images: bool,
    /// 启动时自动检查 GitHub 正式版并下载更新（默认开）。
    #[serde(default = "default_true")]
    pub check_updates: bool,
    /// 磁盘缩略图缓存上限（MB，默认 256）。
    #[serde(default = "default_thumb_cache_mb")]
    pub thumb_cache_mb: u32,
    /// 预览页每页显示的卡片数（20/50/100/200）。
    #[serde(default = "default_page_size")]
    pub page_size: u32,
    /// 上次打开的页面：0 库 / 1 预览 / 2 设置。
    #[serde(default)]
    pub last_page: u32,
    /// 预览页上次选中的目录。
    #[serde(default)]
    pub last_dir: String,
    /// 预览页上次选中的预设或规则视图；空字符串表示库目录（由 last_dir 决定）。
    #[serde(default)]
    pub last_view: String,
    /// 预览页上次展开的目录列表。
    #[serde(default)]
    pub expanded_dirs: Vec<String>,
    /// 预览页侧栏分区顺序：libs / presets / rules。
    #[serde(default = "default_preview_sections")]
    pub preview_sections: Vec<String>,
    /// 「库目录」分区是否展开。
    #[serde(default = "default_true")]
    pub preview_libs_expanded: bool,
    /// 「预设」分区是否展开。
    #[serde(default = "default_true")]
    pub preview_presets_expanded: bool,
    /// 「规则」分区是否展开。
    #[serde(default = "default_true")]
    pub preview_rules_expanded: bool,
    /// 收起的规则分组名（区分大小写）；默认展开，所以只记收起的。
    #[serde(default)]
    pub rule_groups_collapsed: Vec<String>,
    /// 全局保存的包规则。
    #[serde(default)]
    pub rules: Vec<PackageRule>,
}

pub const PAGE_SIZES: [u32; 4] = [20, 50, 100, 200];

pub fn normalize_page_size(size: u32) -> u32 {
    if PAGE_SIZES.contains(&size) {
        size
    } else {
        50
    }
}

fn default_page_size() -> u32 {
    50
}

fn default_thumb_cache_mb() -> u32 {
    crate::thumbs::DEFAULT_CACHE_MB
}

fn default_auto_dependencies() -> bool {
    true
}

fn default_proxy_index() -> usize {
    1
}

fn default_sidebar_width() -> f32 {
    236.0
}

fn default_preview_sections() -> Vec<String> {
    vec!["libs".into(), "presets".into(), "rules".into()]
}

fn default_true() -> bool {
    true
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            language: "system".to_string(),
            sidebar_width: default_sidebar_width(),
            games: Vec::new(),
            game_index: 0,
            proxies: Vec::new(),
            proxy_index: default_proxy_index(),
            selections: HashMap::new(),
            preset_selections: HashMap::new(),
            complete_selections: HashMap::new(),
            complete_preset_selections: HashMap::new(),
            orphan_selections: HashMap::new(),
            duplicate_selections: HashMap::new(),
            complete_download_path: String::new(),
            sync_deps: HashMap::new(),
            sync_root: String::new(),
            close_after_launch: true,
            auto_dependencies: true,
            tray_icon: false,
            low_memory_mode: true,
            no_images: false,
            check_updates: true,
            thumb_cache_mb: crate::thumbs::DEFAULT_CACHE_MB,
            page_size: default_page_size(),
            last_page: 0,
            last_dir: String::new(),
            last_view: String::new(),
            expanded_dirs: Vec::new(),
            preview_sections: default_preview_sections(),
            preview_libs_expanded: true,
            preview_presets_expanded: true,
            preview_rules_expanded: true,
            rule_groups_collapsed: Vec::new(),
            rules: Vec::new(),
        }
    }
}

impl Settings {
    /// 当前选中的游戏。
    pub fn selected_game(&self) -> Option<&Game> {
        self.games.get(self.game_index).or_else(|| self.games.first())
    }

    /// 当前生效的代理设置。
    pub fn proxy_mode(&self) -> ProxyMode {
        match self.proxy_index {
            0 => ProxyMode::None,
            1 => ProxyMode::System,
            i => {
                if let Some(proxy) = self.proxies.get(i.saturating_sub(2)) {
                    let url = proxy.url.trim();
                    if !url.is_empty() {
                        return ProxyMode::Custom(url.to_string());
                    }
                }
                ProxyMode::System
            }
        }
    }

    /// 同步目录：选中游戏的根目录 + `AddonPackages`。
    ///
    /// 用户添加的是游戏根目录（AddonPackages 的上一级）。如果用户习惯性地
    /// 把 AddonPackages 这一级也带上了，这里不会再拼一次。
    pub fn sync_root(&self) -> String {
        match self.selected_game() {
            Some(g) => addon_packages_of(&g.path).to_string_lossy().to_string(),
            None => self.sync_root.clone(),
        }
    }

    pub fn next_rule_id(&self) -> u64 {
        let mut id = self.rules.iter().map(|r| r.id).max().unwrap_or(0).wrapping_add(1);
        while self.rules.iter().any(|r| r.id == id) {
            id = id.wrapping_add(1);
        }
        id
    }

    /// 保存前把旧字段同步成选中游戏的路径，并修正越界的下标。
    pub fn normalize(&mut self) {
        self.thumb_cache_mb = self.thumb_cache_mb.clamp(
            crate::thumbs::MIN_CACHE_MB,
            crate::thumbs::MAX_CACHE_MB,
        );
        self.page_size = normalize_page_size(self.page_size);
        self.last_page = self.last_page.min(2);
        let wanted = default_preview_sections();
        let mut sections: Vec<String> = Vec::new();
        for key in &self.preview_sections {
            if wanted.contains(key) && !sections.contains(key) {
                sections.push(key.clone());
            }
        }
        for key in &wanted {
            if !sections.contains(key) {
                sections.push(key.clone());
            }
        }
        self.preview_sections = sections;
        // 旧配置缺少 id 时会读成 0。保留首次出现的编号，避免排序或统计时覆盖另一条规则。
        let mut seen = HashSet::new();
        for i in 0..self.rules.len() {
            if !seen.insert(self.rules[i].id) {
                self.rules[i].id = self.next_rule_id();
            }
        }
        let mut groups: Vec<String> = Vec::new();
        for rule in &self.rules {
            let group = rule.group.trim();
            if !group.is_empty() && !groups.iter().any(|g| g == group) {
                groups.push(group.to_string());
            }
        }
        let mut collapsed: Vec<String> = Vec::new();
        for name in &self.rule_groups_collapsed {
            let name = name.trim();
            if !name.is_empty()
                && groups.iter().any(|g| g == name)
                && !collapsed.iter().any(|c| c == name)
            {
                collapsed.push(name.to_string());
            }
        }
        self.rule_groups_collapsed = collapsed;
        if self.game_index >= self.games.len() {
            self.game_index = 0;
        }
        if self.proxy_index > 1 + self.proxies.len() {
            self.proxy_index = 1;
        }
        if self.selected_game().is_some() {
            self.sync_root = self.sync_root();
        } else {
            // 一个游戏都没有时不要退回旧路径，否则同步会写到用户以为已经删掉的位置。
            self.sync_root.clear();
        }
    }
}

/// 游戏根目录 -> 它的 AddonPackages 目录。
pub fn addon_packages_of(root: &str) -> PathBuf {
    let p = std::path::Path::new(root);
    if is_addon_packages(p) {
        p.to_path_buf()
    } else {
        p.join("AddonPackages")
    }
}

/// 旧配置里存的是 AddonPackages 本身；游戏路径存的是它的上一级。
pub fn game_root_of(path: &str) -> PathBuf {
    let p = std::path::Path::new(path);
    if is_addon_packages(p) {
        p.parent().map(|x| x.to_path_buf()).unwrap_or_else(|| p.to_path_buf())
    } else {
        p.to_path_buf()
    }
}

fn is_addon_packages(p: &std::path::Path) -> bool {
    p.file_name()
        .map(|n| n.to_string_lossy().eq_ignore_ascii_case("AddonPackages"))
        .unwrap_or(false)
}

fn path() -> PathBuf {
    crate::paths::data_dir().join("settings.json")
}

pub fn load() -> Settings {
    let p = path();
    let Ok(text) = std::fs::read_to_string(&p) else {
        return Settings::default();
    };
    let mut cfg: Settings = serde_json::from_str(&text).unwrap_or_default();
    // 注意：配置文件已经存在时不能再「补」一条 Default —— 用户可能刚刚
    // 主动删掉了所有游戏路径，补回来会让删除看起来没生效。
    // 旧配置只有 sync_root：迁移成一条游戏记录，名称用 Default。
    if cfg.games.is_empty() && !cfg.sync_root.trim().is_empty() {
        cfg.games.push(Game {
            name: "Default".to_string(),
            path: game_root_of(&cfg.sync_root).to_string_lossy().to_string(),
        });
        cfg.game_index = 0;
    }
    cfg.normalize();
    cfg
}

pub fn save(cfg: &Settings) {
    let path = path();
    let cfg = cfg.clone();
    crate::paths::write_async(path, move || match serde_json::to_string_pretty(&cfg) {
        Ok(text) => Some(text),
        Err(e) => {
            eprintln!("序列化设置失败: {e}");
            None
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn thumb_cache_defaults_to_256_mb_for_old_config() {
        let cfg: Settings = serde_json::from_str("{\"language\":\"system\"}").unwrap();
        assert_eq!(cfg.thumb_cache_mb, 256);
        assert_eq!(Settings::default().thumb_cache_mb, 256);
    }

    #[test]
    fn thumb_cache_is_clamped_to_supported_range() {
        let mut low = Settings {
            thumb_cache_mb: 1,
            ..Settings::default()
        };
        low.normalize();
        assert_eq!(low.thumb_cache_mb, crate::thumbs::MIN_CACHE_MB);

        let mut high = Settings {
            thumb_cache_mb: 999_999,
            ..Settings::default()
        };
        high.normalize();
        assert_eq!(high.thumb_cache_mb, crate::thumbs::MAX_CACHE_MB);
    }

    #[test]
    fn auto_dependencies_defaults_on_for_old_config() {
        let cfg: Settings = serde_json::from_str("{\"language\":\"system\"}").unwrap();
        assert!(cfg.auto_dependencies);
        assert!(Settings::default().auto_dependencies);
    }

    #[test]
    fn old_config_gets_rules_section() {
        let mut cfg = Settings {
            preview_sections: vec!["libs".into(), "presets".into()],
            ..Settings::default()
        };
        cfg.normalize();
        assert_eq!(
            cfg.preview_sections,
            vec!["libs".to_string(), "presets".to_string(), "rules".to_string()]
        );
        assert!(cfg.preview_rules_expanded);
    }

    #[test]
    fn rule_ids_remain_unique_with_missing_and_duplicate_values() {
        let mut cfg: Settings = serde_json::from_str(
            r#"{"rules":[{},{},{"id":1},{"id":1},{"id":18446744073709551615}]}"#,
        ).unwrap();
        cfg.normalize();
        let ids: Vec<_> = cfg.rules.iter().map(|rule| rule.id).collect();
        assert_eq!(ids, [0, 2, 1, 3, u64::MAX]);
        assert_eq!(cfg.next_rule_id(), 4);
    }

    #[test]
    fn addon_packages_is_appended_to_game_root() {
        let p = addon_packages_of("D:/Games/VaM");
        assert_eq!(p, PathBuf::from("D:/Games/VaM/AddonPackages"));
    }

    #[test]
    fn addon_packages_is_not_doubled() {
        let p = addon_packages_of("D:/Games/VaM/AddonPackages");
        assert_eq!(p, PathBuf::from("D:/Games/VaM/AddonPackages"));
        let p = addon_packages_of("D:/Games/VaM/addonpackages/");
        assert_eq!(p, PathBuf::from("D:/Games/VaM/addonpackages/"));
    }

    #[test]
    fn old_sync_root_migrates_to_game_root() {
        assert_eq!(
            game_root_of("D:/Games/VaM/AddonPackages"),
            PathBuf::from("D:/Games/VaM")
        );
        assert_eq!(game_root_of("D:/Games/VaM"), PathBuf::from("D:/Games/VaM"));
    }

    #[test]
    fn selected_game_drives_sync_root() {
        let mut s = Settings::default();
        s.games.push(Game {
            name: "A".into(),
            path: "D:/Games/A".into(),
        });
        s.games.push(Game {
            name: "B".into(),
            path: "E:/VaM".into(),
        });
        s.game_index = 1;
        assert_eq!(PathBuf::from(s.sync_root()), PathBuf::from("E:/VaM").join("AddonPackages"));
        s.normalize();
        assert_eq!(PathBuf::from(&s.sync_root), PathBuf::from("E:/VaM").join("AddonPackages"));
    }
}
