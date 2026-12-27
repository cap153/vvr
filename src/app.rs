//! 应用主体：库页面、预览页面、缩略图调度。

use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::mpsc::{channel, Receiver, Sender, TryRecvError};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use slint::{Model, ModelRc, VecModel};
use std::sync::atomic::{AtomicBool, Ordering};

use crate::cache::{self, UsnCheckpoint};
use crate::complete::{self, DownloadEvent, DownloadItem, MissingDep, ScanEvent};
use crate::usn;
use crate::i18n;
use crate::library::{self, Library};
use crate::link_sync;
use crate::duplicate;
use crate::orphan;
use crate::recycle;
use crate::presets::{self, PresetItem};
use crate::settings::{self, Settings};
use crate::thumbs::{Job, Pool, Scope};
use crate::var_pkg::{self, Preview, VarPackage};
use crate::watch::{self, WatchMsg};

slint::include_modules!();

/// 同一时间只允许一个同步任务。
static SYNCING: AtomicBool = AtomicBool::new(false);

#[derive(Clone, Copy, PartialEq)]
enum DialogKind {
    None,
    Add,
    Edit(usize),
    Delete(usize),
    AddGame,
    EditGame(usize),
    DeleteGame(usize),
    DeleteRule(u64),
    DeleteGroup,
    AddProxy,
    EditProxy(usize),
    DeleteProxy(usize),
}

/// 一次增量刷新的结果：只包含变动过的包，不为一个文件重扫整个库。
struct DeltaPatch {
    removed_files: Vec<PathBuf>,
    removed_prefixes: Vec<PathBuf>,
    scanned: Vec<(PathBuf, Vec<VarPackage>)>,
    changed: Vec<VarPackage>,
}

enum DeltaResult {
    Patch(DeltaPatch),
    RescanAll,
}

/// 一次完整扫描的产物：所有库合并后的包 + 这次之后各卷的 USN 位置。
struct ScanOutput {
    packages: Vec<VarPackage>,
    usn: Option<HashMap<String, UsnCheckpoint>>,
}

/// 后台扫描结果：全量扫描，或只扫一个新加入的库。
enum ScanJobResult {
    All(ScanOutput),
    Root(Vec<VarPackage>),
}

/// 当前扫描范围：用于库卡片在还没有结果时显示“扫描中”。
enum ScanScope {
    All,
    Root(PathBuf),
}

struct OrphanDeleteResult {
    deleted: Vec<PathBuf>,
    failed: Vec<(PathBuf, String)>,
}

struct OrphanMoveResult {
    moved: Vec<(PathBuf, PathBuf)>,
    failed: Vec<(PathBuf, String)>,
}

#[derive(Default)]
struct DuplicateState {
    open: bool,
    scanning: bool,
    deleting: bool,
    scan_rx: Option<Receiver<Vec<duplicate::DuplicateGroup>>>,
    delete_rx: Option<Receiver<OrphanDeleteResult>>,
    scan_scope: HashSet<PathBuf>,
    groups: Vec<duplicate::DuplicateGroup>,
    duplicate_keys: HashSet<String>,
    selection: HashSet<PathBuf>,
    base_selection: HashSet<PathBuf>,
    selected_dir: PathBuf,
    selected_lib: Option<usize>,
    expanded: HashSet<PathBuf>,
    search: String,
    page: usize,
    page_size: usize,
    visible_groups: Vec<usize>,
    sort_key: u8,
    sort_asc: bool,
    path_filter: HashMap<String, PathBuf>,
    filter_open: bool,
    filter_paths: Vec<PathBuf>,
    scroll_memo: HashMap<(String, usize), f32>,
    page_memo: HashMap<String, usize>,
    moving: bool,
    move_rx: Option<Receiver<OrphanMoveResult>>,
    move_open: bool,
    move_target: PathBuf,
    move_expanded: HashSet<PathBuf>,
    scan_failed: bool,
    delete_failed_count: usize,
    move_failed_count: usize,
}

#[derive(Default)]
struct OrphanState {
    open: bool,
    scanning: bool,
    deleting: bool,
    scan_rx: Option<Receiver<Vec<PathBuf>>>,
    delete_rx: Option<Receiver<OrphanDeleteResult>>,
    scan_scope: HashSet<PathBuf>,
    orphans: Vec<PathBuf>,
    orphan_keys: HashSet<String>,
    selection: HashSet<PathBuf>,
    selected_dir: PathBuf,
    selected_lib: Option<usize>,
    expanded: HashSet<PathBuf>,
    search: String,
    page: usize,
    page_size: usize,
    paths: Vec<PathBuf>,
    preset_deps: Vec<String>,
    preset_root: Option<PathBuf>,
    scroll_memo: HashMap<(String, usize), f32>,
    page_memo: HashMap<String, usize>,
    moving: bool,
    move_rx: Option<Receiver<OrphanMoveResult>>,
    move_open: bool,
    move_target: PathBuf,
    move_expanded: HashSet<PathBuf>,
    scan_failed: bool,
    delete_failed_count: usize,
    move_failed_count: usize,
}

#[derive(Default)]
struct CompleteState {
    open: bool,
    /// 0 空闲 / 1 扫描中 / 2 可下载 / 3 下载中 / 4 下载完成 / 5 扫描失败
    stage: u8,
    items: Vec<MissingDep>,
    path: String,
    path_expanded: HashSet<PathBuf>,
    scan_rx: Option<Receiver<ScanEvent>>,
    download_rx: Option<Receiver<DownloadEvent>>,
    cancel: Option<Arc<AtomicBool>>,
    scan_done: u32,
    bytes_done: u64,
    bytes_total: u64,
    files_done: u32,
    files_total: u32,
    error: String,
    any_downloaded: bool,
    temp_dir: String,
    clean_rx: Option<Receiver<Result<usize, String>>>,
    clean_check_rx: Option<Receiver<(Vec<String>, bool)>>,
    clean_check_again: bool,
    clean_roots: Vec<String>,
    clean_visible: bool,
}


/// 规则编辑弹窗的草稿；关闭弹窗后丢弃。
#[derive(Clone)]
struct RuleDraft {
    id: Option<u64>,
    name: String,
    group: String,
    conditions: Vec<settings::RuleCondition>,
    manual_vars: Vec<PathBuf>,
    new_kind: u8,
    path_open: Option<usize>,
    path_expanded: HashSet<PathBuf>,
}

struct State {
    /// 预览页模式：0 按需启动 / 1 依赖补全 / 2 孤儿包。
    preview_mode: u8,
    libs: Vec<Library>,
    all: Vec<VarPackage>,
    expanded: HashSet<PathBuf>,
    selected_dir: PathBuf,
    /// 当前选中的库目录属于哪个库（用于区分嵌套库的同路径节点）。
    selected_lib: Option<usize>,
    /// 刚添加、尚未点击过的库根；用于把左侧箭头/圆点标成淡绿色。
    new_libs: HashSet<String>,
    /// 刚添加的库；回到库页面时滚动到它的卡片。
    pending_lib_reveal: Option<String>,
    /// 卡片顺序对应的条目引用（库包用下标，预设用分类/条目下标）。
    visible: Vec<VisibleItem>,
    selection: HashSet<PathBuf>,
    /// 依赖补全模式自己的勾选，和按需启动互不影响。
    complete_selection: HashSet<PathBuf>,
    /// 孤儿包模式自己的勾选，和另外两个模式互不影响。
    orphan_selection: HashSet<PathBuf>,
    /// 重复包模式自己的勾选，和另外三个模式互不影响。
    duplicate_selection: HashSet<PathBuf>,
    /// 点击同步后算出来的依赖包（按大小写不敏感的路径去重），只用于画粉框。
    dep_paths: HashSet<String>,
    /// 每个「视图 + 页码」的卡片滚动位置，切换目录/预设分类后各自恢复。
    scroll_memo: HashMap<(String, usize), f32>,
    /// 每个视图上次停留的页码。
    card_page_memo: HashMap<String, usize>,
    /// 等卡片布局稳定后再应用到 ScrollView 的滚动位置。
    pending_scroll: Option<PendingScroll>,
    /// 库页面上次滚动位置。
    lib_scroll: f32,
    /// 设置页面上次滚动位置。
    settings_scroll: f32,
    /// 预览页侧边栏树的滚动位置与待恢复值。
    tree_scroll: f32,
    pending_tree_scroll: Option<PendingScrollY>,
    /// 启动后首次显示预览页时，把上次选中的目录滚进可视区。
    pending_tree_reveal: bool,
    tree_reveal_wait: u8,
    tree_reveal_settle: bool,
    pending_lib_scroll: Option<PendingScrollY>,
    lib_reveal_wait: u8,
    pending_settings_scroll: Option<PendingScrollY>,
    /// 预览页卡片/目录树模型是否需要重建。
    cards_dirty: bool,
    tree_stale: bool,
    /// 预览页搜索词 / 是否有有效搜索 / 当前完整命中。
    search_text: String,
    search_active: bool,
    search_hits: Vec<VisibleItem>,
    /// 进入搜索前的普通页页码；清空搜索后回到原页。
    search_return_page: Option<usize>,
    /// 勾选每变一次 +1：同步回来晚了也不要把旧粉框贴上去。
    selection_gen: u64,
    /// 设置页缩略图占用量的上次刷新时间。
    thumb_usage_at: Option<Instant>,
    /// 关于页/自动更新：发现的新版本内容与版本号。
    /// 关于对话框正文可用宽度与布局间距（由 Slint 实际布局回传）。
    about_width: f32,
    about_badge_inset: f32,
    about_table_gap: f32,
    update_items: Vec<crate::about::Item>,
    update_version: String,
    update_notice: String,
    /// 上次推给界面的下载状态（值没变时不重复写 Slint 属性）。
    update_dl_shown: (u8, u8, String),
    /// 上次推给顶部提示条的下载文案（按 5% 分档）。
    update_pill_shown: (bool, u8, String),
    thumb_usage_rx: Option<Receiver<u64>>,
    thumb_clear_rx: Option<Receiver<(Result<(), String>, u64)>>,
    /// 预览页当前页（0 起）；`visible` 始终保留完整筛选结果。
    card_page: usize,
    page: i32,
    cards: Rc<VecModel<VarCard>>,
    tree: Rc<VecModel<TreeRow>>,
    libs_model: Rc<VecModel<LibraryRow>>,
    games_model: Rc<VecModel<slint::SharedString>>,
    cache: HashMap<u64, slint::Image>,
    /// `cache` 的最近使用顺序；超过预算时先丢最久没用的图。
    cache_order: VecDeque<u64>,
    failed: HashSet<u64>,
    /// 低内存模式隐藏到托盘时已释放模型里的图片，重新显示时需要重建。
    models_released: bool,
    key_index: HashMap<u64, usize>,
    /// 每个库的封面图用的包 key -> 库下标（多个库可以用同一张封面）。
    cover_index: HashMap<u64, Vec<usize>>,
    /// 封面选择器：目标库固定，左侧只切换候选来源库。
    cover: CoverPickerState,
    cover_tree: Rc<VecModel<TreeRow>>,
    cover_options: Rc<VecModel<CoverOption>>,
    /// 封面候选图 key -> 当前页下标。
    cover_key_index: HashMap<u64, usize>,
    var_picker: VarPickerState,
    var_picker_tree: Rc<VecModel<TreeRow>>,
    var_picker_cards: Rc<VecModel<VarCard>>,
    /// VAR 选择器当前页缩略图 key -> 当前页下标。
    var_picker_key_index: HashMap<u64, usize>,
    orphan: OrphanState,
    orphan_tree: Rc<VecModel<TreeRow>>,
    orphan_cards: Rc<VecModel<VarCard>>,
    orphan_key_index: HashMap<u64, usize>,
    duplicate: DuplicateState,
    duplicate_tree: Rc<VecModel<TreeRow>>,
    duplicate_rows: Rc<VecModel<DuplicateRow>>,
    duplicate_key_index: HashMap<u64, usize>,
    scan_rx: Option<Receiver<(u64, ScanJobResult)>>,
    scan_gen: u64,
    scan_scope: Option<ScanScope>,
    usn: HashMap<String, UsnCheckpoint>,
    /// 扫描种子缓存（按 key）。只在扫描期间保留，完成后置空，不在内存里和 `all` 再存一份。
    pkg_cache: Option<Arc<HashMap<u64, VarPackage>>>,
    watchers: Option<watch::Watchers>,
    watch_tx: Sender<WatchMsg>,
    watch_rx: Receiver<WatchMsg>,
    watched_roots: Vec<PathBuf>,
    watched_preset_root: Option<PathBuf>,
    preset_watch_pending: bool,
    preset_watch_due: Option<Instant>,
    watch_pending: HashMap<PathBuf, bool>,
    watch_due: Option<Instant>,
    delta_rx: Option<Receiver<DeltaResult>>,
    sync_rx: Option<Receiver<SyncFinish>>,
    dialog: DialogKind,
    /// 预览页当前选中的预设分类（None = 正在看库目录）。
    preset_cat: Option<String>,
    /// 预览页当前选中的规则 id。
    active_rule: Option<u64>,
    /// 预览页当前选中的规则分组名。
    active_rule_group: Option<String>,
    /// 正在编辑的规则草稿。
    rule_draft: Option<RuleDraft>,
    /// 正在重命名的规则分组（旧组名）。
    group_edit: Option<String>,
    /// 已扫到的预设（按分类 key）；换游戏后整份作废。
    presets: HashMap<String, Vec<PresetItem>>,
    /// 已勾选的预设 `.vap` 路径。
    preset_selection: HashSet<PathBuf>,
    /// 依赖补全模式自己的预设勾选。
    complete_preset_selection: HashSet<PathBuf>,
    complete: CompleteState,
    /// 正在扫的分类：分类 key -> (扫描代, 分类 key, 结果)。
    preset_rx: HashMap<String, Receiver<(u64, String, Vec<PresetItem>)>>,
    /// 换游戏时 +1：迟到的旧结果直接丢掉。
    preset_gen: u64,
    /// 这批预设属于哪个游戏根目录。
    preset_game: String,
    /// 预设尚未加载时点击勾选，等扫描完成后要应用的批量勾选目标。
    /// (模式, 分类键, 是否全选)
    pending_preset_toggle: Option<(u8, String, bool)>,
    /// 侧栏分区标题拖动（只在拖动期间有值）。
    tree_drag: Option<TreeDrag>,
    /// 规则行拖动（只在拖动期间有值）。
    rule_drag: Option<RuleDrag>,
    /// 规则分组标题拖动（只在拖动期间有值）。
    rule_group_drag: Option<RuleGroupDrag>,
    /// 库根节点拖动（只在拖动期间有值）。
    library_drag: Option<RuleGroupDrag>,
    /// 拖完松手后的那次 clicked 要丢掉，否则会顺带切换展开状态。
    suppress_tree_click: Option<Instant>,
    /// 拖动期间模型被要求重建时先记下来，拖完再补一次。
    tree_dirty: bool,
    settings: Settings,
}

/// 缩略图内存缓存上限：当前各视图每页张数 + 固定余量。
const IMAGE_CACHE_EXTRA: usize = 64;

fn image_cache_limit(st: &State) -> usize {
    let page = (st.settings.page_size as usize)
        .max(st.cover.page_size)
        .max(st.var_picker.page_size)
        .max(1);
    page + IMAGE_CACHE_EXTRA
}

fn touch_image_cache(st: &mut State, key: u64) {
    if let Some(pos) = st.cache_order.iter().position(|k| *k == key) {
        st.cache_order.remove(pos);
    }
    st.cache_order.push_back(key);
}

fn cached_image(st: &mut State, key: u64) -> Option<slint::Image> {
    if st.settings.no_images {
        return None;
    }
    let img = st.cache.get(&key).cloned()?;
    touch_image_cache(st, key);
    Some(img)
}

fn trim_image_cache(st: &mut State) {
    let limit = image_cache_limit(st);
    while st.cache.len() > limit {
        let mut victim = None;
        for (i, key) in st.cache_order.iter().enumerate() {
            if !st.key_index.contains_key(key)
                && !st.cover_key_index.contains_key(key)
                && !st.var_picker_key_index.contains_key(key)
                && !st.duplicate_key_index.contains_key(key)
                && !st.cover_index.contains_key(key)
            {
                victim = Some(i);
                break;
            }
        }
        let Some(i) = victim else { break };
        if let Some(key) = st.cache_order.remove(i) {
            st.cache.remove(&key);
        }
    }
}

fn insert_cached_image(st: &mut State, key: u64, img: slint::Image) {
    st.cache.insert(key, img);
    touch_image_cache(st, key);
    trim_image_cache(st);
}

fn clear_image_cache(st: &mut State) {
    st.cache.clear();
    st.cache_order.clear();
}

/// 释放 Slint 模型行里持有的图片，避免清掉缓存后模型本身还留着整页位图。
fn release_model_images(st: &mut State) {
    st.cards_dirty = true;
    for i in 0..st.cards.row_count() {
        if let Some(mut card) = st.cards.row_data(i) {
            card.image = slint::Image::default();
            card.has_preview = false;
            st.cards.set_row_data(i, card);
        }
    }
    for i in 0..st.libs_model.row_count() {
        if let Some(mut row) = st.libs_model.row_data(i) {
            row.cover = slint::Image::default();
            row.has_cover = false;
            st.libs_model.set_row_data(i, row);
        }
    }
    for i in 0..st.cover_options.row_count() {
        if let Some(mut option) = st.cover_options.row_data(i) {
            option.image = slint::Image::default();
            option.has_preview = false;
            st.cover_options.set_row_data(i, option);
        }
    }
    for i in 0..st.var_picker_cards.row_count() {
        if let Some(mut card) = st.var_picker_cards.row_data(i) {
            card.image = slint::Image::default();
            card.has_preview = false;
            st.var_picker_cards.set_row_data(i, card);
        }
    }
    for i in 0..st.orphan_cards.row_count() {
        if let Some(mut card) = st.orphan_cards.row_data(i) {
            card.image = slint::Image::default();
            card.has_preview = false;
            st.orphan_cards.set_row_data(i, card);
        }
    }
    for i in 0..st.duplicate_rows.row_count() {
        if let Some(mut row) = st.duplicate_rows.row_data(i) {
            row.image = slint::Image::default();
            row.has_preview = false;
            st.duplicate_rows.set_row_data(i, row);
        }
    }
}

fn scan_cache(st: &mut State) -> Arc<HashMap<u64, VarPackage>> {
    if let Some(cache) = &st.pkg_cache {
        return cache.clone();
    }
    let map: HashMap<u64, VarPackage> = st.all.iter().map(|p| (p.key, p.clone())).collect();
    let cache = Arc::new(map);
    st.pkg_cache = Some(cache.clone());
    cache
}

/// 预览侧栏分区标题的一次拖动。
struct TreeDrag {
    from: usize,
    members: Vec<usize>,
    tops: Vec<f32>,
    start_y: f32,
    moved: bool,
}

struct RuleDrag {
    from: usize,
    start_y: f32,
    moved: bool,
    display: Vec<(u64, String)>,
}

struct RuleDrop {
    /// 让位动画的插入行：拖到分组标题上时是标题下一行。
    row: usize,
    /// 规则分区最后一个可见行的下一行，动画不越过分区。
    section_end: usize,
    group: String,
    /// 在完整规则显示顺序里的插入下标。
    index: usize,
}

/// 规则分组标题拖动：整组（标题 + 展开的规则）一起移动。
struct RuleGroupDrag {
    from: usize,
    members: Vec<usize>,
    tops: Vec<f32>,
    section_end: usize,
    start_y: f32,
    moved: bool,
}

struct SyncFinish {
    outcome: link_sync::Outcome,
    marks: HashSet<String>,
    selection_gen: u64,
}

/// 一次待执行的滚动位置恢复。`settle` 让它在卡片布局完成后的下一拍再生效。
struct PendingScroll {
    key: String,
    page: usize,
    y: f32,
    settle: bool,
}

struct PendingScrollY {
    y: f32,
    settle: bool,
}

/// 卡片/搜索命中的轻量引用，避免为每个条目再克隆一份路径。
#[derive(Clone, Copy, PartialEq, Eq)]
enum VisibleItem {
    Package(u32),
    Preset(u16, u32),
}

fn check_state_from_counts(selected: usize, total: usize) -> i32 {
    if total == 0 || selected == 0 {
        0
    } else if selected >= total {
        1
    } else {
        2
    }
}

fn preview_selection_target(st: &State, item: VisibleItem) -> Option<(bool, PathBuf)> {
    match item {
        VisibleItem::Package(i) => st
            .all
            .get(i as usize)
            .map(|p| (false, p.path.clone())),
        VisibleItem::Preset(cat, i) => {
            if st.preview_mode >= 2 {
                return None;
            }
            let cat = presets::CATEGORIES.get(cat as usize)?;
            st.presets
                .get(cat.key)?
                .get(i as usize)
                .map(|p| (true, p.vap.clone()))
        }
    }
}

fn preview_check_counts(st: &State, items: &[VisibleItem]) -> (usize, usize) {
    let vars = mode_vars(st);
    let presets = mode_presets(st);
    let mut total = 0usize;
    let mut selected = 0usize;
    for &item in items {
        let Some((preset, path)) = preview_selection_target(st, item) else {
            continue;
        };
        total += 1;
        if (preset && presets.contains(&path)) || (!preset && vars.contains(&path)) {
            selected += 1;
        }
    }
    (selected, total)
}

fn preview_check_states(st: &State) -> (i32, i32, usize, usize, usize, usize) {
    let source = if st.search_active {
        &st.search_hits
    } else {
        &st.visible
    };
    let page_size = st.settings.page_size.max(1) as usize;
    let start = st.card_page.saturating_mul(page_size);
    let page_items = if start < source.len() {
        let end = (start + page_size).min(source.len());
        &source[start..end]
    } else {
        &[]
    };
    let (page_selected, page_total) = preview_check_counts(st, page_items);
    let page_check = check_state_from_counts(page_selected, page_total);
    let (search_selected, search_total) = if st.search_active {
        preview_check_counts(st, &st.search_hits)
    } else {
        (0, 0)
    };
    let search_check = if st.search_active {
        check_state_from_counts(search_selected, search_total)
    } else {
        0
    };
    (
        page_check,
        search_check,
        page_selected,
        page_total,
        search_selected,
        search_total,
    )
}

fn var_picker_check_counts(st: &State, indices: &[u32]) -> (usize, usize) {
    let mut total = 0usize;
    let mut selected = 0usize;
    for &pi in indices {
        let Some(p) = st.all.get(pi as usize) else {
            continue;
        };
        total += 1;
        if st.var_picker.selection.contains(&p.path) {
            selected += 1;
        }
    }
    (selected, total)
}

fn visible_item_path(st: &State, item: VisibleItem) -> Option<&Path> {
    match item {
        VisibleItem::Package(i) => st.all.get(i as usize).map(|p| p.path.as_path()),
        VisibleItem::Preset(cat, i) => {
            let cat = presets::CATEGORIES.get(cat as usize)?;
            st.presets
                .get(cat.key)?
                .get(i as usize)
                .map(|p| p.vap.as_path())
        }
    }
}

fn visible_item_name(st: &State, item: VisibleItem) -> Option<&str> {
    match item {
        VisibleItem::Package(i) => st.all.get(i as usize).map(|p| p.package.as_str()),
        VisibleItem::Preset(cat, i) => {
            let cat = presets::CATEGORIES.get(cat as usize)?;
            st.presets
                .get(cat.key)?
                .get(i as usize)
                .map(|p| p.name.as_str())
        }
    }
}

/// 封面选择器的一次会话。
struct CoverPickerState {
    open: bool,
    /// 要设置封面的库下标（打开后固定）。
    target: usize,
    /// 当前浏览候选图的目录（默认是目标库根）。
    selected_dir: PathBuf,
    /// 封面选择器目录树的展开状态（默认全部折叠）。
    expanded: HashSet<PathBuf>,
    page: usize,
    page_size: usize,
    /// 当前目录及子目录的全部候选包在 `all` 里的下标，已按修改时间排序。
    paths: Vec<u32>,
    /// 「来源 + 页码」的滚动位置。
    scroll_memo: HashMap<(String, usize), f32>,
    /// 每个来源上次停留的页码。
    page_memo: HashMap<String, usize>,
}

/// 规则弹窗里的 VAR 包多选器；选择只在确认后写回规则草稿。
#[derive(Default)]
struct VarPickerState {
    open: bool,
    selection: HashSet<PathBuf>,
    selected_dir: PathBuf,
    selected_lib: Option<usize>,
    expanded: HashSet<PathBuf>,
    expanded_seeded: bool,
    search: String,
    page: usize,
    page_size: usize,
    /// 当前搜索条件下的完整结果在 `all` 里的下标。
    paths: Vec<u32>,
    /// 「视图 + 页码」的滚动位置。
    scroll_memo: HashMap<(String, usize), f32>,
    /// 每个视图上次停留的页码。
    page_memo: HashMap<String, usize>,
}

struct App {
    ui: MainWindow,
    st: RefCell<State>,
    pool: Pool,
}

thread_local! {
    static TRAY_UI: RefCell<Option<slint::Weak<MainWindow>>> = const { RefCell::new(None) };
    static APP: RefCell<Option<Rc<App>>> = const { RefCell::new(None) };
}

static TRAY_ENABLED: AtomicBool = AtomicBool::new(false);
static LOW_MEMORY: AtomicBool = AtomicBool::new(true);
/// 主窗口是否已经显示过；`--background` 启动时首次点托盘需要补一次居中与置前。
static WINDOW_SHOWN: AtomicBool = AtomicBool::new(false);

/// 更新检查是否在跑。
static UPDATE_CHECKING: AtomicBool = AtomicBool::new(false);
const UPDATE_DL_IDLE: u8 = 0;
const UPDATE_DL_RUNNING: u8 = 1;
const UPDATE_DL_READY: u8 = 2;

struct UpdateDownload {
    state: u8,
    pct: u8,
    version: String,
    path: Option<PathBuf>,
}

static UPDATE_DL: Mutex<UpdateDownload> = Mutex::new(UpdateDownload {
    state: UPDATE_DL_IDLE,
    pct: 0,
    version: String::new(),
    path: None,
});

/// 已经点过「立即重启」，替换/重启只做一次。
static UPDATE_RESTARTING: AtomicBool = AtomicBool::new(false);
/// 新版是否已经躺到 exe 的位置上（下载完就换了，不等用户点按钮）。
static UPDATE_APPLIED: AtomicBool = AtomicBool::new(false);
/// 串行化「换 exe」：下载线程自动换版与用户点「立即重启」可能同时走到这里。
static UPDATE_INSTALL: Mutex<()> = Mutex::new(());

fn trim_working_set() {
    #[cfg(windows)]
    unsafe {
        use windows_sys::Win32::System::Threading::{GetCurrentProcess, SetProcessWorkingSetSize};
        let _ = SetProcessWorkingSetSize(GetCurrentProcess(), usize::MAX, usize::MAX);
    }
}

/// 托盘点击后回到事件循环线程：显示、置前并恢复主窗口。
pub fn wake_from_tray() {
    let weak = TRAY_UI.with(|slot| slot.borrow().clone());
    if let Some(ui) = weak.and_then(|w| w.upgrade()) {
        let first_show = !WINDOW_SHOWN.load(Ordering::Acquire);
        if ui.show().is_ok() && first_show {
            WINDOW_SHOWN.store(true, Ordering::Release);
            fit_window(&ui);
        }
        if let Some(app) = current_app() {
            app.restore_after_tray();
        }
        focus_window(&ui);
        ui.window().request_redraw();
    }
}

fn current_app() -> Option<Rc<App>> {
    APP.with(|slot| slot.borrow().clone())
}

fn bind_ipc_server() -> bool {
    crate::daemon::spawn_server(|| {
        let _ = slint::invoke_from_event_loop(wake_from_tray);
    })
}

pub fn run() {
    crate::tray::init_process_theme();
    #[cfg(debug_assertions)]
    eprintln!("data dir: {}", crate::paths::data_dir().display());

    let args: Vec<String> = std::env::args().skip(1).collect();
    let await_pipe = args.iter().any(|a| a == "--await-pipe");
    let background = args.iter().any(|a| a == "--background");
    let await_pid: Option<u32> = args
        .iter()
        .position(|a| a == "--await-pid")
        .and_then(|i| args.get(i + 1))
        .and_then(|v| v.parse().ok());

    // ---- 单实例：已存在实例则唤醒它后退出 ----
    // `--background` 静默启动不唤醒已有窗口；它是更新后交接出来的常驻新实例。
    crate::daemon::hand_over_foreground();
    if !await_pipe && !background && crate::daemon::try_wake() {
        return;
    }
    let mut bound = false;
    if await_pipe {
        let marker = crate::daemon::restart_marker_path();
        if let Some(parent) = marker.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if let Err(e) = std::fs::write(&marker, std::process::id().to_string()) {
            eprintln!("--await-pipe: 写交接标记失败 {e}");
        }
        if let Some(pid) = await_pid
            && !crate::daemon::wait_for_pid_exit(pid, Duration::from_secs(3))
        {
            eprintln!("--await-pipe: 老进程 pid={pid} 3 秒内没退出");
        }
        for _ in 0..30 {
            bound = bind_ipc_server();
            if bound {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    } else {
        bound = bind_ipc_server();
    }
    if !bound {
        if background && !await_pipe {
            return;
        }
        for _ in 0..15 {
            std::thread::sleep(Duration::from_millis(100));
            if crate::daemon::try_wake() {
                return;
            }
        }
        eprintln!("单实例管道绑定失败，继续独立运行");
    }

    spawn_stale_exe_cleanup();

    let libs = library::load();
    let cfg = settings::load();
    crate::thumbs::set_budget_bytes(cfg.thumb_cache_mb as u64 * 1024 * 1024);
    let initial_selection = load_selection(&cfg);
    let initial_preset_selection = load_preset_selection(&cfg);
    let initial_complete_selection = load_complete_selection(&cfg);
    let initial_complete_preset_selection = load_complete_preset_selection(&cfg);
    let initial_orphan_selection = load_orphan_selection(&cfg);
    let initial_duplicate_selection = load_duplicate_selection(&cfg);
    let initial_complete_path = cfg.complete_download_path.clone();
    let initial_dep_paths = load_dep_paths(&cfg);
    let initial_page = cfg.last_page.min(2) as i32;
    let initial_dir = PathBuf::from(&cfg.last_dir);
    let (initial_preset_cat, initial_active_rule, initial_active_rule_group) =
        preview_view_from_settings(&cfg);
    let initial_expanded: HashSet<PathBuf> = cfg
        .expanded_dirs
        .iter()
        .filter(|p| !p.is_empty())
        .map(PathBuf::from)
        .collect();
    let initial_cache = if libs.is_empty() {
        None
    } else {
        Some(cache::load())
    };
    let initial_all = initial_cache
        .as_ref()
        .map(|cache| {
            let mut packages: Vec<VarPackage> = cache
                .values()
                .filter(|p| libs.iter().any(|lib| under(&p.path, &lib.path)))
                .cloned()
                .map(|mut p| {
                    p.ensure_pinyin();
                    p
                })
                .collect();
            packages.sort_by(|a, b| a.path.cmp(&b.path));
            packages
        })
        .unwrap_or_default();
    let pkg_cache = initial_cache.map(Arc::new);
    let usn_checkpoints = cache::load_usn();
    let (watch_tx, watch_rx) = channel();

    let cards = Rc::new(VecModel::<VarCard>::default());
    let tree = Rc::new(VecModel::<TreeRow>::default());
    let lib_rows = Rc::new(VecModel::<LibraryRow>::default());
    let game_rows = Rc::new(VecModel::<slint::SharedString>::default());
    let cover_tree = Rc::new(VecModel::<TreeRow>::default());
    let cover_options = Rc::new(VecModel::<CoverOption>::default());
    let var_picker_tree = Rc::new(VecModel::<TreeRow>::default());
    let var_picker_cards = Rc::new(VecModel::<VarCard>::default());
    let orphan_tree = Rc::new(VecModel::<TreeRow>::default());
    let orphan_cards = Rc::new(VecModel::<VarCard>::default());
    let duplicate_tree = Rc::new(VecModel::<TreeRow>::default());
    let duplicate_rows = Rc::new(VecModel::<DuplicateRow>::default());

    let ui = MainWindow::new().expect("创建窗口失败");
    ui.global::<I18n>()
        .set_lang(i18n::resolve(&cfg.language).into());
    ui.set_language_index(i18n::index_of(&cfg.language));
    ui.set_sidebar_width(
        cfg.sidebar_width
            .clamp(ui.get_sidebar_min_width(), ui.get_sidebar_max_width()),
    );
    ui.set_close_after_launch(cfg.close_after_launch);
    ui.set_auto_dependencies(cfg.auto_dependencies);
    ui.set_tray_icon(cfg.tray_icon);
    ui.set_no_images(cfg.no_images);
    ui.set_low_memory(cfg.low_memory_mode);
    ui.set_auto_check_updates(cfg.check_updates);
    ui.set_thumb_cache_mb(cfg.thumb_cache_mb as i32);
    ui.set_page_size(cfg.page_size as i32);
    ui.set_cards(ModelRc::from(cards.clone()));
    ui.set_tree(ModelRc::from(tree.clone()));
    ui.set_libraries(ModelRc::from(lib_rows.clone()));
    ui.set_game_names(ModelRc::from(game_rows.clone()));
    ui.set_cover_tree(ModelRc::from(cover_tree.clone()));
    ui.set_cover_options(ModelRc::from(cover_options.clone()));
    ui.set_cover_page_size(cfg.page_size as i32);
    ui.set_var_picker_tree(ModelRc::from(var_picker_tree.clone()));
    ui.set_var_picker_cards(ModelRc::from(var_picker_cards.clone()));
    ui.set_var_picker_page_size(cfg.page_size as i32);
    ui.set_orphan_tree(ModelRc::from(orphan_tree.clone()));
    ui.set_orphan_cards(ModelRc::from(orphan_cards.clone()));
    ui.set_orphan_page_size(cfg.page_size as i32);
    ui.set_duplicate_tree(ModelRc::from(duplicate_tree.clone()));
    ui.set_duplicate_rows(ModelRc::from(duplicate_rows.clone()));
    ui.set_duplicate_page_size(cfg.page_size as i32);
    ui.set_game_index(cfg.game_index as i32);

    // 鼠标左键按下状态：Slint 的 TextInput 拖选时会抓住鼠标，单行输入框的
    // “拖选贴边持续滚动”只能靠外部回填这个状态。
    {
        use slint::winit_030::winit::event::{ElementState, MouseButton, WindowEvent};
        use slint::winit_030::{EventResult, WinitWindowAccessor};
        let ui_weak = ui.as_weak();
        ui.window().on_winit_window_event(move |_, event| {
            match event {
                WindowEvent::MouseInput {
                    state,
                    button,
                    ..
                } if *button == MouseButton::Left => {
                    if let Some(ui) = ui_weak.upgrade() {
                        ui.set_mouse_left_pressed(matches!(state, ElementState::Pressed));
                    }
                }
                WindowEvent::Focused(false) => {
                    if let Some(ui) = ui_weak.upgrade() {
                        ui.set_mouse_left_pressed(false);
                        ui.invoke_clear_name_tip();
                    }
                }
                _ => {}
            }
            EventResult::Propagate
        });
    }

    let app = Rc::new(App {
        ui,
        st: RefCell::new(State {
            preview_mode: 0,
            libs,
            all: initial_all,
            expanded: initial_expanded,
            selected_dir: initial_dir,
            selected_lib: None,
            new_libs: HashSet::new(),
            pending_lib_reveal: None,
            visible: Vec::new(),
            selection: initial_selection,
            complete_selection: initial_complete_selection,
            orphan_selection: initial_orphan_selection,
            duplicate_selection: initial_duplicate_selection,
            dep_paths: initial_dep_paths,
            scroll_memo: HashMap::new(),
            card_page_memo: HashMap::new(),
            pending_scroll: None,
            lib_scroll: 0.0,
            settings_scroll: 0.0,
            tree_scroll: 0.0,
            pending_tree_scroll: None,
            pending_tree_reveal: true,
            tree_reveal_wait: 3,
            tree_reveal_settle: false,
            pending_lib_scroll: None,
            lib_reveal_wait: 0,
            pending_settings_scroll: None,
            cards_dirty: true,
            tree_stale: true,
            search_text: String::new(),
            search_active: false,
            search_hits: Vec::new(),
            search_return_page: None,
            selection_gen: 0,
            thumb_usage_at: None,
            thumb_usage_rx: None,
            thumb_clear_rx: None,
            card_page: 0,
            page: initial_page,
            cards,
            tree,
            libs_model: lib_rows,
            games_model: game_rows,
            cache: HashMap::new(),
            cache_order: VecDeque::new(),
            about_width: 0.0,
            about_badge_inset: 0.0,
            about_table_gap: 0.0,
            update_items: Vec::new(),
            update_version: String::new(),
            update_notice: String::new(),
            update_dl_shown: (UPDATE_DL_IDLE, 0, String::new()),
            update_pill_shown: (false, 255, String::new()),
            failed: HashSet::new(),
            models_released: false,
            key_index: HashMap::new(),
            cover_index: HashMap::new(),
            cover: CoverPickerState {
                open: false,
                target: 0,
                selected_dir: PathBuf::new(),
                expanded: HashSet::new(),
                page: 0,
                page_size: cfg.page_size.max(1) as usize,
                paths: Vec::new(),
                scroll_memo: HashMap::new(),
                page_memo: HashMap::new(),
            },
            cover_tree,
            cover_options,
            cover_key_index: HashMap::new(),
            var_picker: VarPickerState {
                page_size: cfg.page_size.max(1) as usize,
                ..VarPickerState::default()
            },
            var_picker_tree,
            var_picker_cards,
            var_picker_key_index: HashMap::new(),
            orphan: OrphanState {
                page_size: cfg.page_size.max(1) as usize,
                ..OrphanState::default()
            },
            orphan_tree,
            orphan_cards,
            orphan_key_index: HashMap::new(),
            duplicate: DuplicateState {
                page_size: cfg.page_size.max(1) as usize,
                sort_key: 2,
                sort_asc: true,
                ..DuplicateState::default()
            },
            duplicate_tree,
            duplicate_rows,
            duplicate_key_index: HashMap::new(),
            scan_rx: None,
            scan_gen: 0,
            scan_scope: None,
            pkg_cache,
            usn: usn_checkpoints,
            watchers: None,
            watch_tx,
            watch_rx,
            watched_roots: Vec::new(),
            watched_preset_root: None,
            preset_watch_pending: false,
            preset_watch_due: None,
            watch_pending: HashMap::new(),
            watch_due: None,
            delta_rx: None,
            sync_rx: None,
            dialog: DialogKind::None,
            preset_cat: initial_preset_cat,
            active_rule: initial_active_rule,
            active_rule_group: initial_active_rule_group,
            rule_draft: None,
            group_edit: None,
            presets: HashMap::new(),
            preset_selection: initial_preset_selection,
            complete_preset_selection: initial_complete_preset_selection,
            complete: CompleteState {
                path: initial_complete_path,
                ..CompleteState::default()
            },
            preset_rx: HashMap::new(),
            preset_gen: 0,
            preset_game: String::new(),
            pending_preset_toggle: None,
            tree_drag: None,
            rule_drag: None,
            rule_group_drag: None,
            library_drag: None,
            suppress_tree_click: None,
            tree_dirty: false,
            settings: cfg,
        }),
        pool: Pool::new(),
    });

    APP.with(|slot| *slot.borrow_mut() = Some(app.clone()));
    TRAY_UI.with(|slot| *slot.borrow_mut() = Some(app.ui.as_weak()));
    {
        let st = app.st.borrow();
        TRAY_ENABLED.store(st.settings.tray_icon, Ordering::Release);
        LOW_MEMORY.store(st.settings.low_memory_mode, Ordering::Release);
    }
    let close_app = Rc::downgrade(&app);
    app.ui.window().on_close_requested(move || {
        if TRAY_ENABLED.load(Ordering::Acquire) {
            if let Some(app) = close_app.upgrade() {
                // 新版已经下好并换到 exe 位置：关到托盘时走静默交接，
                // 用 `--background` 拉起新版常驻托盘，下次点托盘就是新版。
                if app.update_ready() {
                    app.restart_into_update(true);
                    return slint::CloseRequestResponse::HideWindow;
                }
                if LOW_MEMORY.load(Ordering::Acquire) {
                    app.release_for_tray();
                }
            }
            slint::CloseRequestResponse::HideWindow
        } else {
            let _ = slint::quit_event_loop();
            slint::CloseRequestResponse::HideWindow
        }
    });
    app.wire();
    app.ui.set_page(initial_page);
    app.rebuild_libraries();
    app.rebuild_games();
    app.rebuild_proxies();
    // 恢复上次页面时可能不会经过预览页的重建，先把已保存的勾选数量同步到底栏。
    app.sync_selection_counts(&app.st.borrow());
    app.ensure_selection();
    app.rebuild_tree();
    app.scan_all_presets();
    if initial_page == 1 {
        app.rebuild_cards();
    } else if initial_page == 2 {
        app.refresh_thumb_cache_usage();
    }
    if !app.st.borrow().libs.is_empty() {
        app.start_scan_all(false);
    }
    app.restart_watchers();
    crate::thumbs::init_disk_cache();

    // 在窗口创建前就写入目标尺寸和位置，避免先以默认大小出现在左上角。
    prepare_window(&app.ui);
    if !background {
        app.ui.show().expect("显示窗口失败");
        WINDOW_SHOWN.store(true, Ordering::Release);
    }
    let tray_visible = app.st.borrow().settings.tray_icon;
    crate::tray::set_visible(tray_visible);
    // 立刻按 75% 居中一次，避免先看到默认大小再跳；延迟那一拍仍保留，
    // 用来兜住 winit 在窗口 map 后再次应用尺寸/位置的情况。
    if !background {
        fit_window(&app.ui);
    }
    app.restore_update_cache();

    // 启动 10 秒后后台查一次新版本（失败静默、不重试）。
    if app.st.borrow().settings.check_updates {
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(10));
            let _ = slint::invoke_from_event_loop(|| {
                if let Some(app) = current_app()
                    && app.st.borrow().settings.check_updates
                {
                    app.spawn_update_check(false);
                }
            });
        });
    }

    // 窗口 map 之后 winit 还会应用一次尺寸/位置，延迟一拍再做 DPI 修正。
    if !background {
        let fit_ui = app.ui.as_weak();
        let fit_timer = slint::Timer::default();
        fit_timer.start(
            slint::TimerMode::SingleShot,
            Duration::from_millis(200),
            move || {
                if let Some(ui) = fit_ui.upgrade() {
                    fit_window(&ui);
                }
            },
        );
    }

    let tick = app.clone();
    let timer = slint::Timer::default();
    timer.start(
        slint::TimerMode::Repeated,
        Duration::from_millis(60),
        move || tick.poll(),
    );

    slint::run_event_loop_until_quit().expect("事件循环异常");
    crate::paths::flush_async_writes();
    cache::flush();
}

const WINDOW_SCREEN_FRACTION: f32 = 0.75;
const DRAG_THRESHOLD: f32 = 4.0;

/// 在窗口创建前，按鼠标所在显示器的工作区写入初始尺寸和居中位置。
/// 否则 winit 会先以默认大小把窗口映射到左上角，再由 fit_window 跳到 75%。
#[cfg(windows)]
fn prepare_window(ui: &MainWindow) {
    use windows_sys::Win32::Foundation::{POINT, RECT};
    use windows_sys::Win32::Graphics::Gdi::{
        GetMonitorInfoW, MONITORINFO, MONITOR_DEFAULTTONEAREST, MonitorFromPoint,
    };
    use windows_sys::Win32::UI::HiDpi::{
        AdjustWindowRectExForDpi, GetDpiForMonitor, GetDpiForSystem, MDT_EFFECTIVE_DPI,
    };
    use windows_sys::Win32::UI::WindowsAndMessaging::{GetCursorPos, WS_OVERLAPPEDWINDOW};

    let mut point = POINT { x: 0, y: 0 };
    let mut info: MONITORINFO = unsafe { std::mem::zeroed() };
    info.cbSize = std::mem::size_of::<MONITORINFO>() as u32;
    let ok = unsafe { GetCursorPos(&mut point) != 0 };
    if !ok {
        return;
    }
    let monitor = unsafe { MonitorFromPoint(point, MONITOR_DEFAULTTONEAREST) };
    if unsafe { GetMonitorInfoW(monitor, &mut info) } == 0 {
        return;
    }

    let work = info.rcWork;
    let aw = (work.right - work.left) as f32;
    let ah = (work.bottom - work.top) as f32;
    let monitor_w = (info.rcMonitor.right - info.rcMonitor.left) as f32;
    let monitor_h = (info.rcMonitor.bottom - info.rcMonitor.top) as f32;
    // 与 fit_window 使用同一目标：75% 显示器，并受工作区限制。
    let target_w = (monitor_w * WINDOW_SCREEN_FRACTION).min(aw);
    let target_h = (monitor_h * WINDOW_SCREEN_FRACTION).min(ah);

    // Slint 的 set_size 是客户区，fit_window 调整的是外框；先扣掉标题栏和边框。
    let mut dpi_x = 0u32;
    let mut dpi_y = 0u32;
    let dpi = if unsafe { GetDpiForMonitor(monitor, MDT_EFFECTIVE_DPI, &mut dpi_x, &mut dpi_y) } == 0
        && dpi_x > 0
    {
        dpi_x
    } else {
        unsafe { GetDpiForSystem() }
    };
    let mut frame = RECT {
        left: 0,
        top: 0,
        right: 0,
        bottom: 0,
    };
    let has_frame =
        unsafe { AdjustWindowRectExForDpi(&mut frame, WS_OVERLAPPEDWINDOW, 0, 0, dpi) } != 0;
    let (frame_w, frame_h) = if has_frame {
        (
            (frame.right - frame.left) as f32,
            (frame.bottom - frame.top) as f32,
        )
    } else {
        (0.0, 0.0)
    };
    let inner_w = (target_w - frame_w).max(1.0) as i32;
    let inner_h = (target_h - frame_h).max(1.0) as i32;
    let x = work.left + ((aw - target_w) / 2.0) as i32;
    let y = work.top + ((ah - target_h) / 2.0) as i32;
    ui.window()
        .set_size(slint::PhysicalSize::new(inner_w as u32, inner_h as u32));
    ui.window()
        .set_position(slint::PhysicalPosition::new(x, y));
}

#[cfg(not(windows))]
fn prepare_window(_ui: &MainWindow) {}

#[cfg(windows)]
fn focus_window(ui: &MainWindow) {
    focus_window_attempt(ui, 0);
}

#[cfg(not(windows))]
fn focus_window(_ui: &MainWindow) {}

#[cfg(windows)]
fn activate_window(ui: &MainWindow) -> bool {
    use raw_window_handle::{HasWindowHandle, RawWindowHandle};
    use slint::winit_030::WinitWindowAccessor;
    use windows_sys::Win32::UI::WindowsAndMessaging::{
        BringWindowToTop, GetForegroundWindow, GetWindowThreadProcessId, IsIconic, IsWindowVisible,
        SetForegroundWindow, ShowWindow, ShowWindowAsync, SW_RESTORE, SW_SHOW,
    };

    let mut activated = false;
    ui.window().with_winit_window(|w| {
        let Ok(handle) = w.window_handle() else {
            return;
        };
        let RawWindowHandle::Win32(win) = handle.as_raw() else {
            return;
        };
        let hwnd = win.hwnd.get() as windows_sys::Win32::Foundation::HWND;
        unsafe {
            let was_iconic = IsIconic(hwnd) != 0;
            if was_iconic {
                ShowWindow(hwnd, SW_RESTORE);
            } else if IsWindowVisible(hwnd) == 0 {
                ShowWindow(hwnd, SW_SHOW);
            }
            let mut set_ok = SetForegroundWindow(hwnd) != 0;
            if !set_ok {
                let foreground = GetForegroundWindow();
                let foreground_thread =
                    GetWindowThreadProcessId(foreground, std::ptr::null_mut());
                let self_thread = windows_sys::Win32::System::Threading::GetCurrentThreadId();
                if foreground_thread != 0 && foreground_thread != self_thread {
                    let attached = windows_sys::Win32::System::Threading::AttachThreadInput(
                        self_thread,
                        foreground_thread,
                        1,
                    ) != 0;
                    if attached {
                        BringWindowToTop(hwnd);
                        set_ok = SetForegroundWindow(hwnd) != 0;
                        let _ = windows_sys::Win32::System::Threading::AttachThreadInput(
                            self_thread,
                            foreground_thread,
                            0,
                        );
                    }
                }
            }
            if IsIconic(hwnd) != 0 {
                ShowWindowAsync(hwnd, SW_RESTORE);
            }
            activated = set_ok || GetForegroundWindow() == hwnd;
        }
    });
    activated
}

#[cfg(windows)]
fn focus_window_attempt(ui: &MainWindow, attempt: u32) {
    if activate_window(ui) {
        return;
    }
    if attempt >= 30 {
        return;
    }
    let weak = ui.as_weak();
    slint::Timer::single_shot(Duration::from_millis(50), move || {
        if let Some(ui) = weak.upgrade() {
            focus_window_attempt(&ui, attempt + 1);
        }
    });
}

/// 按窗口所在显示器的可用区域修正尺寸并居中（全部用物理像素，
/// 绕开 Slint 逻辑坐标在高 DPI 下的换算偏差）。
#[cfg(windows)]
fn fit_window(ui: &MainWindow) {
    use raw_window_handle::{HasWindowHandle, RawWindowHandle};
    use slint::winit_030::{winit, WinitWindowAccessor};
    use windows_sys::Win32::Graphics::Gdi::{
        GetMonitorInfoW, MonitorFromWindow, MONITORINFO, MONITOR_DEFAULTTONEAREST,
    };
    use windows_sys::Win32::UI::WindowsAndMessaging::{
        GetWindowRect, SetWindowPos, SWP_NOACTIVATE, SWP_NOZORDER,
    };

    ui.window().with_winit_window(|w: &winit::window::Window| unsafe {
        let Ok(handle) = w.window_handle() else { return };
        let RawWindowHandle::Win32(h) = handle.as_raw() else {
            return;
        };
        let hwnd = h.hwnd.get() as *mut std::ffi::c_void;

        let mut mi: MONITORINFO = std::mem::zeroed();
        mi.cbSize = std::mem::size_of::<MONITORINFO>() as u32;
        if GetMonitorInfoW(MonitorFromWindow(hwnd, MONITOR_DEFAULTTONEAREST), &mut mi) == 0 {
            return;
        }
        let work = mi.rcWork;
        let aw = (work.right - work.left) as f32;
        let ah = (work.bottom - work.top) as f32;

        let dpi = windows_sys::Win32::UI::HiDpi::GetDpiForWindow(hwnd) as f32;
        let scale = if dpi > 0.0 { dpi / 96.0 } else { 1.0 };
        let screen_w = (mi.rcMonitor.right - mi.rcMonitor.left) as f32 / scale;
        let screen_h = (mi.rcMonitor.bottom - mi.rcMonitor.top) as f32 / scale;

        // 启动时外框占屏幕 75%，然后按真实外框居中。
        let want_w = (screen_w * WINDOW_SCREEN_FRACTION * scale).min(aw);
        let want_h = (screen_h * WINDOW_SCREEN_FRACTION * scale).min(ah);
        SetWindowPos(
            hwnd,
            std::ptr::null_mut(),
            0,
            0,
            want_w as i32,
            want_h as i32,
            SWP_NOZORDER | SWP_NOACTIVATE,
        );

        let mut rect: windows_sys::Win32::Foundation::RECT = std::mem::zeroed();
        if GetWindowRect(hwnd, &mut rect) == 0 {
            return;
        }
        let w0 = (rect.right - rect.left) as f32;
        let h0 = (rect.bottom - rect.top) as f32;
        let x = work.left as f32 + ((aw - w0) / 2.0).max(0.0);
        let y = work.top as f32 + ((ah - h0) / 2.0).max(0.0);
        SetWindowPos(
            hwnd,
            std::ptr::null_mut(),
            x as i32,
            y as i32,
            w0 as i32,
            h0 as i32,
            SWP_NOZORDER | SWP_NOACTIVATE,
        );
    });
}

#[cfg(not(windows))]
fn fit_window(_ui: &MainWindow) {}

impl App {
    /// 低内存模式隐藏到托盘：取消未完成的缩略图任务，并释放模型行里持有的图片。
    fn release_for_tray(self: &Rc<Self>) {
        self.pool.cancel_all();
        {
            let mut st = self.st.borrow_mut();
            if st.page == 1 {
                save_cards_scroll(&self.ui, &mut st);
                st.tree_scroll = st
                    .pending_tree_scroll
                    .take()
                    .map(|p| p.y)
                    .unwrap_or_else(|| self.ui.get_tree_scroll_pos().max(0.0));
                st.pending_scroll = None;
            } else if st.page == 0 {
                st.lib_scroll = st
                    .pending_lib_scroll
                    .take()
                    .map(|p| p.y)
                    .unwrap_or_else(|| self.ui.get_library_scroll_pos().max(0.0));
            } else if st.page == 2 {
                st.settings_scroll = st
                    .pending_settings_scroll
                    .take()
                    .map(|p| p.y)
                    .unwrap_or_else(|| self.ui.get_settings_scroll_pos().max(0.0));
            }
            release_model_images(&mut st);
            clear_image_cache(&mut st);
            st.models_released = true;
        }
        trim_working_set();
    }

    fn schedule_thumbs(&self, scope: Scope, jobs: Vec<Job>) {
        let st = self.st.borrow();
        if st.models_released || st.settings.no_images {
            return;
        }
        drop(st);
        self.pool.schedule(scope, jobs);
    }

    fn apply_no_images(self: &Rc<Self>) {
        let on = self.st.borrow().settings.no_images;
        if on {
            self.pool.cancel_all();
            let mut st = self.st.borrow_mut();
            release_model_images(&mut st);
            clear_image_cache(&mut st);
            return;
        }
        self.st.borrow_mut().cards_dirty = true;
        self.rebuild_libraries();
        if self.st.borrow().page == 1 {
            self.rebuild_cards_keep_scroll();
        }
        if self.st.borrow().cover.open {
            self.rebuild_cover_tree();
            self.rebuild_cover_options();
        }
        if self.st.borrow().var_picker.open {
            self.refresh_var_picker();
        }
        if self.st.borrow().orphan.open {
            self.rebuild_orphan_cards();
        }
        if self.st.borrow().duplicate.open {
            self.rebuild_duplicate_rows();
        }
    }

    /// 从托盘恢复窗口时按当前页面重建被释放的模型图片。
    fn restore_after_tray(self: &Rc<Self>) {
        let (released, page) = {
            let mut st = self.st.borrow_mut();
            let released = st.models_released;
            st.models_released = false;
            (released, st.page)
        };
        if !released {
            return;
        }
        let (lib_y, settings_y) = {
            let st = self.st.borrow();
            (st.lib_scroll, st.settings_scroll)
        };
        if page == 0 {
            self.st.borrow_mut().pending_lib_scroll = Some(PendingScrollY {
                y: lib_y,
                settle: false,
            });
        }
        self.rebuild_libraries();
        if page == 0 {
            self.st.borrow_mut().lib_scroll = lib_y;
            self.ui.set_library_scroll_target(lib_y);
        } else if page == 1 {
            self.rebuild_cards();
            let (key, page) = {
                let st = self.st.borrow();
                (cards_view_key(&st), st.card_page)
            };
            if let Some(key) = key {
                self.schedule_cards_scroll(key, page);
            }
            let tree_y = self.st.borrow().tree_scroll;
            self.st.borrow_mut().pending_tree_scroll = Some(PendingScrollY {
                y: tree_y,
                settle: false,
            });
            self.ui.set_tree_scroll_target(tree_y);
        } else if page == 2 {
            {
                let mut st = self.st.borrow_mut();
                st.settings_scroll = settings_y;
                st.pending_settings_scroll = Some(PendingScrollY {
                    y: settings_y,
                    settle: false,
                });
            }
            self.ui.set_settings_scroll_target(settings_y);
            self.st.borrow_mut().thumb_usage_at = Some(Instant::now());
            self.refresh_thumb_cache_usage();
        }
        if self.st.borrow().cover.open {
            self.rebuild_cover_tree();
            self.rebuild_cover_options();
        }
        if self.st.borrow().var_picker.open {
            self.refresh_var_picker();
        }
        if self.st.borrow().orphan.open {
            self.rebuild_orphan_cards();
        }
        if self.st.borrow().duplicate.open {
            self.rebuild_duplicate_rows();
        }
    }

    fn wire(self: &Rc<Self>) {
        let a = self.clone();
        self.ui.on_nav(move |page| a.nav(page));

        let a = self.clone();
        self.ui.on_add_library(move || a.add_library());

        let a = self.clone();
        self.ui.on_launch_game(move |mode| a.launch_game(mode));

        let a = self.clone();
        self.ui.on_open_game_settings(move || a.open_game_settings());

        let a = self.clone();
        self.ui.on_edit_library(move |i| a.edit_library(i as usize));

        let a = self.clone();
        self.ui.on_delete_library(move |i| a.delete_library(i as usize));

        let a = self.clone();
        self.ui.on_open_library(move |i| a.open_library(i as usize));

        let a = self.clone();
        self.ui.on_cover_click(move |i| a.open_cover_picker(i as usize));

        let a = self.clone();
        self.ui.on_cover_close(move || a.close_cover_picker());

        let a = self.clone();
        self.ui
            .on_cover_source_selected(move |path| a.cover_source_selected(path.to_string()));

        let a = self.clone();
        self.ui
            .on_cover_tree_toggle(move |path| a.cover_tree_toggle(path.to_string()));

        let a = self.clone();
        self.ui
            .on_cover_picked(move |index| a.cover_picked(index as usize));

        let a = self.clone();
        self.ui
            .on_cover_page_selected(move |page| a.cover_page_selected(page));

        let a = self.clone();
        self.ui
            .on_cover_page_size_changed(move |size| a.cover_page_size_changed(size));

        let a = self.clone();
        self.ui.on_confirm_dialog(move || a.confirm_dialog());

        let a = self.clone();
        self.ui.on_cancel_dialog(move || a.cancel_dialog());

        let a = self.clone();
        self.ui.on_rule_add_condition(move || a.add_rule_condition());

        let a = self.clone();
        self.ui
            .on_rule_remove_condition(move |index| a.remove_rule_condition(index as usize));

        let a = self.clone();
        self.ui
            .on_rule_kind_changed(move |kind| a.set_rule_new_kind(kind));

        let a = self.clone();
        self.ui
            .on_rule_name_changed(move |text| a.set_rule_name(text.to_string()));

        let a = self.clone();
        self.ui
            .on_rule_group_changed(move |text| a.set_rule_group(text.to_string()));

        let a = self.clone();
        self.ui.on_rule_condition_text(move |index, text| {
            a.set_rule_condition_text(index as usize, text.to_string())
        });

        let a = self.clone();
        self.ui
            .on_rule_path_request(move |index| a.toggle_rule_path_tree(index as usize));

        let a = self.clone();
        self.ui
            .on_rule_path_toggle(move |path| a.toggle_rule_path_node(path.to_string()));

        let a = self.clone();
        self.ui
            .on_rule_path_picked(move |path| a.pick_rule_path(path.to_string()));

        let a = self.clone();
        self.ui.on_rule_save(move || a.save_rule());

        let a = self.clone();
        self.ui.on_rule_delete(move || a.delete_rule_dialog());

        let a = self.clone();
        self.ui.on_rule_cancel(move || a.cancel_rule());

        let a = self.clone();
        self.ui.on_rule_add_vars(move || a.open_var_picker());

        let a = self.clone();
        self.ui.on_var_picker_close(move || a.close_var_picker());

        let a = self.clone();
        self.ui.on_var_picker_confirm(move || a.confirm_var_picker());

        let a = self.clone();
        self.ui
            .on_var_picker_tree_select(move |path, index| {
                a.var_picker_tree_select(path.to_string(), index)
            });

        let a = self.clone();
        self.ui
            .on_var_picker_tree_toggle(move |path| a.var_picker_toggle_expand(path.to_string()));

        let a = self.clone();
        self.ui
            .on_var_picker_tree_toggle_all(move |path| a.var_picker_tree_toggle_all(path.to_string()));

        let a = self.clone();
        self.ui
            .on_var_picker_card_toggle(move |index| a.var_picker_card_toggle(index as usize));

        let a = self.clone();
        self.ui
            .on_var_picker_search_edited(move |text| a.var_picker_search_edited(text.to_string()));

        let a = self.clone();
        self.ui
            .on_var_picker_page_selected(move |page| a.var_picker_page_selected(page));

        let a = self.clone();
        self.ui
            .on_var_picker_page_size_changed(move |size| a.var_picker_page_size_changed(size));

        let a = self.clone();
        self.ui.on_var_picker_page_toggle(move || a.var_picker_page_toggle());

        let a = self.clone();
        self.ui.on_var_picker_search_toggle(move || a.var_picker_search_toggle());

        let a = self.clone();
        self.ui
            .on_var_picker_clear_selection(move || a.var_picker_clear_selection());

        let a = self.clone();
        self.ui
            .on_group_edit_name_changed(move |text| a.set_group_edit_name(text.to_string()));

        let a = self.clone();
        self.ui.on_group_edit_save(move || a.save_group_edit());

        let a = self.clone();
        self.ui.on_group_edit_cancel(move || a.cancel_group_edit());

        let a = self.clone();
        self.ui.on_group_edit_delete(move || a.delete_group_dialog());

        let a = self.clone();
        self.ui.on_browse_path(move || a.browse_path());

        let a = self.clone();
        self.ui.on_confirm_delete(move || a.confirm_delete());

        let a = self.clone();
        self.ui.on_cancel_delete(move || {
            a.st.borrow_mut().dialog = DialogKind::None;
            a.ui.set_delete_open(false);
        });

        let a = self.clone();
        self.ui.on_tree_select(move |path, index| {
            a.select_dir(PathBuf::from(path.as_str()), Some(index as usize))
        });

        let a = self.clone();
        self.ui
            .on_tree_toggle(move |path| a.toggle_dir(PathBuf::from(path.as_str())));

        let a = self.clone();
        self.ui
            .on_tree_toggle_all(move |path| a.toggle_path(PathBuf::from(path.as_str())));

        let a = self.clone();
        self.ui
            .on_tree_header_toggle(move |index| a.toggle_tree_header(index as usize));

        let a = self.clone();
        self.ui
            .on_tree_header_add(move |index| a.add_rule_from_header(index as usize));

        let a = self.clone();
        self.ui
            .on_tree_group_edit(move |index| a.open_group_edit(index as usize));

        let a = self.clone();
        self.ui
            .on_tree_rule_edit(move |index| a.edit_rule_at(index as usize));

        let a = self.clone();
        self.ui.on_tree_row_pointer(move |index, phase, y| {
            a.tree_row_pointer(index as usize, phase, y)
        });

        let a = self.clone();
        self.ui.on_card_click(move |i| a.toggle_card(i as usize));

        let a = self.clone();
        self.ui.on_card_toggle(move |i| a.toggle_card(i as usize));

        let a = self.clone();
        self.ui
            .on_search_edited(move |text| a.search_edited(text.to_string()));

        let a = self.clone();
        self.ui.on_clear_selection(move || a.clear_selection());

        let a = self.clone();
        self.ui
            .on_language_changed(move |i| a.change_language(i));

        let a = self.clone();
        self.ui
            .on_sidebar_width_changed(move |w| a.save_sidebar_width(w));

        let a = self.clone();
        self.ui.on_sync_links(move || a.sync_links());

        let a = self.clone();
        self.ui
            .on_preview_mode_changed(move |mode| a.set_preview_mode(mode));

        let a = self.clone();
        self.ui.on_complete_deps(move || a.open_complete_dialog());

        let a = self.clone();
        self.ui.on_complete_close(move || a.close_complete_dialog());

        let a = self.clone();
        self.ui.on_complete_download(move || a.complete_download());

        let a = self.clone();
        self.ui.on_complete_rescan(move || a.complete_rescan());

        self.ui.on_complete_browse({
            let a = self.clone();
            move || a.complete_browse()
        });

        let a = self.clone();
        self.ui
            .on_complete_path_toggle(move |path| a.complete_toggle_path_node(path.to_string()));

        let a = self.clone();
        self.ui
            .on_complete_path_picked(move |path| a.complete_pick_path(path.to_string()));

        self.ui.on_complete_open_path(move |path| {
            let path = PathBuf::from(path.as_str());
            if let Err(err) = open_in_explorer(&path) {
                eprintln!("[complete] 打开目录失败：{err}");
            }
        });

        let a = self.clone();
        self.ui.on_complete_clean_temp(move || a.complete_clean_temp());

        let a = self.clone();
        self.ui.on_complete_copy_links(move || a.complete_copy_links());

        let a = self.clone();
        self.ui.on_complete_copy_missing(move || a.complete_copy_missing());

        let a = self.clone();
        self.ui.on_orphan_scan(move || a.open_orphan_dialog());

        let a = self.clone();
        self.ui.on_orphan_close(move || a.close_orphan_dialog());

        let a = self.clone();
        self.ui.on_orphan_confirm_delete(move || a.orphan_confirm_delete());

        let a = self.clone();
        self.ui
            .on_orphan_tree_select(move |path, index| {
                a.orphan_tree_select(path.to_string(), index)
            });

        let a = self.clone();
        self.ui
            .on_orphan_tree_toggle(move |path| a.orphan_tree_toggle_expand(path.to_string()));

        let a = self.clone();
        self.ui
            .on_orphan_tree_toggle_all(move |path| a.orphan_tree_toggle_all(path.to_string()));

        let a = self.clone();
        self.ui
            .on_orphan_card_toggle(move |index| a.orphan_card_toggle(index as usize));

        let a = self.clone();
        self.ui
            .on_orphan_search_edited(move |text| a.orphan_search_edited(text.to_string()));

        let a = self.clone();
        self.ui
            .on_orphan_page_selected(move |page| a.orphan_page_selected(page));

        let a = self.clone();
        self.ui
            .on_orphan_page_size_changed(move |size| a.orphan_page_size_changed(size));

        let a = self.clone();
        self.ui.on_orphan_page_toggle(move || a.orphan_page_toggle());

        let a = self.clone();
        self.ui.on_orphan_search_toggle(move || a.orphan_search_toggle());

        let a = self.clone();
        self.ui
            .on_orphan_clear_selection(move || a.orphan_clear_selection());

        let a = self.clone();
        self.ui.on_orphan_move_requested(move || a.orphan_open_move_dialog());

        let a = self.clone();
        self.ui.on_orphan_move_closed(move || a.orphan_close_move_dialog());

        let a = self.clone();
        self.ui
            .on_orphan_move_toggle(move |path| a.orphan_move_toggle_path(path.to_string()));

        let a = self.clone();
        self.ui
            .on_orphan_move_picked(move |path| a.orphan_move_pick_path(path.to_string()));

        let a = self.clone();
        self.ui.on_orphan_move_confirm(move || a.orphan_confirm_move());

        let a = self.clone();
        self.ui.on_duplicate_scan(move || a.open_duplicate_dialog());

        let a = self.clone();
        self.ui.on_duplicate_close(move || a.close_duplicate_dialog());

        let a = self.clone();
        self.ui.on_duplicate_confirm_delete(move || a.duplicate_confirm_delete());

        let a = self.clone();
        self.ui.on_duplicate_tree_select(move |path, index| {
            a.duplicate_tree_select(path.to_string(), index)
        });

        let a = self.clone();
        self.ui.on_duplicate_tree_toggle(move |path| {
            a.duplicate_tree_toggle_expand(path.to_string())
        });

        let a = self.clone();
        self.ui.on_duplicate_tree_toggle_all(move |path| {
            a.duplicate_tree_toggle_all(path.to_string())
        });

        let a = self.clone();
        self.ui.on_duplicate_row_toggle(move |index| {
            a.duplicate_row_toggle(index as usize)
        });

        let a = self.clone();
        self.ui.on_duplicate_search_edited(move |text| {
            a.duplicate_search_edited(text.to_string())
        });

        let a = self.clone();
        self.ui.on_duplicate_page_selected(move |page| {
            a.duplicate_page_selected(page)
        });

        let a = self.clone();
        self.ui.on_duplicate_page_size_changed(move |size| {
            a.duplicate_page_size_changed(size)
        });

        let a = self.clone();
        self.ui.on_duplicate_page_toggle(move || a.duplicate_page_toggle());

        let a = self.clone();
        self.ui.on_duplicate_search_toggle(move || a.duplicate_search_toggle());

        let a = self.clone();
        self.ui
            .on_duplicate_clear_selection(move || a.duplicate_clear_selection());

        let a = self.clone();
        self.ui
            .on_duplicate_clear_path_filter(move || a.duplicate_clear_path_filter());

        let a = self.clone();
        self.ui.on_duplicate_invert(move || a.duplicate_invert());

        let a = self.clone();
        self.ui.on_duplicate_sort_clicked(move |key| {
            a.duplicate_sort_clicked(key.to_string())
        });

        let a = self.clone();
        self.ui.on_duplicate_path_filter_open_request(move || {
            a.duplicate_path_filter_open()
        });

        let a = self.clone();
        self.ui
            .on_duplicate_path_filter_pick(move |index, toggle| {
                a.duplicate_path_filter_pick(index, toggle)
            });

        let a = self.clone();
        self.ui.on_duplicate_path_filter_close(move || {
            a.duplicate_path_filter_close()
        });

        let a = self.clone();
        self.ui.on_duplicate_move_requested(move || {
            a.duplicate_open_move_dialog()
        });

        let a = self.clone();
        self.ui.on_duplicate_move_closed(move || {
            a.duplicate_close_move_dialog()
        });

        let a = self.clone();
        self.ui.on_duplicate_move_toggle(move |path| {
            a.duplicate_move_toggle_path(path.to_string())
        });

        let a = self.clone();
        self.ui.on_duplicate_move_picked(move |path| {
            a.duplicate_move_pick_path(path.to_string())
        });

        let a = self.clone();
        self.ui.on_duplicate_move_confirm(move || {
            a.duplicate_confirm_move()
        });

        let a = self.clone();
        self.ui.on_preview_page_toggle(move || a.toggle_preview_current_page());

        let a = self.clone();
        self.ui.on_preview_search_toggle(move || a.toggle_preview_search_results());

        let a = self.clone();
        self.ui.on_close_after_launch_changed(move |on| {
            let mut st = a.st.borrow_mut();
            st.settings.close_after_launch = on;
            settings::save(&st.settings);
        });

        let a = self.clone();
        self.ui.on_auto_dependencies_changed(move |on| {
            let mut st = a.st.borrow_mut();
            st.settings.auto_dependencies = on;
            settings::save(&st.settings);
        });

        let a = self.clone();
        self.ui.on_tray_icon_changed(move |on| {
            {
                let mut st = a.st.borrow_mut();
                st.settings.tray_icon = on;
                settings::save(&st.settings);
            }
            TRAY_ENABLED.store(on, Ordering::Release);
            crate::tray::set_visible(on);
        });

        let a = self.clone();
        self.ui.on_no_images_changed(move |on| {
            {
                let mut st = a.st.borrow_mut();
                st.settings.no_images = on;
                settings::save(&st.settings);
            }
            a.apply_no_images();
        });

        let a = self.clone();
        self.ui.on_low_memory_changed(move |on| {
            let mut st = a.st.borrow_mut();
            st.settings.low_memory_mode = on;
            settings::save(&st.settings);
            LOW_MEMORY.store(on, Ordering::Release);
        });

        let a = self.clone();
        self.ui.on_auto_check_updates_changed(move |on| {
            let mut st = a.st.borrow_mut();
            st.settings.check_updates = on;
            settings::save(&st.settings);
        });

        let a = self.clone();
        self.ui.on_about_open_dialog(move || a.open_about());

        let a = self.clone();
        self.ui.on_about_metrics_changed(move |width, badge_inset, table_gap| {
            a.set_about_metrics(width, badge_inset, table_gap)
        });

        let a = self.clone();
        self.ui.on_about_close(move || a.ui.set_about_open(false));

        let a = self.clone();
        self.ui.on_check_update_clicked(move || {
            if a.update_ready() {
                a.restart_into_update(false);
            } else {
                a.spawn_update_check(true);
            }
        });

        let a = self.clone();
        self.ui.on_open_release_clicked(move || {
            let url = a.ui.get_update_url().to_string();
            if !url.is_empty() {
                let _ = open_url(&url);
            }
        });

        self.ui.on_about_open_link(move |url| {
            let _ = open_url(url.as_str());
        });

        let a = self.clone();
        self.ui.on_about_copy_clicked(move || {
            let lang = i18n::resolve(&a.st.borrow().settings.language);
            let text = crate::about::clipboard_text(lang);
            if let Err(err) = set_clipboard_text(&text) {
                eprintln!("[about] 复制失败：{err}");
            } else {
                let copied = a.ui.global::<I18n>().get_about_copied().to_string();
                a.ui.set_about_copy_status(copied.clone().into());
                let ui = a.ui.as_weak();
                slint::Timer::single_shot(Duration::from_secs(2), move || {
                    if let Some(ui) = ui.upgrade()
                        && ui.get_about_copy_status().as_str() == copied
                    {
                        ui.set_about_copy_status(Default::default());
                    }
                });
            }
        });

        let a = self.clone();
        self.ui.on_update_notice_clicked(move || {
            if a.update_ready() {
                a.restart_into_update(false);
            } else {
                a.open_about();
            }
        });

        let a = self.clone();
        self.ui.on_thumb_cache_mb_changed(move |mb| {
            let mb = (mb as u32).clamp(
                crate::thumbs::MIN_CACHE_MB,
                crate::thumbs::MAX_CACHE_MB,
            );
            {
                let mut st = a.st.borrow_mut();
                st.settings.thumb_cache_mb = mb;
                settings::save(&st.settings);
            }
            a.ui.set_thumb_cache_mb(mb as i32);
            crate::thumbs::set_budget_bytes(mb as u64 * 1024 * 1024);
            // 调小上限后立刻按新预算裁剪一次。
            crate::thumbs::init_disk_cache();
            a.st.borrow_mut().thumb_usage_at = None;
        });

        let a = self.clone();
        self.ui.on_clear_thumb_cache(move || {
            let (tx, rx) = channel();
            {
                let mut st = a.st.borrow_mut();
                if st.thumb_clear_rx.is_some() {
                    return;
                }
                st.thumb_clear_rx = Some(rx);
                st.thumb_usage_at = Some(Instant::now());
            }
            std::thread::spawn(move || {
                let result = crate::thumbs::clear_disk_cache();
                let usage = crate::thumbs::disk_cache_usage();
                let _ = tx.send((result, usage));
            });
        });

        let a = self.clone();
        self.ui.on_page_selected(move |page| a.go_page(page));

        let a = self.clone();
        self.ui
            .on_page_size_changed(move |size| a.set_page_size(size));

        let a = self.clone();
        self.ui.on_add_game(move || a.add_game());

        let a = self.clone();
        self.ui.on_edit_game(move |i| a.edit_game(i as usize));

        let a = self.clone();
        self.ui.on_delete_game(move |i| a.delete_game(i as usize));

        let a = self.clone();
        self.ui.on_game_changed(move |i| a.change_game(i));

        let a = self.clone();
        self.ui.on_proxy_changed(move |i| a.change_proxy(i));

        let a = self.clone();
        self.ui.on_add_proxy(move || a.add_proxy());

        let a = self.clone();
        self.ui.on_edit_proxy(move |i| a.edit_proxy(i as usize));

        let a = self.clone();
        self.ui.on_delete_proxy(move |i| a.delete_proxy(i as usize));

        let a = self.clone();
        self.ui
            .on_proxy_edit_name_changed(move |_| a.proxy_edit_changed());

        let a = self.clone();
        self.ui
            .on_proxy_edit_url_changed(move |_| a.proxy_edit_changed());

        let a = self.clone();
        self.ui.on_proxy_edit_save(move || a.save_proxy_edit());

        let a = self.clone();
        self.ui.on_proxy_edit_cancel(move || a.cancel_proxy_edit());
    }

    fn change_language(self: &Rc<Self>, index: i32) {
        let code = i18n::code_of(index);
        {
            let mut st = self.st.borrow_mut();
            st.settings.language = code.to_string();
            settings::save(&st.settings);
        }
        self.ui
            .global::<I18n>()
            .set_lang(i18n::resolve(code).into());
        self.ui.set_language_index(index);
        self.rebuild_games();
        self.rebuild_proxies();
        self.rebuild_tree();
        self.sync_about_page();
        self.refresh_update_texts();
    }

    fn about_metrics(&self) -> (f32, f32, f32) {
        let st = self.st.borrow();
        (st.about_width, st.about_badge_inset, st.about_table_gap)
    }

    fn set_about_metrics(self: &Rc<Self>, width: f32, badge_inset: f32, table_gap: f32) {
        let changed = {
            let mut st = self.st.borrow_mut();
            let changed = (st.about_width - width).abs() > 0.5
                || (st.about_badge_inset - badge_inset).abs() > 0.5
                || (st.about_table_gap - table_gap).abs() > 0.5;
            if changed {
                st.about_width = width;
                st.about_badge_inset = badge_inset;
                st.about_table_gap = table_gap;
            }
            changed
        };
        if !changed {
            return;
        }
        let refresh = {
            let st = self.st.borrow();
            self.ui.get_about_open() || !st.update_items.is_empty()
        };
        if refresh {
            self.sync_about_page();
        }
    }

    fn about_items_model(
        items: Vec<crate::about::Item>,
        lang: &str,
        avail: f32,
        badge_inset: f32,
        table_gap: f32,
    ) -> ModelRc<AboutItem> {
        use crate::about;
        fn tag_color(tag: Option<about::Tag>) -> slint::Color {
            match tag {
                Some(about::Tag::New) => slint::Color::from_rgb_u8(139, 92, 246),
                Some(about::Tag::Setting) => slint::Color::from_rgb_u8(96, 165, 250),
                Some(about::Tag::Improved) => slint::Color::from_rgb_u8(217, 105, 78),
                Some(about::Tag::Fixed) => slint::Color::from_rgb_u8(154, 154, 166),
                None => slint::Color::from_rgb_u8(154, 154, 166),
            }
        }
        ModelRc::new(VecModel::from(
            items
                .into_iter()
                .map(|item| {
                    let badge = item.badge(lang);
                    let badge_color = tag_color(item.tag);
                    let has_link = item.has_link();
                    let line_link = item.line_link().unwrap_or_default();
                    let link = item.link.clone().unwrap_or_default();
                    AboutItem {
                        badge: badge.clone().into(),
                        badge_color,
                        text: {
                            let w = avail - if badge.is_empty() { 0.0 } else { badge_inset };
                            about::wrap_px(&item.text, w, 12.0).into()
                        },
                        segments: ModelRc::new(VecModel::from(
                            item.segments
                                .into_iter()
                                .map(|seg| AboutSegment {
                                    text: seg.text.into(),
                                    link: seg.link.unwrap_or_default().into(),
                                })
                                .collect::<Vec<_>>(),
                        )),
                        has_link,
                        link: link.into(),
                        line_link: line_link.into(),
                        cells: {
                            let gaps = (item.cells.len().saturating_sub(1)) as f32 * table_gap;
                            let ideal: Vec<f32> =
                                item.cells.iter().map(|c| c.weight as f32 * 6.2 + 8.0).collect();
                            let sum: f32 = ideal.iter().sum();
                            let scale = if sum + gaps > avail && sum > 0.0 {
                                ((avail - gaps) / sum).max(0.3)
                            } else {
                                1.0
                            };
                            ModelRc::new(VecModel::from(
                                item.cells
                                    .into_iter()
                                    .zip(ideal.iter())
                                    .map(|(cell, w)| {
                                        let px = (w * scale).max(48.0);
                                        AboutCell {
                                            text: about::wrap_px(&cell.text, px - 6.0, 11.5).into(),
                                            link: cell.link.unwrap_or_default().into(),
                                            width_px: px,
                                        }
                                    })
                                    .collect::<Vec<_>>(),
                            ))
                        },
                    }
                })
                .collect::<Vec<_>>(),
        ))
    }

    fn sync_about_page(&self) {
        use crate::about;
        let (lang, update_items) = {
            let st = self.st.borrow();
            (
                i18n::resolve(&st.settings.language).to_string(),
                st.update_items.clone(),
            )
        };
        let (avail, badge_inset, table_gap) = self.about_metrics();
        self.ui.set_about_version(about::VERSION.into());
        self.ui.set_about_build(about::build_id().into());
        if avail > 0.0 {
            let notes: Vec<AboutNote> = about::notes()
                .into_iter()
                .map(|note| AboutNote {
                    version: note.version.into(),
                    current: note.current,
                    items: Self::about_items_model(
                        note.items,
                        &lang,
                        avail,
                        badge_inset,
                        table_gap,
                    ),
                })
                .collect();
            self.ui.set_about_notes(ModelRc::new(VecModel::from(notes)));
            if !update_items.is_empty() {
                self.ui.set_update_notes(Self::about_items_model(
                    update_items,
                    &lang,
                    avail,
                    badge_inset,
                    table_gap,
                ));
            }
        }
        let components: Vec<AboutComponent> = about::components(&lang)
            .into_iter()
            .map(|(name, license)| AboutComponent {
                name: name.into(),
                license: license.into(),
            })
            .collect();
        self.ui
            .set_about_components(ModelRc::new(VecModel::from(components)));
    }

    fn open_about(self: &Rc<Self>) {
        self.ui.set_about_open(true);
        self.sync_about_page();
        self.refresh_update_texts();
    }

    fn refresh_update_texts(&self) {
        if self.ui.get_update_error() {
            return;
        }
        let version = self.st.borrow().update_version.clone();
        if version.is_empty() {
            return;
        }
        let gi = self.ui.global::<I18n>();
        let status = fill_template(&gi.get_update_found_page(), &[&version]);
        let (state, pct) = UPDATE_DL
            .lock()
            .map(|s| (s.state, s.pct))
            .unwrap_or((UPDATE_DL_IDLE, 0));
        let pct_text = pct.to_string();
        match state {
            UPDATE_DL_RUNNING => {
                self.ui.set_update_ready(false);
                let downloading = fill_template(&gi.get_update_downloading(), &[&pct_text]);
                self.ui.set_download_status(downloading.into());
                let notice = fill_template(
                    &gi.get_update_download_progress_notice(),
                    &[&version, &pct_text],
                );
                self.st.borrow_mut().update_notice = notice.clone();
                self.ui.set_update_notice(notice.into());
            }
            UPDATE_DL_READY => {
                self.ui.set_update_ready(true);
                let downloaded = fill_template(&gi.get_update_downloaded(), &[&version]);
                self.ui.set_download_status(downloaded.into());
                let notice = fill_template(&gi.get_update_downloaded_notice(), &[&version]);
                self.st.borrow_mut().update_notice = notice.clone();
                self.ui.set_update_notice(notice.into());
            }
            _ => {
                self.ui.set_update_ready(false);
                self.ui.set_download_status(Default::default());
                let notice = fill_template(&gi.get_update_found_hint(), &[&version]);
                self.st.borrow_mut().update_notice = notice.clone();
                self.ui.set_update_notice(notice.into());
            }
        }
        self.ui.set_update_error(false);
        self.ui.set_update_available(true);
        self.ui.set_update_status(status.into());
    }

    fn restore_update_cache(&self) {
        let Some(release) = crate::update::load_cached() else {
            return;
        };
        if !crate::update::is_newer(&release.version, crate::about::VERSION) {
            crate::update::clear_cached();
            return;
        }
        let lang = i18n::resolve(&self.st.borrow().settings.language).to_string();
        let check_updates = self.st.borrow().settings.check_updates;
        self.st.borrow_mut().update_items = release.items.clone();
        self.st.borrow_mut().update_version = release.version.clone();
        let (avail, badge_inset, table_gap) = self.about_metrics();
        self.ui.set_update_url(release.url.clone().into());
        if avail > 0.0 {
            let notes = Self::about_items_model(
                release.items.clone(),
                &lang,
                avail,
                badge_inset,
                table_gap,
            );
            self.ui.set_update_notes(notes);
        }
        let gi = self.ui.global::<I18n>();
        let status = fill_template(&gi.get_update_found_page(), &[&release.version]);
        let notice = fill_template(&gi.get_update_found_hint(), &[&release.version]);
        self.ui.set_update_available(true);
        self.ui.set_update_status(status.into());
        self.ui.set_update_error(false);
        self.ui.set_update_notice(notice.clone().into());
        self.st.borrow_mut().update_notice = notice;
        if check_updates {
            let proxy = self.st.borrow().settings.proxy_mode();
            start_update_download(release, proxy);
        }
    }

    fn spawn_update_check(self: &Rc<Self>, manual: bool) {
        let auto_download = self.st.borrow().settings.check_updates;
        if !manual && !auto_download {
            return;
        }
        if UPDATE_CHECKING.swap(true, Ordering::AcqRel) {
            return;
        }
        let checking = self.ui.global::<I18n>().get_update_checking().to_string();
        if manual {
            self.ui.set_update_status(checking.clone().into());
        }
        let proxy = self.st.borrow().settings.proxy_mode();
        std::thread::spawn(move || {
            let result = crate::update::check(&proxy);
            match &result {
                Ok(Some(release)) => crate::update::save_cached(release),
                Ok(None) => crate::update::clear_cached(),
                Err(_) => {}
            }
            let _ = slint::invoke_from_event_loop(move || {
                UPDATE_CHECKING.store(false, Ordering::Release);
                let Some(app) = current_app() else {
                    return;
                };
                match result {
                    Ok(Some(release)) => app.on_update_found(release, auto_download),
                    Ok(None) => app.on_update_none(),
                    Err(err) => {
                        eprintln!("[update] 检查失败：{err}");
                        if app.ui.get_update_status().as_str() == checking {
                            app.ui.set_update_status(Default::default());
                        }
                    }
                }
            });
        });
    }

    fn on_update_found(self: &Rc<Self>, release: crate::update::Release, auto_download: bool) {
        let lang = i18n::resolve(&self.st.borrow().settings.language).to_string();
        let (avail, badge_inset, table_gap) = self.about_metrics();
        let notes = (avail > 0.0).then(|| {
            Self::about_items_model(
                release.items.clone(),
                &lang,
                avail,
                badge_inset,
                table_gap,
            )
        });
        let gi = self.ui.global::<I18n>();
        let status = fill_template(&gi.get_update_found_page(), &[&release.version]);
        let notice = fill_template(&gi.get_update_found_hint(), &[&release.version]);
        self.ui.set_update_url(release.url.clone().into());
        if let Some(notes) = notes {
            self.ui.set_update_notes(notes);
        }
        self.ui.set_update_available(true);
        self.ui.set_update_status(status.into());
        self.ui.set_update_error(false);
        self.ui.set_update_notice(notice.clone().into());
        {
            let mut st = self.st.borrow_mut();
            st.update_items = release.items.clone();
            st.update_version = release.version.clone();
            st.update_notice = notice;
        }
        if auto_download {
            let proxy = self.st.borrow().settings.proxy_mode();
            start_update_download(release, proxy);
        }
        if self.ui.get_about_open() {
            self.sync_about_page();
        }
    }

    fn on_update_none(self: &Rc<Self>) {
        let up_to_date = self.ui.global::<I18n>().get_update_up_to_date().to_string();
        self.ui.set_update_url(Default::default());
        self.ui.set_update_notes(ModelRc::new(VecModel::from(Vec::new())));
        self.ui.set_update_available(false);
        self.ui.set_update_status(up_to_date.into());
        self.ui.set_update_notice(Default::default());
        self.ui.set_update_error(false);
        {
            let mut st = self.st.borrow_mut();
            st.update_items.clear();
            st.update_version.clear();
            st.update_notice.clear();
        }
        if self.ui.get_about_open() {
            self.sync_about_page();
        }
    }

    fn update_ready(&self) -> bool {
        UPDATE_DL
            .lock()
            .map(|state| state.state == UPDATE_DL_READY)
            .unwrap_or(false)
    }

    fn poll_update_download(&self) {
        let (state, pct, version) = match UPDATE_DL.lock() {
            Ok(dl) => (dl.state, dl.pct, dl.version.clone()),
            Err(_) => return,
        };
        let changed = {
            let mut st = self.st.borrow_mut();
            let key = (state, pct, version.clone());
            if st.update_dl_shown == key {
                false
            } else {
                st.update_dl_shown = key;
                true
            }
        };
        if !changed {
            return;
        }
        let gi = self.ui.global::<I18n>();
        match state {
            UPDATE_DL_RUNNING => {
                self.ui.set_update_ready(false);
                let text = fill_template(&gi.get_update_downloading(), &[&pct.to_string()]);
                self.ui.set_download_status(text.into());
                self.push_download_progress(&version, pct, false);
            }
            UPDATE_DL_READY => {
                self.ui.set_update_ready(true);
                let text = fill_template(&gi.get_update_downloaded(), &[&version]);
                self.ui.set_download_status(text.into());
                self.push_download_progress(&version, 100, true);
            }
            _ => {
                self.ui.set_update_ready(false);
                self.ui.set_download_status(Default::default());
                if !version.is_empty() {
                    self.reset_download_notice(&version);
                }
            }
        }
    }

    fn push_download_progress(&self, version: &str, pct: u8, ready: bool) {
        let bucket = if ready { 20 } else { pct / 5 };
        let key = (ready, bucket, version.to_string());
        {
            let mut st = self.st.borrow_mut();
            if st.update_pill_shown == key {
                return;
            }
            st.update_pill_shown = key;
        }
        let gi = self.ui.global::<I18n>();
        let pct_text = pct.to_string();
        let text = if ready {
            fill_template(&gi.get_update_downloaded_notice(), &[version])
        } else {
            fill_template(
                &gi.get_update_download_progress_notice(),
                &[version, &pct_text],
            )
        };
        self.ui.set_update_error(false);
        self.ui.set_update_notice(text.clone().into());
        self.st.borrow_mut().update_notice = text;
    }

    fn reset_download_notice(&self, version: &str) {
        if self.ui.get_update_error() {
            return;
        }
        let text = fill_template(
            &self.ui.global::<I18n>().get_update_found_hint(),
            &[version],
        );
        if self.st.borrow().update_notice != text {
            self.st.borrow_mut().update_notice = text.clone();
            self.ui.set_update_notice(text.into());
        }
    }

    fn restart_into_update(self: &Rc<Self>, background: bool) {
        let (ready, path) = match UPDATE_DL.lock() {
            Ok(state) if state.state == UPDATE_DL_READY => (true, state.path.clone()),
            _ => (false, None),
        };
        if !ready {
            return;
        }
        if UPDATE_RESTARTING.swap(true, Ordering::AcqRel) {
            return;
        }
        let applied = UPDATE_APPLIED.load(Ordering::Acquire);
        if !applied && path.is_none() {
            let text = self.ui.global::<I18n>().get_update_failed_replace().to_string();
            fail_install(&self.ui.as_weak(), &text, "状态不一致");
            return;
        }
        let gi = self.ui.global::<I18n>();
        let restarting = gi.get_update_restarting().to_string();
        let failed_replace = gi.get_update_failed_replace().to_string();
        let failed_start = gi.get_update_failed_start().to_string();
        self.ui.set_update_error(false);
        self.ui.set_update_notice(restarting.clone().into());
        self.st.borrow_mut().update_notice = restarting;
        let ui = self.ui.as_weak();
        std::thread::spawn(move || {
            if !applied {
                let Some(path) = path else { return };
                let Ok(_guard) = UPDATE_INSTALL.lock() else {
                    fail_install(&ui, &failed_replace, "安装锁异常");
                    return;
                };
                if !UPDATE_APPLIED.load(Ordering::Acquire) {
                    if !path.is_file() {
                        fail_install(&ui, &failed_replace, "文件不在了");
                        return;
                    }
                    match install_update_exe(&path) {
                        Ok(old) => {
                            eprintln!("[update] 新版已就位，旧程序留档 {}", old.display());
                            UPDATE_APPLIED.store(true, Ordering::Release);
                            if let Ok(mut state) = UPDATE_DL.lock() {
                                state.path = None;
                            }
                        }
                        Err(err) => {
                            eprintln!("!! [update] 换新失败：{err}");
                            fail_install(&ui, &failed_replace, &err);
                            return;
                        }
                    }
                }
            }
            let marker = crate::daemon::restart_marker_path();
            let Some(mut child) = spawn_handoff_child(background) else {
                report_update_error(&ui, &failed_start);
                return;
            };
            for _ in 0..80 {
                std::thread::sleep(Duration::from_millis(100));
                if marker.exists() {
                    eprintln!("[update] 新进程已就位，退出旧进程");
                    std::process::exit(0);
                }
                if matches!(child.try_wait(), Ok(Some(_))) {
                    break;
                }
            }
            let _ = child.kill();
            let _ = std::fs::remove_file(&marker);
            eprintln!("[update] 新进程没走到交接点；新版已在盘上，下次启动生效");
            report_update_error(&ui, &failed_start);
        });
    }

    fn set_preview_mode(self: &Rc<Self>, mode: i32) {
        let mode = if mode >= 3 { 3 } else if mode == 2 { 2 } else if mode == 1 { 1 } else { 0 };
        {
            let mut st = self.st.borrow_mut();
            if st.preview_mode == mode {
                return;
            }
            st.preview_mode = mode;
            refresh_tree_checks(&mut st);
            self.sync_selection_counts(&st);
        }
        self.ui.set_preview_mode(mode as i32);
        self.rebuild_tree();
        refresh_selected_cards(&mut self.st.borrow_mut());
    }

    fn choose_complete_path(st: &State) -> String {
        let current = st.complete.path.trim();
        if !current.is_empty() && Path::new(current).is_dir() {
            return current.to_string();
        }
        st.libs
            .iter()
            .find(|l| l.path.is_dir())
            .map(|l| l.path.display().to_string())
            .unwrap_or_default()
    }

    fn open_complete_dialog(self: &Rc<Self>) {
        {
            let mut st = self.st.borrow_mut();
            let path = Self::choose_complete_path(&st);
            st.complete.open = true;
            st.complete.path = path.clone();
            st.complete.path_expanded.clear();
            let libs = st.libs.clone();
            seed_expanded_for_path(&mut st.complete.path_expanded, &libs, Path::new(&path));
            if st.settings.complete_download_path != path {
                st.settings.complete_download_path = path;
                crate::settings::save(&st.settings);
            }
        }
        self.start_complete_scan();
        self.sync_complete_dialog();
        self.refresh_complete_clean_visible();
    }

    fn start_complete_scan(self: &Rc<Self>) {
        let (seed, proxy, cancel, tx) = {
            let mut st = self.st.borrow_mut();
            if let Some(prev) = st.complete.cancel.take() {
                prev.store(true, Ordering::Release);
            }
            let selected = st.complete_selection.clone();
            let preset_set = st.complete_preset_selection.clone();
            let preset_deps: Vec<String> = st
                .presets
                .values()
                .flatten()
                .filter(|item| preset_set.contains(&item.vap))
                .flat_map(|item| item.deps.iter().cloned())
                .collect();
            let libraries: Vec<PathBuf> = st
                .libs
                .iter()
                .filter(|l| l.path.is_dir())
                .map(|l| l.path.clone())
                .collect();
            let seed = complete::build_seed(&selected, &preset_deps, &st.all, &libraries);
            let proxy = st.settings.proxy_mode();
            let cancel = Arc::new(AtomicBool::new(false));
            let (tx, rx) = channel();
            st.complete.stage = 1;
            st.complete.items.clear();
            st.complete.error.clear();
            st.complete.scan_done = 0;
            st.complete.bytes_done = 0;
            st.complete.bytes_total = 0;
            st.complete.files_done = 0;
            st.complete.files_total = 0;
            st.complete.any_downloaded = false;
            st.complete.temp_dir.clear();
            st.complete.download_rx = None;
            st.complete.scan_rx = Some(rx);
            st.complete.cancel = Some(cancel.clone());
            (seed, proxy, cancel, tx)
        };
        std::thread::spawn(move || {
            complete::scan(seed, proxy, cancel, tx);
        });
    }

    fn close_complete_dialog(self: &Rc<Self>) {
        {
            let mut st = self.st.borrow_mut();
            if let Some(cancel) = st.complete.cancel.take() {
                cancel.store(true, Ordering::Release);
            }
            st.complete.scan_rx = None;
            st.complete.download_rx = None;
            st.complete.open = false;
            st.complete.stage = 0;
            st.complete.items.clear();
            st.complete.error.clear();
            st.complete.path_expanded.clear();
            st.complete.scan_done = 0;
            st.complete.bytes_done = 0;
            st.complete.bytes_total = 0;
            st.complete.files_done = 0;
            st.complete.files_total = 0;
            st.complete.any_downloaded = false;
            st.complete.temp_dir.clear();
            st.complete.clean_visible = false;
            st.complete.clean_roots.clear();
            st.complete.clean_check_rx = None;
        }
        self.sync_complete_dialog();
    }

    fn complete_rescan(self: &Rc<Self>) {
        let busy = {
            let st = self.st.borrow();
            st.complete.stage == 1 || st.complete.stage == 3 || st.complete.clean_rx.is_some()
        };
        if busy {
            return;
        }
        self.start_complete_scan();
        self.sync_complete_dialog();
        self.refresh_complete_clean_visible();
    }

    fn complete_toggle_path_node(self: &Rc<Self>, path: String) {
        let mut st = self.st.borrow_mut();
        if st.complete.stage == 1 || st.complete.stage == 3 || st.complete.clean_rx.is_some() {
            return;
        }
        let path = PathBuf::from(path);
        if !st.complete.path_expanded.remove(&path) {
            st.complete.path_expanded.insert(path);
        }
        drop(st);
        self.sync_complete_path_tree();
    }

    fn complete_pick_path(self: &Rc<Self>, path: String) {
        {
            let mut st = self.st.borrow_mut();
            if st.complete.stage == 1 || st.complete.stage == 3 || st.complete.clean_rx.is_some() {
                return;
            }
            st.complete.path = path.clone();
            let libs = st.libs.clone();
            seed_expanded_for_path(&mut st.complete.path_expanded, &libs, Path::new(&path));
            st.settings.complete_download_path = path;
            crate::settings::save(&st.settings);
        }
        self.sync_complete_path_tree();
        self.refresh_complete_clean_visible();
    }

    fn complete_browse(self: &Rc<Self>) {
        let (start, busy) = {
            let st = self.st.borrow();
            let busy =
                st.complete.stage == 1 || st.complete.stage == 3 || st.complete.clean_rx.is_some();
            let current = PathBuf::from(st.complete.path.as_str());
            let start = if current.is_dir() {
                current
            } else {
                st.libs
                    .iter()
                    .find(|l| l.path.is_dir())
                    .map(|l| l.path.clone())
                    .unwrap_or_default()
            };
            (start, busy)
        };
        if busy {
            return;
        }
        let title = self.ui.global::<I18n>().get_complete_pick_path();
        if let Some(dir) = rfd::FileDialog::new()
            .set_title(title.as_str())
            .set_directory(&start)
            .pick_folder()
        {
            self.complete_pick_path(dir.display().to_string());
        }
    }

    fn complete_download(self: &Rc<Self>) {
        let (items, dir, proxy, cancel, tx, reset_rows) = {
            let mut st = self.st.borrow_mut();
            if st.complete.stage == 1 || st.complete.stage == 3 || st.complete.clean_rx.is_some() {
                return;
            }
            let path = st.complete.path.trim().to_string();
            if path.is_empty() {
                return;
            }
            let items: Vec<DownloadItem> = st
                .complete
                .items
                .iter()
                .enumerate()
                .filter(|(_, item)| {
                    item.status == complete::STATUS_DOWNLOADABLE
                        || item.status == complete::STATUS_FAILED
                })
                .map(|(index, item)| DownloadItem {
                    index,
                    download_url: item.download_url.clone(),
                    filename: item.filename.clone(),
                    size: item.size,
                })
                .collect();
            if items.is_empty() {
                return;
            }
            let mut reset_rows = Vec::new();
            for (index, item) in st.complete.items.iter_mut().enumerate() {
                if item.status == complete::STATUS_FAILED {
                    item.status = complete::STATUS_DOWNLOADABLE;
                    item.error.clear();
                    reset_rows.push(index);
                }
            }
            if let Some(prev) = st.complete.cancel.take() {
                prev.store(true, Ordering::Release);
            }
            let cancel = Arc::new(AtomicBool::new(false));
            let (tx, rx) = channel();
            st.complete.scan_rx = None;
            st.complete.download_rx = Some(rx);
            st.complete.cancel = Some(cancel.clone());
            st.complete.stage = 3;
            st.complete.error.clear();
            st.complete.scan_done = 0;
            st.complete.bytes_done = 0;
            st.complete.bytes_total = items.iter().map(|i| i.size).sum();
            st.complete.files_done = 0;
            st.complete.files_total = items.len() as u32;
            st.complete.temp_dir.clear();
            let proxy = st.settings.proxy_mode();
            (items, PathBuf::from(path), proxy, cancel, tx, reset_rows)
        };
        std::thread::spawn(move || {
            complete::download_all(items, dir, proxy, cancel, tx);
        });
        for index in reset_rows {
            self.update_complete_row(index);
        }
        self.sync_complete_progress();
    }

    fn refresh_complete_clean_visible(self: &Rc<Self>) {
        let (target, tx) = {
            let mut st = self.st.borrow_mut();
            if st.complete.clean_rx.is_some() {
                return;
            }
            if st.complete.clean_check_rx.is_some() {
                st.complete.clean_check_again = true;
                return;
            }
            let path = st.complete.path.trim().to_string();
            let target = (!path.is_empty()).then(|| PathBuf::from(path));
            let (tx, rx) = channel();
            st.complete.clean_check_rx = Some(rx);
            st.complete.clean_check_again = false;
            (target, tx)
        };
        std::thread::spawn(move || {
            let (roots, has_files) = crate::tmp_store::cleanup_targets(target.as_deref());
            let roots: Vec<String> = roots
                .into_iter()
                .map(|path| path.to_string_lossy().to_string())
                .collect();
            let _ = tx.send((roots, has_files));
        });
    }

    fn complete_copy_links(self: &Rc<Self>) {
        let mut seen = HashSet::new();
        let mut lines = Vec::new();
        {
            let st = self.st.borrow();
            for item in &st.complete.items {
                let url = item.download_url.trim();
                if !url.is_empty() && seen.insert(url.to_string()) {
                    lines.push(url.to_string());
                }
            }
        }
        if lines.is_empty() {
            return;
        }
        if let Err(err) = set_clipboard_text(&lines.join("\n")) {
            eprintln!("[complete] 复制下载链接失败：{err}");
        }
    }

    fn complete_copy_missing(self: &Rc<Self>) {
        let mut seen = HashSet::new();
        let mut lines = Vec::new();
        {
            let st = self.st.borrow();
            for item in &st.complete.items {
                if item.status != complete::STATUS_UNAVAILABLE {
                    continue;
                }
                let required = item.required.trim();
                let name = if required.is_empty() {
                    item.display_name()
                } else {
                    format!("{}.{}", item.display_name(), required)
                };
                if seen.insert(name.clone()) {
                    lines.push(name);
                }
            }
        }
        if lines.is_empty() {
            return;
        }
        if let Err(err) = set_clipboard_text(&lines.join("\n")) {
            eprintln!("[complete] 复制未找到的包名失败：{err}");
        }
    }

    fn complete_clean_temp(self: &Rc<Self>) {
        let (target, tx) = {
            let mut st = self.st.borrow_mut();
            if st.complete.stage == 1 || st.complete.stage == 3 || st.complete.clean_rx.is_some() {
                return;
            }
            let path = st.complete.path.trim().to_string();
            let target = (!path.is_empty()).then(|| PathBuf::from(path));
            let (tx, rx) = channel();
            st.complete.clean_rx = Some(rx);
            st.complete.clean_check_rx = None;
            st.complete.clean_check_again = false;
            (target, tx)
        };
        self.sync_complete_dialog();
        std::thread::spawn(move || {
            let result = crate::tmp_store::recycle_all_temp_roots(target.as_deref());
            let _ = tx.send(result);
        });
    }

    fn update_complete_row(&self, index: usize) {
        let row = {
            let st = self.st.borrow();
            let Some(item) = st.complete.items.get(index) else {
                return;
            };
            complete_row(item)
        };
        let model = self.ui.get_complete_items();
        if index < model.row_count() {
            model.set_row_data(index, row);
        }
    }

    fn sync_complete_dialog(&self) {
        {
            let st = self.st.borrow();
            let c = &st.complete;
            let downloadable = c
                .items
                .iter()
                .filter(|item| item.status != complete::STATUS_UNAVAILABLE)
                .count() as i32;
            let downloaded_count = c
                .items
                .iter()
                .filter(|item| item.status == complete::STATUS_DOWNLOADED)
                .count() as i32;
            let downloaded_size: u64 = c
                .items
                .iter()
                .filter(|item| item.status == complete::STATUS_DOWNLOADED)
                .map(|item| item.size)
                .sum();
            let failed_count = c
                .items
                .iter()
                .filter(|item| item.status == complete::STATUS_FAILED)
                .count() as i32;
            let items: Vec<MissingDepRow> = c.items.iter().map(complete_row).collect();
            let size: u64 = c
                .items
                .iter()
                .filter(|item| item.status != complete::STATUS_UNAVAILABLE)
                .map(|item| item.size)
                .sum();
            let path_tree = if c.open {
                library_path_rows(&st, &c.path, &c.path_expanded)
            } else {
                Vec::new()
            };
            self.ui.set_complete_open(c.open);
            self.ui
                .set_complete_items(ModelRc::from(Rc::new(VecModel::from(items))));
            self.ui
                .set_complete_path_tree(ModelRc::from(Rc::new(VecModel::from(path_tree))));
            self.ui.set_complete_path(c.path.clone().into());
            self.ui.set_complete_temp_dir(c.temp_dir.clone().into());
            self.ui.set_complete_cleaning(c.clean_rx.is_some());
            self.ui.set_complete_clean_visible(c.clean_visible);
            self.ui.set_complete_can_copy_links(
                c.items
                    .iter()
                    .any(|item| !item.download_url.trim().is_empty()),
            );
            self.ui.set_complete_can_copy_missing(
                c.items
                    .iter()
                    .any(|item| item.status == complete::STATUS_UNAVAILABLE),
            );
            let temp_path_width = est_text_width(&c.temp_dir) + 32.0;
            let clean_list_width = c
                .clean_roots
                .iter()
                .map(|path| est_text_width(path) + 28.0)
                .fold(0.0, f32::max);
            let roots: Vec<slint::SharedString> = c
                .clean_roots
                .iter()
                .map(|path| slint::SharedString::from(path.clone()))
                .collect();
            self.ui
                .set_complete_clean_roots(ModelRc::from(Rc::new(VecModel::from(roots))));
            self.ui.set_complete_temp_path_width(temp_path_width);
            self.ui.set_complete_clean_list_width(clean_list_width);
            self.ui.set_complete_error_text(c.error.clone().into());
            self.ui.set_complete_missing_count(c.items.len() as i32);
            self.ui.set_complete_downloadable_count(downloadable);
            self.ui.set_complete_downloaded_count(downloaded_count);
            self.ui.set_complete_failed_count(failed_count);
            self.ui.set_complete_size_text(
                if downloadable > 0 {
                    var_pkg::human_size_gb(size)
                } else {
                    String::new()
                }
                .into(),
            );
            self.ui
                .set_complete_downloaded_size(var_pkg::human_size_gb(downloaded_size).into());
            self.ui.set_complete_scan_done(c.scan_done as i32);
            self.ui.set_complete_stage(c.stage as i32);
            self.ui.set_complete_progress(complete_progress(c));
            self.ui.set_complete_files_done(c.files_done as i32);
            self.ui.set_complete_files_total(c.files_total as i32);
            self.ui
                .set_complete_bytes_done(var_pkg::human_size_gb(c.bytes_done).into());
            self.ui
                .set_complete_bytes_total(var_pkg::human_size_gb(c.bytes_total).into());
        }
    }

    fn sync_complete_path_tree(&self) {
        let (path, tree) = {
            let st = self.st.borrow();
            let tree = if st.complete.open {
                library_path_rows(&st, &st.complete.path, &st.complete.path_expanded)
            } else {
                Vec::new()
            };
            (st.complete.path.clone(), tree)
        };
        self.ui.set_complete_path(path.into());
        self.ui
            .set_complete_path_tree(ModelRc::from(Rc::new(VecModel::from(tree))));
    }

    fn sync_complete_progress(&self) {
        let (stage, scan_done, files_done, files_total, bytes_done, bytes_total, progress) = {
            let st = self.st.borrow();
            let c = &st.complete;
            (
                c.stage as i32,
                c.scan_done as i32,
                c.files_done as i32,
                c.files_total as i32,
                var_pkg::human_size_gb(c.bytes_done),
                var_pkg::human_size_gb(c.bytes_total),
                complete_progress(c),
            )
        };
        self.ui.set_complete_stage(stage);
        self.ui.set_complete_progress(progress);
        self.ui.set_complete_scan_done(scan_done);
        self.ui.set_complete_files_done(files_done);
        self.ui.set_complete_files_total(files_total);
        self.ui.set_complete_bytes_done(bytes_done.into());
        self.ui.set_complete_bytes_total(bytes_total.into());
    }

    fn poll_complete(self: &Rc<Self>) {
        let mut need_sync = false;
        let mut need_progress = false;
        let mut refresh_scan = false;
        let mut refresh_clean_check = false;
        let mut changed_rows = Vec::new();
        {
            let mut st = self.st.borrow_mut();
            let mut clean_check_finished = false;
            if let Some(rx) = st.complete.clean_check_rx.as_ref() {
                match rx.try_recv() {
                    Ok((roots, has_files)) => {
                        st.complete.clean_roots = roots;
                        st.complete.clean_visible = has_files;
                        clean_check_finished = true;
                    }
                    Err(TryRecvError::Empty) => {}
                    Err(TryRecvError::Disconnected) => clean_check_finished = true,
                }
            }
            if clean_check_finished {
                st.complete.clean_check_rx = None;
                need_sync = true;
                if st.complete.clean_check_again {
                    st.complete.clean_check_again = false;
                    refresh_clean_check = true;
                }
            }
            let mut clean_finished = false;
            if let Some(rx) = st.complete.clean_rx.as_ref() {
                match rx.try_recv() {
                    Ok(Ok(_)) => {
                        st.complete.clean_visible = false;
                        st.complete.clean_roots.clear();
                        st.complete.clean_check_rx = None;
                        st.complete.clean_check_again = false;
                        clean_finished = true;
                    }
                    Ok(Err(err)) => {
                        eprintln!("[complete] 清理临时文件失败：{err}");
                        clean_finished = true;
                        refresh_clean_check = true;
                    }
                    Err(TryRecvError::Empty) => {}
                    Err(TryRecvError::Disconnected) => clean_finished = true,
                }
            }
            if clean_finished {
                st.complete.clean_rx = None;
                st.complete.temp_dir.clear();
                need_sync = true;
            }
            if !st.complete.open {
                return;
            }
            let mut scan_events = Vec::new();
            let mut scan_closed = false;
            if let Some(rx) = st.complete.scan_rx.as_ref() {
                loop {
                    match rx.try_recv() {
                        Ok(ev) => scan_events.push(ev),
                        Err(TryRecvError::Empty) => break,
                        Err(TryRecvError::Disconnected) => {
                            scan_closed = true;
                            break;
                        }
                    }
                }
            }
            if scan_closed {
                st.complete.scan_rx = None;
                st.complete.cancel = None;
                if st.complete.stage == 1 {
                    st.complete.stage = 5;
                    need_sync = true;
                }
            }
            for ev in scan_events {
                match ev {
                    ScanEvent::Progress { done } => {
                        st.complete.scan_done = done;
                        need_progress = true;
                    }
                    ScanEvent::Done(items) => {
                        st.complete.items = items;
                        st.complete.stage = 2;
                        st.complete.scan_rx = None;
                        st.complete.cancel = None;
                        need_sync = true;
                    }
                    ScanEvent::Failed(err) => {
                        st.complete.stage = 5;
                        st.complete.error = err;
                        st.complete.scan_rx = None;
                        st.complete.cancel = None;
                        need_sync = true;
                    }
                }
            }
            let mut dl_events = Vec::new();
            let mut dl_closed = false;
            if let Some(rx) = st.complete.download_rx.as_ref() {
                loop {
                    match rx.try_recv() {
                        Ok(ev) => dl_events.push(ev),
                        Err(TryRecvError::Empty) => break,
                        Err(TryRecvError::Disconnected) => {
                            dl_closed = true;
                            break;
                        }
                    }
                }
            }
            if dl_closed {
                st.complete.download_rx = None;
                st.complete.cancel = None;
                if st.complete.stage == 3 {
                    st.complete.stage = 4;
                    need_sync = true;
                }
                refresh_clean_check = true;
            }
            for ev in dl_events {
                match ev {
                    DownloadEvent::TempDir { path } => {
                        st.complete.temp_dir = path;
                        need_sync = true;
                    }
                    DownloadEvent::Started { index } => {
                        if let Some(item) = st.complete.items.get_mut(index) {
                            item.status = complete::STATUS_DOWNLOADING;
                            item.progress = 0.0;
                            item.error.clear();
                            changed_rows.push(index);
                        }
                    }
                    DownloadEvent::Progress {
                        done,
                        total,
                        files_done,
                        files_total,
                    } => {
                        st.complete.bytes_done = done;
                        st.complete.bytes_total = total;
                        st.complete.files_done = files_done;
                        st.complete.files_total = files_total;
                        need_progress = true;
                    }
                    DownloadEvent::ItemProgress { index, progress } => {
                        if let Some(item) = st.complete.items.get_mut(index) {
                            item.progress = progress.clamp(0.0, 1.0);
                            changed_rows.push(index);
                        }
                    }
                    DownloadEvent::Finished { index, error } => {
                        if let Some(item) = st.complete.items.get_mut(index) {
                            match error {
                                Some(err) => {
                                    item.status = complete::STATUS_FAILED;
                                    item.progress = 0.0;
                                    item.error = err;
                                }
                                None => {
                                    item.status = complete::STATUS_DOWNLOADED;
                                    item.progress = 1.0;
                                    item.error.clear();
                                    st.complete.any_downloaded = true;
                                }
                            }
                            changed_rows.push(index);
                        }
                    }
                    DownloadEvent::Done { ok } => {
                        st.complete.stage = 4;
                        st.complete.download_rx = None;
                        st.complete.cancel = None;
                        if ok > 0 || st.complete.any_downloaded {
                            refresh_scan = true;
                        }
                        st.complete.any_downloaded = false;
                        need_sync = true;
                        refresh_clean_check = true;
                    }
                }
            }
        }
        if need_sync {
            self.sync_complete_dialog();
        } else {
            let mut seen_rows = HashSet::new();
            for index in changed_rows {
                if seen_rows.insert(index) {
                    self.update_complete_row(index);
                }
            }
            if need_progress {
                self.sync_complete_progress();
            }
        }
        if refresh_clean_check {
            self.refresh_complete_clean_visible();
        }
        if refresh_scan {
            self.start_scan_all(false);
        }
    }

    // ── 孤儿包 ─────────────────────────────────────────────

    fn open_orphan_dialog(self: &Rc<Self>) {
        let scope = {
            let mut st = self.st.borrow_mut();
            let known: HashSet<String> = st.all.iter().map(|p| path_key(&p.path)).collect();
            let scope: HashSet<PathBuf> = st
                .orphan_selection
                .iter()
                .filter(|p| known.contains(&path_key(p)))
                .cloned()
                .collect();
            let all_presets_loaded = presets::CATEGORIES
                .iter()
                .all(|cat| st.presets.contains_key(cat.key));
            let mut preset_deps = Vec::new();
            let mut preset_root = None;
            if all_presets_loaded {
                preset_deps = st
                    .presets
                    .values()
                    .flatten()
                    .flat_map(|item| item.deps.iter().cloned())
                    .collect::<Vec<_>>();
                preset_deps.sort();
                preset_deps.dedup();
            } else if let Some(game) = st
                .settings
                .selected_game()
                .filter(|game| !game.path.trim().is_empty())
            {
                preset_root = Some(settings::game_root_of(&game.path));
            }
            let page_size = st.settings.page_size.max(1) as usize;
            st.orphan_tree.set_vec(Vec::new());
            st.orphan_cards.set_vec(Vec::new());
            st.orphan_key_index.clear();
            let d = &mut st.orphan;
            d.open = true;
            d.scanning = true;
            d.deleting = false;
            d.scan_rx = None;
            d.delete_rx = None;
            d.scan_scope = scope.clone();
            d.orphans.clear();
            d.orphan_keys.clear();
            d.selection.clear();
            d.selected_dir.clear();
            d.selected_lib = None;
            d.expanded.clear();
            d.search.clear();
            d.page = 0;
            d.page_size = page_size;
            d.paths.clear();
            d.preset_deps = preset_deps;
            d.preset_root = preset_root;
            d.moving = false;
            d.move_rx = None;
            d.move_open = false;
            d.move_target.clear();
            d.move_expanded.clear();
            d.scan_failed = false;
            d.delete_failed_count = 0;
            d.move_failed_count = 0;
            scope
        };
        self.pool.cancel_scope(Scope::Orphan);
        self.ui.set_orphan_open(true);
        self.ui.set_orphan_search_text("".into());
        self.ui.set_orphan_scroll_target(0.0);
        self.ui.set_orphan_scroll_pos(0.0);
        let token = self.ui.get_orphan_scroll_token().wrapping_add(1);
        self.ui.set_orphan_scroll_token(token);
        self.rebuild_orphan_tree();
        self.rebuild_orphan_cards();
        self.start_orphan_scan(scope);
    }

    fn start_orphan_scan(self: &Rc<Self>, scope: HashSet<PathBuf>) {
        if scope.is_empty() {
            let mut st = self.st.borrow_mut();
            st.orphan.scanning = false;
            st.orphan.scan_rx = None;
            st.orphan.scan_failed = false;
            st.orphan.orphans.clear();
            st.orphan.orphan_keys.clear();
            st.orphan.selection.clear();
            st.orphan.paths.clear();
            drop(st);
            self.rebuild_orphan_tree();
            self.rebuild_orphan_cards();
            return;
        }
        let (packages, libraries, preset_deps, preset_root, tx) = {
            let mut st = self.st.borrow_mut();
            let packages = st.all.clone();
            let libraries: Vec<PathBuf> = st
                .libs
                .iter()
                .filter(|l| !l.path.as_os_str().is_empty())
                .map(|l| l.path.clone())
                .collect();
            let (tx, rx) = channel();
            st.orphan.scan_rx = Some(rx);
            st.orphan.scanning = true;
            st.orphan.scan_failed = false;
            st.orphan.scan_scope = scope.clone();
            (
                packages,
                libraries,
                st.orphan.preset_deps.clone(),
                st.orphan.preset_root.clone(),
                tx,
            )
        };
        std::thread::spawn(move || {
            let preset_deps = match preset_root {
                Some(root) => presets::all_dependency_refs(&root),
                None => preset_deps,
            };
            let result = orphan::find_orphans(&packages, &libraries, &scope, &preset_deps);
            let _ = tx.send(result);
        });
        self.sync_orphan_ui();
    }

    fn close_orphan_dialog(self: &Rc<Self>) {
        {
            let mut st = self.st.borrow_mut();
            if st.orphan.deleting || st.orphan.moving {
                return;
            }
            let d = &mut st.orphan;
            d.open = false;
            d.scanning = false;
            d.scan_rx = None;
            d.delete_rx = None;
            d.scan_scope.clear();
            d.orphans.clear();
            d.orphan_keys.clear();
            d.selection.clear();
            d.selected_dir.clear();
            d.selected_lib = None;
            d.expanded.clear();
            d.search.clear();
            d.page = 0;
            d.paths.clear();
            d.preset_deps.clear();
            d.preset_root = None;
            d.moving = false;
            d.move_rx = None;
            d.move_open = false;
            d.move_target.clear();
            d.move_expanded.clear();
            d.scan_failed = false;
            d.delete_failed_count = 0;
            d.move_failed_count = 0;
            st.orphan_key_index.clear();
            st.orphan_tree.set_vec(Vec::new());
            st.orphan_cards.set_vec(Vec::new());
        }
        self.pool.cancel_scope(Scope::Orphan);
        self.ui.set_orphan_open(false);
        self.ui.set_orphan_search_text("".into());
    }

    fn reset_orphan_scroll(&self) {
        self.ui.set_orphan_scroll_target(0.0);
        self.ui.set_orphan_scroll_pos(0.0);
        let token = self.ui.get_orphan_scroll_token().wrapping_add(1);
        self.ui.set_orphan_scroll_token(token);
    }

    fn sync_orphan_ui(&self) {
        let (
            open,
            scanning,
            deleting,
            page_index,
            page_count,
            page_size,
            names,
            delete_failed_count,
            move_failed_count,
            moving,
            move_open,
            move_path,
            scan_failed,
            search_active,
            page_check,
            search_check,
            page_selected,
            page_total,
            search_selected,
            search_total,
            selected_size,
        ) = {
            let st = self.st.borrow();
            let d = &st.orphan;
            let page_size = d.page_size.max(1);
            let page_count = d.paths.len().div_ceil(page_size).max(1);
            let page_index = (d.page + 1).min(page_count).max(1);
            let search_active = !search_terms(&d.search).is_empty();
            let start = d.page.saturating_mul(page_size);
            let page_paths: &[PathBuf] = if start < d.paths.len() {
                let end = (start + page_size).min(d.paths.len());
                &d.paths[start..end]
            } else {
                &[]
            };
            let page_total = page_paths.len();
            let page_selected = page_paths
                .iter()
                .filter(|p| d.selection.contains(*p))
                .count();
            let page_check = check_state_from_counts(page_selected, page_total);
            let (search_selected, search_total) = if search_active {
                let selected = d
                    .paths
                    .iter()
                    .filter(|p| d.selection.contains(*p))
                    .count();
                (selected, d.paths.len())
            } else {
                (0, 0)
            };
            let search_check = if search_active {
                check_state_from_counts(search_selected, search_total)
            } else {
                0
            };
            let selected_keys: HashSet<String> =
                d.selection.iter().map(|p| path_key(p)).collect();
            let mut texts: Vec<String> = Vec::new();
            let mut selected_size_sum = 0u64;
            if !selected_keys.is_empty() {
                for p in &st.all {
                    if !selected_keys.contains(&path_key(&p.path)) {
                        continue;
                    }
                    selected_size_sum += p.size;
                    let text = if p.creator.is_empty() && p.package.is_empty() {
                        p.path
                            .file_name()
                            .map(|n| n.to_string_lossy().to_string())
                            .unwrap_or_default()
                    } else {
                        format!("{}.{}.{}", p.creator, p.package, p.version)
                    };
                    texts.push(text);
                }
                texts.sort_by(|a, b| crate::sort::natural_cmp(a, b));
            }
            let selected_size = if texts.is_empty() {
                String::new()
            } else {
                var_pkg::human_size_gb(selected_size_sum)
            };
            let names: Vec<slint::SharedString> =
                texts.into_iter().map(Into::into).collect();
            (
                d.open,
                d.scanning,
                d.deleting,
                page_index as i32,
                page_count as i32,
                page_size as i32,
                names,
                d.delete_failed_count as i32,
                d.move_failed_count as i32,
                d.moving,
                d.move_open,
                d.move_target.to_string_lossy().to_string(),
                d.scan_failed,
                search_active,
                page_check,
                search_check,
                page_selected as i32,
                page_total as i32,
                search_selected as i32,
                search_total as i32,
                selected_size,
            )
        };
        self.ui.set_orphan_open(open);
        self.ui.set_orphan_scanning(scanning);
        self.ui.set_orphan_deleting(deleting);
        self.ui.set_orphan_page_index(page_index);
        self.ui.set_orphan_page_count(page_count);
        self.ui.set_orphan_page_size(page_size);
        self.ui.set_orphan_page_tokens(ModelRc::from(Rc::new(VecModel::from(
            page_tokens(page_index as usize, page_count as usize),
        ))));
        let selected_count = names.len() as i32;
        self.ui.set_orphan_selected_count(selected_count);
        let names_width = names
            .iter()
            .map(|name| est_text_width(name.as_str()) + 24.0)
            .fold(0.0, f32::max);
        self.ui
            .set_orphan_selected_names(ModelRc::from(Rc::new(VecModel::from(names))));
        self.ui.set_orphan_selected_names_width(names_width);
        self.ui.set_orphan_delete_failed_count(delete_failed_count);
        self.ui.set_orphan_move_failed_count(move_failed_count);
        self.ui.set_orphan_moving(moving);
        self.ui.set_orphan_move_open(move_open);
        self.ui.set_orphan_move_path(move_path.into());
        self.ui.set_orphan_scan_failed(scan_failed);
        self.ui.set_orphan_search_active(search_active);
        self.ui.set_orphan_page_check(page_check);
        self.ui.set_orphan_search_check(search_check);
        self.ui.set_orphan_page_checked(page_selected);
        self.ui.set_orphan_page_total(page_total);
        self.ui.set_orphan_search_selected(search_selected);
        self.ui.set_orphan_search_total(search_total);
        self.ui.set_orphan_selected_size(selected_size.into());
    }

    fn save_orphan_scroll(&self) {
        let key_page = {
            let st = self.st.borrow();
            if !st.orphan.open {
                return;
            }
            (orphan_view_key(&st.orphan), st.orphan.page)
        };
        let y = self.ui.get_orphan_scroll_pos().max(0.0);
        self.st.borrow_mut().orphan.scroll_memo.insert(key_page, y);
    }

    fn save_orphan_page(&self) {
        let key_page = {
            let st = self.st.borrow();
            if !st.orphan.open {
                return;
            }
            (orphan_view_key(&st.orphan), st.orphan.page)
        };
        self.st.borrow_mut().orphan.page_memo.insert(key_page.0, key_page.1);
    }

    fn restore_orphan_scroll(&self) {
        let y = {
            let st = self.st.borrow();
            if !st.orphan.open {
                0.0
            } else {
                st.orphan
                    .scroll_memo
                    .get(&(orphan_view_key(&st.orphan), st.orphan.page))
                    .copied()
                    .unwrap_or(0.0)
            }
        };
        self.ui.set_orphan_scroll_target(y);
        self.ui.set_orphan_scroll_pos(y);
        let token = self.ui.get_orphan_scroll_token().wrapping_add(1);
        self.ui.set_orphan_scroll_token(token);
    }

    fn orphan_tree_toggle_expand(self: &Rc<Self>, path: String) {
        {
            let mut st = self.st.borrow_mut();
            let dir = PathBuf::from(path);
            if !st.orphan.expanded.remove(&dir) {
                st.orphan.expanded.insert(dir);
            }
        }
        self.rebuild_orphan_tree();
    }

    fn orphan_tree_select(self: &Rc<Self>, path: String, row_index: i32) {
        let dir = if path == ALL_LIBS {
            PathBuf::new()
        } else {
            PathBuf::from(path)
        };
        let selected_lib = {
            let st = self.st.borrow();
            let selected_lib = orphan_tree_library_root(&st, row_index.max(0) as usize);
            if st.orphan.selected_dir == dir
                && st.orphan.selected_lib == selected_lib
                && st.orphan.search.is_empty()
            {
                return;
            }
            selected_lib
        };
        self.save_orphan_scroll();
        self.save_orphan_page();
        {
            let mut st = self.st.borrow_mut();
            st.orphan.selected_dir = dir;
            st.orphan.selected_lib = selected_lib;
            st.orphan.search.clear();
            let key = orphan_view_key(&st.orphan);
            st.orphan.page = st.orphan.page_memo.get(&key).copied().unwrap_or(0);
        }
        self.ui.set_orphan_search_text("".into());
        self.rebuild_orphan_tree();
        self.rebuild_orphan_cards();
        self.restore_orphan_scroll();
    }

    fn orphan_clear_selection(self: &Rc<Self>) {
        {
            let mut st = self.st.borrow_mut();
            if st.orphan.scanning || st.orphan.deleting || st.orphan.moving {
                return;
            }
            st.orphan.selection.clear();
            for i in 0..st.orphan_cards.row_count() {
                if let Some(mut card) = st.orphan_cards.row_data(i)
                    && card.selected
                {
                    card.selected = false;
                    st.orphan_cards.set_row_data(i, card);
                }
            }
        }
        self.rebuild_orphan_tree();
        self.sync_orphan_ui();
    }

    fn orphan_tree_toggle_all(self: &Rc<Self>, path: String) {
        let all = path == ALL_LIBS;
        let dir = PathBuf::from(path);
        {
            let mut st = self.st.borrow_mut();
            if st.orphan.scanning || st.orphan.deleting || st.orphan.moving {
                return;
            }
            let paths: Vec<PathBuf> = st
                .orphan
                .orphans
                .iter()
                .filter(|p| all || under(p, &dir))
                .cloned()
                .collect();
            if paths.is_empty() {
                return;
            }
            if all {
                toggle_all_paths(&mut st.orphan.selection, &paths);
            } else {
                let direct: Vec<PathBuf> = paths
                    .iter()
                    .filter(|p| is_direct_child(p, &dir))
                    .cloned()
                    .collect();
                toggle_dir_selection(&mut st.orphan.selection, &paths, &direct);
            }
            let offset = st.orphan.page * st.orphan.page_size.max(1);
            for i in 0..st.orphan_cards.row_count() {
                let selected = {
                    let Some(path) = st.orphan.paths.get(offset + i) else {
                        break;
                    };
                    st.orphan.selection.contains(path)
                };
                if let Some(mut card) = st.orphan_cards.row_data(i)
                    && card.selected != selected
                {
                    card.selected = selected;
                    st.orphan_cards.set_row_data(i, card);
                }
            }
        }
        self.rebuild_orphan_tree();
        self.sync_orphan_ui();
    }

    fn orphan_card_toggle(self: &Rc<Self>, index: usize) {
        {
            let mut st = self.st.borrow_mut();
            if st.orphan.scanning || st.orphan.deleting || st.orphan.moving {
                return;
            }
            let offset = st.orphan.page * st.orphan.page_size.max(1);
            let Some(path) = st.orphan.paths.get(offset + index).cloned() else {
                return;
            };
            let selected = if st.orphan.selection.remove(&path) {
                false
            } else {
                st.orphan.selection.insert(path);
                true
            };
            if let Some(mut card) = st.orphan_cards.row_data(index)
                && card.selected != selected
            {
                card.selected = selected;
                st.orphan_cards.set_row_data(index, card);
            }
        }
        self.rebuild_orphan_tree();
        self.sync_orphan_ui();
    }

    fn sync_orphan_move_tree(&self) {
        let st = self.st.borrow();
        let selected = if st.orphan.move_target.as_os_str().is_empty() {
            String::new()
        } else {
            st.orphan.move_target.to_string_lossy().to_string()
        };
        let rows = library_path_rows(&st, &selected, &st.orphan.move_expanded);
        self.ui
            .set_orphan_move_tree(ModelRc::from(Rc::new(VecModel::from(rows))));
    }

    fn orphan_open_move_dialog(self: &Rc<Self>) {
        {
            let mut st = self.st.borrow_mut();
            if !st.orphan.open
                || st.orphan.scanning
                || st.orphan.deleting
                || st.orphan.moving
            {
                return;
            }
            let selected = st
                .orphan
                .selection
                .iter()
                .filter(|p| st.orphan.orphan_keys.contains(&path_key(p)))
                .count();
            if selected == 0 {
                return;
            }
            st.orphan.move_open = true;
            st.orphan.move_target.clear();
            st.orphan.move_expanded.clear();
        }
        self.sync_orphan_ui();
        self.sync_orphan_move_tree();
    }

    fn orphan_close_move_dialog(self: &Rc<Self>) {
        {
            let mut st = self.st.borrow_mut();
            if st.orphan.moving {
                return;
            }
            st.orphan.move_open = false;
        }
        self.sync_orphan_ui();
    }

    fn orphan_move_toggle_path(self: &Rc<Self>, path: String) {
        {
            let mut st = self.st.borrow_mut();
            if !st.orphan.move_open || st.orphan.moving {
                return;
            }
            let dir = PathBuf::from(path);
            if !st.orphan.move_expanded.remove(&dir) {
                st.orphan.move_expanded.insert(dir);
            }
        }
        self.sync_orphan_move_tree();
    }

    fn orphan_move_pick_path(self: &Rc<Self>, path: String) {
        {
            let mut st = self.st.borrow_mut();
            if !st.orphan.move_open || st.orphan.moving {
                return;
            }
            st.orphan.move_target = PathBuf::from(path);
        }
        self.sync_orphan_ui();
        self.sync_orphan_move_tree();
    }

    fn orphan_confirm_move(self: &Rc<Self>) {
        let (paths, target, tx) = {
            let mut st = self.st.borrow_mut();
            if !st.orphan.open
                || st.orphan.moving
                || st.orphan.deleting
                || st.orphan.scanning
                || !st.orphan.move_open
            {
                return;
            }
            let target = st.orphan.move_target.clone();
            if target.as_os_str().is_empty() {
                return;
            }
            let mut paths: Vec<PathBuf> = st
                .orphan
                .selection
                .iter()
                .filter(|p| st.orphan.orphan_keys.contains(&path_key(p)))
                .cloned()
                .collect();
            if paths.is_empty() {
                return;
            }
            paths.sort();
            let (tx, rx) = channel();
            st.orphan.move_open = false;
            st.orphan.moving = true;
            st.orphan.move_rx = Some(rx);
            st.orphan.move_failed_count = 0;
            (paths, target, tx)
        };
        self.sync_orphan_ui();
        std::thread::spawn(move || {
            let mut moved = Vec::new();
            let mut failed = Vec::new();
            for path in paths {
                match move_orphan_file(&path, &target) {
                    Ok(dest) => moved.push((path, dest)),
                    Err(err) => failed.push((path, err)),
                }
            }
            let _ = tx.send(OrphanMoveResult { moved, failed });
        });
    }

    fn orphan_page_toggle(self: &Rc<Self>) {
        let paths = {
            let st = self.st.borrow();
            if !st.orphan.open
                || st.orphan.scanning
                || st.orphan.deleting
                || st.orphan.moving
            {
                return;
            }
            let page_size = st.orphan.page_size.max(1);
            let start = st.orphan.page.saturating_mul(page_size);
            let end = (start + page_size).min(st.orphan.paths.len());
            if start >= st.orphan.paths.len() {
                Vec::new()
            } else {
                st.orphan.paths[start..end].to_vec()
            }
        };
        self.orphan_toggle_paths(&paths);
    }

    fn orphan_search_toggle(self: &Rc<Self>) {
        let paths = {
            let st = self.st.borrow();
            if !st.orphan.open
                || st.orphan.scanning
                || st.orphan.deleting
                || st.orphan.moving
                || search_terms(&st.orphan.search).is_empty()
            {
                return;
            }
            st.orphan.paths.clone()
        };
        self.orphan_toggle_paths(&paths);
    }

    fn orphan_toggle_paths(self: &Rc<Self>, paths: &[PathBuf]) {
        if paths.is_empty() {
            return;
        }
        let mut st = self.st.borrow_mut();
        if st.orphan.scanning || st.orphan.deleting || st.orphan.moving {
            return;
        }
        let paths: Vec<PathBuf> = paths
            .iter()
            .filter(|p| st.orphan.orphan_keys.contains(&path_key(p)))
            .cloned()
            .collect();
        if paths.is_empty() {
            return;
        }
        let all_selected = paths.iter().all(|p| st.orphan.selection.contains(p));
        for p in paths {
            if all_selected {
                st.orphan.selection.remove(&p);
            } else {
                st.orphan.selection.insert(p);
            }
        }
        let offset = st.orphan.page * st.orphan.page_size.max(1);
        for i in 0..st.orphan_cards.row_count() {
            let selected = {
                let Some(path) = st.orphan.paths.get(offset + i) else {
                    break;
                };
                st.orphan.selection.contains(path)
            };
            if let Some(mut card) = st.orphan_cards.row_data(i)
                && card.selected != selected
            {
                card.selected = selected;
                st.orphan_cards.set_row_data(i, card);
            }
        }
        drop(st);
        self.rebuild_orphan_tree();
        self.sync_orphan_ui();
    }

    fn orphan_search_edited(self: &Rc<Self>, text: String) {
        {
            let st = self.st.borrow();
            if st.orphan.search == text {
                return;
            }
        }
        self.save_orphan_scroll();
        {
            let mut st = self.st.borrow_mut();
            st.orphan.search = text;
            st.orphan.page = 0;
        }
        self.rebuild_orphan_cards();
        self.restore_orphan_scroll();
    }

    fn orphan_page_selected(self: &Rc<Self>, page: i32) {
        let page = {
            let st = self.st.borrow();
            let page_size = st.orphan.page_size.max(1);
            let page_count = st.orphan.paths.len().div_ceil(page_size).max(1);
            let next = (page.max(1) as usize - 1).min(page_count - 1);
            if next == st.orphan.page {
                return;
            }
            next
        };
        self.save_orphan_scroll();
        self.st.borrow_mut().orphan.page = page;
        self.rebuild_orphan_cards();
        self.restore_orphan_scroll();
    }

    fn orphan_page_size_changed(self: &Rc<Self>, size: i32) {
        let size = settings::normalize_page_size(size.max(0) as u32) as usize;
        {
            let mut st = self.st.borrow_mut();
            if st.orphan.page_size == size {
                return;
            }
            st.orphan.page_size = size;
            st.orphan.page = 0;
        }
        self.rebuild_orphan_cards();
        self.reset_orphan_scroll();
    }

    fn rebuild_orphan_tree(&self) {
        let all_label = self
            .ui
            .global::<I18n>()
            .get_all_libraries()
            .to_string();
        let st = self.st.borrow();
        let d = &st.orphan;
        let selected_lib = if d.selected_dir.as_os_str().is_empty() {
            None
        } else {
            d.selected_lib
                .filter(|i| {
                    st.libs
                        .get(*i)
                        .is_some_and(|lib| under(&d.selected_dir, &lib.path))
                })
                .or_else(|| library_index_for_path(&st.libs, &d.selected_dir))
        };
        let ctx = TreeCtx {
            all: &st.all,
            expanded: &d.expanded,
            selected: &d.selected_dir,
            selected_lib,
            select_within_lib: true,
            selection: &d.selection,
            allowed: Some(&d.orphan_keys),
            count_allowed: None,
            hide_empty: true,
        };
        let mut rows = Vec::new();
        let count = st
            .all
            .iter()
            .filter(|p| d.orphan_keys.contains(&path_key(&p.path)))
            .count() as i32;
        let selected_count = st
            .all
            .iter()
            .filter(|p| {
                d.orphan_keys.contains(&path_key(&p.path))
                    && d.selection.contains(&p.path)
            })
            .count() as i32;
        let check_state = if selected_count == 0 {
            0
        } else if count > 0 && selected_count >= count {
            1
        } else {
            2
        };
        rows.push(TreeRow {
            label: all_label.into(),
            path: ALL_LIBS.into(),
            depth: 0,
            has_children: false,
            expanded: false,
            selected: d.selected_dir.as_os_str().is_empty(),
            header: false,
            preset: false,
            rule: false,
            rule_group: false,
            ancestor: false,
            check_disabled: false,
            fresh: false,
            count,
            selected_count,
            check_state,
        });
        for (i, lib) in st.libs.iter().enumerate() {
            if lib.path.as_os_str().is_empty() {
                continue;
            }
            flatten_tree(
                &lib.path,
                0,
                &lib.name,
                i,
                RootMark {
                    scanning: false,
                    fresh: false,
                },
                &ctx,
                &mut rows,
            );
        }
        st.orphan_tree.set_vec(rows);
    }

    fn rebuild_orphan_cards(&self) {
        let mut jobs = Vec::new();
        {
            let mut st = self.st.borrow_mut();
            st.orphan_key_index.clear();
            let search = st.orphan.search.clone();
            let terms = search_terms(&search);
            let joined = terms.join(" ");
            let dot_hit = search.contains('.');
            let search_active = !terms.is_empty();
            let dir = st.orphan.selected_dir.clone();
            let allowed = st.orphan.orphan_keys.clone();
            let all = std::mem::take(&mut st.all);
            let mut refs: Vec<(usize, u16)> = if search_active {
                all.iter()
                    .enumerate()
                    .filter_map(|(i, p)| {
                        if !allowed.contains(&path_key(&p.path)) {
                            return None;
                        }
                        package_search_score(p, &terms).map(|score| (i, score))
                    })
                    .collect()
            } else {
                all.iter()
                    .enumerate()
                    .filter(|(_, p)| {
                        allowed.contains(&path_key(&p.path))
                            && (dir.as_os_str().is_empty() || under(&p.path, &dir))
                    })
                    .map(|(i, _)| (i, 0))
                    .collect()
            };
            if !search_active {
                refs.sort_by(|a, b| card_order(&all[a.0], &all[b.0]));
            } else {
                refs.sort_by(|a, b| {
                    b.1.cmp(&a.1)
                        .then_with(|| {
                            crate::sort::natural_cmp(&all[a.0].package, &all[b.0].package)
                        })
                        .then_with(|| all[a.0].path.cmp(&all[b.0].path))
                });
            }
            let total = refs.len();
            let page_size = st.orphan.page_size.max(1);
            let page_count = total.div_ceil(page_size).max(1);
            if st.orphan.page >= page_count {
                st.orphan.page = page_count - 1;
            }
            let start = st.orphan.page * page_size;
            let end = (start + page_size).min(total);
            let mut cards = Vec::with_capacity(end.saturating_sub(start));
            for (idx, &(pi, _)) in refs[start..end].iter().enumerate() {
                let p = &all[pi];
                let cached = cached_image(&mut st, p.key);
                let has = cached.is_some();
                let (r, g, b) = p.kind.rgb();
                let name_hl = mark_dot_hits(
                    &crate::search::highlight_parts(&p.package, &p.pinyin, &joined),
                    &search,
                );
                let name_parts = text_parts(&name_hl);
                let creator_hl = mark_dot_hits(
                    &crate::search::highlight_parts(&p.creator, &p.creator_pinyin, &joined),
                    &search,
                );
                let (tip_lines, tip_measure) = build_tip_lines(
                    &p.creator,
                    &p.package,
                    &creator_hl,
                    &name_hl,
                    false,
                    dot_hit,
                );
                let mut creator = creator_hl;
                creator.push((".".to_string(), dot_hit));
                cards.push(VarCard {
                    key: p.key.to_string().into(),
                    creator: p.creator.clone().into(),
                    name: p.package.clone().into(),
                    version: version_text(&p.version).into(),
                    dir_path: card_dir_display(&st.libs, &p.path).into(),
                    kind: p.kind.index(),
                    badge_color: slint::Color::from_rgb_u8(r, g, b),
                    selected: st.orphan.selection.contains(&p.path),
                    dependency: false,
                    has_preview: has,
                    image: cached.unwrap_or_default(),
                    size_text: var_pkg::human_size(p.size).into(),
                    deps: p.dependencies.len() as i32,
                    preset: false,
                    preset_kind: -1,
                    name_parts,
                    creator_parts: text_parts(&creator),
                    tip_lines,
                    tip_measure: tip_measure.into(),
                });
                let key = p.key;
                st.orphan_key_index.insert(key, idx);
                if !has
                    && !st.failed.contains(&key)
                    && let Some(preview) = &p.preview
                {
                    jobs.push(Job {
                        key,
                        var: p.path.clone(),
                        preview: preview.clone(),
                    });
                }
            }
            st.orphan.paths = refs
                .iter()
                .map(|(pi, _)| all[*pi].path.clone())
                .collect();
            st.orphan_cards.set_vec(cards);
            st.all = all;
        }
        self.schedule_thumbs(Scope::Orphan, jobs);
        self.sync_orphan_ui();
    }

    fn refresh_orphan_dialog(&self) {
        {
            let mut st = self.st.borrow_mut();
            if !st.orphan.open {
                return;
            }
            if !st.orphan.selected_dir.as_os_str().is_empty()
                && !st
                    .orphan
                    .orphans
                    .iter()
                    .any(|p| under(p, &st.orphan.selected_dir))
            {
                st.orphan.selected_dir.clear();
                st.orphan.selected_lib = None;
            }
        }
        self.rebuild_orphan_tree();
        self.rebuild_orphan_cards();
        if self.st.borrow().orphan.move_open {
            self.sync_orphan_move_tree();
        }
    }

    fn orphan_confirm_delete(self: &Rc<Self>) {
        let (paths, tx) = {
            let mut st = self.st.borrow_mut();
            if !st.orphan.open
                || st.orphan.deleting
                || st.orphan.scanning
                || st.orphan.moving
            {
                return;
            }
            let mut paths: Vec<PathBuf> = st
                .orphan
                .selection
                .iter()
                .filter(|p| st.orphan.orphan_keys.contains(&path_key(p)))
                .cloned()
                .collect();
            if paths.is_empty() {
                return;
            }
            paths.sort();
            let (tx, rx) = channel();
            st.orphan.deleting = true;
            st.orphan.delete_rx = Some(rx);
            st.orphan.delete_failed_count = 0;
            (paths, tx)
        };
        self.sync_orphan_ui();
        std::thread::spawn(move || {
            let mut deleted = Vec::new();
            let mut failed = Vec::new();
            for path in paths {
                match recycle::send_to_recycle_bin(&path) {
                    Ok(()) => deleted.push(path),
                    Err(err) => failed.push((path, err)),
                }
            }
            let _ = tx.send(OrphanDeleteResult { deleted, failed });
        });
    }

    fn remove_deleted_packages(self: &Rc<Self>, deleted: &[PathBuf]) {
        let changed = {
            let mut st = self.st.borrow_mut();
            let deleted_keys: HashSet<String> =
                deleted.iter().map(|p| path_key(p)).collect();
            let before = st.all.len();
            st.all
                .retain(|p| !deleted_keys.contains(&path_key(&p.path)));
            if st.all.len() == before {
                false
            } else {
                st.pkg_cache = None;
                let known: HashSet<String> =
                    st.all.iter().map(|p| path_key(&p.path)).collect();
                let (dropped_sync, dropped_complete, dropped_orphan, dropped_duplicate) =
                    prune_selection_sets(&mut st, &known);
                prune_orphan_dialog_paths(&mut st, &known);
                prune_duplicate_dialog_paths(&mut st, &known);
                let dropped_any = dropped_sync
                    || dropped_complete
                    || dropped_orphan
                    || dropped_duplicate;
                if dropped_any {
                    if (dropped_sync && st.preview_mode == 0)
                        || (dropped_complete && st.preview_mode == 1)
                        || (dropped_orphan && st.preview_mode == 2)
                        || (dropped_duplicate && st.preview_mode == 3)
                    {
                        self.selection_changed(&mut st);
                    } else {
                        refresh_tree_checks(&mut st);
                    }
                }
                if dropped_sync {
                    if st.preview_mode != 0 {
                        st.selection_gen = st.selection_gen.wrapping_add(1);
                    }
                    forget_sync_dep_paths(&mut st);
                    write_vars_for_mode(&mut st, 0);
                }
                if dropped_complete {
                    write_vars_for_mode(&mut st, 1);
                }
                if dropped_orphan {
                    write_vars_for_mode(&mut st, 2);
                }
                if dropped_duplicate {
                    write_vars_for_mode(&mut st, 3);
                }
                if dropped_any {
                    crate::settings::save(&st.settings);
                }
                let deps_before = st.dep_paths.len();
                st.dep_paths.retain(|k| known.contains(k));
                if st.dep_paths.len() != deps_before {
                    remember_dep_paths(&mut st);
                }
                if st.search_active {
                    self.refresh_search(&mut st);
                }
                st.cards_dirty = true;
                true
            }
        };
        if changed {
            let cache = self
                .st
                .borrow()
                .all
                .iter()
                .map(|p| (p.key, p.clone()))
                .collect();
            cache::save_owned(cache);
            self.sync_selection_counts(&self.st.borrow());
            self.rebuild_libraries();
            self.rebuild_tree();
            if self.st.borrow().page == 1 {
                self.rebuild_cards();
            }
            if self.st.borrow().cover.open {
                self.rebuild_cover_tree();
                self.rebuild_cover_options();
            }
            self.refresh_var_picker();
            self.refresh_duplicate_dialog();
        }
    }

    fn remove_moved_packages(self: &Rc<Self>, moved: &[(PathBuf, PathBuf)]) {
        if moved.is_empty() {
            return;
        }
        let actual_removed: Vec<PathBuf> = moved
            .iter()
            .filter(|(from, to)| path_key(from) != path_key(to))
            .map(|(from, _)| from.clone())
            .collect();
        if !actual_removed.is_empty() {
            self.remove_deleted_packages(&actual_removed);
        }
        let moved_keys: HashSet<String> =
            moved.iter().map(|(from, _)| path_key(from)).collect();
        let orphan_preview_changed = {
            let mut st = self.st.borrow_mut();
            let before = st.orphan_selection.len();
            st.orphan_selection
                .retain(|p| !moved_keys.contains(&path_key(p)));
            let changed = st.orphan_selection.len() != before;
            st.orphan
                .selection
                .retain(|p| !moved_keys.contains(&path_key(p)));
            st.orphan
                .scan_scope
                .retain(|p| !moved_keys.contains(&path_key(p)));
            st.orphan
                .orphans
                .retain(|p| !moved_keys.contains(&path_key(p)));
            st.orphan.orphan_keys.retain(|k| !moved_keys.contains(k));
            st.orphan.paths.retain(|p| !moved_keys.contains(&path_key(p)));
            if changed {
                if st.preview_mode == 2 {
                    self.selection_changed(&mut st);
                } else {
                    refresh_tree_checks(&mut st);
                }
                write_vars_for_mode(&mut st, 2);
                crate::settings::save(&st.settings);
                st.cards_dirty = true;
            }
            changed
        };
        if orphan_preview_changed {
            self.sync_selection_counts(&self.st.borrow());
            self.rebuild_tree();
            if self.st.borrow().page == 1 {
                self.rebuild_cards();
            }
        }
    }

    fn poll_orphan(self: &Rc<Self>) {
        let mut scan_result = None;
        let mut scan_dead = false;
        {
            let mut st = self.st.borrow_mut();
            if let Some(rx) = st.orphan.scan_rx.as_ref() {
                match rx.try_recv() {
                    Ok(paths) => scan_result = Some(paths),
                    Err(TryRecvError::Empty) => {}
                    Err(TryRecvError::Disconnected) => scan_dead = true,
                }
                if scan_result.is_some() || scan_dead {
                    st.orphan.scan_rx = None;
                }
            }
        }
        if let Some(paths) = scan_result {
            {
                let mut st = self.st.borrow_mut();
                let known: HashSet<String> =
                    st.all.iter().map(|p| path_key(&p.path)).collect();
                let mut seen = HashSet::new();
                let orphans: Vec<PathBuf> = paths
                    .into_iter()
                    .filter(|p| {
                        let key = path_key(p);
                        known.contains(&key) && seen.insert(key)
                    })
                    .collect();
                let keys: HashSet<String> =
                    orphans.iter().map(|p| path_key(p)).collect();
                st.orphan.orphans = orphans;
                st.orphan.orphan_keys = keys.clone();
                st.orphan.selection.retain(|p| keys.contains(&path_key(p)));
                st.orphan.scanning = false;
                st.orphan.scan_failed = false;
                if !st.orphan.selected_dir.as_os_str().is_empty()
                    && !st
                        .orphan
                        .orphans
                        .iter()
                        .any(|p| under(p, &st.orphan.selected_dir))
                {
                    st.orphan.selected_dir.clear();
                    st.orphan.selected_lib = None;
                }
            }
            self.rebuild_orphan_tree();
            self.rebuild_orphan_cards();
            return;
        }
        if scan_dead {
            let mut st = self.st.borrow_mut();
            st.orphan.scanning = false;
            st.orphan.scan_failed = true;
            drop(st);
            self.sync_orphan_ui();
        }

        let mut move_result = None;
        {
            let mut st = self.st.borrow_mut();
            if let Some(rx) = st.orphan.move_rx.as_ref() {
                match rx.try_recv() {
                    Ok(result) => {
                        move_result = Some(result);
                        st.orphan.move_rx = None;
                    }
                    Err(TryRecvError::Empty) => {}
                    Err(TryRecvError::Disconnected) => {
                        st.orphan.move_rx = None;
                        move_result = Some(OrphanMoveResult {
                            moved: Vec::new(),
                            failed: Vec::new(),
                        });
                    }
                }
            }
        }
        if let Some(result) = move_result {
            for (path, err) in &result.failed {
                eprintln!("[orphan] 移动失败：{}：{err}", path.display());
            }
            {
                let mut st = self.st.borrow_mut();
                st.orphan.moving = false;
                st.orphan.move_failed_count = result.failed.len();
            }
            if !result.moved.is_empty() {
                self.remove_moved_packages(&result.moved);
                let scope = self.st.borrow().orphan.scan_scope.clone();
                if scope.is_empty() {
                    {
                        let mut st = self.st.borrow_mut();
                        st.orphan.scanning = false;
                        st.orphan.scan_rx = None;
                    }
                    self.refresh_orphan_dialog();
                } else {
                    self.rebuild_orphan_tree();
                    self.rebuild_orphan_cards();
                    self.start_orphan_scan(scope);
                }
            }
            self.sync_orphan_ui();
            return;
        }

        let mut delete_result = None;
        {
            let mut st = self.st.borrow_mut();
            if let Some(rx) = st.orphan.delete_rx.as_ref() {
                match rx.try_recv() {
                    Ok(result) => {
                        delete_result = Some(result);
                        st.orphan.delete_rx = None;
                    }
                    Err(TryRecvError::Empty) => {}
                    Err(TryRecvError::Disconnected) => {
                        st.orphan.delete_rx = None;
                        delete_result = Some(OrphanDeleteResult {
                            deleted: Vec::new(),
                            failed: Vec::new(),
                        });
                    }
                }
            }
        }
        let Some(result) = delete_result else {
            return;
        };
        for (path, err) in &result.failed {
            eprintln!(
                "[orphan] 删除到回收站失败：{}：{err}",
                path.display()
            );
        }
        let had_deleted = !result.deleted.is_empty();
        {
            let mut st = self.st.borrow_mut();
            st.orphan.deleting = false;
            st.orphan.delete_failed_count = result.failed.len();
        }
        if had_deleted {
            self.remove_deleted_packages(&result.deleted);
            let scope = self.st.borrow().orphan.scan_scope.clone();
            if scope.is_empty() {
                {
                    let mut st = self.st.borrow_mut();
                    st.orphan.scanning = false;
                    st.orphan.scan_rx = None;
                }
                self.refresh_orphan_dialog();
            } else {
                self.rebuild_orphan_tree();
                self.rebuild_orphan_cards();
                self.start_orphan_scan(scope);
            }
        }
        self.sync_orphan_ui();
    }

    // ── 重复包 ─────────────────────────────────────────────

    fn open_duplicate_dialog(self: &Rc<Self>) {
        let scope = {
            let mut st = self.st.borrow_mut();
            let known: HashSet<String> = st.all.iter().map(|p| path_key(&p.path)).collect();
            let scope: HashSet<PathBuf> = st
                .duplicate_selection
                .iter()
                .filter(|p| known.contains(&path_key(p)))
                .cloned()
                .collect();
            let page_size = st.settings.page_size.max(1) as usize;
            st.duplicate_tree.set_vec(Vec::new());
            st.duplicate_rows.set_vec(Vec::new());
            st.duplicate_key_index.clear();
            let d = &mut st.duplicate;
            d.open = true;
            d.scanning = true;
            d.deleting = false;
            d.scan_rx = None;
            d.delete_rx = None;
            d.scan_scope = scope.clone();
            d.groups.clear();
            d.duplicate_keys.clear();
            d.selection.clear();
            d.base_selection.clear();
            d.selected_dir.clear();
            d.selected_lib = None;
            d.expanded.clear();
            d.search.clear();
            d.page = 0;
            d.page_size = page_size;
            d.visible_groups.clear();
            d.sort_key = 2;
            d.sort_asc = true;
            d.path_filter.clear();
            d.filter_open = false;
            d.filter_paths.clear();
            d.moving = false;
            d.move_rx = None;
            d.move_open = false;
            d.move_target.clear();
            d.move_expanded.clear();
            d.scan_failed = false;
            d.delete_failed_count = 0;
            d.move_failed_count = 0;
            scope
        };
        self.pool.cancel_scope(Scope::Duplicate);
        self.ui.set_duplicate_open(true);
        self.ui.set_duplicate_search_text("".into());
        self.ui.set_duplicate_scroll_target(0.0);
        self.ui.set_duplicate_scroll_pos(0.0);
        let token = self.ui.get_duplicate_scroll_token().wrapping_add(1);
        self.ui.set_duplicate_scroll_token(token);
        self.rebuild_duplicate_tree();
        self.rebuild_duplicate_rows();
        self.start_duplicate_scan(scope);
    }

    fn start_duplicate_scan(self: &Rc<Self>, scope: HashSet<PathBuf>) {
        if scope.is_empty() {
            let mut st = self.st.borrow_mut();
            st.duplicate.scanning = false;
            st.duplicate.scan_rx = None;
            st.duplicate.scan_failed = false;
            st.duplicate.groups.clear();
            st.duplicate.duplicate_keys.clear();
            st.duplicate.selection.clear();
            st.duplicate.base_selection.clear();
            st.duplicate.visible_groups.clear();
            drop(st);
            self.rebuild_duplicate_tree();
            self.rebuild_duplicate_rows();
            return;
        }
        let (packages, tx) = {
            let mut st = self.st.borrow_mut();
            let packages = st.all.clone();
            let (tx, rx) = channel();
            st.duplicate.scan_rx = Some(rx);
            st.duplicate.scanning = true;
            st.duplicate.scan_failed = false;
            st.duplicate.scan_scope = scope.clone();
            (packages, tx)
        };
        std::thread::spawn(move || {
            let result = duplicate::find_duplicates(&packages, &scope);
            let _ = tx.send(result);
        });
        self.sync_duplicate_ui();
    }

    fn close_duplicate_dialog(self: &Rc<Self>) {
        {
            let mut st = self.st.borrow_mut();
            if st.duplicate.deleting || st.duplicate.moving {
                return;
            }
            let d = &mut st.duplicate;
            d.open = false;
            d.scanning = false;
            d.scan_rx = None;
            d.delete_rx = None;
            d.scan_scope.clear();
            d.groups.clear();
            d.duplicate_keys.clear();
            d.selection.clear();
            d.base_selection.clear();
            d.selected_dir.clear();
            d.selected_lib = None;
            d.expanded.clear();
            d.search.clear();
            d.page = 0;
            d.visible_groups.clear();
            d.path_filter.clear();
            d.filter_open = false;
            d.filter_paths.clear();
            d.moving = false;
            d.move_rx = None;
            d.move_open = false;
            d.move_target.clear();
            d.move_expanded.clear();
            d.scan_failed = false;
            d.delete_failed_count = 0;
            d.move_failed_count = 0;
            st.duplicate_key_index.clear();
            st.duplicate_tree.set_vec(Vec::new());
            st.duplicate_rows.set_vec(Vec::new());
        }
        self.pool.cancel_scope(Scope::Duplicate);
        self.ui.set_duplicate_open(false);
        self.ui.set_duplicate_search_text("".into());
    }

    fn reset_duplicate_scroll(&self) {
        self.ui.set_duplicate_scroll_target(0.0);
        self.ui.set_duplicate_scroll_pos(0.0);
        let token = self.ui.get_duplicate_scroll_token().wrapping_add(1);
        self.ui.set_duplicate_scroll_token(token);
    }

    fn save_duplicate_scroll(&self) {
        let key_page = {
            let st = self.st.borrow();
            if !st.duplicate.open {
                return;
            }
            (duplicate_view_key(&st.duplicate), st.duplicate.page)
        };
        let y = self.ui.get_duplicate_scroll_pos().max(0.0);
        self.st
            .borrow_mut()
            .duplicate
            .scroll_memo
            .insert(key_page, y);
    }

    fn save_duplicate_page(&self) {
        let key_page = {
            let st = self.st.borrow();
            if !st.duplicate.open {
                return;
            }
            (duplicate_view_key(&st.duplicate), st.duplicate.page)
        };
        self.st
            .borrow_mut()
            .duplicate
            .page_memo
            .insert(key_page.0, key_page.1);
    }

    fn restore_duplicate_scroll(&self) {
        let y = {
            let st = self.st.borrow();
            if !st.duplicate.open {
                0.0
            } else {
                st.duplicate
                    .scroll_memo
                    .get(&(duplicate_view_key(&st.duplicate), st.duplicate.page))
                    .copied()
                    .unwrap_or(0.0)
            }
        };
        self.ui.set_duplicate_scroll_target(y);
        self.ui.set_duplicate_scroll_pos(y);
        let token = self.ui.get_duplicate_scroll_token().wrapping_add(1);
        self.ui.set_duplicate_scroll_token(token);
    }

    fn duplicate_page_path_list(&self, d: &DuplicateState, page_only: bool) -> Vec<PathBuf> {
        let page_size = d.page_size.max(1);
        let start = d.page.saturating_mul(page_size);
        let end = if page_only {
            (start + page_size).min(d.visible_groups.len())
        } else {
            d.visible_groups.len()
        };
        if start >= end {
            return Vec::new();
        }
        let mut paths = Vec::new();
        for &gi in &d.visible_groups[start..end] {
            if let Some(g) = d.groups.get(gi) {
                paths.extend(g.paths.iter().cloned());
            }
        }
        paths
    }

    fn sync_duplicate_ui(&self) {
        let (
            open,
            scanning,
            deleting,
            page_index,
            page_count,
            page_size,
            page_items,
            names,
            delete_failed_count,
            move_failed_count,
            moving,
            move_open,
            move_path,
            scan_failed,
            search_active,
            page_check,
            search_check,
            page_selected,
            page_total,
            search_selected,
            search_total,
            selected_size,
            sort_key_text,
            sort_asc,
            path_filter_open,
            path_filter_active,
            path_filter_reveal_index,
        ) = {
            let st = self.st.borrow();
            let d = &st.duplicate;
            let sort_key_text = match d.sort_key {
                0 => "select",
                1 => "size",
                2 => "name",
                3 => "path",
                _ => "modified",
            };
            let page_size = d.page_size.max(1);
            let page_count = d.visible_groups.len().div_ceil(page_size).max(1);
            let page_index = (d.page + 1).min(page_count).max(1);
            let start = d.page.saturating_mul(page_size);
            let page_end = (start + page_size).min(d.visible_groups.len());
            let page_items = page_end.saturating_sub(start);
            let search_active = !search_terms(&d.search).is_empty();
            let page_paths = self.duplicate_page_path_list(d, true);
            let all_paths = self.duplicate_page_path_list(d, false);
            let page_total = page_paths.len();
            let page_selected = page_paths
                .iter()
                .filter(|p| d.selection.contains(*p))
                .count();
            let page_check = check_state_from_counts(page_selected, page_total);
            let (search_selected, search_total) = if search_active {
                let selected = all_paths
                    .iter()
                    .filter(|p| d.selection.contains(*p))
                    .count();
                (selected, all_paths.len())
            } else {
                (0, 0)
            };
            let search_check = if search_active {
                check_state_from_counts(search_selected, search_total)
            } else {
                0
            };
            let selected_keys: HashSet<String> =
                d.selection.iter().map(|p| path_key(p)).collect();
            let mut selected_paths: Vec<PathBuf> = Vec::new();
            let mut selected_size_sum = 0u64;
            for pkg in &st.all {
                if selected_keys.contains(&path_key(&pkg.path)) {
                    selected_size_sum += pkg.size;
                    selected_paths.push(pkg.path.clone());
                }
            }
            selected_paths.sort_by_key(|a| path_key(a));
            let mut texts = unique_path_labels(&selected_paths);
            texts.sort_by(|a, b| crate::sort::natural_cmp(a, b));
            let selected_size = if selected_paths.is_empty() {
                String::new()
            } else {
                var_pkg::human_size_gb(selected_size_sum)
            };
            let names: Vec<slint::SharedString> =
                texts.into_iter().map(Into::into).collect();
            (
                d.open,
                d.scanning,
                d.deleting,
                page_index as i32,
                page_count as i32,
                page_size as i32,
                page_items as i32,
                names,
                d.delete_failed_count as i32,
                d.move_failed_count as i32,
                d.moving,
                d.move_open,
                d.move_target.to_string_lossy().to_string(),
                d.scan_failed,
                search_active,
                page_check,
                search_check,
                page_selected as i32,
                page_total as i32,
                search_selected as i32,
                search_total as i32,
                selected_size,
                sort_key_text,
                d.sort_asc,
                d.filter_open,
                !d.path_filter.is_empty(),
                d.filter_paths
                    .iter()
                    .position(|p| d.path_filter.contains_key(&path_key(p)))
                    .map(|i| i as i32)
                    .unwrap_or(-1),
            )
        };
        self.ui.set_duplicate_open(open);
        self.ui.set_duplicate_scanning(scanning);
        self.ui.set_duplicate_deleting(deleting);
        self.ui.set_duplicate_page_index(page_index);
        self.ui.set_duplicate_page_count(page_count);
        self.ui.set_duplicate_page_size(page_size);
        self.ui.set_duplicate_page_items(page_items);
        self.ui.set_duplicate_page_tokens(ModelRc::from(Rc::new(VecModel::from(
            page_tokens(page_index as usize, page_count as usize),
        ))));
        let selected_count = names.len() as i32;
        self.ui.set_duplicate_selected_count(selected_count);
        let names_width = names
            .iter()
            .map(|name| est_text_width(name.as_str()) + 24.0)
            .fold(0.0, f32::max);
        self.ui
            .set_duplicate_selected_names(ModelRc::from(Rc::new(VecModel::from(names))));
        self.ui.set_duplicate_selected_names_width(names_width);
        self.ui.set_duplicate_delete_failed_count(delete_failed_count);
        self.ui.set_duplicate_move_failed_count(move_failed_count);
        self.ui.set_duplicate_moving(moving);
        self.ui.set_duplicate_move_open(move_open);
        self.ui.set_duplicate_move_path(move_path.into());
        self.ui.set_duplicate_scan_failed(scan_failed);
        self.ui.set_duplicate_search_active(search_active);
        self.ui.set_duplicate_page_check(page_check);
        self.ui.set_duplicate_search_check(search_check);
        self.ui.set_duplicate_page_checked(page_selected);
        self.ui.set_duplicate_page_total(page_total);
        self.ui.set_duplicate_search_selected(search_selected);
        self.ui.set_duplicate_search_total(search_total);
        self.ui.set_duplicate_selected_size(selected_size.into());
        self.ui.set_duplicate_sort_key(sort_key_text.into());
        self.ui.set_duplicate_sort_asc(sort_asc);
        self.ui.set_duplicate_path_filter_open(path_filter_open);
        self.ui
            .set_duplicate_path_filter_active(path_filter_active);
        self.ui
            .set_duplicate_path_filter_reveal_index(path_filter_reveal_index);
    }

    fn duplicate_tree_toggle_expand(self: &Rc<Self>, path: String) {
        {
            let mut st = self.st.borrow_mut();
            let dir = PathBuf::from(path);
            if !st.duplicate.expanded.remove(&dir) {
                st.duplicate.expanded.insert(dir);
            }
        }
        self.rebuild_duplicate_tree();
    }

    fn duplicate_tree_select(self: &Rc<Self>, path: String, row_index: i32) {
        let dir = if path == ALL_LIBS {
            PathBuf::new()
        } else {
            PathBuf::from(path)
        };
        let selected_lib = {
            let st = self.st.borrow();
            let selected_lib = duplicate_tree_library_root(&st, row_index.max(0) as usize);
            if st.duplicate.selected_dir == dir
                && st.duplicate.selected_lib == selected_lib
                && st.duplicate.search.is_empty()
                && st.duplicate.path_filter.is_empty()
            {
                return;
            }
            selected_lib
        };
        self.save_duplicate_scroll();
        self.save_duplicate_page();
        {
            let mut st = self.st.borrow_mut();
            if !st.duplicate.path_filter.is_empty() {
                st.duplicate.selection =
                    std::mem::take(&mut st.duplicate.base_selection);
            }
            st.duplicate.path_filter.clear();
            st.duplicate.filter_open = false;
            st.duplicate.filter_paths.clear();
            st.duplicate.selected_dir = dir;
            st.duplicate.selected_lib = selected_lib;
            st.duplicate.search.clear();
            let key = duplicate_view_key(&st.duplicate);
            st.duplicate.page = st.duplicate.page_memo.get(&key).copied().unwrap_or(0);
        }
        self.ui.set_duplicate_search_text("".into());
        self.rebuild_duplicate_rows();
        self.rebuild_duplicate_tree();
        self.restore_duplicate_scroll();
    }

    fn duplicate_clear_selection(self: &Rc<Self>) {
        {
            let mut st = self.st.borrow_mut();
            if st.duplicate.scanning || st.duplicate.deleting || st.duplicate.moving {
                return;
            }
            if st.duplicate.path_filter.is_empty() {
                st.duplicate.selection.clear();
            } else {
                let filtered = duplicate_visible_key_set(&st.duplicate);
                st.duplicate
                    .selection
                    .retain(|p| !filtered.contains(&path_key(p)));
            }
            for i in 0..st.duplicate_rows.row_count() {
                let selected = st
                    .duplicate_rows
                    .row_data(i)
                    .map(|r| {
                        st.duplicate
                            .selection
                            .contains(&PathBuf::from(r.path.as_str()))
                    })
                    .unwrap_or(false);
                if let Some(mut row) = st.duplicate_rows.row_data(i)
                    && row.selected != selected
                {
                    row.selected = selected;
                    st.duplicate_rows.set_row_data(i, row);
                }
            }
        }
        self.rebuild_duplicate_tree();
        self.sync_duplicate_ui();
    }

    fn duplicate_clear_path_filter(self: &Rc<Self>) {
        self.save_duplicate_scroll();
        self.save_duplicate_page();
        {
            let mut st = self.st.borrow_mut();
            if st.duplicate.scanning || st.duplicate.deleting || st.duplicate.moving {
                return;
            }
            if st.duplicate.path_filter.is_empty() {
                return;
            }
            st.duplicate.selection =
                std::mem::take(&mut st.duplicate.base_selection);
            st.duplicate.path_filter.clear();
            st.duplicate.filter_open = false;
            st.duplicate.filter_paths.clear();
            let key = duplicate_view_key(&st.duplicate);
            st.duplicate.page = st.duplicate.page_memo.get(&key).copied().unwrap_or(0);
        }
        self.rebuild_duplicate_rows();
        self.rebuild_duplicate_tree();
        self.restore_duplicate_scroll();
    }

    fn duplicate_tree_toggle_all(self: &Rc<Self>, path: String) {
        let all = path == ALL_LIBS;
        let dir = PathBuf::from(path);
        {
            let mut st = self.st.borrow_mut();
            if st.duplicate.scanning || st.duplicate.deleting || st.duplicate.moving {
                return;
            }
            if !st.duplicate.path_filter.is_empty()
                && !st.duplicate.selected_dir.as_os_str().is_empty()
            {
                let enabled = !all && under(&dir, &st.duplicate.selected_dir);
                if !enabled {
                    return;
                }
            }
            let filtered_keys = (!st.duplicate.path_filter.is_empty())
                .then(|| duplicate_visible_key_set(&st.duplicate));
            let paths: Vec<PathBuf> = st
                .all
                .iter()
                .filter(|p| {
                    let key = path_key(&p.path);
                    st.duplicate.duplicate_keys.contains(&key)
                        && filtered_keys
                            .as_ref()
                            .is_none_or(|keys| keys.contains(&key))
                        && (all || under(&p.path, &dir))
                })
                .map(|p| p.path.clone())
                .collect();
            if paths.is_empty() {
                return;
            }
            if all {
                toggle_all_paths(&mut st.duplicate.selection, &paths);
            } else {
                let direct: Vec<PathBuf> = paths
                    .iter()
                    .filter(|p| is_direct_child(p, &dir))
                    .cloned()
                    .collect();
                toggle_dir_selection(&mut st.duplicate.selection, &paths, &direct);
            }
            for i in 0..st.duplicate_rows.row_count() {
                let selected = st
                    .duplicate_rows
                    .row_data(i)
                    .map(|r| st.duplicate.selection.contains(&PathBuf::from(r.path.as_str())))
                    .unwrap_or(false);
                if let Some(mut row) = st.duplicate_rows.row_data(i)
                    && row.selected != selected
                {
                    row.selected = selected;
                    st.duplicate_rows.set_row_data(i, row);
                }
            }
        }
        self.rebuild_duplicate_tree();
        self.sync_duplicate_ui();
    }

    fn duplicate_row_toggle(self: &Rc<Self>, index: usize) {
        {
            let mut st = self.st.borrow_mut();
            if st.duplicate.scanning || st.duplicate.deleting || st.duplicate.moving {
                return;
            }
            let Some(row) = st.duplicate_rows.row_data(index) else {
                return;
            };
            let path = PathBuf::from(row.path.as_str());
            if !st.duplicate.duplicate_keys.contains(&path_key(&path)) {
                return;
            }
            let selected = if st.duplicate.selection.remove(&path) {
                false
            } else {
                st.duplicate.selection.insert(path);
                true
            };
            if let Some(mut row) = st.duplicate_rows.row_data(index)
                && row.selected != selected
            {
                row.selected = selected;
                st.duplicate_rows.set_row_data(index, row);
            }
        }
        self.rebuild_duplicate_tree();
        self.sync_duplicate_ui();
    }

    fn duplicate_toggle_paths(self: &Rc<Self>, paths: &[PathBuf]) {
        if paths.is_empty() {
            return;
        }
        {
            let mut st = self.st.borrow_mut();
            if st.duplicate.scanning || st.duplicate.deleting || st.duplicate.moving {
                return;
            }
            let paths: Vec<PathBuf> = paths
                .iter()
                .filter(|p| st.duplicate.duplicate_keys.contains(&path_key(p)))
                .cloned()
                .collect();
            if paths.is_empty() {
                return;
            }
            let all_selected = paths
                .iter()
                .all(|p| st.duplicate.selection.contains(p));
            for p in paths {
                if all_selected {
                    st.duplicate.selection.remove(&p);
                } else {
                    st.duplicate.selection.insert(p);
                }
            }
            for i in 0..st.duplicate_rows.row_count() {
                let selected = st
                    .duplicate_rows
                    .row_data(i)
                    .map(|r| st.duplicate.selection.contains(&PathBuf::from(r.path.as_str())))
                    .unwrap_or(false);
                if let Some(mut row) = st.duplicate_rows.row_data(i)
                    && row.selected != selected
                {
                    row.selected = selected;
                    st.duplicate_rows.set_row_data(i, row);
                }
            }
        }
        self.rebuild_duplicate_tree();
        self.sync_duplicate_ui();
    }

    fn duplicate_page_toggle(self: &Rc<Self>) {
        let paths = {
            let st = self.st.borrow();
            if !st.duplicate.open
                || st.duplicate.scanning
                || st.duplicate.deleting
                || st.duplicate.moving
            {
                return;
            }
            self.duplicate_page_path_list(&st.duplicate, true)
        };
        self.duplicate_toggle_paths(&paths);
    }

    fn duplicate_search_toggle(self: &Rc<Self>) {
        let paths = {
            let st = self.st.borrow();
            if !st.duplicate.open
                || st.duplicate.scanning
                || st.duplicate.deleting
                || st.duplicate.moving
                || search_terms(&st.duplicate.search).is_empty()
            {
                return;
            }
            self.duplicate_page_path_list(&st.duplicate, false)
        };
        self.duplicate_toggle_paths(&paths);
    }

    fn duplicate_invert(self: &Rc<Self>) {
        {
            let mut st = self.st.borrow_mut();
            if !st.duplicate.open
                || st.duplicate.scanning
                || st.duplicate.deleting
                || st.duplicate.moving
            {
                return;
            }
            let visible = st.duplicate.visible_groups.clone();
            let mut selected: Vec<PathBuf> = Vec::new();
            for &gi in &visible {
                let Some(g) = st.duplicate.groups.get(gi) else {
                    continue;
                };
                if !g.paths.iter().any(|p| st.duplicate.selection.contains(p)) {
                    continue;
                }
                for p in &g.paths {
                    if st.duplicate.duplicate_keys.contains(&path_key(p)) {
                        selected.push(p.clone());
                    }
                }
            }
            if selected.is_empty() {
                return;
            }
            for p in selected {
                if !st.duplicate.selection.remove(&p) {
                    st.duplicate.selection.insert(p);
                }
            }
            for i in 0..st.duplicate_rows.row_count() {
                let selected = st
                    .duplicate_rows
                    .row_data(i)
                    .map(|r| st.duplicate.selection.contains(&PathBuf::from(r.path.as_str())))
                    .unwrap_or(false);
                if let Some(mut row) = st.duplicate_rows.row_data(i)
                    && row.selected != selected
                {
                    row.selected = selected;
                    st.duplicate_rows.set_row_data(i, row);
                }
            }
        }
        self.rebuild_duplicate_tree();
        self.sync_duplicate_ui();
    }

    fn duplicate_search_edited(self: &Rc<Self>, text: String) {
        {
            let st = self.st.borrow();
            if st.duplicate.search == text {
                return;
            }
        }
        self.save_duplicate_scroll();
        {
            let mut st = self.st.borrow_mut();
            st.duplicate.search = text;
            st.duplicate.page = 0;
        }
        self.rebuild_duplicate_rows();
        self.restore_duplicate_scroll();
    }

    fn duplicate_page_selected(self: &Rc<Self>, page: i32) {
        let page = {
            let st = self.st.borrow();
            let page_size = st.duplicate.page_size.max(1);
            let page_count = st.duplicate.visible_groups.len().div_ceil(page_size).max(1);
            let next = (page.max(1) as usize - 1).min(page_count - 1);
            if next == st.duplicate.page {
                return;
            }
            next
        };
        self.save_duplicate_scroll();
        self.st.borrow_mut().duplicate.page = page;
        self.rebuild_duplicate_rows();
        self.restore_duplicate_scroll();
    }

    fn duplicate_page_size_changed(self: &Rc<Self>, size: i32) {
        let size = settings::normalize_page_size(size.max(0) as u32) as usize;
        {
            let mut st = self.st.borrow_mut();
            if st.duplicate.page_size == size {
                return;
            }
            st.duplicate.page_size = size;
            st.duplicate.page = 0;
        }
        self.rebuild_duplicate_rows();
        self.reset_duplicate_scroll();
    }

    fn duplicate_sort_clicked(self: &Rc<Self>, key: String) {
        let key_id = match key.as_str() {
            "select" => 0u8,
            "size" => 1,
            "name" => 2,
            "path" => 3,
            "modified" => 4,
            _ => return,
        };
        {
            let mut st = self.st.borrow_mut();
            if st.duplicate.scanning || st.duplicate.deleting || st.duplicate.moving {
                return;
            }
            if st.duplicate.sort_key == key_id {
                st.duplicate.sort_asc = !st.duplicate.sort_asc;
            } else {
                st.duplicate.sort_key = key_id;
                st.duplicate.sort_asc = true;
            }
            st.duplicate.page = 0;
        }
        self.rebuild_duplicate_rows();
        self.reset_duplicate_scroll();
    }

    fn duplicate_path_filter_open(self: &Rc<Self>) {
        {
            let mut st = self.st.borrow_mut();
            if !st.duplicate.open
                || st.duplicate.scanning
                || st.duplicate.deleting
                || st.duplicate.moving
            {
                return;
            }
            if st.duplicate.path_filter.is_empty() && st.duplicate.groups.is_empty() {
                return;
            }
            st.duplicate.filter_open = true;
        }
        self.sync_duplicate_ui();
    }

    fn duplicate_path_filter_close(self: &Rc<Self>) {
        {
            let mut st = self.st.borrow_mut();
            if !st.duplicate.filter_open {
                return;
            }
            st.duplicate.filter_open = false;
        }
        self.sync_duplicate_ui();
    }

    fn duplicate_path_filter_pick(self: &Rc<Self>, index: i32, toggle: bool) {
        if index < 0 {
            return;
        }
        self.save_duplicate_scroll();
        self.save_duplicate_page();
        {
            let mut st = self.st.borrow_mut();
            if st.duplicate.scanning || st.duplicate.deleting || st.duplicate.moving {
                return;
            }
            let Some(path) = st.duplicate.filter_paths.get(index as usize).cloned() else {
                return;
            };
            let key = path_key(&path);
            let was_active = !st.duplicate.path_filter.is_empty();
            let selected = st.duplicate.path_filter.contains_key(&key);
            if toggle {
                if selected {
                    st.duplicate.path_filter.remove(&key);
                } else {
                    st.duplicate.path_filter.insert(key, path);
                }
            } else {
                if selected && st.duplicate.path_filter.len() == 1 {
                    st.duplicate.path_filter.clear();
                } else {
                    st.duplicate.path_filter.clear();
                    st.duplicate.path_filter.insert(key, path);
                }
                st.duplicate.filter_open = false;
            }
            let now_active = !st.duplicate.path_filter.is_empty();
            if now_active {
                if !was_active {
                    st.duplicate.base_selection =
                        std::mem::take(&mut st.duplicate.selection);
                } else {
                    st.duplicate.selection.clear();
                }
            } else if was_active {
                st.duplicate.selection =
                    std::mem::take(&mut st.duplicate.base_selection);
            }
            let key = duplicate_view_key(&st.duplicate);
            st.duplicate.page = st.duplicate.page_memo.get(&key).copied().unwrap_or(0);
        }
        self.rebuild_duplicate_rows();
        self.rebuild_duplicate_tree();
        self.restore_duplicate_scroll();
    }

    fn rebuild_duplicate_tree(&self) {
        let all_label = self.ui.global::<I18n>().get_all_libraries().to_string();
        let st = self.st.borrow();
        let d = &st.duplicate;
        let selected_lib = if d.selected_dir.as_os_str().is_empty() {
            None
        } else {
            d.selected_lib
                .filter(|i| {
                    st.libs
                        .get(*i)
                        .is_some_and(|lib| under(&d.selected_dir, &lib.path))
                })
                .or_else(|| library_index_for_path(&st.libs, &d.selected_dir))
        };
        let dupe_keys: HashSet<String> = d.duplicate_keys.clone();
        let filtered_keys = (!d.path_filter.is_empty())
            .then(|| duplicate_visible_key_set(d));
        let allowed_keys = filtered_keys.as_ref().unwrap_or(&dupe_keys);
        let count_keys = allowed_keys;
        let ctx = TreeCtx {
            all: &st.all,
            expanded: &d.expanded,
            selected: &d.selected_dir,
            selected_lib,
            select_within_lib: true,
            selection: &d.selection,
            allowed: Some(allowed_keys),
            count_allowed: filtered_keys.as_ref(),
            hide_empty: true,
        };
        let mut rows = Vec::new();
        let count = st
            .all
            .iter()
            .filter(|p| {
                d.duplicate_keys.contains(&path_key(&p.path))
                    && count_keys.contains(&path_key(&p.path))
            })
            .count() as i32;
        let selected_count = st
            .all
            .iter()
            .filter(|p| {
                d.duplicate_keys.contains(&path_key(&p.path))
                    && count_keys.contains(&path_key(&p.path))
                    && d.selection.contains(&p.path)
            })
            .count() as i32;
        let check_state = if selected_count == 0 {
            0
        } else if count > 0 && selected_count >= count {
            1
        } else {
            2
        };
        rows.push(TreeRow {
            label: all_label.into(),
            path: ALL_LIBS.into(),
            depth: 0,
            has_children: false,
            expanded: false,
            selected: d.selected_dir.as_os_str().is_empty(),
            header: false,
            preset: false,
            rule: false,
            rule_group: false,
            ancestor: false,
            check_disabled: false,
            fresh: false,
            count,
            selected_count,
            check_state,
        });
        for (i, lib) in st.libs.iter().enumerate() {
            if lib.path.as_os_str().is_empty() {
                continue;
            }
            flatten_tree(
                &lib.path,
                0,
                &lib.name,
                i,
                RootMark {
                    scanning: false,
                    fresh: false,
                },
                &ctx,
                &mut rows,
            );
        }
        if !d.path_filter.is_empty() && !d.selected_dir.as_os_str().is_empty() {
            for row in &mut rows {
                let enabled = row.path != ALL_LIBS
                    && under(Path::new(row.path.as_str()), &d.selected_dir);
                row.check_disabled = !enabled;
            }
        }
        st.duplicate_tree.set_vec(rows);
    }

    fn rebuild_duplicate_rows(&self) {
        let mut jobs = Vec::new();
        {
            let mut st = self.st.borrow_mut();
            st.duplicate_key_index.clear();
            let search = st.duplicate.search.clone();
            let terms = search_terms(&search);
            let joined = terms.join(" ");
            let dot_hit = search.contains('.');
            let search_active = !terms.is_empty();
            let dir = st.duplicate.selected_dir.clone();
            let sort_key = st.duplicate.sort_key;
            let sort_asc = st.duplicate.sort_asc;
            let allowed = st.duplicate.duplicate_keys.clone();
            let all = std::mem::take(&mut st.all);
            let by_key: HashMap<String, usize> = all
                .iter()
                .enumerate()
                .map(|(i, p)| (path_key(&p.path), i))
                .collect();
            let groups = std::mem::take(&mut st.duplicate.groups);
            let mut visible: Vec<usize> = if search_active {
                groups
                    .iter()
                    .enumerate()
                    .filter_map(|(gi, g)| {
                        let mut best: Option<u16> = None;
                        for p in &g.paths {
                            let Some(&pi) = by_key.get(&path_key(p)) else {
                                continue;
                            };
                            if let Some(score) = package_search_score(&all[pi], &terms) {
                                best = Some(best.map_or(score, |b| b.max(score)));
                            }
                        }
                        best.map(|_| gi)
                    })
                    .collect()
            } else {
                groups
                    .iter()
                    .enumerate()
                    .filter_map(|(gi, g)| {
                        if dir.as_os_str().is_empty()
                            || g.paths.iter().any(|p| under(p, &dir))
                        {
                            Some(gi)
                        } else {
                            None
                        }
                    })
                    .collect()
            };
            let mut filter_counts: HashMap<String, (PathBuf, usize)> = HashMap::new();
            for &gi in &visible {
                let Some(g) = groups.get(gi) else { continue };
                for p in &g.paths {
                    if !allowed.contains(&path_key(p)) {
                        continue;
                    }
                    if !dir.as_os_str().is_empty() && !under(p, &dir) {
                        continue;
                    }
                    let Some(parent) = p.parent() else { continue };
                    let key = path_key(parent);
                    filter_counts
                        .entry(key)
                        .or_insert_with(|| (parent.to_path_buf(), 0))
                        .1 += 1;
                }
            }
            for (key, path) in &st.duplicate.path_filter {
                filter_counts
                    .entry(key.clone())
                    .or_insert_with(|| (path.clone(), 0));
            }
            let libs_order = st.libs.clone();
            let mut filter_entries: Vec<(String, PathBuf, usize)> = filter_counts
                .into_iter()
                .map(|(key, (path, count))| (key, path, count))
                .collect();
            filter_entries.sort_by(|a, b| {
                duplicate_filter_order_key(&libs_order, &a.1)
                    .cmp(&duplicate_filter_order_key(&libs_order, &b.1))
            });
            let filter_path_list: Vec<PathBuf> = filter_entries
                .iter()
                .map(|(_, path, _)| path.clone())
                .collect();
            let filter_labels = unique_path_labels(&filter_path_list);
            let filter_items: Vec<DuplicateFilterItem> = filter_entries
                .iter()
                .zip(filter_labels.iter())
                .map(|((key, _, count), label)| DuplicateFilterItem {
                    label: label.clone().into(),
                    count: *count as i32,
                    checked: st.duplicate.path_filter.contains_key(key),
                })
                .collect();
            let filter_paths = filter_path_list;
            let mut filter_color_indices: HashMap<String, usize> = HashMap::new();
            for (key, _, _) in &filter_entries {
                if st.duplicate.path_filter.contains_key(key) {
                    let next = filter_color_indices.len();
                    filter_color_indices.insert(key.clone(), next);
                }
            }
            if !st.duplicate.path_filter.is_empty() {
                visible.retain(|gi| {
                    let Some(g) = groups.get(*gi) else {
                        return false;
                    };
                    let mut dirs: HashSet<String> = HashSet::new();
                    for p in &g.paths {
                        if allowed.contains(&path_key(p))
                            && let Some(parent) = p.parent()
                        {
                            dirs.insert(path_key(parent));
                        }
                    }
                    st.duplicate
                        .path_filter
                        .keys()
                        .all(|key| dirs.contains(key))
                });
            }
            let compare_group = |a: &usize, b: &usize| -> std::cmp::Ordering {
                let (a, b) = (*a, *b);
                let ga = &groups[a];
                let gb = &groups[b];
                let ord = match sort_key {
                    0 => {
                        let sa = ga
                            .paths
                            .iter()
                            .filter(|p| st.duplicate.selection.contains(*p))
                            .count();
                        let sb = gb
                            .paths
                            .iter()
                            .filter(|p| st.duplicate.selection.contains(*p))
                            .count();
                        sb.cmp(&sa)
                    }
                    1 => ga.size.cmp(&gb.size),
                    2 => crate::sort::natural_cmp(&ga.name, &gb.name),
                    3 => crate::sort::natural_cmp(
                        &path_key(ga.paths.first().unwrap_or(&PathBuf::new())),
                        &path_key(gb.paths.first().unwrap_or(&PathBuf::new())),
                    ),
                    4 => {
                        let ma = duplicate_group_modified(ga, &all, &by_key);
                        let mb = duplicate_group_modified(gb, &all, &by_key);
                        duplicate_modified_cmp(ma, mb)
                    }
                    _ => std::cmp::Ordering::Equal,
                };
                let ord = if sort_asc { ord } else { ord.reverse() };
                ord.then_with(|| crate::sort::natural_cmp(&ga.name, &gb.name))
                    .then_with(|| ga.paths.first().cmp(&gb.paths.first()))
            };
            visible.sort_by(compare_group);
            let total = visible.len();
            let page_size = st.duplicate.page_size.max(1);
            let page_count = total.div_ceil(page_size).max(1);
            if st.duplicate.page >= page_count {
                st.duplicate.page = page_count - 1;
            }
            let start = st.duplicate.page * page_size;
            let end = (start + page_size).min(total);
            st.duplicate.visible_groups = visible.clone();
            let mut rows = Vec::new();
            let mut max_version = 100.0f32;
            let mut max_path = 300.0f32;
            let mut max_mod = 150.0f32;
            for &gi in &visible {
                let Some(g) = groups.get(gi) else { continue };
                for p in &g.paths {
                    let Some(&pi) = by_key.get(&path_key(p)) else { continue };
                    let p = &all[pi];
                    let dir_text = p
                        .path
                        .parent()
                        .map(|d| d.display().to_string())
                        .unwrap_or_default();
                    max_version = max_version.max(
                        est_text_width(&version_text(&p.version))
                            + 56.0
                            + kind_badge_est_width(p.kind),
                    );
                    max_path = max_path.max(est_text_width(&dir_text) + 20.0);
                    max_mod = max_mod
                        .max(est_text_width(&format_local_time(p.modified)) + 20.0);
                }
            }
            for &gi in &visible[start..end] {
                let Some(g) = groups.get(gi) else { continue };
                let mut members: Vec<usize> = g
                    .paths
                    .iter()
                    .filter_map(|p| by_key.get(&path_key(p)).copied())
                    .filter(|&pi| allowed.contains(&path_key(&all[pi].path)))
                    .collect();
                members.sort_by(|&a, &b| {
                    let pa = &all[a];
                    let pb = &all[b];
                    let ord = match sort_key {
                        0 => st
                            .duplicate
                            .selection
                            .contains(&pb.path)
                            .cmp(&st.duplicate.selection.contains(&pa.path)),
                        1 => pa.size.cmp(&pb.size),
                        2 => crate::sort::natural_cmp(&pa.package, &pb.package),
                        3 => crate::sort::natural_cmp(
                            &path_key(&pa.path),
                            &path_key(&pb.path),
                        ),
                        4 => duplicate_modified_cmp(pa.modified, pb.modified),
                        _ => std::cmp::Ordering::Equal,
                    };
                    let ord = if sort_asc { ord } else { ord.reverse() };
                    ord.then_with(|| pa.path.cmp(&pb.path))
                });
                if members.is_empty() {
                    continue;
                }
                let rep = &all[members[0]];
                let group_name_hl = mark_dot_hits(
                    &crate::search::highlight_parts(&rep.package, &rep.pinyin, &joined),
                    &search,
                );
                let group_creator_hl = mark_dot_hits(
                    &crate::search::highlight_parts(
                        &rep.creator,
                        &rep.creator_pinyin,
                        &joined,
                    ),
                    &search,
                );
                let mut group_creator_parts = group_creator_hl;
                group_creator_parts.push((".".to_string(), dot_hit));
                let group_creator_parts = text_parts(&group_creator_parts);
                let group_name_parts = text_parts(&group_name_hl);
                for (j, &pi) in members.iter().enumerate() {
                    let p = &all[pi];
                    let cached = cached_image(&mut st, p.key);
                    let has = cached.is_some();
                    let size_text = var_pkg::human_size(p.size);
                    let dir_text = p
                        .path
                        .parent()
                        .map(|d| d.display().to_string())
                        .unwrap_or_default();
                    let modified_text = format_local_time(p.modified);
                    let is_first = j == 0;
                    let is_last = j + 1 == members.len();
                    let (br, bg, bb) = p.kind.rgb();
                    let parent_key = p
                        .path
                        .parent()
                        .map(path_key)
                        .unwrap_or_default();
                    let path_color = if let Some(&ci) =
                        filter_color_indices.get(&parent_key)
                    {
                        duplicate_filter_color(ci)
                    } else if !dir.as_os_str().is_empty() && under(&p.path, &dir) {
                        duplicate_sidebar_path_color()
                    } else {
                        duplicate_default_path_color()
                    };
                    rows.push(DuplicateRow {
                        path: p.path.to_string_lossy().to_string().into(),
                        selected: st.duplicate.selection.contains(&p.path),
                        has_preview: has,
                        image: cached.unwrap_or_default(),
                        size_text: size_text.into(),
                        dir_path: dir_text.into(),
                        modified_text: modified_text.into(),
                        version_text: version_text(&p.version).into(),
                        path_color,
                        kind: p.kind.index(),
                        badge_color: slint::Color::from_rgb_u8(br, bg, bb),
                        first_in_group: is_first,
                        group_creator_parts: group_creator_parts.clone(),
                        group_name_parts: group_name_parts.clone(),
                        group_count: g.paths.len() as i32,
                        last_in_group: is_last,
                    });
                    let key = p.key;
                    st.duplicate_key_index.insert(key, rows.len() - 1);
                    if !has
                        && !st.failed.contains(&key)
                        && let Some(preview) = &p.preview
                    {
                        jobs.push(Job {
                            key,
                            var: p.path.clone(),
                            preview: preview.clone(),
                        });
                    }
                }
            }
            st.duplicate_rows.set_vec(rows);
            st.duplicate.groups = groups;
            st.duplicate.filter_paths = filter_paths;
            self.ui
                .set_duplicate_path_filter_items(ModelRc::from(Rc::new(VecModel::from(
                    filter_items,
                ))));
            st.all = all;
            self.ui
                .set_duplicate_col_version(max_version.clamp(120.0, 220.0).round() as i32);
            self.ui
                .set_duplicate_col_path(max_path.clamp(180.0, 560.0).round() as i32);
            self.ui
                .set_duplicate_col_modified(max_mod.clamp(130.0, 190.0).round() as i32);
        }
        self.schedule_thumbs(Scope::Duplicate, jobs);
        self.sync_duplicate_ui();
    }

    fn refresh_duplicate_dialog(&self) {
        {
            let mut st = self.st.borrow_mut();
            if !st.duplicate.open {
                return;
            }
            if !st.duplicate.selected_dir.as_os_str().is_empty() {
                let any = st.duplicate.groups.iter().any(|g| {
                    g.paths
                        .iter()
                        .any(|p| under(p, &st.duplicate.selected_dir))
                });
                if !any {
                    st.duplicate.selected_dir.clear();
                    st.duplicate.selected_lib = None;
                }
            }
        }
        self.rebuild_duplicate_rows();
        self.rebuild_duplicate_tree();
        if self.st.borrow().duplicate.move_open {
            self.sync_duplicate_move_tree();
        }
    }


    fn sync_duplicate_move_tree(&self) {
        let st = self.st.borrow();
        let selected = if st.duplicate.move_target.as_os_str().is_empty() {
            String::new()
        } else {
            st.duplicate.move_target.to_string_lossy().to_string()
        };
        let rows = library_path_rows(&st, &selected, &st.duplicate.move_expanded);
        self.ui
            .set_duplicate_move_tree(ModelRc::from(Rc::new(VecModel::from(rows))));
    }

    fn duplicate_open_move_dialog(self: &Rc<Self>) {
        {
            let mut st = self.st.borrow_mut();
            if !st.duplicate.open
                || st.duplicate.scanning
                || st.duplicate.deleting
                || st.duplicate.moving
            {
                return;
            }
            let selected = st
                .duplicate
                .selection
                .iter()
                .filter(|p| st.duplicate.duplicate_keys.contains(&path_key(p)))
                .count();
            if selected == 0 {
                return;
            }
            st.duplicate.move_open = true;
            st.duplicate.move_target.clear();
            st.duplicate.move_expanded.clear();
        }
        self.sync_duplicate_ui();
        self.sync_duplicate_move_tree();
    }

    fn duplicate_close_move_dialog(self: &Rc<Self>) {
        {
            let mut st = self.st.borrow_mut();
            if st.duplicate.moving {
                return;
            }
            st.duplicate.move_open = false;
        }
        self.sync_duplicate_ui();
    }

    fn duplicate_move_toggle_path(self: &Rc<Self>, path: String) {
        {
            let mut st = self.st.borrow_mut();
            if !st.duplicate.move_open || st.duplicate.moving {
                return;
            }
            let dir = PathBuf::from(path);
            if !st.duplicate.move_expanded.remove(&dir) {
                st.duplicate.move_expanded.insert(dir);
            }
        }
        self.sync_duplicate_move_tree();
    }

    fn duplicate_move_pick_path(self: &Rc<Self>, path: String) {
        {
            let mut st = self.st.borrow_mut();
            if !st.duplicate.move_open || st.duplicate.moving {
                return;
            }
            st.duplicate.move_target = PathBuf::from(path);
        }
        self.sync_duplicate_ui();
        self.sync_duplicate_move_tree();
    }

    fn duplicate_confirm_move(self: &Rc<Self>) {
        let (paths, target, tx) = {
            let mut st = self.st.borrow_mut();
            if !st.duplicate.open
                || st.duplicate.moving
                || st.duplicate.deleting
                || st.duplicate.scanning
                || !st.duplicate.move_open
            {
                return;
            }
            let target = st.duplicate.move_target.clone();
            if target.as_os_str().is_empty() {
                return;
            }
            let mut paths: Vec<PathBuf> = st
                .duplicate
                .selection
                .iter()
                .filter(|p| st.duplicate.duplicate_keys.contains(&path_key(p)))
                .cloned()
                .collect();
            if paths.is_empty() {
                return;
            }
            paths.sort();
            let (tx, rx) = channel();
            st.duplicate.move_open = false;
            st.duplicate.moving = true;
            st.duplicate.move_rx = Some(rx);
            st.duplicate.move_failed_count = 0;
            (paths, target, tx)
        };
        self.sync_duplicate_ui();
        std::thread::spawn(move || {
            let mut moved = Vec::new();
            let mut failed = Vec::new();
            for path in paths {
                match move_orphan_file(&path, &target) {
                    Ok(dest) => moved.push((path, dest)),
                    Err(err) => failed.push((path, err)),
                }
            }
            let _ = tx.send(OrphanMoveResult { moved, failed });
        });
    }

    fn duplicate_confirm_delete(self: &Rc<Self>) {
        let (paths, tx) = {
            let mut st = self.st.borrow_mut();
            if !st.duplicate.open
                || st.duplicate.deleting
                || st.duplicate.scanning
                || st.duplicate.moving
            {
                return;
            }
            let mut paths: Vec<PathBuf> = st
                .duplicate
                .selection
                .iter()
                .filter(|p| st.duplicate.duplicate_keys.contains(&path_key(p)))
                .cloned()
                .collect();
            if paths.is_empty() {
                return;
            }
            paths.sort();
            let (tx, rx) = channel();
            st.duplicate.deleting = true;
            st.duplicate.delete_rx = Some(rx);
            st.duplicate.delete_failed_count = 0;
            (paths, tx)
        };
        self.sync_duplicate_ui();
        std::thread::spawn(move || {
            let mut deleted = Vec::new();
            let mut failed = Vec::new();
            for path in paths {
                match recycle::send_to_recycle_bin(&path) {
                    Ok(()) => deleted.push(path),
                    Err(err) => failed.push((path, err)),
                }
            }
            let _ = tx.send(OrphanDeleteResult { deleted, failed });
        });
    }

    fn remove_moved_duplicate_packages(self: &Rc<Self>, moved: &[(PathBuf, PathBuf)]) {
        if moved.is_empty() {
            return;
        }
        let actual_removed: Vec<PathBuf> = moved
            .iter()
            .filter(|(from, to)| path_key(from) != path_key(to))
            .map(|(from, _)| from.clone())
            .collect();
        if !actual_removed.is_empty() {
            self.remove_deleted_packages(&actual_removed);
        }
        let moved_keys: HashSet<String> =
            moved.iter().map(|(from, _)| path_key(from)).collect();
        let preview_changed = {
            let mut st = self.st.borrow_mut();
            let before = st.duplicate_selection.len();
            st.duplicate_selection
                .retain(|p| !moved_keys.contains(&path_key(p)));
            let changed = st.duplicate_selection.len() != before;
            st.duplicate
                .selection
                .retain(|p| !moved_keys.contains(&path_key(p)));
            st.duplicate
                .base_selection
                .retain(|p| !moved_keys.contains(&path_key(p)));
            st.duplicate
                .scan_scope
                .retain(|p| !moved_keys.contains(&path_key(p)));
            for g in &mut st.duplicate.groups {
                g.paths.retain(|p| !moved_keys.contains(&path_key(p)));
            }
            st.duplicate.groups.retain(|g| g.paths.len() > 1);
            st.duplicate.duplicate_keys.retain(|k| !moved_keys.contains(k));
            if changed {
                if st.preview_mode == 3 {
                    self.selection_changed(&mut st);
                } else {
                    refresh_tree_checks(&mut st);
                }
                write_vars_for_mode(&mut st, 3);
                crate::settings::save(&st.settings);
                st.cards_dirty = true;
            }
            changed
        };
        if preview_changed {
            self.sync_selection_counts(&self.st.borrow());
            self.rebuild_tree();
            if self.st.borrow().page == 1 {
                self.rebuild_cards();
            }
        }
    }

    fn poll_duplicate(self: &Rc<Self>) {
        let mut scan_result = None;
        let mut scan_dead = false;
        {
            let mut st = self.st.borrow_mut();
            if let Some(rx) = st.duplicate.scan_rx.as_ref() {
                match rx.try_recv() {
                    Ok(groups) => scan_result = Some(groups),
                    Err(TryRecvError::Empty) => {}
                    Err(TryRecvError::Disconnected) => scan_dead = true,
                }
                if scan_result.is_some() || scan_dead {
                    st.duplicate.scan_rx = None;
                }
            }
        }
        if let Some(groups) = scan_result {
            {
                let mut st = self.st.borrow_mut();
                let known: HashSet<String> =
                    st.all.iter().map(|p| path_key(&p.path)).collect();
                let groups: Vec<duplicate::DuplicateGroup> = groups
                    .into_iter()
                    .filter_map(|mut g| {
                        g.paths.retain(|p| known.contains(&path_key(p)));
                        (g.paths.len() > 1).then_some(g)
                    })
                    .collect();
                let keys: HashSet<String> = groups
                    .iter()
                    .flat_map(|g| g.paths.iter())
                    .map(|p| path_key(p))
                    .collect();
                st.duplicate.groups = groups;
                st.duplicate.duplicate_keys = keys.clone();
                st.duplicate.selection.retain(|p| keys.contains(&path_key(p)));
                st.duplicate.base_selection.retain(|p| keys.contains(&path_key(p)));
                st.duplicate.scanning = false;
                st.duplicate.scan_failed = false;
                if !st.duplicate.selected_dir.as_os_str().is_empty() {
                    let any = st.duplicate.groups.iter().any(|g| {
                        g.paths
                            .iter()
                            .any(|p| under(p, &st.duplicate.selected_dir))
                    });
                    if !any {
                        st.duplicate.selected_dir.clear();
                        st.duplicate.selected_lib = None;
                    }
                }
            }
            self.rebuild_duplicate_rows();
            self.rebuild_duplicate_tree();
            return;
        }
        if scan_dead {
            let mut st = self.st.borrow_mut();
            st.duplicate.scanning = false;
            st.duplicate.scan_failed = true;
            drop(st);
            self.sync_duplicate_ui();
        }

        let mut move_result = None;
        {
            let mut st = self.st.borrow_mut();
            if let Some(rx) = st.duplicate.move_rx.as_ref() {
                match rx.try_recv() {
                    Ok(result) => {
                        move_result = Some(result);
                        st.duplicate.move_rx = None;
                    }
                    Err(TryRecvError::Empty) => {}
                    Err(TryRecvError::Disconnected) => {
                        st.duplicate.move_rx = None;
                        move_result = Some(OrphanMoveResult {
                            moved: Vec::new(),
                            failed: Vec::new(),
                        });
                    }
                }
            }
        }
        if let Some(result) = move_result {
            for (path, err) in &result.failed {
                eprintln!("[duplicate] 移动失败：{}：{err}", path.display());
            }
            {
                let mut st = self.st.borrow_mut();
                st.duplicate.moving = false;
                st.duplicate.move_failed_count = result.failed.len();
            }
            if !result.moved.is_empty() {
                self.remove_moved_duplicate_packages(&result.moved);
                let scope = self.st.borrow().duplicate.scan_scope.clone();
                if scope.is_empty() {
                    {
                        let mut st = self.st.borrow_mut();
                        st.duplicate.scanning = false;
                        st.duplicate.scan_rx = None;
                    }
                    self.refresh_duplicate_dialog();
                } else {
                    self.rebuild_duplicate_tree();
                    self.rebuild_duplicate_rows();
                    self.start_duplicate_scan(scope);
                }
            }
            self.sync_duplicate_ui();
            return;
        }

        let mut delete_result = None;
        {
            let mut st = self.st.borrow_mut();
            if let Some(rx) = st.duplicate.delete_rx.as_ref() {
                match rx.try_recv() {
                    Ok(result) => {
                        delete_result = Some(result);
                        st.duplicate.delete_rx = None;
                    }
                    Err(TryRecvError::Empty) => {}
                    Err(TryRecvError::Disconnected) => {
                        st.duplicate.delete_rx = None;
                        delete_result = Some(OrphanDeleteResult {
                            deleted: Vec::new(),
                            failed: Vec::new(),
                        });
                    }
                }
            }
        }
        let Some(result) = delete_result else {
            return;
        };
        for (path, err) in &result.failed {
            eprintln!("[duplicate] 删除到回收站失败：{}：{err}", path.display());
        }
        let had_deleted = !result.deleted.is_empty();
        {
            let mut st = self.st.borrow_mut();
            st.duplicate.deleting = false;
            st.duplicate.delete_failed_count = result.failed.len();
        }
        if had_deleted {
            self.remove_deleted_packages(&result.deleted);
            let scope = self.st.borrow().duplicate.scan_scope.clone();
            if scope.is_empty() {
                {
                    let mut st = self.st.borrow_mut();
                    st.duplicate.scanning = false;
                    st.duplicate.scan_rx = None;
                }
                self.refresh_duplicate_dialog();
            } else {
                self.rebuild_duplicate_tree();
                self.rebuild_duplicate_rows();
                self.start_duplicate_scan(scope);
            }
        }
        self.sync_duplicate_ui();
    }

    fn sync_links(self: &Rc<Self>) {
        if SYNCING.swap(true, Ordering::SeqCst) {
            return;
        }

        let (root, selected, marks, selection_gen) = {
            let st = self.st.borrow();
            let selected_set = st.selection.clone();
            let preset_set = st.preset_selection.clone();
            // 选中预设引用的包 ID。
            let preset_deps: Vec<String> = st
                .presets
                .values()
                .flatten()
                .filter(|item| preset_set.contains(&item.vap))
                .flat_map(|item| item.deps.iter().cloned())
                .collect();
            let libraries: Vec<PathBuf> = st
                .libs
                .iter()
                .filter(|l| l.path.is_dir())
                .map(|l| l.path.clone())
                .collect();
            let deps = if st.settings.auto_dependencies {
                crate::deps::resolve(&selected_set, &st.all, &libraries)
            } else {
                crate::deps::Resolved::default()
            };
            // 预设直接引用到的包一定同步；它们自己的递归依赖跟随「自动带上依赖」。
            let preset = crate::deps::resolve_dependencies(
                &preset_deps,
                &st.all,
                &libraries,
                st.settings.auto_dependencies,
            );
            // 手动勾选的包优先：同名文件冲突时不要让自动依赖顶掉用户的选择。
            let mut manual: Vec<PathBuf> = selected_set.iter().cloned().collect();
            manual.sort();
            let mut seen: HashSet<PathBuf> = HashSet::new();
            let mut desired: Vec<PathBuf> = Vec::new();
            for p in manual {
                if seen.insert(p.clone()) {
                    desired.push(p);
                }
            }
            for p in deps.paths.iter().chain(preset.paths.iter()) {
                if !selected_set.contains(p) && seen.insert(p.clone()) {
                    desired.push(p.clone());
                }
            }
            let marks: HashSet<String> = deps
                .paths
                .iter()
                .chain(preset.paths.iter())
                .map(|p| crate::deps::path_key(p))
                .collect();
            (
                PathBuf::from(st.settings.sync_root()),
                desired,
                marks,
                st.selection_gen,
            )
        };

        #[cfg(debug_assertions)]
        eprintln!(
            "sync: {} manual + dependencies, {} deps marked",
            selected.len(),
            marks.len()
        );
        self.ui.set_sync_code(5);
        let (tx, rx) = channel();
        self.st.borrow_mut().sync_rx = Some(rx);
        std::thread::spawn(move || {
            // 普通权限先试一次；失败再让 SYSTEM 服务做（必要时装服务）。
            let outcome = match link_sync::sync(&root, &selected) {
                link_sync::Outcome::Failed(e) => {
                    eprintln!("直接创建符号链接失败（{e}），改用提权服务");
                    // 用户主动点了同步：允许再弹一次提权（启动时可能已拒绝过）。
                    crate::service::allow_again();
                    match crate::service::sync(&root, &selected) {
                        Ok((true, r)) => link_sync::Outcome::Cleared(r),
                        Ok((false, r)) => link_sync::Outcome::Synced(r),
                        Err(e2) => {
                            eprintln!("提权服务同步失败: {e2}");
                            link_sync::Outcome::Failed(format!("{e}；{e2}"))
                        }
                    }
                }
                other => other,
            };
            let _ = tx.send(SyncFinish {
                outcome,
                marks,
                selection_gen,
            });
        });
    }

    fn finish_sync(
        self: &Rc<Self>,
        outcome: link_sync::Outcome,
        marks: HashSet<String>,
        selection_gen: u64,
    ) {
        let success = matches!(
            outcome,
            link_sync::Outcome::Synced(_) | link_sync::Outcome::Cleared(_)
        );
        apply_sync_outcome(&self.ui, outcome);
        if !success {
            return;
        }
        let page = {
            let mut st = self.st.borrow_mut();
            #[cfg(debug_assertions)]
            eprintln!(
                "sync finish: marks={} gen={} current={}",
                marks.len(),
                selection_gen,
                st.selection_gen
            );
            if st.selection_gen != selection_gen {
                return;
            }
            st.dep_paths = marks;
            // 链接已经写进 link-packages，粉框也要跟着落盘，重启后不用再点一次同步。
            remember_dep_paths(&mut st);
            if st.page != 1 {
                st.cards_dirty = true;
            }
            st.page
        };
        self.sync_selection_counts(&self.st.borrow());
        if page == 1 {
            // 只更新当前页卡片的粉框，不重建卡片模型：重建会让 Flickable
            // 把滚动位置夹回顶部，用户点一次同步就丢掉浏览位置。
            let st = self.st.borrow_mut();
            let offset = st.card_page * st.settings.page_size as usize;
            let show_dep = st.preview_mode == 0;
            for i in 0..st.cards.row_count() {
                let dep = show_dep && {
                    let Some(&item) = st.visible.get(offset + i) else {
                        break;
                    };
                    visible_item_path(&st, item)
                        .is_some_and(|path| st.dep_paths.contains(&crate::deps::path_key(path)))
                };
                if let Some(mut card) = st.cards.row_data(i)
                    && card.dependency != dep {
                        card.dependency = dep;
                        st.cards.set_row_data(i, card);
                    }
            }
        }
    }

    /// 勾选变了：同步模式粉框立即失效，等下次同步再重新算。
    fn selection_changed(self: &Rc<Self>, st: &mut State) {
        if st.preview_mode == 0 {
            st.selection_gen = st.selection_gen.wrapping_add(1);
            if !st.dep_paths.is_empty() {
                st.dep_paths.clear();
                for i in 0..st.cards.row_count() {
                    if let Some(mut card) = st.cards.row_data(i)
                        && card.dependency
                    {
                        card.dependency = false;
                        st.cards.set_row_data(i, card);
                    }
                }
            }
        }
        refresh_tree_checks(st);
        self.sync_selection_counts(st);
    }

    /// 底栏计数：当前模式勾选的 VAR / 额外粉色依赖 / 勾选的预设。
    fn sync_selection_counts(&self, st: &State) {
        let vars = mode_vars(st);
        let presets = mode_presets(st);
        let selected_keys: HashSet<String> = vars
            .iter()
            .map(|p| crate::deps::path_key(p))
            .collect();
        let var_count = vars.len() as i32;
        let preset_count = presets.len() as i32;
        let dep_extra = if st.preview_mode == 0 {
            st.dep_paths
                .iter()
                .filter(|key| !selected_keys.contains(*key))
                .count() as i32
        } else {
            0
        };
        self.ui.set_var_selected_count(var_count);
        self.ui.set_dep_extra_count(dep_extra);
        self.ui.set_preset_selected_count(preset_count);
        self.ui.set_selected_count(var_count + preset_count);
        let (
            page_check,
            search_check,
            page_selected,
            page_total,
            search_selected,
            search_total,
        ) = preview_check_states(st);
        self.ui.set_preview_page_check(page_check);
        self.ui.set_preview_search_check(search_check);
        self.ui.set_preview_page_checked(page_selected as i32);
        self.ui.set_preview_page_total(page_total as i32);
        self.ui.set_preview_search_selected(search_selected as i32);
        self.ui.set_preview_search_total(search_total as i32);
    }

    fn save_sidebar_width(self: &Rc<Self>, width: f32) {
        let min = self.ui.get_sidebar_min_width();
        let max = self.ui.get_sidebar_max_width();
        let mut st = self.st.borrow_mut();
        st.settings.sidebar_width = width.clamp(min, max);
        settings::save(&st.settings);
    }

    // ── 封面选择器 ───────────────────────────────────────────

    fn open_cover_picker(self: &Rc<Self>, index: usize) {
        let name = {
            let mut st = self.st.borrow_mut();
            let Some(lib) = st.libs.get(index) else {
                return;
            };
            let name = lib.name.clone();
            let path = lib.path.clone();
            st.cover.open = true;
            st.cover.target = index;
            st.cover.selected_dir = path;
            st.cover.expanded.clear();
            st.cover.page = 0;
            st.cover.page_size = st.settings.page_size.max(1) as usize;
            name
        };
        self.rebuild_cover_tree();
        self.rebuild_cover_options();
        self.ui.set_cover_target_name(name.into());
        self.ui.set_cover_open(true);
        self.reset_cover_scroll();
    }

    fn reset_cover_scroll(self: &Rc<Self>) {
        self.ui.set_cover_scroll_target(0.0);
        self.ui.set_cover_scroll_pos(0.0);
        let token = self.ui.get_cover_scroll_token().wrapping_add(1);
        self.ui.set_cover_scroll_token(token);
    }

    fn save_cover_page(self: &Rc<Self>) {
        let (source, page) = {
            let st = self.st.borrow();
            if !st.cover.open {
                return;
            }
            let Some(source) = cover_scroll_key(&st) else {
                return;
            };
            (source, st.cover.page)
        };
        self.st.borrow_mut().cover.page_memo.insert(source, page);
    }

    fn save_cover_scroll(self: &Rc<Self>) {
        let key_page = {
            let st = self.st.borrow();
            if !st.cover.open {
                return;
            }
            let Some(source) = cover_scroll_key(&st) else {
                return;
            };
            (source, st.cover.page)
        };
        let y = self.ui.get_cover_scroll_pos().max(0.0);
        self.st
            .borrow_mut()
            .cover
            .scroll_memo
            .insert(key_page, y);
    }

    fn restore_cover_scroll(self: &Rc<Self>) {
        let y = {
            let st = self.st.borrow();
            let Some(source) = cover_scroll_key(&st) else {
                return;
            };
            st.cover
                .scroll_memo
                .get(&(source, st.cover.page))
                .copied()
                .unwrap_or(0.0)
        };
        self.ui.set_cover_scroll_target(y);
        self.ui.set_cover_scroll_pos(y);
        let token = self.ui.get_cover_scroll_token().wrapping_add(1);
        self.ui.set_cover_scroll_token(token);
    }

    fn close_cover_picker(self: &Rc<Self>) {
        {
            let mut st = self.st.borrow_mut();
            st.cover.open = false;
            st.cover.paths.clear();
            st.cover_key_index.clear();
            st.cover_options.set_vec(Vec::new());
        }
        self.pool.cancel_scope(Scope::Cover);
        self.ui.set_cover_open(false);
    }

    fn cover_source_selected(self: &Rc<Self>, path: String) {
        let dir = PathBuf::from(&path);
        {
            let st = self.st.borrow();
            if !st.libs.iter().any(|l| under(&dir, &l.path)) {
                return;
            }
            if st.cover.selected_dir == dir {
                return;
            }
        }
        self.save_cover_scroll();
        self.save_cover_page();
        {
            let mut st = self.st.borrow_mut();
            let key = path_key(&dir);
            let page = st.cover.page_memo.get(&key).copied().unwrap_or(0);
            st.cover.selected_dir = dir;
            st.cover.page = page;
        }
        self.rebuild_cover_tree();
        self.rebuild_cover_options();
        self.restore_cover_scroll();
    }

    fn cover_tree_toggle(self: &Rc<Self>, path: String) {
        let dir = PathBuf::from(path);
        {
            let mut st = self.st.borrow_mut();
            if !st.cover.expanded.remove(&dir) {
                st.cover.expanded.insert(dir);
            }
        }
        self.rebuild_cover_tree();
    }

    fn cover_page_selected(self: &Rc<Self>, page: i32) {
        let (page, current) = {
            let st = self.st.borrow();
            let page_size = st.cover.page_size.max(1);
            let page_count = st.cover.paths.len().div_ceil(page_size).max(1);
            (
                (page.max(1) as usize - 1).min(page_count - 1),
                st.cover.page,
            )
        };
        if page == current {
            return;
        }
        self.save_cover_scroll();
        self.st.borrow_mut().cover.page = page;
        self.rebuild_cover_options();
        self.restore_cover_scroll();
    }

    fn cover_page_size_changed(self: &Rc<Self>, size: i32) {
        let size = settings::normalize_page_size(size.max(0) as u32) as usize;
        {
            let mut st = self.st.borrow_mut();
            if st.cover.page_size == size {
                return;
            }
            st.cover.page_size = size;
            st.cover.page = 0;
        }
        self.rebuild_cover_options();
        self.reset_cover_scroll();
    }

    fn cover_picked(self: &Rc<Self>, index: usize) {
        let Some(path) = ({
            let st = self.st.borrow();
            st.cover
                .paths
                .get(st.cover.page * st.cover.page_size + index)
                .and_then(|&idx| st.all.get(idx as usize))
                .map(|p| p.path.clone())
        }) else {
            return;
        };
        {
            let mut st = self.st.borrow_mut();
            let target = st.cover.target;
            if let Some(lib) = st.libs.get_mut(target) {
                lib.cover = Some(path.to_string_lossy().into_owned());
            }
            library::save(&st.libs);
        }
        self.close_cover_picker();
        self.rebuild_libraries();
    }

    fn rebuild_cover_tree(self: &Rc<Self>) {
        let st = self.st.borrow();
        let preview_keys: HashSet<String> = st
            .all
            .iter()
            .filter(|p| p.preview.is_some())
            .map(|p| path_key(&p.path))
            .collect();
        let empty = HashSet::new();
        let ctx = TreeCtx {
            all: &st.all,
            expanded: &st.cover.expanded,
            selected: &st.cover.selected_dir,
            selected_lib: None,
            select_within_lib: false,
            selection: &empty,
            allowed: Some(&preview_keys),
            count_allowed: None,
            hide_empty: true,
        };
        let mut rows = Vec::new();
        for (i, lib) in st.libs.iter().enumerate() {
            if lib.path.as_os_str().is_empty() {
                continue;
            }
            flatten_tree(
                &lib.path,
                0,
                &lib.name,
                i,
                RootMark {
                    scanning: false,
                    fresh: false,
                },
                &ctx,
                &mut rows,
            );
        }
        st.cover_tree.set_vec(rows);
    }

    fn rebuild_cover_options(self: &Rc<Self>) {
        let mut jobs = Vec::new();
        let page_info;
        {
            let mut st = self.st.borrow_mut();
            st.cover_key_index.clear();
            let source = Some(st.cover.selected_dir.clone());
            let all = std::mem::take(&mut st.all);
            let mut refs: Vec<usize> = match &source {
                Some(dir) if dir.is_dir() => all
                    .iter()
                    .enumerate()
                    .filter(|(_, p)| under(&p.path, dir) && p.preview.is_some())
                    .map(|(i, _)| i)
                    .collect(),
                _ => Vec::new(),
            };
            refs.sort_by(|&a, &b| card_order(&all[a], &all[b]));

            let total = refs.len();
            let page_size = st.cover.page_size.max(1);
            let page_count = total.div_ceil(page_size).max(1);
            if st.cover.page >= page_count {
                st.cover.page = page_count - 1;
            }
            let start = st.cover.page * page_size;
            let end = (start + page_size).min(total);
            let mut options = Vec::with_capacity(end.saturating_sub(start));
            for (i, &pi) in refs[start..end].iter().enumerate() {
                let p = &all[pi];
                let cached = cached_image(&mut st, p.key);
                let has = cached.is_some();
                options.push(CoverOption {
                    name: p.package.clone().into(),
                    image: cached.unwrap_or_default(),
                    has_preview: has,
                });
                st.cover_key_index.insert(p.key, i);
                if !has
                    && !st.failed.contains(&p.key)
                    && let Some(preview) = &p.preview
                {
                    jobs.push(Job {
                        key: p.key,
                        var: p.path.clone(),
                        preview: preview.clone(),
                    });
                }
            }
            st.cover.paths = refs.into_iter().map(|i| i as u32).collect();
            st.cover_options.set_vec(options);
            st.all = all;
            page_info = (page_count, st.cover.page + 1, page_size);
        }
        let (page_count, page_index, page_size) = page_info;
        self.ui.set_cover_page_count(page_count as i32);
        self.ui.set_cover_page_index(page_index as i32);
        self.ui.set_cover_page_size(page_size as i32);
        self.ui.set_cover_page_tokens(ModelRc::from(Rc::new(VecModel::from(
            page_tokens(page_index, page_count),
        ))));
        self.schedule_thumbs(Scope::Cover, jobs);
    }

    /// 记下目标视图/页码的滚动位置，等下一拍布局完成后再推给 ScrollView。
    fn schedule_cards_scroll(self: &Rc<Self>, key: String, page: usize) {
        let y = self
            .st
            .borrow()
            .scroll_memo
            .get(&(key.clone(), page))
            .copied()
            .unwrap_or(0.0);
        self.st.borrow_mut().pending_scroll = Some(PendingScroll {
            key,
            page,
            y,
            settle: false,
        });
    }

    fn rebuild_cards_keep_scroll(self: &Rc<Self>) {
        let restore = {
            let mut st = self.st.borrow_mut();
            if st.page == 1 && st.pending_scroll.is_none() {
                save_cards_scroll(&self.ui, &mut st);
                cards_view_key(&st).map(|key| (key, st.card_page))
            } else {
                None
            }
        };
        self.rebuild_cards();
        if let Some((key, page)) = restore {
            self.schedule_cards_scroll(key, page);
        }
    }

    fn poll_pending_scroll(self: &Rc<Self>) {
        let y = {
            let mut st = self.st.borrow_mut();
            if st.models_released {
                return;
            }
            let Some(mut pending) = st.pending_scroll.take() else {
                return;
            };
            let current = cards_view_key(&st);
            if st.page != 1
                || current.as_deref() != Some(pending.key.as_str())
                || st.card_page != pending.page
            {
                return;
            }
            // 卡片模型刚换完，等布局一帧再设，否则会被旧的 content-height 夹回 0。
            if !pending.settle {
                pending.settle = true;
                st.pending_scroll = Some(pending);
                return;
            }
            pending.y
        };
        self.ui.set_cards_scroll_target(y);
        let token = self.ui.get_cards_scroll_token().wrapping_add(1);
        self.ui.set_cards_scroll_token(token);
    }

    fn poll_pending_tree_scroll(self: &Rc<Self>) {
        let y = {
            let mut st = self.st.borrow_mut();
            if st.models_released {
                return;
            }
            let Some(mut pending) = st.pending_tree_scroll.take() else {
                return;
            };
            if st.page != 1 {
                st.tree_scroll = pending.y;
                return;
            }
            if !pending.settle {
                pending.settle = true;
                st.pending_tree_scroll = Some(pending);
                return;
            }
            pending.y
        };
        self.ui.set_tree_scroll_target(y);
        let token = self.ui.get_tree_scroll_token().wrapping_add(1);
        self.ui.set_tree_scroll_token(token);
    }

    fn poll_pending_lib_scroll(self: &Rc<Self>) {
        let y = {
            let mut st = self.st.borrow_mut();
            if st.models_released {
                return;
            }
            let Some(mut pending) = st.pending_lib_scroll.take() else {
                return;
            };
            if st.page != 0 {
                st.lib_scroll = pending.y;
                return;
            }
            if !pending.settle {
                pending.settle = true;
                st.pending_lib_scroll = Some(pending);
                return;
            }
            pending.y
        };
        self.ui.set_library_scroll_target(y);
        let token = self.ui.get_library_scroll_token().wrapping_add(1);
        self.ui.set_library_scroll_token(token);
    }

    fn poll_pending_settings_scroll(self: &Rc<Self>) {
        let y = {
            let mut st = self.st.borrow_mut();
            if st.models_released {
                return;
            }
            let Some(mut pending) = st.pending_settings_scroll.take() else {
                return;
            };
            if st.page != 2 {
                st.settings_scroll = pending.y;
                return;
            }
            if !pending.settle {
                pending.settle = true;
                st.pending_settings_scroll = Some(pending);
                return;
            }
            pending.y
        };
        self.ui.set_settings_scroll_target(y);
        let token = self.ui.get_settings_scroll_token().wrapping_add(1);
        self.ui.set_settings_scroll_token(token);
    }

    // ── 页面切换 ─────────────────────────────────────────────

    fn nav(self: &Rc<Self>, page: i32) {
        let (tree_y, cards_y, lib_y, settings_y) = {
            let mut st = self.st.borrow_mut();
            if st.page == page {
                return;
            }
            if st.page == 1 {
                save_cards_scroll(&self.ui, &mut st);
                st.tree_scroll = st
                    .pending_tree_scroll
                    .take()
                    .map(|p| p.y)
                    .unwrap_or_else(|| self.ui.get_tree_scroll_pos().max(0.0));
                st.pending_scroll = None;
            } else if st.page == 0 {
                st.lib_scroll = st
                    .pending_lib_scroll
                    .take()
                    .map(|p| p.y)
                    .unwrap_or_else(|| self.ui.get_library_scroll_pos().max(0.0));
            } else if st.page == 2 {
                st.settings_scroll = st
                    .pending_settings_scroll
                    .take()
                    .map(|p| p.y)
                    .unwrap_or_else(|| self.ui.get_settings_scroll_pos().max(0.0));
            }
            st.page = page;
            let tree_y = if page == 1 { st.tree_scroll } else { 0.0 };
            let cards_y = if page == 1 {
                cards_view_key(&st)
                    .and_then(|key| st.scroll_memo.get(&(key, st.card_page)).copied())
                    .unwrap_or(0.0)
            } else {
                0.0
            };
            let lib_y = if page == 0 { st.lib_scroll } else { 0.0 };
            let settings_y = if page == 2 { st.settings_scroll } else { 0.0 };
            if page == 0 {
                st.pending_lib_scroll = Some(PendingScrollY {
                    y: lib_y,
                    settle: false,
                });
            } else if page == 1 {
                st.pending_tree_scroll = Some(PendingScrollY {
                    y: tree_y,
                    settle: false,
                });
                st.pending_scroll = None;
            } else if page == 2 {
                st.pending_settings_scroll = Some(PendingScrollY {
                    y: settings_y,
                    settle: false,
                });
            }
            remember_nav(&mut st);
            (tree_y, cards_y, lib_y, settings_y)
        };
        match page {
            0 => self.ui.set_library_scroll_target(lib_y),
            1 => {
                self.ui.set_tree_scroll_target(tree_y);
                self.ui.set_cards_scroll_target(cards_y);
            }
            2 => self.ui.set_settings_scroll_target(settings_y),
            _ => {}
        }
        self.ui.set_page(page);
        if page == 0 {
            self.reveal_pending_library();
        }
        if page != 2 {
            self.ui.set_settings_game_open(false);
        }
        if page == 1 {
            let preset_key = self.st.borrow().preset_cat.clone();
            if let Some(key) = preset_key {
                if key == ALL_PRESETS {
                    self.scan_all_presets();
                } else {
                    self.ensure_presets(&key, false);
                }
            }
            let selection_changed = self.ensure_selection();
            let (need_tree, need_cards) = {
                let st = self.st.borrow();
                (
                    selection_changed || st.tree_stale,
                    selection_changed || st.cards_dirty,
                )
            };
            if need_tree {
                self.rebuild_tree();
            }
            if need_cards {
                self.rebuild_cards();
            }
            let (key, page) = {
                let st = self.st.borrow();
                (cards_view_key(&st), st.card_page)
            };
            if let Some(key) = key {
                self.schedule_cards_scroll(key, page);
            }
        }
        if page == 2 {
            self.st.borrow_mut().thumb_usage_at = Some(Instant::now());
            self.refresh_thumb_cache_usage();
        }
    }

    fn refresh_thumb_cache_usage(self: &Rc<Self>) {
        let (tx, rx) = channel();
        {
            let mut st = self.st.borrow_mut();
            if st.thumb_usage_rx.is_some() || st.thumb_clear_rx.is_some() {
                return;
            }
            st.thumb_usage_rx = Some(rx);
        }
        std::thread::spawn(move || {
            let _ = tx.send(crate::thumbs::disk_cache_usage());
        });
    }

    fn ensure_selection(self: &Rc<Self>) -> bool {
        let mut st = self.st.borrow_mut();
        if st.libs.is_empty() {
            let had = !st.selected_dir.as_os_str().is_empty();
            st.selected_dir.clear();
            return had;
        }
        let ok = !st.selected_dir.as_os_str().is_empty()
            && st.selected_dir.is_dir()
            && st.libs.iter().any(|l| {
                l.path.is_dir() && under(&st.selected_dir, &l.path)
            });
        let mut dirty = false;
        if !ok {
            let before = st.selected_dir.clone();
            st.selected_dir = st
                .libs
                .iter()
                .find(|l| l.path.is_dir())
                .map(|l| l.path.clone())
                .unwrap_or_default();
            if st.selected_dir != before {
                st.card_page = 0;
                dirty = true;
            }
        }
        // 只展开选中目录的上级，让选中的行可见；不要强行展开选中的目录本身，
        // 否则用户把它收起后，重启又会被掰开，展开状态就没法真正记住。
        if !st.selected_dir.as_os_str().is_empty() {
            let selected = st.selected_dir.clone();
            let mut cur = selected.parent();
            while let Some(parent) = cur {
                if st
                    .libs
                    .iter()
                    .any(|l| path_key(&l.path) == path_key(parent))
                {
                    if st.expanded.insert(parent.to_path_buf()) {
                        dirty = true;
                    }
                    break;
                }
                if st.libs.iter().any(|l| under(parent, &l.path))
                    && st.expanded.insert(parent.to_path_buf())
                {
                    dirty = true;
                }
                cur = parent.parent();
            }
        }
        if dirty {
            remember_nav(&mut st);
        }
        dirty
    }

    // ── 实时刷新（目录监视 + 增量重建） ───────────────────────

    /// 按当前库列表重建监视线程。库增删改、目录被删/恢复时调用。
    fn restart_watchers(self: &Rc<Self>) {
        let (roots, preset_root) = {
            let st = self.st.borrow();
            let roots: Vec<PathBuf> = st
                .libs
                .iter()
                .filter(|l| l.path.is_dir())
                .map(|l| l.path.clone())
                .collect();
            let preset_root = st
                .settings
                .selected_game()
                .map(|game| presets::person_dir(&settings::game_root_of(&game.path)))
                .filter(|path| path.is_dir());
            (roots, preset_root)
        };
        let mut targets: Vec<(PathBuf, watch::WatchScope)> = roots
            .iter()
            .cloned()
            .map(|path| (path, watch::WatchScope::Library))
            .collect();
        if let Some(path) = &preset_root {
            targets.push((path.clone(), watch::WatchScope::Presets));
        }

        let mut st = self.st.borrow_mut();
        st.watchers = None;
        st.watched_roots = roots;
        st.watched_preset_root = preset_root;
        if targets.is_empty() {
            return;
        }
        let tx = st.watch_tx.clone();
        st.watchers = watch::start(targets, tx);
    }

    fn poll_watch(self: &Rc<Self>) {
        let mut patch = None;
        let mut rescan_all = false;
        let mut rescan_presets = false;
        let mut restart = false;
        let mut new_root = false;
        let mut preset_root_changed = false;

        {
            let mut st = self.st.borrow_mut();

            if let Some(rx) = st.delta_rx.take() {
                match rx.try_recv() {
                    Ok(DeltaResult::Patch(p)) => patch = Some(p),
                    Ok(DeltaResult::RescanAll) => rescan_all = true,
                    Err(TryRecvError::Empty) => st.delta_rx = Some(rx),
                    Err(TryRecvError::Disconnected) => {}
                }
            }

            let mut got = Vec::new();
            while let Ok(msg) = st.watch_rx.try_recv() {
                match msg {
                    WatchMsg::Changes(list) => got.extend(list),
                    WatchMsg::Overflow => rescan_all = true,
                    WatchMsg::PresetChanged => {
                        st.preset_watch_pending = true;
                        st.preset_watch_due =
                            Some(Instant::now() + Duration::from_millis(350));
                    }
                    WatchMsg::PresetOverflow => {
                        rescan_presets = true;
                        restart = true;
                    }
                }
            }
            if !got.is_empty() {
                for c in got {
                    st.watch_pending.insert(c.path, c.removed);
                }
                st.watch_due = Some(Instant::now() + Duration::from_millis(350));
            }
            if st.preset_watch_pending
                && st
                    .preset_watch_due
                    .is_some_and(|t| Instant::now() >= t)
            {
                st.preset_watch_pending = false;
                st.preset_watch_due = None;
                rescan_presets = true;
            }

            // 定期核对：库目录/当前游戏的预设目录被删掉或重新出现时补上监视。
            let roots: Vec<PathBuf> = st
                .libs
                .iter()
                .filter(|l| l.path.is_dir())
                .map(|l| l.path.clone())
                .collect();
            let preset_root = st
                .settings
                .selected_game()
                .map(|game| presets::person_dir(&settings::game_root_of(&game.path)))
                .filter(|path| path.is_dir());
            if roots != st.watched_roots {
                restart = true;
                // 库目录之前不存在、现在出现了：里面已有的包要先扫一遍。
                new_root = roots.iter().any(|r| !st.watched_roots.contains(r));
            }
            if preset_root != st.watched_preset_root {
                restart = true;
                preset_root_changed = true;
            }
        }

        if rescan_all {
            self.st.borrow_mut().delta_rx = None;
            self.restart_watchers();
            self.start_scan_all(true);
            return;
        }
        if rescan_presets {
            self.rescan_all_presets();
        }

        if let Some(p) = patch {
            self.apply_delta(p);
        } else {
            let job = {
                let mut st = self.st.borrow_mut();
                let due = st.watch_due.is_some_and(|t| Instant::now() >= t);
                if due
                    && st.delta_rx.is_none()
                    && st.scan_rx.is_none()
                    && !st.watch_pending.is_empty()
                {
                    let pending: Vec<(PathBuf, bool)> = st.watch_pending.drain().collect();
                    let roots: Vec<PathBuf> = st
                        .libs
                        .iter()
                        .filter(|l| l.path.is_dir())
                        .map(|l| l.path.clone())
                        .collect();
                    st.watch_due = None;
                    Some((pending, roots))
                } else {
                    None
                }
            };
            if let Some((pending, roots)) = job {
                let (tx, rx) = channel();
                self.st.borrow_mut().delta_rx = Some(rx);
                std::thread::spawn(move || {
                    let _ = tx.send(compute_delta(pending, roots));
                });
            }
        }

        if restart {
            self.restart_watchers();
            if new_root {
                self.start_scan_all(true);
            }
            if preset_root_changed {
                self.rescan_all_presets();
            }
        }
    }

    fn apply_delta(self: &Rc<Self>, patch: DeltaPatch) {
        let scroll_restore = {
            let mut st = self.st.borrow_mut();
            if st.page == 1 && st.pending_scroll.is_none() {
                save_cards_scroll(&self.ui, &mut st);
                cards_view_key(&st).map(|key| (key, st.card_page))
            } else {
                None
            }
        };
        let mut st = self.st.borrow_mut();
        let mut map: HashMap<PathBuf, VarPackage> = std::mem::take(&mut st.all)
            .into_iter()
            .map(|p| (p.path.clone(), p))
            .collect();

        for (prefix, list) in &patch.scanned {
            retain_outside(&mut map, std::slice::from_ref(prefix));
            for p in list {
                map.insert(p.path.clone(), p.clone());
            }
        }
        remove_paths(&mut map, &patch.removed_files, &patch.removed_prefixes);
        let changed_paths: Vec<PathBuf> = patch.changed.iter().map(|p| p.path.clone()).collect();
        remove_paths(&mut map, &changed_paths, &[]);
        for p in &patch.changed {
            map.insert(p.path.clone(), p.clone());
        }

        let mut by_path: HashMap<String, VarPackage> = HashMap::new();
        for pkg in map.into_values() {
            by_path.entry(path_key(&pkg.path)).or_insert(pkg);
        }
        st.all = by_path.into_values().collect();
        st.all.sort_by(|a, b| a.path.cmp(&b.path));

        let known: HashSet<String> = st.all.iter().map(|p| path_key(&p.path)).collect();
        let (dropped_selection, dropped_complete, dropped_orphan, dropped_duplicate) =
            prune_selection_sets(&mut st, &known);
        let dropped_any =
            dropped_selection || dropped_complete || dropped_orphan || dropped_duplicate;
        prune_orphan_dialog_paths(&mut st, &known);
        prune_duplicate_dialog_paths(&mut st, &known);
        // 包被删掉后，上次同步记下的粉框也要跟着失效。
        let deps_before = st.dep_paths.len();
        st.dep_paths.retain(|k| known.contains(k));
        let dropped_deps = st.dep_paths.len() != deps_before;

        if dropped_any {
            if (dropped_selection && st.preview_mode == 0)
                || (dropped_complete && st.preview_mode == 1)
                || (dropped_orphan && st.preview_mode == 2)
                || (dropped_duplicate && st.preview_mode == 3)
            {
                self.selection_changed(&mut st);
            } else {
                refresh_tree_checks(&mut st);
            }
            if dropped_selection {
                if st.preview_mode != 0 {
                    st.selection_gen = st.selection_gen.wrapping_add(1);
                }
                forget_sync_dep_paths(&mut st);
                write_vars_for_mode(&mut st, 0);
            }
            if dropped_complete {
                write_vars_for_mode(&mut st, 1);
            }
            if dropped_orphan {
                write_vars_for_mode(&mut st, 2);
            }
            if dropped_duplicate {
                write_vars_for_mode(&mut st, 3);
            }
            crate::settings::save(&st.settings);
        }
        if dropped_deps && !dropped_selection {
            remember_dep_paths(&mut st);
        }
        if st.search_active {
            self.refresh_search(&mut st);
        }
        st.cards_dirty = true;
        let cache = st.all.iter().map(|p| (p.key, p.clone())).collect();
        drop(st);
        cache::save_owned(cache);

        self.sync_selection_counts(&self.st.borrow());
        self.rebuild_libraries();
        self.rebuild_tree();
        if self.st.borrow().page == 1 {
            self.rebuild_cards();
        }
        if let Some((key, page)) = scroll_restore {
            self.schedule_cards_scroll(key, page);
        }
        if self.st.borrow().cover.open {
            self.rebuild_cover_tree();
            self.rebuild_cover_options();
        }
        self.refresh_var_picker();
        self.refresh_orphan_dialog();
        self.refresh_duplicate_dialog();
    }

    // ── 扫描 ─────────────────────────────────────────────────

    fn update_scan_status(&self) {
        let (code, text) = {
            let st = self.st.borrow();
            if st.scan_rx.is_some() {
                let text = match &st.scan_scope {
                    Some(ScanScope::Root(_)) => {
                        self.ui.global::<I18n>().get_scan_new_library()
                    }
                    _ => self.ui.global::<I18n>().get_scan_library(),
                };
                (1, text)
            } else if st.delta_rx.is_some() {
                (1, self.ui.global::<I18n>().get_scan_changes())
            } else if !st.preset_rx.is_empty() {
                (1, self.ui.global::<I18n>().get_scan_presets())
            } else {
                (0, "".into())
            }
        };
        if code == 0 && self.ui.get_status_code() == 2 {
            return;
        }
        if self.ui.get_status_code() != code
            || self.ui.get_status_text().as_str() != text.as_str()
        {
            self.ui.set_status_code(code);
            self.ui.set_status_text(text);
        }
    }

    fn start_scan_all(self: &Rc<Self>, force_full: bool) {
        let generation = {
            let mut st = self.st.borrow_mut();
            st.scan_gen = st.scan_gen.wrapping_add(1);
            st.delta_rx = None;
            st.watch_pending.clear();
            st.watch_due = None;
            st.scan_gen
        };
        let roots: Vec<PathBuf> = self
            .st
            .borrow()
            .libs
            .iter()
            .filter(|l| l.path.is_dir())
            .map(|l| l.path.clone())
            .collect();

        if roots.is_empty() {
            self.pool.cancel_all();
            {
                let mut st = self.st.borrow_mut();
                st.scan_rx = None;
                st.scan_scope = None;
                st.all.clear();
                st.pkg_cache = None;
                st.visible.clear();
                st.key_index.clear();
                st.cover_index.clear();
                st.cover.paths.clear();
                st.cover_key_index.clear();
                st.cover_options.set_vec(Vec::new());
                st.var_picker.paths.clear();
                st.var_picker_key_index.clear();
                st.var_picker_cards.set_vec(Vec::new());
                st.var_picker_tree.set_vec(Vec::new());
                clear_image_cache(&mut st);
                st.cards.set_vec(Vec::new());
                st.tree_reveal_settle = false;
                st.tree.set_vec(Vec::new());
                st.cards_dirty = true;
                if st.search_active {
                    self.refresh_search(&mut st);
                }
            }
            self.update_scan_status();
            self.rebuild_libraries();
            self.rebuild_tree();
            if self.st.borrow().page == 1 {
                self.rebuild_cards();
            }
            return;
        }

        let (tx, rx) = channel();
        let (cache, checkpoints) = {
            let mut st = self.st.borrow_mut();
            (scan_cache(&mut st), st.usn.clone())
        };
        {
            let mut st = self.st.borrow_mut();
            st.scan_rx = Some(rx);
            st.scan_scope = Some(ScanScope::All);
        }
        self.update_scan_status();
        self.rebuild_libraries();
        self.rebuild_tree();
        if self.st.borrow().page == 1 {
            self.rebuild_cards_keep_scroll();
        }

        std::thread::spawn(move || {
            #[cfg(debug_assertions)]
            let started = Instant::now();
            let out = scan_roots(roots, cache.as_ref(), checkpoints, force_full);
            #[cfg(debug_assertions)]
            eprintln!(
                "scan: {:?}, {} packages (usn: {})",
                started.elapsed(),
                out.packages.len(),
                out.usn.is_some()
            );
            let _ = tx.send((generation, ScanJobResult::All(out)));
        });
    }

    /// 新加入的库只扫自己：其他库继续使用现有缓存，不因添加一个库整体重扫。
    fn start_scan_new_root(self: &Rc<Self>, root: PathBuf) {
        // 已有全量扫描 / 增量任务时不能只扫新库，否则会丢掉它们的结果。
        if self.st.borrow().scan_rx.is_some() || self.st.borrow().delta_rx.is_some() {
            self.start_scan_all(false);
            return;
        }
        let generation = {
            let mut st = self.st.borrow_mut();
            st.scan_gen = st.scan_gen.wrapping_add(1);
            st.scan_gen
        };
        let cache = scan_cache(&mut self.st.borrow_mut());
        let (tx, rx) = channel();
        {
            let mut st = self.st.borrow_mut();
            st.scan_rx = Some(rx);
            st.scan_scope = Some(ScanScope::Root(root.clone()));
        }
        self.update_scan_status();
        self.rebuild_libraries();
        self.rebuild_tree();
        std::thread::spawn(move || {
            #[cfg(debug_assertions)]
            let started = Instant::now();
            let packages = var_pkg::scan_cached(&root, cache.as_ref());
            #[cfg(debug_assertions)]
            eprintln!(
                "scan root {:?}: {:?}, {} packages",
                root,
                started.elapsed(),
                packages.len()
            );
            let _ = tx.send((generation, ScanJobResult::Root(packages)));
        });
    }

    fn poll(self: &Rc<Self>) {
        self.poll_update_download();
        self.poll_pending_scroll();
        self.poll_pending_tree_scroll();
        self.poll_pending_lib_scroll();
        self.poll_pending_settings_scroll();
        self.poll_watch();
        self.poll_complete();
        self.poll_orphan();
        self.poll_duplicate();

        let mut thumb_usage = None;
        let mut thumb_cleared = None;
        {
            let mut st = self.st.borrow_mut();
            if let Some(rx) = st.thumb_usage_rx.take() {
                match rx.try_recv() {
                    Ok(usage) => thumb_usage = Some(usage),
                    Err(TryRecvError::Empty) => st.thumb_usage_rx = Some(rx),
                    Err(TryRecvError::Disconnected) => {}
                }
            }
            if let Some(rx) = st.thumb_clear_rx.take() {
                match rx.try_recv() {
                    Ok(result) => thumb_cleared = Some(result),
                    Err(TryRecvError::Empty) => st.thumb_clear_rx = Some(rx),
                    Err(TryRecvError::Disconnected) => {}
                }
            }
        }
        if let Some(usage) = thumb_usage {
            self.ui
                .set_thumb_cache_used(var_pkg::human_size(usage).into());
        }
        if let Some((result, usage)) = thumb_cleared {
            if let Err(e) = result {
                eprintln!("{e}");
            }
            self.ui
                .set_thumb_cache_used(var_pkg::human_size(usage).into());
            let mut st = self.st.borrow_mut();
            st.thumb_usage_rx = None;
            st.thumb_usage_at = Some(Instant::now());
        }

        let refresh_usage = {
            let st = self.st.borrow();
            st.page == 2
                && st
                    .thumb_usage_at
                    .is_none_or(|t| t.elapsed() >= Duration::from_secs(2))
        };
        if refresh_usage {
            self.st.borrow_mut().thumb_usage_at = Some(Instant::now());
            self.refresh_thumb_cache_usage();
        }

        let mut finished = None;
        {
            let mut st = self.st.borrow_mut();
            if let Some(rx) = st.sync_rx.take() {
                match rx.try_recv() {
                    Ok(v) => finished = Some(v),
                    Err(TryRecvError::Empty) => st.sync_rx = Some(rx),
                    Err(TryRecvError::Disconnected) => {
                        SYNCING.store(false, Ordering::SeqCst);
                    }
                }
            }
        }
        if let Some(v) = finished {
            SYNCING.store(false, Ordering::SeqCst);
            self.finish_sync(v.outcome, v.marks, v.selection_gen);
        }

        let mut scanned = None;
        let mut dead_scan = false;
        {
            let mut st = self.st.borrow_mut();
            if let Some(rx) = st.scan_rx.take() {
                match rx.try_recv() {
                    Ok((generation, v)) if generation == st.scan_gen => scanned = Some(v),
                    Ok(_) => {
                        st.scan_scope = None;
                        dead_scan = true;
                    }
                    Err(TryRecvError::Empty) => st.scan_rx = Some(rx),
                    Err(TryRecvError::Disconnected) => {
                        // 扫描线程崩了：别让底栏和库卡片永远停在「扫描中…」。
                        st.scan_scope = None;
                        dead_scan = true;
                    }
                }
            }
        }
        match scanned {
            Some(ScanJobResult::All(out)) => self.apply_scan(out),
            Some(ScanJobResult::Root(packages)) => self.apply_root_scan(packages),
            None => {}
        }
        if dead_scan {
            self.ui.set_status_code(0);
            self.rebuild_libraries();
        }

        // 预设扫描完成：代不对（换过游戏）的结果直接丢。
        let mut preset_done = Vec::new();
        {
            let mut st = self.st.borrow_mut();
            st.preset_rx.retain(|_, rx| match rx.try_recv() {
                Ok(v) => {
                    preset_done.push(v);
                    false
                }
                Err(TryRecvError::Empty) => true,
                Err(TryRecvError::Disconnected) => false,
            });
        }
        if !preset_done.is_empty() {
            let mut updated = false;
            let mut updated_keys = Vec::new();
            let affects_cards;
            let mut selected_count = None;
            let mut scroll_restore = None;
            {
                let mut st = self.st.borrow_mut();
                for (generation, key, items) in preset_done {
                    if generation != st.preset_gen {
                        continue;
                    }
                    // 重扫后发现预设已被删除：勾选也要跟着失效，否则底栏会一直带着幽灵计数。
                    if let Some(cat) = presets::Category::find(&key) {
                        let root = PathBuf::from(&st.preset_game);
                        let dir = presets::category_dir(&root, cat);
                        let known: HashSet<PathBuf> =
                            items.iter().map(|p| p.vap.clone()).collect();
                        let mut pruned = false;
                        let mut sync_pruned = false;
                        for mode in [0u8, 1] {
                            let changed = {
                                let set = if mode == 0 {
                                    &mut st.preset_selection
                                } else {
                                    &mut st.complete_preset_selection
                                };
                                let before = set.len();
                                set.retain(|p| !under(p, &dir) || known.contains(p));
                                set.len() != before
                            };
                            if changed {
                                if mode == 0 {
                                    sync_pruned = true;
                                }
                                write_presets_for_mode(&mut st, mode);
                                pruned = true;
                            }
                        }
                        if sync_pruned {
                            st.selection_gen = st.selection_gen.wrapping_add(1);
                            forget_sync_dep_paths(&mut st);
                        }
                        if pruned {
                            refresh_tree_checks(&mut st);
                            crate::settings::save(&st.settings);
                            selected_count = Some(selected_total(&st));
                        }
                    }
                    updated_keys.push(key.clone());
                    st.presets.insert(key, items);
                    updated = true;
                }
                if updated
                    && let Some((mode, key, target)) = st.pending_preset_toggle.clone()
                {
                    let ready = if key == ALL_PRESETS {
                        presets::CATEGORIES
                            .iter()
                            .all(|cat| st.presets.contains_key(cat.key))
                    } else {
                        st.presets.contains_key(&key)
                    };
                    if ready {
                        st.pending_preset_toggle = None;
                        let paths: Vec<PathBuf> = if key == ALL_PRESETS {
                            st.presets.values().flatten().map(|p| p.vap.clone()).collect()
                        } else {
                            st.presets
                                .get(&key)
                                .map(|items| items.iter().map(|p| p.vap.clone()).collect())
                                .unwrap_or_default()
                        };
                        if !paths.is_empty() {
                            if let Some(set) = presets_for_mode_mut(&mut st, mode) {
                                for path in paths {
                                    if target {
                                        set.insert(path);
                                    } else {
                                        set.remove(&path);
                                    }
                                }
                            }
                            if mode == st.preview_mode {
                                self.selection_changed(&mut st);
                                forget_dep_paths(&mut st);
                            }
                            write_presets_for_mode(&mut st, mode);
                            crate::settings::save(&st.settings);
                            refresh_selected_cards(&mut st);
                            selected_count = Some(selected_total(&st));
                        }
                    }
                }
                affects_cards = st.search_active
                    || match st.preset_cat.as_deref() {
                        Some(ALL_PRESETS) => updated,
                        Some(key) => updated_keys.iter().any(|k| k == key),
                        None => false,
                    };
                if updated && affects_cards {
                    st.cards_dirty = true;
                }
                // 重扫后的卡片重建会把 ScrollView 夹回顶部，先记下当前位置再恢复。
                // 已有待恢复位置时不要读：那一刻 content-y 可能正是被夹出来的假 0。
                if st.search_active {
                    self.refresh_search(&mut st);
                }
                if updated && affects_cards && st.page == 1 && st.pending_scroll.is_none() {
                    save_cards_scroll(&self.ui, &mut st);
                    scroll_restore = cards_view_key(&st).map(|k| (k, st.card_page));
                }
            }
            if selected_count.is_some() {
                self.sync_selection_counts(&self.st.borrow());
            }
            if let Some((key, page)) = scroll_restore {
                self.schedule_cards_scroll(key, page);
            }
            if updated {
                self.rebuild_tree();
                if affects_cards && self.st.borrow().page == 1 {
                    self.rebuild_cards();
                }
            }
        }

        self.update_scan_status();

        let mut results = Vec::new();
        while let Ok(r) = self.pool.rx.try_recv() {
            results.push(r);
        }
        if results.is_empty() {
            self.poll_scroll_reveals();
            return;
        }

        let mut st = self.st.borrow_mut();
        if st.models_released || st.settings.no_images {
            drop(st);
            self.poll_scroll_reveals();
            return;
        }
        let mut retry_cover = false;
        for r in results {
            let decoded = r.rgba.map(|(w, h, rgba)| {
                let buf =
                    slint::SharedPixelBuffer::<slint::Rgba8Pixel>::clone_from_slice(&rgba, w, h);
                slint::Image::from_rgba8(buf)
            });

            if decoded.is_none() && r.error.is_some() {
                st.failed.insert(r.key);
            }
            if let Some(img) = &decoded {
                insert_cached_image(&mut st, r.key, img.clone());
            }

            // 库封面
            if let Some(idxs) = st.cover_index.get(&r.key).cloned() {
                match &decoded {
                    Some(img) => {
                        for idx in idxs {
                            if let Some(mut row) = st.libs_model.row_data(idx) {
                                row.cover = img.clone();
                                row.has_cover = true;
                                st.libs_model.set_row_data(idx, row);
                            }
                        }
                    }
                    None => retry_cover = true,
                }
            }

            // 卡片缩略图
            if let (Some(img), Some(&idx)) = (&decoded, st.key_index.get(&r.key))
                && let Some(mut card) = st.cards.row_data(idx) {
                    card.image = img.clone();
                    card.has_preview = true;
                    st.cards.set_row_data(idx, card);
                }

            // 封面选择器候选图
            if let (Some(img), Some(&idx)) = (&decoded, st.cover_key_index.get(&r.key))
                && let Some(mut option) = st.cover_options.row_data(idx) {
                    option.image = img.clone();
                    option.has_preview = true;
                    st.cover_options.set_row_data(idx, option);
                }

            // 规则里的 VAR 包选择器
            if let (Some(img), Some(&idx)) = (&decoded, st.var_picker_key_index.get(&r.key))
                && let Some(mut card) = st.var_picker_cards.row_data(idx)
            {
                card.image = img.clone();
                card.has_preview = true;
                st.var_picker_cards.set_row_data(idx, card);
            }

            // 孤儿包扫描结果
            if let (Some(img), Some(&idx)) = (&decoded, st.orphan_key_index.get(&r.key))
                && let Some(mut card) = st.orphan_cards.row_data(idx)
            {
                card.image = img.clone();
                card.has_preview = true;
                st.orphan_cards.set_row_data(idx, card);
            }

            // 重复包结果
            if let (Some(img), Some(&idx)) = (&decoded, st.duplicate_key_index.get(&r.key))
                && let Some(mut row) = st.duplicate_rows.row_data(idx)
            {
                row.image = img.clone();
                row.has_preview = true;
                st.duplicate_rows.set_row_data(idx, row);
            }
        }
        drop(st);

        if retry_cover {
            self.rebuild_libraries();
        }

        let mut st = self.st.borrow_mut();
        trim_image_cache(&mut st);
        drop(st);
        self.poll_scroll_reveals();
    }

    fn apply_scan(self: &Rc<Self>, out: ScanOutput) {
        let scroll_restore = {
            let mut st = self.st.borrow_mut();
            if st.page == 1 && st.pending_scroll.is_none() {
                save_cards_scroll(&self.ui, &mut st);
                cards_view_key(&st).map(|key| (key, st.card_page))
            } else {
                None
            }
        };
        let checkpoints = out.usn.clone();
        {
            let mut st = self.st.borrow_mut();
            st.all = out.packages;
            st.pkg_cache = None;
            if let Some(cps) = out.usn {
                st.usn = cps;
            }
            st.scan_rx = None;
            st.scan_scope = None;

            // 全量扫描会丢掉已删除的包，勾选也要跟着失效，否则同步会一直带着幽灵路径。
            let known: HashSet<String> = st.all.iter().map(|p| path_key(&p.path)).collect();
            let (dropped_sync, dropped_complete, dropped_orphan, dropped_duplicate) =
                prune_selection_sets(&mut st, &known);
            prune_orphan_dialog_paths(&mut st, &known);
            prune_duplicate_dialog_paths(&mut st, &known);
            // 包被删掉后，上次同步记下的粉框也要跟着失效。
            let deps_before = st.dep_paths.len();
            st.dep_paths.retain(|k| known.contains(k));
            let dropped_deps = st.dep_paths.len() != deps_before;

            let mut cleared_dir = false;
            if !st.selected_dir.as_os_str().is_empty() {
                let ok = st.libs.iter().any(|l| under(&st.selected_dir, &l.path));
                if !ok {
                    st.selected_dir.clear();
                    cleared_dir = true;
                }
            }
            let mut dropped = dropped_sync;
            let mut dropped_any_complete = dropped_complete;
            let mut dropped_any_orphan = dropped_orphan;
            let mut dropped_any_duplicate = dropped_duplicate;
            if cleared_dir {
                st.selection.clear();
                st.complete_selection.clear();
                st.orphan_selection.clear();
                st.duplicate_selection.clear();
                dropped = true;
                dropped_any_complete = true;
                dropped_any_orphan = true;
                dropped_any_duplicate = true;
            }
            let dropped_any = dropped
                || dropped_any_complete
                || dropped_any_orphan
                || dropped_any_duplicate;
            if dropped_any {
                if (dropped && st.preview_mode == 0)
                    || (dropped_any_complete && st.preview_mode == 1)
                    || (dropped_any_orphan && st.preview_mode == 2)
                    || (dropped_any_duplicate && st.preview_mode == 3)
                {
                    self.selection_changed(&mut st);
                } else {
                    refresh_tree_checks(&mut st);
                }
                if dropped {
                    if st.preview_mode != 0 {
                        st.selection_gen = st.selection_gen.wrapping_add(1);
                    }
                    forget_sync_dep_paths(&mut st);
                    write_vars_for_mode(&mut st, 0);
                }
                if dropped_any_complete {
                    write_vars_for_mode(&mut st, 1);
                }
                if dropped_any_orphan {
                    write_vars_for_mode(&mut st, 2);
                }
                if dropped_any_duplicate {
                    write_vars_for_mode(&mut st, 3);
                }
                crate::settings::save(&st.settings);
            }
            if dropped_deps && !dropped {
                remember_dep_paths(&mut st);
            }
            if st.search_active {
                self.refresh_search(&mut st);
            }
            st.cards_dirty = true;
        }
        let cache_snapshot;
        let usn_snapshot;
        {
            let st = self.st.borrow();
            cache_snapshot = st.all.iter().map(|p| (p.key, p.clone())).collect();
            usn_snapshot = checkpoints.is_some().then(|| st.usn.clone());
        }
        cache::save_owned_with_usn(cache_snapshot, usn_snapshot);
        self.ui.set_status_code(0);
        self.sync_selection_counts(&self.st.borrow());
        self.ensure_selection();
        self.rebuild_libraries();
        self.rebuild_tree();
        if self.st.borrow().page == 1 {
            self.rebuild_cards();
        }
        if let Some((key, page)) = scroll_restore {
            self.schedule_cards_scroll(key, page);
        }
        if self.st.borrow().cover.open {
            self.rebuild_cover_tree();
            self.rebuild_cover_options();
        }
        self.refresh_var_picker();
        self.refresh_orphan_dialog();
        self.refresh_duplicate_dialog();
    }

    /// 应用“只扫新库”的结果：合并进现有包列表，保留其他库和 USN 检查点。
    fn apply_root_scan(self: &Rc<Self>, packages: Vec<VarPackage>) {
        let scroll_restore = {
            let mut st = self.st.borrow_mut();
            if st.page == 1 && st.pending_scroll.is_none() {
                save_cards_scroll(&self.ui, &mut st);
                cards_view_key(&st).map(|key| (key, st.card_page))
            } else {
                None
            }
        };
        {
            let mut st = self.st.borrow_mut();
            let mut by_path: HashMap<String, VarPackage> = std::mem::take(&mut st.all)
                .into_iter()
                .map(|pkg| (path_key(&pkg.path), pkg))
                .collect();
            for pkg in packages {
                by_path.insert(path_key(&pkg.path), pkg);
            }
            st.all = by_path.into_values().collect();
            st.all.sort_by(|a, b| a.path.cmp(&b.path));
            st.pkg_cache = None;
            st.scan_rx = None;
            st.scan_scope = None;

            let known: HashSet<String> = st.all.iter().map(|p| path_key(&p.path)).collect();
            let (dropped_sync, dropped_complete, dropped_orphan, dropped_duplicate) =
                prune_selection_sets(&mut st, &known);
            prune_orphan_dialog_paths(&mut st, &known);
            prune_duplicate_dialog_paths(&mut st, &known);
            let deps_before = st.dep_paths.len();
            st.dep_paths.retain(|k| known.contains(k));
            let dropped_deps = st.dep_paths.len() != deps_before;

            let mut cleared_dir = false;
            if !st.selected_dir.as_os_str().is_empty() {
                let ok = st.libs.iter().any(|l| under(&st.selected_dir, &l.path));
                if !ok {
                    st.selected_dir.clear();
                    cleared_dir = true;
                }
            }
            let mut dropped = dropped_sync;
            let mut dropped_any_complete = dropped_complete;
            let mut dropped_any_orphan = dropped_orphan;
            let mut dropped_any_duplicate = dropped_duplicate;
            if cleared_dir {
                st.selection.clear();
                st.complete_selection.clear();
                st.orphan_selection.clear();
                st.duplicate_selection.clear();
                dropped = true;
                dropped_any_complete = true;
                dropped_any_orphan = true;
                dropped_any_duplicate = true;
            }
            let dropped_any = dropped
                || dropped_any_complete
                || dropped_any_orphan
                || dropped_any_duplicate;
            if dropped_any {
                if (dropped && st.preview_mode == 0)
                    || (dropped_any_complete && st.preview_mode == 1)
                    || (dropped_any_orphan && st.preview_mode == 2)
                    || (dropped_any_duplicate && st.preview_mode == 3)
                {
                    self.selection_changed(&mut st);
                } else {
                    refresh_tree_checks(&mut st);
                }
                if dropped {
                    if st.preview_mode != 0 {
                        st.selection_gen = st.selection_gen.wrapping_add(1);
                    }
                    forget_sync_dep_paths(&mut st);
                    write_vars_for_mode(&mut st, 0);
                }
                if dropped_any_complete {
                    write_vars_for_mode(&mut st, 1);
                }
                if dropped_any_orphan {
                    write_vars_for_mode(&mut st, 2);
                }
                if dropped_any_duplicate {
                    write_vars_for_mode(&mut st, 3);
                }
                crate::settings::save(&st.settings);
            }
            if dropped_deps && !dropped {
                remember_dep_paths(&mut st);
            }
            if st.search_active {
                self.refresh_search(&mut st);
            }
            st.cards_dirty = true;
        }
        let cache_snapshot = self
            .st
            .borrow()
            .all
            .iter()
            .map(|p| (p.key, p.clone()))
            .collect();
        cache::save_owned(cache_snapshot);
        self.ui.set_status_code(0);
        self.sync_selection_counts(&self.st.borrow());
        self.ensure_selection();
        self.rebuild_libraries();
        self.rebuild_tree();
        if self.st.borrow().page == 1 {
            self.rebuild_cards();
        }
        if self.st.borrow().cover.open {
            self.rebuild_cover_tree();
            self.rebuild_cover_options();
        }
        self.refresh_var_picker();
        self.refresh_orphan_dialog();
        self.refresh_duplicate_dialog();
        if let Some((key, page)) = scroll_restore {
            self.schedule_cards_scroll(key, page);
        }
    }

    // ── 模型重建 ─────────────────────────────────────────────

    /// 滚动定位放在每轮刷新末尾，避免同轮后续重建把刚应用的定位冲掉。
    fn poll_scroll_reveals(self: &Rc<Self>) {
        self.maybe_reveal_selected_tree();
        self.poll_library_reveal();
    }

    /// 启动后首次显示预览页时，把上次选中的目录树节点滚进可视区。
    fn maybe_reveal_selected_tree(self: &Rc<Self>) {
        let mut st = self.st.borrow_mut();
        if !st.pending_tree_reveal
            || st.page != 1
            || st.models_released
            || st.pending_tree_scroll.is_some()
            || !WINDOW_SHOWN.load(Ordering::Acquire)
        {
            return;
        }
        let mut expanded_view = false;
        if st.preset_cat.is_some() && !st.settings.preview_presets_expanded {
            st.settings.preview_presets_expanded = true;
            expanded_view = true;
        }
        let rule_view = st.active_rule.is_some() || st.active_rule_group.is_some();
        if rule_view && !st.settings.preview_rules_expanded {
            st.settings.preview_rules_expanded = true;
            expanded_view = true;
        }
        let active_rule_group = st
            .active_rule
            .and_then(|id| st.settings.rules.iter().find(|rule| rule.id == id))
            .map(|rule| rule.group.trim().to_string())
            .filter(|group| !group.is_empty());
        if let Some(group) = active_rule_group
            && let Some(pos) = st
                .settings
                .rule_groups_collapsed
                .iter()
                .position(|name| name == &group)
        {
            st.settings.rule_groups_collapsed.remove(pos);
            expanded_view = true;
        }
        if expanded_view {
            crate::settings::save(&st.settings);
            drop(st);
            self.rebuild_tree();
            return;
        }
        if st.tree_reveal_wait > 0 {
            st.tree_reveal_wait -= 1;
            return;
        }
        // 启动扫描和预设扫描完成前，树行还会增减/重建；此时按旧行号滚动可能
        // 在扫描结束后失效，所以等模型稳定后再找选中的行。
        if st.scan_rx.is_some() || st.delta_rx.is_some() || !st.preset_rx.is_empty() {
            return;
        }
        let Some(idx) = (0..st.tree.row_count()).find(|&i| {
            st.tree
                .row_data(i)
                .is_some_and(|row| row.selected && !row.header)
        }) else {
            // 扫描结束后仍没有可见的选中行（例如所属分区被收起），别再每轮轮询。
            st.pending_tree_reveal = false;
            return;
        };
        // 树模型刚换完时 layout 还没更新，直接设 content-y 会被旧的 content-height 夹回旧位置。
        // 先等一轮，让 Slint 完成布局后再滚动。
        if !st.tree_reveal_settle {
            st.tree_reveal_settle = true;
            return;
        }
        st.pending_tree_reveal = false;
        drop(st);
        self.ui.set_tree_reveal_index(idx as i32);
        let token = self.ui.get_tree_reveal_token().wrapping_add(1);
        self.ui.set_tree_reveal_token(token);
    }

    /// 记录新添加的库，等模型和布局稳定后再让 Slint 把对应卡片滚进可视区。
    fn reveal_pending_library(self: &Rc<Self>) {
        let mut st = self.st.borrow_mut();
        let Some(key) = st.pending_lib_reveal.clone() else {
            return;
        };
        if st.page != 0 {
            return;
        }
        if !st.libs.iter().any(|l| path_key(&l.path) == key) {
            st.pending_lib_reveal = None;
            return;
        }
        st.lib_reveal_wait = 2;
    }

    fn poll_library_reveal(self: &Rc<Self>) {
        let idx = {
            let mut st = self.st.borrow_mut();
            let Some(key) = st.pending_lib_reveal.clone() else {
                return;
            };
            if st.page != 0 || st.models_released {
                return;
            }
            let Some(idx) = st.libs.iter().position(|l| path_key(&l.path) == key) else {
                st.pending_lib_reveal = None;
                return;
            };
            if st.lib_reveal_wait > 0 {
                st.lib_reveal_wait -= 1;
                return;
            }
            st.pending_lib_reveal = None;
            st.pending_lib_scroll = None;
            idx
        };
        self.ui.set_library_reveal_index(idx as i32);
        let token = self.ui.get_library_reveal_token().wrapping_add(1);
        self.ui.set_library_reveal_token(token);
    }

    fn rebuild_libraries(self: &Rc<Self>) {
        let (lib_scroll, on_lib_page, apply_scroll) = {
            let st = self.st.borrow();
            let on_lib_page = st.page == 0;
            let has_pending = st.pending_lib_scroll.is_some();
            let y = if on_lib_page {
                st.pending_lib_scroll
                    .as_ref()
                    .map(|p| p.y)
                    .unwrap_or_else(|| {
                        if st.models_released {
                            st.lib_scroll
                        } else {
                            self.ui.get_library_scroll_pos().max(0.0)
                        }
                    })
            } else {
                st.lib_scroll
            };
            (y, on_lib_page, on_lib_page && !st.models_released && !has_pending)
        };
        let mut jobs = Vec::new();
        {
            let mut st = self.st.borrow_mut();
            st.cover_index.clear();
            let all = std::mem::take(&mut st.all);
            let mut rows = Vec::with_capacity(st.libs.len());
            let libs: Vec<(String, PathBuf, Option<String>)> = st
                .libs
                .iter()
                .map(|l| (l.name.clone(), l.path.clone(), l.cover.clone()))
                .collect();

            for (idx, (name, path, custom)) in libs.iter().enumerate() {
                let missing = !path.is_dir();
                let mut cover_key = None;
                let mut cover_img = None;

                if !missing {
                    // 自定义封面优先；包不在了就退回第一个有有效预览图的包。
                    let custom = custom.as_deref().and_then(|cover| {
                        let key = path_key(Path::new(cover));
                        all.iter().find(|p| {
                            path_key(&p.path) == key
                                && p.preview.is_some()
                                && !st.failed.contains(&p.key)
                        })
                    });
                    let chosen = custom.or_else(|| {
                        all.iter().find(|p| {
                            under(&p.path, path)
                                && p.preview.is_some()
                                && !st.failed.contains(&p.key)
                        })
                    });
                    if let Some(p) = chosen
                        && let Some(preview) = &p.preview
                    {
                        cover_key = Some(p.key);
                        if let Some(img) = cached_image(&mut st, p.key) {
                            cover_img = Some(img);
                        } else {
                            jobs.push(Job {
                                key: p.key,
                                var: p.path.clone(),
                                preview: preview.clone(),
                            });
                        }
                    }
                }

                if let Some(key) = cover_key {
                    st.cover_index.entry(key).or_default().push(idx);
                }

                let vars = count_in(&all, path);
                let scanning = vars == 0
                    && !missing
                    && match &st.scan_scope {
                        Some(ScanScope::All) => true,
                        Some(ScanScope::Root(root)) => path_key(root) == path_key(path),
                        None => false,
                    };
                rows.push(LibraryRow {
                    name: name.clone().into(),
                    path: path.display().to_string().into(),
                    vars: vars as i32,
                    scanning,
                    missing,
                    has_cover: cover_img.is_some(),
                    cover: cover_img.unwrap_or_default(),
                });
            }

            st.libs_model.set_vec(rows);
            st.all = all;
            if st.libs.is_empty() {
                st.lib_scroll = 0.0;
            } else {
                st.lib_scroll = lib_scroll;
            }
            if let Some(pending) = &mut st.pending_lib_scroll {
                pending.settle = false;
            }
            if st.pending_lib_reveal.is_some() {
                st.lib_reveal_wait = 2;
            }
        }
        if self.st.borrow().libs.is_empty() {
            self.ui.set_library_scroll_pos(0.0);
        } else if on_lib_page && apply_scroll {
            self.ui.set_library_scroll_target(lib_scroll);
            let token = self.ui.get_library_scroll_token().wrapping_add(1);
            self.ui.set_library_scroll_token(token);
        }

        self.schedule_thumbs(Scope::Libraries, jobs);
    }

    fn rebuild_tree(&self) {
        let st_ref = self.st.borrow();
        if st_ref.tree_drag.is_some()
            || st_ref.rule_drag.is_some()
            || st_ref.rule_group_drag.is_some()
            || st_ref.library_drag.is_some()
        {
            drop(st_ref);
            self.st.borrow_mut().tree_dirty = true;
            return;
        }
        drop(st_ref);
        let mut st = self.st.borrow_mut();
        let mut rows = Vec::new();
        let i18n = self.ui.global::<I18n>();
        let libs_label = i18n.get_library_folders().to_string();
        let presets_label = i18n.get_preview_section_presets().to_string();
        let rules_label = i18n.get_preview_section_rules().to_string();
        let all_label = i18n.get_all_libraries().to_string();
        let preset_labels = [
            ("skin", i18n.get_preset_skin().to_string()),
            ("hair", i18n.get_preset_hair().to_string()),
            ("clothing", i18n.get_preset_clothing().to_string()),
            ("appearance", i18n.get_preset_appearance().to_string()),
        ];
        // 看预设/规则时不要同时高亮库目录里上次选中的目录。
        let empty = PathBuf::new();
        let selected = if st.preset_cat.is_some()
            || st.active_rule.is_some()
            || st.active_rule_group.is_some()
        {
            &empty
        } else {
            &st.selected_dir
        };
        let selected_lib = if st.selected_dir.as_os_str().is_empty() {
            None
        } else {
            st.selected_lib
                .filter(|i| {
                    st.libs
                        .get(*i)
                        .is_some_and(|lib| under(&st.selected_dir, &lib.path))
                })
                .or_else(|| library_index_for_path(&st.libs, &st.selected_dir))
        };
        let ctx = TreeCtx {
            all: &st.all,
            expanded: &st.expanded,
            selected,
            selected_lib,
            select_within_lib: true,
            selection: mode_vars(&st),
            allowed: None,
            count_allowed: None,
            hide_empty: false,
        };
        for key in &st.settings.preview_sections {
            let (label, expanded) = match key.as_str() {
                "libs" => (&libs_label, st.settings.preview_libs_expanded),
                "presets" => (&presets_label, st.settings.preview_presets_expanded),
                _ => (&rules_label, st.settings.preview_rules_expanded),
            };
            rows.push(TreeRow {
                label: label.clone().into(),
                path: format!("header:{key}").into(),
                depth: 0,
                has_children: true,
                expanded,
                selected: false,
                header: true,
                preset: false,
                rule: false,
                rule_group: false,
                ancestor: false,
                check_disabled: false,
                fresh: false,
                count: 0,
                selected_count: 0,
                check_state: 0,
            });
            if !expanded {
                continue;
            }
            if key == "libs" {
                let count = st.all.len() as i32;
                let selected_count = st
                    .all
                    .iter()
                    .filter(|p| mode_vars(&st).contains(&p.path))
                    .count() as i32;
                let check_state = if selected_count == 0 {
                    0
                } else if selected_count >= count {
                    1
                } else {
                    2
                };
                rows.push(TreeRow {
                    label: all_label.clone().into(),
                    path: ALL_LIBS.into(),
                    depth: 0,
                    has_children: false,
                    expanded: false,
                    selected: st.selected_dir.as_os_str().is_empty()
                        && st.preset_cat.is_none()
                        && st.active_rule.is_none()
                        && st.active_rule_group.is_none(),
                    header: false,
                    preset: false,
                    rule: false,
                    rule_group: false,
                    ancestor: false,
                    check_disabled: false,
                    fresh: false,
                    count,
                    selected_count,
                    check_state,
                });
                for (i, lib) in st.libs.iter().enumerate() {
                    if lib.path.as_os_str().is_empty() {
                        continue;
                    }
                    let scanning = match &st.scan_scope {
                        Some(ScanScope::All) => true,
                        Some(ScanScope::Root(root)) => path_key(root) == path_key(&lib.path),
                        None => false,
                    };
                    let mark = RootMark {
                        scanning,
                        fresh: st.new_libs.contains(&path_key(&lib.path)),
                    };
                    flatten_tree(&lib.path, 0, &lib.name, i, mark, &ctx, &mut rows);
                }
            } else if key == "presets" {
                let all_items: Vec<&PresetItem> = st.presets.values().flatten().collect();
                let count = all_items.len() as i32;
                let selected_count = all_items
                    .iter()
                    .filter(|p| mode_presets(&st).contains(&p.vap))
                    .count() as i32;
                let check_state = if selected_count == 0 {
                    0
                } else if selected_count >= count {
                    1
                } else {
                    2
                };
                rows.push(TreeRow {
                    label: all_label.clone().into(),
                    path: format!("preset:{ALL_PRESETS}").into(),
                    depth: 1,
                    has_children: false,
                    expanded: false,
                    selected: st.active_rule.is_none()
                        && st.active_rule_group.is_none()
                        && st.preset_cat.as_deref() == Some(ALL_PRESETS),
                    header: false,
                    preset: true,
                    rule: false,
                    rule_group: false,
                    ancestor: false,
                    check_disabled: false,
                    fresh: false,
                    count,
                    selected_count,
                    check_state,
                });
                for (cat_key, cat_label) in &preset_labels {
                    let items = st.presets.get(*cat_key).cloned().unwrap_or_default();
                    let count = items.len() as i32;
                    let selected_count = items
                        .iter()
                        .filter(|p| mode_presets(&st).contains(&p.vap))
                        .count() as i32;
                    let check_state = if selected_count == 0 {
                        0
                    } else if selected_count >= count {
                        1
                    } else {
                        2
                    };
                    rows.push(TreeRow {
                        label: cat_label.clone().into(),
                        path: format!("preset:{cat_key}").into(),
                        depth: 1,
                        has_children: false,
                        expanded: false,
                        selected: st.active_rule.is_none()
                            && st.active_rule_group.is_none()
                            && st.preset_cat.as_deref() == Some(*cat_key),
                        header: false,
                        preset: true,
                        rule: false,
                        rule_group: false,
                        ancestor: false,
                        check_disabled: false,
                        fresh: false,
                        count,
                        selected_count,
                        check_state,
                    });
                }
            } else {
                let active_rule_parent = st
                    .active_rule
                    .and_then(|id| st.settings.rules.iter().find(|rule| rule.id == id))
                    .map(|rule| rule.group.trim().to_string())
                    .filter(|group| !group.is_empty());
                let mut ungrouped: Vec<&settings::PackageRule> = Vec::new();
                let mut groups: Vec<(String, Vec<&settings::PackageRule>)> = Vec::new();
                for rule in &st.settings.rules {
                    let group = rule.group.trim();
                    if group.is_empty() {
                        ungrouped.push(rule);
                    } else if let Some((_, list)) =
                        groups.iter_mut().find(|(name, _)| name == group)
                    {
                        list.push(rule);
                    } else {
                        groups.push((group.to_string(), vec![rule]));
                    }
                }
                let all_paths = rules_union_paths(&st);
                let count = all_paths.len() as i32;
                let selected_count = all_paths
                    .iter()
                    .filter(|p| mode_vars(&st).contains(*p))
                    .count() as i32;
                let check_state = if selected_count == 0 {
                    0
                } else if selected_count >= count {
                    1
                } else {
                    2
                };
                rows.push(TreeRow {
                    label: all_label.clone().into(),
                    path: ALL_RULES.into(),
                    depth: 0,
                    has_children: false,
                    expanded: false,
                    selected: st.active_rule_group.as_deref() == Some(ALL_RULE_GROUP),
                    header: false,
                    preset: false,
                    rule: false,
                    rule_group: false,
                    ancestor: false,
                    check_disabled: false,
                    fresh: false,
                    count,
                    selected_count,
                    check_state,
                });
                for rule in ungrouped {
                    rows.push(rule_tree_row(&st, rule, 0));
                }
                for (group, rules) in groups {
                    let expanded = !st
                        .settings
                        .rule_groups_collapsed
                        .iter()
                        .any(|name| name == &group);
                    let matched = rule_group_paths(&st, &group);
                    let count = matched.len() as i32;
                    let selected_count = matched
                        .iter()
                        .filter(|p| mode_vars(&st).contains(*p))
                        .count() as i32;
                    let check_state = if selected_count == 0 {
                        0
                    } else if selected_count >= count {
                        1
                    } else {
                        2
                    };
                    rows.push(TreeRow {
                        label: group.clone().into(),
                        path: format!("rule-group:{group}").into(),
                        depth: 0,
                        has_children: true,
                        expanded,
                        selected: st.active_rule_group.as_deref() == Some(group.as_str()),
                        header: false,
                        preset: false,
                        rule: false,
                        rule_group: true,
                        ancestor: active_rule_parent.as_deref() == Some(group.as_str()),
                        check_disabled: false,
                        fresh: false,
                        count,
                        selected_count,
                        check_state,
                    });
                    if expanded {
                        for rule in rules {
                            rows.push(rule_tree_row(&st, rule, 1));
                        }
                    }
                }
            }
        }
        let scroll = if st.page == 1 {
            st.pending_tree_scroll
                .as_ref()
                .map(|p| p.y)
                .unwrap_or_else(|| {
                    if st.models_released {
                        st.tree_scroll
                    } else {
                        self.ui.get_tree_scroll_pos().max(0.0)
                    }
                })
        } else {
            st.tree_scroll
        };
        let apply_scroll =
            st.page == 1 && st.pending_tree_scroll.is_none() && !st.models_released;
        st.tree_scroll = scroll;
        st.tree_stale = false;
        st.tree_reveal_settle = false;
        if let Some(pending) = &mut st.pending_tree_scroll {
            pending.settle = false;
        }
        st.tree.set_vec(rows);
        if apply_scroll {
            self.ui.set_tree_scroll_target(scroll);
            let token = self.ui.get_tree_scroll_token().wrapping_add(1);
            self.ui.set_tree_scroll_token(token);
        }
    }

    fn rebuild_cards(self: &Rc<Self>) {
        if let Some(pending) = &mut self.st.borrow_mut().pending_scroll {
            pending.settle = false;
        }
        self.ui.invoke_clear_name_tip();
        let search_active = self.st.borrow().search_active;
        if search_active {
            self.rebuild_search_cards();
            return;
        }
        let active_group = self.st.borrow().active_rule_group.clone();
        if let Some(group) = active_group {
            if self.rebuild_rule_group_cards(&group) {
                return;
            }
            self.st.borrow_mut().active_rule_group = None;
        }
        let active_rule = self.st.borrow().active_rule;
        if let Some(id) = active_rule {
            if self.rebuild_rule_cards(id) {
                return;
            }
            self.st.borrow_mut().active_rule = None;
        }
        let preset_mode = self.st.borrow().preset_cat.is_some();
        if preset_mode {
            self.rebuild_preset_cards();
            return;
        }
        let dir = self.st.borrow().selected_dir.clone();
        self.rebuild_package_cards(|p| dir.as_os_str().is_empty() || under(&p.path, &dir));
    }

    /// 规则卡片：命中的库包按和库目录一样的顺序、卡片和勾选逻辑展示。
    fn rebuild_rule_cards(self: &Rc<Self>, id: u64) -> bool {
        let rule = {
            let st = self.st.borrow();
            let Some(rule) = st.settings.rules.iter().find(|r| r.id == id) else {
                return false;
            };
            rule.clone()
        };
        self.rebuild_package_cards(move |p| rule_matches(&rule, p));
        self.ui.set_rule_mode(true);
        true
    }

    /// 规则分组卡片：组内所有规则命中包的并集。
    fn rebuild_rule_group_cards(self: &Rc<Self>, group: &str) -> bool {
        let rules: Vec<settings::PackageRule> = {
            let st = self.st.borrow();
            st.settings
                .rules
                .iter()
                .filter(|rule| group == ALL_RULE_GROUP || rule.group.trim() == group)
                .cloned()
                .collect()
        };
        if rules.is_empty() {
            return false;
        }
        self.rebuild_package_cards(move |p| rules.iter().any(|rule| rule_matches(rule, p)));
        self.ui.set_rule_mode(true);
        true
    }

    fn rebuild_package_cards(self: &Rc<Self>, filter: impl Fn(&VarPackage) -> bool) {
        let mut st = self.st.borrow_mut();
        let mode = st.preview_mode;
        st.key_index.clear();

        let all = std::mem::take(&mut st.all);
        let mut list: Vec<usize> = all
            .iter()
            .enumerate()
            .filter(|(_, p)| filter(p))
            .map(|(i, _)| i)
            .collect();
        list.sort_by(|&a, &b| card_order(&all[a], &all[b]));

        st.visible = list
            .iter()
            .map(|&i| VisibleItem::Package(i as u32))
            .collect();
        let page_size = st.settings.page_size.max(1) as usize;
        let page_count = list.len().div_ceil(page_size).max(1);
        if st.card_page >= page_count {
            st.card_page = page_count - 1;
        }
        let start = st.card_page * page_size;
        let end = (start + page_size).min(list.len());
        let mut cards = Vec::with_capacity(end.saturating_sub(start));
        let mut jobs = Vec::new();

        for (idx, &pi) in list[start..end].iter().enumerate() {
            let p = &all[pi];
            let cached = cached_image(&mut st, p.key);
            let has = cached.is_some();
            let (r, g, b) = p.kind.rgb();
            let (tip_lines, tip_measure) =
                build_tip_lines(&p.creator, &p.package, &[], &[], false, false);
            let name_parts = text_parts(&[(p.package.clone(), false)]);
            let creator_parts = text_parts(&[(format!("{}.", p.creator), false)]);
            cards.push(VarCard {
                key: p.key.to_string().into(),
                creator: p.creator.clone().into(),
                name: p.package.clone().into(),
                version: version_text(&p.version).into(),
                dir_path: card_dir_display(&st.libs, &p.path).into(),
                kind: p.kind.index(),
                badge_color: slint::Color::from_rgb_u8(r, g, b),
                selected: vars_for_mode(&st, mode).contains(&p.path),
                dependency: mode == 0
                    && st.dep_paths.contains(&crate::deps::path_key(&p.path)),
                has_preview: has,
                image: cached.unwrap_or_default(),
                size_text: var_pkg::human_size(p.size).into(),
                deps: p.dependencies.len() as i32,
                preset: false,
                preset_kind: -1,
                name_parts,
                creator_parts,
                tip_lines,
                tip_measure: tip_measure.into(),
            });
            let key = p.key;
            st.key_index.insert(key, idx);
            if !has
                && !st.failed.contains(&key)
                && let Some(preview) = &p.preview
            {
                jobs.push(Job {
                    key,
                    var: p.path.clone(),
                    preview: preview.clone(),
                });
            }
        }

        st.cards.set_vec(cards);
        st.cards_dirty = false;
        st.all = all;
        let selected =
            vars_for_mode(&st, mode).len() + presets_for_mode(&st, mode).len();
        let page_index = st.card_page + 1;
        drop(st);

        self.schedule_thumbs(Scope::Cards, jobs);

        self.ui.set_selected_count(selected as i32);
        self.ui.set_page_size(page_size as i32);
        self.ui.set_page_index(page_index as i32);
        self.ui.set_page_count(page_count as i32);
        self.ui.set_page_tokens(ModelRc::from(Rc::new(VecModel::from(page_tokens(
            page_index,
            page_count,
        )))));
        self.ui.set_preset_mode(false);
        self.ui.set_rule_mode(false);
        self.sync_selection_counts(&self.st.borrow());
    }

    /// 预设卡片：复用库卡片的尺寸与排版，显示分类标签、名字和依赖数。
    fn rebuild_preset_cards(self: &Rc<Self>) {
        let mut st = self.st.borrow_mut();
        let mode = st.preview_mode;
        st.key_index.clear();

        let all = st.preset_cat.as_deref() == Some(ALL_PRESETS);
        let presets = std::mem::take(&mut st.presets);
        let items: Vec<(u16, u32)> = if all {
            let mut list = Vec::new();
            for (cat_idx, cat) in presets::CATEGORIES.iter().enumerate() {
                if let Some(items) = presets.get(cat.key) {
                    list.extend(
                        (0..items.len()).map(|i| (cat_idx as u16, i as u32)),
                    );
                }
            }
            list.sort_by(|a, b| {
                let an = presets
                    .get(presets::CATEGORIES[a.0 as usize].key)
                    .and_then(|v| v.get(a.1 as usize))
                    .map(|p| p.name.as_str())
                    .unwrap_or("");
                let bn = presets
                    .get(presets::CATEGORIES[b.0 as usize].key)
                    .and_then(|v| v.get(b.1 as usize))
                    .map(|p| p.name.as_str())
                    .unwrap_or("");
                crate::sort::natural_cmp(an, bn)
            });
            list
        } else {
            st.preset_cat
                .as_deref()
                .and_then(|key| {
                    presets::CATEGORIES
                        .iter()
                        .position(|cat| cat.key == key)
                        .map(|cat_idx| (cat_idx, key))
                })
                .and_then(|(cat_idx, key)| {
                    let len = presets.get(key).map_or(0, |v| v.len());
                    (len > 0).then(|| {
                        (0..len)
                            .map(|i| (cat_idx as u16, i as u32))
                            .collect::<Vec<_>>()
                    })
                })
                .unwrap_or_default()
        };
        st.visible = items
            .iter()
            .map(|&(cat, item)| VisibleItem::Preset(cat, item))
            .collect();
        let page_size = st.settings.page_size.max(1) as usize;
        let page_count = items.len().div_ceil(page_size).max(1);
        if st.card_page >= page_count {
            st.card_page = page_count - 1;
        }
        let start = st.card_page * page_size;
        let end = (start + page_size).min(items.len());
        let mut cards = Vec::with_capacity(end.saturating_sub(start));
        let mut jobs = Vec::new();

        for (idx, &(cat_idx, item_idx)) in items[start..end].iter().enumerate() {
            let cat_key = presets::CATEGORIES[cat_idx as usize].key;
            let Some(p) = presets
                .get(cat_key)
                .and_then(|v| v.get(item_idx as usize))
            else {
                continue;
            };
            let cached = cached_image(&mut st, p.key);
            let has = cached.is_some();
            let (r, g, b) = preset_kind_rgb(cat_idx as usize);
            let (tip_lines, tip_measure) =
                build_tip_lines("", &p.name, &[], &[], true, false);
            let name_parts = text_parts(&[(p.name.clone(), false)]);
            cards.push(VarCard {
                key: p.key.to_string().into(),
                creator: "".into(),
                name: p.name.clone().into(),
                version: "".into(),
                dir_path: "".into(),
                kind: 0,
                badge_color: slint::Color::from_rgb_u8(r, g, b),
                selected: presets_for_mode(&st, mode).contains(&p.vap),
                dependency: false,
                has_preview: has,
                image: cached.unwrap_or_default(),
                size_text: "".into(),
                deps: p.deps.len() as i32,
                preset: true,
                preset_kind: cat_idx as i32,
                name_parts,
                creator_parts: Default::default(),
                tip_lines,
                tip_measure: tip_measure.into(),
            });
            let key = p.key;
            st.key_index.insert(key, idx);
            if !has
                && !st.failed.contains(&key)
                && let Some(image) = &p.image
            {
                jobs.push(Job {
                    key,
                    var: p.vap.clone(),
                    preview: Preview::File(image.clone()),
                });
            }
        }

        let selected =
            vars_for_mode(&st, mode).len() + presets_for_mode(&st, mode).len();
        let page_index = st.card_page + 1;
        st.cards.set_vec(cards);
        st.cards_dirty = false;
        st.presets = presets;
        drop(st);

        self.schedule_thumbs(Scope::Cards, jobs);

        self.ui.set_selected_count(selected as i32);
        self.ui.set_page_size(page_size as i32);
        self.ui.set_page_index(page_index as i32);
        self.ui.set_page_count(page_count as i32);
        self.ui.set_page_tokens(ModelRc::from(Rc::new(VecModel::from(page_tokens(
            page_index,
            page_count,
        )))));
        self.ui.set_preset_mode(true);
        self.ui.set_rule_mode(false);
        self.sync_selection_counts(&self.st.borrow());
    }

    /// 进入库目录/预设/规则时统一清空搜索框，避免旧搜索覆盖新视图。
    fn clear_search(self: &Rc<Self>, st: &mut State) {
        let had_search =
            !st.search_text.is_empty() || st.search_active || !st.search_hits.is_empty();
        st.search_return_page = None;
        if !had_search {
            return;
        }
        st.search_text.clear();
        st.search_active = false;
        st.search_hits.clear();
    }

    /// 搜索状态改完后同步到输入框；必须在释放 `st` 借用之后再调用。
    fn sync_search_box(&self) {
        let (text, active) = {
            let st = self.st.borrow();
            (st.search_text.clone(), st.search_active)
        };
        self.ui.set_search_text(text.into());
        self.ui.set_search_active(active);
    }

    fn search_edited(self: &Rc<Self>, text: String) {
        {
            let mut st = self.st.borrow_mut();
            if st.search_text == text {
                return;
            }
            // 进入/退出搜索都会换一整套卡片，先把当前视图的滚动位置和页码存下来。
            save_cards_scroll(&self.ui, &mut st);
            let was_active = st.search_active;
            let old_page = st.card_page;
            st.search_text = text;
            self.refresh_search(&mut st);
            if !was_active && st.search_active {
                st.search_return_page = Some(old_page);
                st.card_page = 0;
            } else if was_active && !st.search_active {
                st.card_page = st.search_return_page.take().unwrap_or(0);
            } else if st.search_active {
                st.card_page = 0;
            } else {
                // 搜索本来就是关闭状态（例如只输入了 “.”）：不要动普通页的页码。
                st.card_page = old_page;
            }
        }
        let search_active = self.st.borrow().search_active;
        if search_active {
            // 新查询从顶部开始，不要把上一次查询的滚动位置带过来。
            self.st
                .borrow_mut()
                .scroll_memo
                .insert((SEARCH_VIEW_KEY.to_string(), 0), 0.0);
            self.scan_all_presets();
        }
        self.rebuild_cards();
        let key = {
            let st = self.st.borrow();
            cards_view_key(&st)
        };
        if let Some(key) = key {
            let page = self.st.borrow().card_page;
            self.schedule_cards_scroll(key, page);
        }
    }

    /// 重算命中：所有库的包 + 当前游戏全部预设；正在预览的文件夹 / 分类优先。
    fn refresh_search(&self, st: &mut State) {
        let terms = search_terms(&st.search_text);
        st.search_active = !terms.is_empty();
        st.search_hits.clear();
        self.ui.set_search_active(st.search_active);
        if !st.search_active {
            return;
        }
        let mut hits: Vec<(bool, u16, VisibleItem)> = Vec::new();

        // 包：当前正在看库目录时，本目录下的命中优先。
        let package_context = st.preset_cat.is_none();
        let current_dir = &st.selected_dir;
        for (i, p) in st.all.iter().enumerate() {
            if let Some(score) = package_search_score(p, &terms) {
                let context = package_context
                    && !current_dir.as_os_str().is_empty()
                    && under(&p.path, current_dir);
                hits.push((context, score, VisibleItem::Package(i as u32)));
            }
        }

        // 预设：当前正在看某个分类时，本分类的命中优先。
        let current_cat = st.preset_cat.clone();
        let joined = terms.join(" ");
        for (cat_idx, cat) in presets::CATEGORIES.iter().enumerate() {
            let context = current_cat.as_deref() == Some(cat.key);
            let Some(items) = st.presets.get(cat.key) else {
                continue;
            };
            for (item_idx, item) in items.iter().enumerate() {
                if let Some(score) =
                    crate::search::score_ranked(&item.name, &item.pinyin, &joined, false)
                {
                    hits.push((
                        context,
                        score,
                        VisibleItem::Preset(cat_idx as u16, item_idx as u32),
                    ));
                }
            }
        }

        hits.sort_by(|a, b| {
            b.0.cmp(&a.0)
                .then_with(|| b.1.cmp(&a.1))
                .then_with(|| {
                    let an = visible_item_name(st, a.2).unwrap_or("");
                    let bn = visible_item_name(st, b.2).unwrap_or("");
                    crate::sort::natural_cmp(an, bn)
                })
                .then_with(|| {
                    let ap = visible_item_path(st, a.2).unwrap_or(Path::new(""));
                    let bp = visible_item_path(st, b.2).unwrap_or(Path::new(""));
                    ap.cmp(bp)
                })
        });
        st.search_hits = hits.into_iter().map(|h| h.2).collect();
    }

    fn rebuild_search_cards(self: &Rc<Self>) {
        let mut st = self.st.borrow_mut();
        let mode = st.preview_mode;
        st.key_index.clear();
        let preset_mode = st.preset_cat.is_some();
        let hl_query = search_terms(&st.search_text).join(" ");
        let dot_hit = st.search_text.contains('.');
        let valid: Vec<VisibleItem> = st
            .search_hits
            .iter()
            .copied()
            .filter(|&item| visible_item_path(&st, item).is_some())
            .collect();
        if valid.len() != st.search_hits.len() {
            st.search_hits = valid;
        }
        let page_size = st.settings.page_size.max(1) as usize;
        let total = st.search_hits.len();
        let page_count = total.div_ceil(page_size).max(1);
        if st.card_page >= page_count {
            st.card_page = page_count - 1;
        }
        let start = st.card_page * page_size;
        let end = (start + page_size).min(total);
        let page_hits: Vec<VisibleItem> = st.search_hits[start..end].to_vec();
        let mut cards = Vec::with_capacity(page_hits.len());
        let mut jobs = Vec::new();

        for &hit in &page_hits {
            match hit {
                VisibleItem::Preset(cat_idx, item_idx) => {
                    let Some(cat) = presets::CATEGORIES.get(cat_idx as usize) else {
                        continue;
                    };
                    let Some(item_key) = st
                        .presets
                        .get(cat.key)
                        .and_then(|v| v.get(item_idx as usize))
                        .map(|p| p.key)
                    else {
                        continue;
                    };
                    let cached = cached_image(&mut st, item_key);
                    let has = cached.is_some();
                    let Some(item) = st
                        .presets
                        .get(cat.key)
                        .and_then(|v| v.get(item_idx as usize))
                    else {
                        continue;
                    };
                    let (r, g, b) = preset_kind_rgb(cat_idx as usize);
                    let name_hl = mark_dot_hits(
                        &crate::search::highlight_parts(&item.name, &item.pinyin, &hl_query),
                        &st.search_text,
                    );
                    let name_parts = text_parts(&name_hl);
                    let (tip_lines, tip_measure) =
                        build_tip_lines("", &item.name, &[], &name_hl, true, dot_hit);
                    let row = cards.len();
                    cards.push(VarCard {
                        key: item.key.to_string().into(),
                        creator: "".into(),
                        name: item.name.clone().into(),
                        version: "".into(),
                        dir_path: "".into(),
                        kind: 0,
                        badge_color: slint::Color::from_rgb_u8(r, g, b),
                        selected: presets_for_mode(&st, mode).contains(&item.vap),
                        dependency: false,
                        has_preview: has,
                        image: cached.unwrap_or_default(),
                        size_text: "".into(),
                        deps: item.deps.len() as i32,
                        preset: true,
                        preset_kind: cat_idx as i32,
                        name_parts,
                        creator_parts: Default::default(),
                        tip_lines,
                        tip_measure: tip_measure.into(),
                    });
                    let key = item.key;
                    let job = if !has && !st.failed.contains(&key) {
                        item.image.as_ref().map(|image| Job {
                            key,
                            var: item.vap.clone(),
                            preview: Preview::File(image.clone()),
                        })
                    } else {
                        None
                    };
                    st.key_index.insert(key, row);
                    if let Some(job) = job {
                        jobs.push(job);
                    }
                }
                VisibleItem::Package(pi) => {
                    let Some(p) = st.all.get(pi as usize) else {
                        continue;
                    };
                    let key = p.key;
                    let cached = cached_image(&mut st, key);
                    let has = cached.is_some();
                    let Some(p) = st.all.get(pi as usize) else {
                        continue;
                    };
                    let (r, g, b) = p.kind.rgb();
                    let name_hl = mark_dot_hits(
                        &crate::search::highlight_parts(&p.package, &p.pinyin, &hl_query),
                        &st.search_text,
                    );
                    let name_parts = text_parts(&name_hl);
                    let creator_hl = mark_dot_hits(
                        &crate::search::highlight_parts(
                            &p.creator,
                            &p.creator_pinyin,
                            &hl_query,
                        ),
                        &st.search_text,
                    );
                    let (tip_lines, tip_measure) = build_tip_lines(
                        &p.creator,
                        &p.package,
                        &creator_hl,
                        &name_hl,
                        false,
                        dot_hit,
                    );
                    let mut creator = creator_hl;
                    creator.push((".".to_string(), dot_hit));
                    let row = cards.len();
                    cards.push(VarCard {
                        key: p.key.to_string().into(),
                        creator: p.creator.clone().into(),
                        name: p.package.clone().into(),
                        version: version_text(&p.version).into(),
                        dir_path: card_dir_display(&st.libs, &p.path).into(),
                        kind: p.kind.index(),
                        badge_color: slint::Color::from_rgb_u8(r, g, b),
                        selected: vars_for_mode(&st, mode).contains(&p.path),
                        dependency: mode == 0
                            && st.dep_paths.contains(&crate::deps::path_key(&p.path)),
                        has_preview: has,
                        image: cached.unwrap_or_default(),
                        size_text: var_pkg::human_size(p.size).into(),
                        deps: p.dependencies.len() as i32,
                        preset: false,
                        preset_kind: -1,
                        name_parts,
                        creator_parts: text_parts(&creator),
                        tip_lines,
                        tip_measure: tip_measure.into(),
                    });
                    let job = if !has && !st.failed.contains(&key) {
                        p.preview.as_ref().map(|preview| Job {
                            key,
                            var: p.path.clone(),
                            preview: preview.clone(),
                        })
                    } else {
                        None
                    };
                    st.key_index.insert(key, row);
                    if let Some(job) = job {
                        jobs.push(job);
                    }
                }
            }
        }

        let selected =
            vars_for_mode(&st, mode).len() + presets_for_mode(&st, mode).len();
        let page_index = st.card_page + 1;
        st.visible = st.search_hits.clone();
        st.cards.set_vec(cards);
        st.cards_dirty = false;
        drop(st);

        self.schedule_thumbs(Scope::Cards, jobs);
        self.ui.set_selected_count(selected as i32);
        self.ui.set_page_size(page_size as i32);
        self.ui.set_page_index(page_index as i32);
        self.ui.set_page_count(page_count as i32);
        self.ui.set_page_tokens(ModelRc::from(Rc::new(VecModel::from(page_tokens(
            page_index,
            page_count,
        )))));
        self.ui.set_preset_mode(preset_mode);
        self.ui.set_rule_mode(false);
        self.sync_selection_counts(&self.st.borrow());
    }

    fn go_page(self: &Rc<Self>, page: i32) {
        let (page, current, key) = {
            let st = self.st.borrow();
            let total = if st.search_active {
                st.search_hits.len()
            } else {
                match st.preset_cat.as_deref() {
                    Some(ALL_PRESETS) => st.presets.values().map(|v| v.len()).sum(),
                    Some(key) => st.presets.get(key).map_or(0, |v| v.len()),
                    None => st.visible.len(),
                }
            };
            let page_size = st.settings.page_size.max(1) as usize;
            let page_count = total.div_ceil(page_size).max(1);
            (
                (page.max(1) as usize - 1).min(page_count - 1),
                st.card_page,
                cards_view_key(&st),
            )
        };
        if page == current {
            return;
        }
        {
            let mut st = self.st.borrow_mut();
            save_cards_scroll(&self.ui, &mut st);
            st.card_page = page;
        }
        self.rebuild_cards();
        if let Some(key) = key {
            self.schedule_cards_scroll(key, page);
        }
    }

    fn set_page_size(self: &Rc<Self>, size: i32) {
        let size = settings::normalize_page_size(size.max(0) as u32);
        let key;
        {
            let mut st = self.st.borrow_mut();
            if st.settings.page_size == size {
                return;
            }
            save_cards_scroll(&self.ui, &mut st);
            st.settings.page_size = size;
            st.card_page = 0;
            settings::save(&st.settings);
            key = cards_view_key(&st);
        }
        self.rebuild_cards();
        if let Some(key) = key {
            self.schedule_cards_scroll(key, 0);
        }
    }

    // ── 目录树 / 卡片交互 ─────────────────────────────────────

    fn select_dir(self: &Rc<Self>, mut dir: PathBuf, row_index: Option<usize>) {
        {
            let mut st = self.st.borrow_mut();
            // 拖动分区标题松手后的那次点击要丢掉，避免顺带选中别的目录。
            if let Some(at) = st.suppress_tree_click.take()
                && at.elapsed() < Duration::from_millis(400)
            {
                return;
            }
        }
        if dir.to_str() == Some(ALL_LIBS) {
            dir = PathBuf::new();
        }
        if dir.to_str() == Some(ALL_RULES) {
            self.select_all_rules();
            return;
        }
        if let Some(id) = dir
            .to_str()
            .and_then(|s| s.strip_prefix("rule:"))
            .and_then(|s| s.parse::<u64>().ok())
        {
            self.select_rule(id);
            return;
        }
        if let Some(key) = dir.to_str().and_then(|s| s.strip_prefix("preset:")) {
            self.select_preset_category(key.to_string());
            return;
        }
        if let Some(group) = dir.to_str().and_then(|s| s.strip_prefix("rule-group:")) {
            self.select_rule_group(group.to_string());
            return;
        }
        let mut tree_only = false;
        {
            let mut st = self.st.borrow_mut();
            let selected_lib = row_index.and_then(|index| tree_library_root(&st, index));
            let cleared_new = st.new_libs.remove(&path_key(&dir));
            if st.selected_dir == dir
                && st.selected_lib == selected_lib
                && st.preset_cat.is_none()
                && st.active_rule.is_none()
                && st.active_rule_group.is_none()
                && !st.search_active
            {
                if !cleared_new {
                    return;
                }
                tree_only = true;
            } else {
                save_cards_scroll(&self.ui, &mut st);
                save_cards_page(&mut st);
                self.clear_search(&mut st);
                st.selected_lib = selected_lib;
                st.selected_dir = dir;
                st.preset_cat = None;
                st.active_rule = None;
                st.active_rule_group = None;
                restore_cards_page(&mut st);
                self.refresh_search(&mut st);
                remember_nav(&mut st);
            }
        }
        self.rebuild_tree();
        if tree_only {
            return;
        }
        self.sync_search_box();
        self.rebuild_cards();
        let (key, page) = {
            let st = self.st.borrow();
            (cards_view_key(&st), st.card_page)
        };
        if let Some(key) = key {
            self.schedule_cards_scroll(key, page);
        }
    }

    /// 选中一个预设分类；再点一次当前分类就是重新扫描（不重启也能看到新预设）。
    fn select_preset_category(self: &Rc<Self>, key: String) {
        let mut restore = None;
        let rescan;
        {
            let mut st = self.st.borrow_mut();
            rescan = st.preset_cat.as_deref() == Some(key.as_str())
                && !st.search_active
                && st.active_rule.is_none()
                && st.active_rule_group.is_none();
            // 切换或重扫都可能让 ScrollView 跳顶，先记下当前位置。
            save_cards_scroll(&self.ui, &mut st);
            save_cards_page(&mut st);
            self.clear_search(&mut st);
            st.active_rule = None;
            st.active_rule_group = None;
            if rescan {
                if st.page == 1 {
                    restore = cards_view_key(&st).map(|k| (k, st.card_page));
                }
            } else {
                st.preset_cat = Some(key.clone());
                restore_cards_page(&mut st);
                self.refresh_search(&mut st);
                restore = cards_view_key(&st).map(|k| (k, st.card_page));
            }
            remember_nav(&mut st);
        }
        self.sync_search_box();
        if key == ALL_PRESETS {
            if rescan {
                self.rescan_all_presets();
            } else {
                self.scan_all_presets();
            }
        } else {
            self.ensure_presets(&key, rescan);
        }
        self.rebuild_tree();
        self.rebuild_cards();
        if let Some((key, page)) = restore {
            self.schedule_cards_scroll(key, page);
        }
    }

    /// 选中一条规则：清空搜索，按规则条件预览命中的库包。
    fn select_rule(self: &Rc<Self>, id: u64) {
        {
            let mut st = self.st.borrow_mut();
            if !st.settings.rules.iter().any(|r| r.id == id) {
                return;
            }
            if st.active_rule == Some(id)
                && st.active_rule_group.is_none()
                && st.preset_cat.is_none()
                && !st.search_active
            {
                return;
            }
            save_cards_scroll(&self.ui, &mut st);
            save_cards_page(&mut st);
            self.clear_search(&mut st);
            st.active_rule = Some(id);
            st.active_rule_group = None;
            st.preset_cat = None;
            restore_cards_page(&mut st);
            remember_nav(&mut st);
        }
        self.sync_search_box();
        self.rebuild_tree();
        self.rebuild_cards();
        let (key, page) = {
            let st = self.st.borrow();
            (cards_view_key(&st), st.card_page)
        };
        if let Some(key) = key {
            self.schedule_cards_scroll(key, page);
        }
    }

    /// 选中规则分区的「全部」：所有规则命中包的并集。
    fn select_all_rules(self: &Rc<Self>) {
        {
            let mut st = self.st.borrow_mut();
            if st.settings.rules.is_empty() {
                return;
            }
            if st.active_rule_group.as_deref() == Some(ALL_RULE_GROUP)
                && st.preset_cat.is_none()
                && !st.search_active
            {
                return;
            }
            save_cards_scroll(&self.ui, &mut st);
            save_cards_page(&mut st);
            self.clear_search(&mut st);
            st.active_rule = None;
            st.active_rule_group = Some(ALL_RULE_GROUP.to_string());
            st.preset_cat = None;
            restore_cards_page(&mut st);
            remember_nav(&mut st);
        }
        self.sync_search_box();
        self.rebuild_tree();
        self.rebuild_cards();
        let (key, page) = {
            let st = self.st.borrow();
            (cards_view_key(&st), st.card_page)
        };
        if let Some(key) = key {
            self.schedule_cards_scroll(key, page);
        }
    }

    /// 选中一个规则分组：预览组内所有规则命中包的并集。
    fn select_rule_group(self: &Rc<Self>, group: String) {
        {
            let mut st = self.st.borrow_mut();
            if !st
                .settings
                .rules
                .iter()
                .any(|rule| rule.group.trim() == group)
            {
                return;
            }
            if st.active_rule_group.as_deref() == Some(group.as_str())
                && st.preset_cat.is_none()
                && !st.search_active
            {
                return;
            }
            save_cards_scroll(&self.ui, &mut st);
            save_cards_page(&mut st);
            self.clear_search(&mut st);
            st.active_rule = None;
            st.active_rule_group = Some(group);
            st.preset_cat = None;
            restore_cards_page(&mut st);
            remember_nav(&mut st);
        }
        self.sync_search_box();
        self.rebuild_tree();
        self.rebuild_cards();
        let (key, page) = {
            let st = self.st.borrow();
            (cards_view_key(&st), st.card_page)
        };
        if let Some(key) = key {
            self.schedule_cards_scroll(key, page);
        }
    }

    /// 需要时在后台扫一个预设分类。`force` 为真时即使有缓存也重扫。
    fn ensure_presets(self: &Rc<Self>, key: &str, force: bool) {
        let Some(game) = self.st.borrow().settings.selected_game().cloned() else {
            return;
        };
        let root = settings::game_root_of(&game.path);
        let root_text = root.to_string_lossy().to_string();
        let (key, dir, generation, tx) = {
            let mut st = self.st.borrow_mut();
            if st.preset_game != root_text {
                // 换了游戏：旧结果指向另一个目录，直接作废。
                st.preset_game = root_text;
                st.presets.clear();
                st.preset_rx.clear();
                st.preset_gen = st.preset_gen.wrapping_add(1);
                st.cards_dirty = true;
                st.tree_stale = true;
            }
            if !force
                && (st.presets.contains_key(key) || st.preset_rx.contains_key(key))
            {
                return;
            }
            let Some(cat) = presets::Category::find(key) else {
                return;
            };
            let dir = presets::category_dir(&root, cat);
            let (tx, rx) = channel();
            st.preset_rx.insert(key.to_string(), rx);
            (key.to_string(), dir, st.preset_gen, tx)
        };
        std::thread::spawn(move || {
            let items = presets::scan(&dir);
            let _ = tx.send((generation, key, items));
        });
    }

    /// 一次把四个预设分类都扫一遍，只是列目录，开销很小；
    /// 这样侧栏的数量和全选不用先点开分类就能使用。
    fn scan_all_presets(self: &Rc<Self>) {
        for cat in presets::CATEGORIES {
            self.ensure_presets(cat.key, false);
        }
    }

    fn rescan_all_presets(self: &Rc<Self>) {
        for cat in presets::CATEGORIES {
            self.ensure_presets(cat.key, true);
        }
    }

    /// 换游戏/改游戏路径后调用：预设结果全部作废，并按新路径重新扫全部分类。
    fn presets_game_changed(self: &Rc<Self>) {
        {
            let mut st = self.st.borrow_mut();
            st.preset_game.clear();
            st.presets.clear();
            st.preset_rx.clear();
            st.preset_gen = st.preset_gen.wrapping_add(1);
            st.pending_preset_toggle = None;
            st.preset_watch_pending = false;
            st.preset_watch_due = None;
            st.cards_dirty = true;
            st.tree_stale = true;
            st.scroll_memo.clear();
            st.pending_scroll = None;
            st.search_return_page = None;
            if st.search_active {
                self.refresh_search(&mut st);
            }
        }
        self.restart_watchers();
        self.scan_all_presets();
    }

    fn toggle_dir(self: &Rc<Self>, dir: PathBuf) {
        if dir.to_str().is_some_and(|s| s.starts_with("preset:")) {
            return;
        }
        {
            let mut st = self.st.borrow_mut();
            st.new_libs.remove(&path_key(&dir));
            if !st.expanded.remove(&dir) {
                st.expanded.insert(dir);
            }
            remember_nav(&mut st);
        }
        self.rebuild_tree();
    }

    fn toggle_preview_current_page(self: &Rc<Self>) {
        let items = {
            let st = self.st.borrow();
            let source = if st.search_active {
                &st.search_hits
            } else {
                &st.visible
            };
            let page_size = st.settings.page_size.max(1) as usize;
            let start = st.card_page.saturating_mul(page_size);
            let end = (start + page_size).min(source.len());
            if start >= source.len() {
                Vec::new()
            } else {
                source[start..end].to_vec()
            }
        };
        self.toggle_preview_items(&items);
    }

    fn toggle_preview_search_results(self: &Rc<Self>) {
        let items = {
            let st = self.st.borrow();
            if !st.search_active || st.search_hits.is_empty() {
                return;
            }
            st.search_hits.clone()
        };
        self.toggle_preview_items(&items);
    }

    fn toggle_preview_items(self: &Rc<Self>, items: &[VisibleItem]) {
        if items.is_empty() {
            return;
        }
        let mut st = self.st.borrow_mut();
        let mode = st.preview_mode;
        let mut targets: Vec<(bool, PathBuf)> = Vec::new();
        for &item in items {
            if let Some(target) = preview_selection_target(&st, item) {
                targets.push(target);
            }
        }
        if targets.is_empty() {
            return;
        }
        let all_selected = {
            let vars = mode_vars(&st);
            let presets = mode_presets(&st);
            targets.iter().all(|(preset, path)| {
                if *preset {
                    presets.contains(path)
                } else {
                    vars.contains(path)
                }
            })
        };
        let mut preset_changed = false;
        for (preset, path) in targets {
            if preset {
                if let Some(set) = presets_for_mode_mut(&mut st, mode) {
                    if all_selected {
                        set.remove(&path);
                    } else {
                        set.insert(path);
                    }
                    preset_changed = true;
                }
            } else {
                let set = mode_vars_mut(&mut st);
                if all_selected {
                    set.remove(&path);
                } else {
                    set.insert(path);
                }
            }
        }
        self.selection_changed(&mut st);
        forget_dep_paths(&mut st);
        refresh_selected_cards(&mut st);
        write_vars_for_mode(&mut st, mode);
        if preset_changed {
            write_presets_for_mode(&mut st, mode);
        }
        crate::settings::save(&st.settings);
        self.ui.set_selected_count(selected_total(&st) as i32);
    }

    fn toggle_card(self: &Rc<Self>, idx: usize) {
        let mut st = self.st.borrow_mut();
        let offset = st.card_page * st.settings.page_size as usize;
        let Some(item) = st.visible.get(offset + idx).copied() else {
            return;
        };
        let Some(path) = visible_item_path(&st, item).map(Path::to_path_buf) else {
            return;
        };
        let preset = st
            .cards
            .row_data(idx)
            .map(|card| card.preset)
            .unwrap_or_else(|| st.preset_cat.is_some());
        let mode = st.preview_mode;
        if preset && mode >= 2 {
            return;
        }
        let selected = if preset {
            let Some(set) = presets_for_mode_mut(&mut st, mode) else {
                return;
            };
            if set.remove(&path) {
                false
            } else {
                set.insert(path);
                true
            }
        } else {
            let set = mode_vars_mut(&mut st);
            if set.remove(&path) {
                false
            } else {
                set.insert(path);
                true
            }
        };
        self.selection_changed(&mut st);
        forget_dep_paths(&mut st);
        if let Some(mut card) = st.cards.row_data(idx) {
            card.selected = selected;
            st.cards.set_row_data(idx, card);
        }
        let total = selected_total(&st) as i32;
        self.ui.set_selected_count(total);
        if preset {
            remember_preset_selection(&mut st);
        } else {
            remember_selection(&mut st);
        }
    }

    fn toggle_path(self: &Rc<Self>, dir: PathBuf) {
        if dir.to_str() == Some(ALL_RULES) {
            let paths = {
                let st = self.st.borrow();
                rules_union_paths(&st)
            };
            if paths.is_empty() {
                return;
            }
            let count = {
                let mut st = self.st.borrow_mut();
                {
                    let set = mode_vars_mut(&mut st);
                    toggle_all_paths(set, &paths);
                }
                self.selection_changed(&mut st);
                forget_dep_paths(&mut st);
                remember_selection(&mut st);
                refresh_selected_cards(&mut st);
                selected_total(&st)
            };
            self.ui.set_selected_count(count as i32);
            return;
        }
        if let Some(id) = dir
            .to_str()
            .and_then(|s| s.strip_prefix("rule:"))
            .and_then(|s| s.parse::<u64>().ok())
        {
            let paths = {
                let st = self.st.borrow();
                let Some(rule) = st.settings.rules.iter().find(|r| r.id == id) else {
                    return;
                };
                rule_paths(&st, rule)
            };
            if paths.is_empty() {
                return;
            }
            let count = {
                let mut st = self.st.borrow_mut();
                {
                    let set = mode_vars_mut(&mut st);
                    toggle_all_paths(set, &paths);
                }
                self.selection_changed(&mut st);
                forget_dep_paths(&mut st);
                remember_selection(&mut st);
                refresh_selected_cards(&mut st);
                selected_total(&st)
            };
            self.ui.set_selected_count(count as i32);
            return;
        }
        if let Some(group) = dir.to_str().and_then(|s| s.strip_prefix("rule-group:")) {
            let paths = {
                let st = self.st.borrow();
                rule_group_paths(&st, group)
            };
            if paths.is_empty() {
                return;
            }
            let count = {
                let mut st = self.st.borrow_mut();
                {
                    let set = mode_vars_mut(&mut st);
                    toggle_all_paths(set, &paths);
                }
                self.selection_changed(&mut st);
                forget_dep_paths(&mut st);
                remember_selection(&mut st);
                refresh_selected_cards(&mut st);
                selected_total(&st)
            };
            self.ui.set_selected_count(count as i32);
            return;
        }
        if let Some(key) = dir.to_str().and_then(|s| s.strip_prefix("preset:")) {
            let key = key.to_string();
            let count = {
                let mut st = self.st.borrow_mut();
                let mode = st.preview_mode;
                if mode >= 2 {
                    return;
                }
                let ready = if key == ALL_PRESETS {
                    presets::CATEGORIES
                        .iter()
                        .all(|cat| st.presets.contains_key(cat.key))
                } else {
                    st.presets.contains_key(&key)
                };
                if !ready {
                    if st.settings.selected_game().is_none() {
                        return;
                    }
                    let all_selected = {
                        let sel = mode_presets(&st);
                        if key == ALL_PRESETS {
                            let mut any = false;
                            let mut all = true;
                            for p in st.presets.values().flatten() {
                                any = true;
                                if !sel.contains(&p.vap) {
                                    all = false;
                                    break;
                                }
                            }
                            any && all
                        } else {
                            let items = st.presets.get(&key).map(Vec::as_slice).unwrap_or(&[]);
                            !items.is_empty() && items.iter().all(|p| sel.contains(&p.vap))
                        }
                    };
                    st.pending_preset_toggle = Some((mode, key.clone(), !all_selected));
                    drop(st);
                    if key == ALL_PRESETS {
                        self.scan_all_presets();
                    } else {
                        self.ensure_presets(&key, false);
                    }
                    return;
                }
                st.pending_preset_toggle = None;
                let items: Vec<PresetItem> = if key == ALL_PRESETS {
                    st.presets.values().flatten().cloned().collect()
                } else {
                    st.presets.get(&key).cloned().unwrap_or_default()
                };
                if items.is_empty() {
                    return;
                }
                let all_selected = {
                    let sel = mode_presets(&st);
                    items.iter().all(|p| sel.contains(&p.vap))
                };
                {
                    let Some(set) = presets_for_mode_mut(&mut st, mode) else {
                        return;
                    };
                    for p in &items {
                        if all_selected {
                            set.remove(&p.vap);
                        } else {
                            set.insert(p.vap.clone());
                        }
                    }
                }
                self.selection_changed(&mut st);
                forget_dep_paths(&mut st);
                remember_preset_selection(&mut st);
                refresh_selected_cards(&mut st);
                selected_total(&st)
            };
            self.ui.set_selected_count(count as i32);
            return;
        }
        let count = {
            let mut st = self.st.borrow_mut();
            let all = dir.to_str() == Some(ALL_LIBS);
            let paths: Vec<PathBuf> = st
                .all
                .iter()
                .filter(|p| all || under(&p.path, &dir))
                .map(|p| p.path.clone())
                .collect();
            if paths.is_empty() {
                return;
            }
            {
                let set = mode_vars_mut(&mut st);
                if all {
                    toggle_all_paths(set, &paths);
                } else {
                    let direct: Vec<PathBuf> = paths
                        .iter()
                        .filter(|p| is_direct_child(p, &dir))
                        .cloned()
                        .collect();
                    toggle_dir_selection(set, &paths, &direct);
                }
            }
            self.selection_changed(&mut st);
            forget_dep_paths(&mut st);
            remember_selection(&mut st);
            refresh_selected_cards(&mut st);
            selected_total(&st)
        };
        self.ui.set_selected_count(count as i32);
    }

    /// 分区标题/规则分组标题点击：切换展开/收起并持久化。
    /// 拖完松手的那次点击会被丢掉。
    fn toggle_tree_header(self: &Rc<Self>, index: usize) {
        {
            let mut st = self.st.borrow_mut();
            if let Some(at) = st.suppress_tree_click.take()
                && at.elapsed() < Duration::from_millis(400)
            {
                return;
            }
            let Some(row) = st.tree.row_data(index) else { return };
            if row.rule_group {
                let Some(group) = row.path.strip_prefix("rule-group:") else {
                    return;
                };
                let group = group.to_string();
                if let Some(pos) = st
                    .settings
                    .rule_groups_collapsed
                    .iter()
                    .position(|name| name == &group)
                {
                    st.settings.rule_groups_collapsed.remove(pos);
                } else {
                    st.settings.rule_groups_collapsed.push(group);
                }
                settings::save(&st.settings);
                drop(st);
                self.rebuild_tree();
                return;
            }
            if !row.header {
                return;
            }
            match row.path.as_str() {
                "header:libs" => {
                    st.settings.preview_libs_expanded = !st.settings.preview_libs_expanded;
                }
                "header:presets" => {
                    st.settings.preview_presets_expanded = !st.settings.preview_presets_expanded;
                }
                "header:rules" => {
                    st.settings.preview_rules_expanded = !st.settings.preview_rules_expanded;
                }
                _ => return,
            }
            settings::save(&st.settings);
        }
        self.rebuild_tree();
    }

    /// 规则分区标题右侧的加号：新建规则。
    fn add_rule_from_header(self: &Rc<Self>, index: usize) {
        let ok = self
            .st
            .borrow()
            .tree
            .row_data(index)
            .is_some_and(|row| row.header && row.path == "header:rules");
        if ok {
            self.open_rule_dialog(None);
        }
    }

    /// 规则分组标题右侧的编辑按钮：打开重命名弹窗。
    fn open_group_edit(self: &Rc<Self>, index: usize) {
        let group = {
            let st = self.st.borrow();
            let Some(row) = st.tree.row_data(index) else {
                return;
            };
            if !row.rule_group {
                return;
            }
            let Some(group) = row.path.strip_prefix("rule-group:") else {
                return;
            };
            group.to_string()
        };
        self.st.borrow_mut().group_edit = Some(group.clone());
        self.ui.set_group_edit_name(group.into());
        self.ui.set_group_edit_error(0);
        self.ui.set_group_edit_open(true);
    }

    fn set_group_edit_name(self: &Rc<Self>, _text: String) {
        if self.st.borrow().group_edit.is_none() {
            return;
        }
        self.ui.set_group_edit_error(0);
    }

    fn save_group_edit(self: &Rc<Self>) {
        let mut st = self.st.borrow_mut();
        let Some(old) = st.group_edit.clone() else {
            return;
        };
        let new = self.ui.get_group_edit_name().trim().to_string();
        if new.is_empty() {
            self.ui.set_group_edit_error(1);
            return;
        }
        if new != old
            && st
                .settings
                .rules
                .iter()
                .any(|rule| rule.group.trim() == new)
        {
            self.ui.set_group_edit_error(2);
            return;
        }
        if new != old {
            for rule in &mut st.settings.rules {
                if rule.group.trim() == old {
                    rule.group = new.clone();
                }
            }
            if st.active_rule_group.as_deref() == Some(old.as_str()) {
                st.active_rule_group = Some(new.clone());
            }
            let was_collapsed = st
                .settings
                .rule_groups_collapsed
                .iter()
                .any(|name| name == &old);
            st.settings
                .rule_groups_collapsed
                .retain(|name| name != &old && name != &new);
            if was_collapsed {
                st.settings.rule_groups_collapsed.push(new);
            }
            prune_rule_groups(&mut st.settings);
            remember_nav(&mut st);
        }
        st.group_edit = None;
        drop(st);
        self.ui.set_group_edit_open(false);
        self.ui.set_group_edit_error(0);
        self.rebuild_tree();
    }

    fn cancel_group_edit(self: &Rc<Self>) {
        self.st.borrow_mut().group_edit = None;
        self.ui.set_group_edit_open(false);
        self.ui.set_group_edit_error(0);
    }

    fn delete_group_dialog(self: &Rc<Self>) {
        let group = {
            let st = self.st.borrow();
            let Some(group) = st.group_edit.clone() else {
                return;
            };
            if group.trim().is_empty() {
                return;
            }
            group
        };
        self.st.borrow_mut().dialog = DialogKind::DeleteGroup;
        self.ui.set_delete_kind(4);
        self.ui.set_delete_target(group.into());
        self.ui.set_delete_open(true);
    }

    /// 规则行编辑按钮：打开编辑弹窗。
    fn edit_rule_at(self: &Rc<Self>, index: usize) {
        let id = {
            let st = self.st.borrow();
            let Some(row) = st.tree.row_data(index) else {
                return;
            };
            if !row.rule {
                return;
            }
            row.path
                .strip_prefix("rule:")
                .and_then(|s| s.parse::<u64>().ok())
        };
        if let Some(id) = id {
            self.open_rule_dialog(Some(id));
        }
    }

    /// 规则编辑弹窗里的删除按钮：复用确认框，取消时保留编辑弹窗。
    fn delete_rule_dialog(self: &Rc<Self>) {
        let target = {
            let st = self.st.borrow();
            let Some(draft) = st.rule_draft.as_ref() else {
                return;
            };
            let Some(id) = draft.id else {
                return;
            };
            (id, draft.name.clone())
        };
        self.st.borrow_mut().dialog = DialogKind::DeleteRule(target.0);
        self.ui.set_delete_kind(2);
        self.ui.set_delete_target(target.1.into());
        self.ui.set_delete_open(true);
    }

    fn open_rule_dialog(self: &Rc<Self>, id: Option<u64>) {
        self.reset_var_picker_session();
        let draft = {
            let st = self.st.borrow();
            match id {
                Some(id) => {
                    let Some(rule) = st.settings.rules.iter().find(|r| r.id == id) else {
                        return;
                    };
                    RuleDraft {
                        id: Some(id),
                        name: rule.name.clone(),
                        group: rule.group.clone(),
                        conditions: rule.conditions.clone(),
                        manual_vars: rule
                            .manual_vars
                            .iter()
                            .map(PathBuf::from)
                            .collect(),
                        new_kind: 0,
                        path_open: None,
                        path_expanded: HashSet::new(),
                    }
                }
                None => RuleDraft {
                    id: None,
                    name: String::new(),
                    group: String::new(),
                    conditions: Vec::new(),
                    manual_vars: Vec::new(),
                    new_kind: 0,
                    path_open: None,
                    path_expanded: HashSet::new(),
                },
            }
        };
        let editing = id.is_some();
        self.st.borrow_mut().rule_draft = Some(draft);
        self.ui.set_rule_edit_mode(editing);
        self.ui.set_rule_error(0);
        self.ui.set_rule_open(true);
        self.sync_rule_dialog();
    }

    fn sync_rule_dialog(self: &Rc<Self>) {
        let data = {
            let st = self.st.borrow();
            st.rule_draft.as_ref().map(|draft| {
                let conditions: Vec<RuleConditionRow> = draft
                    .conditions
                    .iter()
                    .enumerate()
                    .map(|(i, cond)| RuleConditionRow {
                        index: i as i32,
                        kind: cond.kind as i32,
                        value: cond.value.clone().into(),
                    })
                    .collect();
                (
                    draft.name.clone(),
                    draft.group.clone(),
                    rule_group_options(&st),
                    draft.new_kind,
                    conditions,
                    draft.path_open,
                    rule_path_rows(&st, draft),
                    draft.manual_vars.len() as i32,
                )
            })
        };
        let Some((
            name,
            group,
            group_options,
            new_kind,
            conditions,
            path_open,
            path_tree,
            manual_count,
        )) = data
        else {
            self.ui.set_rule_open(false);
            return;
        };
        self.ui.set_rule_name(name.into());
        self.ui.set_rule_group(group.into());
        self.ui.set_rule_group_options(ModelRc::from(Rc::new(VecModel::from(
            group_options,
        ))));
        self.ui.set_rule_new_kind(new_kind as i32);
        self.ui
            .set_rule_conditions(ModelRc::from(Rc::new(VecModel::from(conditions))));
        self.ui
            .set_rule_path_open(path_open.map_or(-1, |i| i as i32));
        self.ui
            .set_rule_path_tree(ModelRc::from(Rc::new(VecModel::from(path_tree))));
        self.ui.set_rule_manual_count(manual_count);
    }

    fn add_rule_condition(self: &Rc<Self>) {
        let mut st = self.st.borrow_mut();
        let Some(draft) = st.rule_draft.as_mut() else {
            return;
        };
        let kind = draft.new_kind.min(1);
        draft.conditions.push(settings::RuleCondition {
            kind,
            value: String::new(),
        });
        if kind == 1 {
            draft.path_open = Some(draft.conditions.len() - 1);
        }
        drop(st);
        self.ui.set_rule_error(0);
        self.sync_rule_dialog();
        let token = self.ui.get_rule_scroll_token() + 1;
        self.ui.set_rule_scroll_token(token);
    }

    fn remove_rule_condition(self: &Rc<Self>, index: usize) {
        let mut st = self.st.borrow_mut();
        let Some(draft) = st.rule_draft.as_mut() else {
            return;
        };
        if index >= draft.conditions.len() {
            return;
        }
        draft.conditions.remove(index);
        draft.path_open = match draft.path_open {
            Some(open) if open == index => None,
            Some(open) if open > index => Some(open - 1),
            other => other,
        };
        drop(st);
        self.ui.set_rule_error(0);
        self.sync_rule_dialog();
    }

    fn set_rule_new_kind(self: &Rc<Self>, kind: i32) {
        let mut st = self.st.borrow_mut();
        let Some(draft) = st.rule_draft.as_mut() else {
            return;
        };
        draft.new_kind = kind.clamp(0, 1) as u8;
        self.ui.set_rule_new_kind(draft.new_kind as i32);
    }

    fn set_rule_name(self: &Rc<Self>, text: String) {
        let mut st = self.st.borrow_mut();
        let Some(draft) = st.rule_draft.as_mut() else {
            return;
        };
        draft.name = text;
        self.ui.set_rule_error(0);
    }

    fn set_rule_group(self: &Rc<Self>, text: String) {
        let mut st = self.st.borrow_mut();
        let Some(draft) = st.rule_draft.as_mut() else {
            return;
        };
        draft.group = text;
        self.ui.set_rule_error(0);
    }

    fn set_rule_condition_text(self: &Rc<Self>, index: usize, text: String) {
        let mut st = self.st.borrow_mut();
        let Some(draft) = st.rule_draft.as_mut() else {
            return;
        };
        let Some(cond) = draft.conditions.get_mut(index) else {
            return;
        };
        cond.value = text;
        self.ui.set_rule_error(0);
    }

    fn toggle_rule_path_tree(self: &Rc<Self>, index: usize) {
        let mut st = self.st.borrow_mut();
        let Some(draft) = st.rule_draft.as_mut() else {
            return;
        };
        if index >= draft.conditions.len() || draft.conditions[index].kind != 1 {
            return;
        }
        draft.path_open = if draft.path_open == Some(index) {
            None
        } else {
            Some(index)
        };
        drop(st);
        self.sync_rule_dialog();
    }

    fn toggle_rule_path_node(self: &Rc<Self>, path: String) {
        let mut st = self.st.borrow_mut();
        let Some(draft) = st.rule_draft.as_mut() else {
            return;
        };
        let path = PathBuf::from(path);
        if !draft.path_expanded.remove(&path) {
            draft.path_expanded.insert(path);
        }
        drop(st);
        self.sync_rule_dialog();
    }

    fn pick_rule_path(self: &Rc<Self>, path: String) {
        let mut st = self.st.borrow_mut();
        let Some(draft) = st.rule_draft.as_mut() else {
            return;
        };
        let Some(index) = draft.path_open else {
            return;
        };
        let Some(cond) = draft.conditions.get_mut(index) else {
            return;
        };
        if cond.kind != 1 {
            return;
        }
        cond.value = path;
        draft.path_open = None;
        drop(st);
        self.ui.set_rule_error(0);
        self.sync_rule_dialog();
    }

    fn save_rule(self: &Rc<Self>) {
        let mut st = self.st.borrow_mut();
        let Some(draft) = st.rule_draft.clone() else {
            return;
        };
        let name = draft.name.trim().to_string();
        let group = draft.group.trim().to_string();
        let new_group = group.clone();
        let old_group = draft
            .id
            .and_then(|id| st.settings.rules.iter().find(|r| r.id == id))
            .map(|r| r.group.trim().to_string())
            .unwrap_or_default();
        if name.is_empty() {
            self.ui.set_rule_error(1);
            return;
        }
        if draft.conditions.is_empty() && draft.manual_vars.is_empty() {
            self.ui.set_rule_error(2);
            return;
        }
        if draft
            .conditions
            .iter()
            .any(|cond| cond.value.trim().is_empty())
        {
            self.ui.set_rule_error(3);
            return;
        }
        let lower = name.to_lowercase();
        if st.settings.rules.iter().any(|r| {
            Some(r.id) != draft.id && r.name.trim().to_lowercase() == lower
        }) {
            self.ui.set_rule_error(4);
            return;
        }
        let mut conditions = draft.conditions.clone();
        for cond in &mut conditions {
            cond.value = cond.value.trim().to_string();
        }
        if conditions.iter().any(|cond| {
            cond.kind == 1
                && (!Path::new(&cond.value).is_dir()
                    || !st.libs.iter().any(|lib| under(Path::new(&cond.value), &lib.path)))
        }) {
            self.ui.set_rule_error(5);
            return;
        }
        match draft.id {
            Some(id) => {
                if let Some(rule) = st.settings.rules.iter_mut().find(|r| r.id == id) {
                    rule.name = name;
                    rule.group = group;
                    rule.conditions = conditions;
                    rule.manual_vars = draft
                        .manual_vars
                        .iter()
                        .map(|path| path.to_string_lossy().into_owned())
                        .collect();
                }
            }
            None => {
                let id = st.settings.rules.iter().map(|r| r.id).max().unwrap_or(0) + 1;
                st.settings.rules.push(settings::PackageRule {
                    id,
                    name,
                    group,
                    conditions,
                    manual_vars: draft
                        .manual_vars
                        .iter()
                        .map(|path| path.to_string_lossy().into_owned())
                        .collect(),
                });
                st.settings.preview_rules_expanded = true;
            }
        }
        prune_rule_groups(&mut st.settings);
        settings::save(&st.settings);
        st.rule_draft = None;
        let refresh_rule = st.active_rule == draft.id && draft.id.is_some();
        let mut refresh_group = false;
        let mut view_changed = false;
        if let Some(active) = st.active_rule_group.clone() {
            if active == ALL_RULE_GROUP {
                refresh_group = true;
            } else if !st
                .settings
                .rules
                .iter()
                .any(|rule| rule.group.trim() == active)
            {
                st.active_rule_group = None;
                refresh_group = true;
                view_changed = true;
            } else if active == old_group || active == new_group {
                refresh_group = true;
            }
        }
        if view_changed {
            remember_nav(&mut st);
        }
        let refresh = refresh_rule || refresh_group;
        if refresh {
            st.card_page = 0;
            if st.page != 1 {
                st.cards_dirty = true;
            }
        }
        drop(st);
        self.ui.set_rule_open(false);
        self.ui.set_rule_path_open(-1);
        self.ui.set_rule_error(0);
        self.reset_var_picker_session();
        self.rebuild_tree();
        if refresh && self.st.borrow().page == 1 {
            self.rebuild_cards();
        }
    }

    fn cancel_rule(self: &Rc<Self>) {
        self.st.borrow_mut().rule_draft = None;
        self.ui.set_rule_open(false);
        self.ui.set_rule_path_open(-1);
        self.ui.set_rule_error(0);
        self.reset_var_picker_session();
    }

    // ── 规则里的手动 VAR 包选择器 ────────────────────────────

    fn sync_var_picker_checks(&self, st: &State) {
        let search_active = !search_terms(&st.var_picker.search).is_empty();
        let page_size = st.var_picker.page_size.max(1);
        let start = st.var_picker.page.saturating_mul(page_size);
        let (page_selected, page_total) = if start < st.var_picker.paths.len() {
            let end = (start + page_size).min(st.var_picker.paths.len());
            var_picker_check_counts(st, &st.var_picker.paths[start..end])
        } else {
            (0, 0)
        };
        let (search_selected, search_total) = if search_active {
            var_picker_check_counts(st, &st.var_picker.paths)
        } else {
            (0, 0)
        };
        let page_check = check_state_from_counts(page_selected, page_total);
        let search_check = if search_active {
            check_state_from_counts(search_selected, search_total)
        } else {
            0
        };
        self.ui.set_var_picker_search_active(search_active);
        self.ui.set_var_picker_page_check(page_check);
        self.ui.set_var_picker_search_check(search_check);
        self.ui.set_var_picker_page_checked(page_selected as i32);
        self.ui.set_var_picker_page_total(page_total as i32);
        self.ui.set_var_picker_search_selected(search_selected as i32);
        self.ui.set_var_picker_search_total(search_total as i32);
        self.ui
            .set_var_picker_selected_count(st.var_picker.selection.len() as i32);
    }

    fn open_var_picker(self: &Rc<Self>) {
        let count;
        let search;
        {
            let mut st = self.st.borrow_mut();
            let Some(draft) = st.rule_draft.as_ref() else {
                return;
            };
            let selection: HashSet<PathBuf> =
                draft.manual_vars.iter().cloned().collect();
            let selection = normalize_path_set(selection, &st.all);
            if !st.var_picker.expanded_seeded {
                st.var_picker.expanded = st.expanded.clone();
                st.var_picker.expanded_seeded = true;
            }
            let roots: Vec<PathBuf> = st.libs.iter().map(|lib| lib.path.clone()).collect();
            validate_var_picker_dir(&mut st.var_picker, &roots);
            st.var_picker.open = true;
            st.var_picker.selection = selection;
            st.var_picker_key_index.clear();
            count = st.var_picker.selection.len();
            search = st.var_picker.search.clone();
        }
        self.ui.set_var_picker_open(true);
        self.ui.set_var_picker_search_text(search.into());
        self.ui.set_rule_manual_count(count as i32);
        self.rebuild_var_picker_tree();
        self.rebuild_var_picker_cards();
        self.restore_var_picker_scroll();
    }

    fn reset_var_picker_scroll(self: &Rc<Self>) {
        self.ui.set_var_picker_scroll_target(0.0);
        self.ui.set_var_picker_scroll_pos(0.0);
        let token = self.ui.get_var_picker_scroll_token().wrapping_add(1);
        self.ui.set_var_picker_scroll_token(token);
    }

    fn restore_var_picker_scroll(self: &Rc<Self>) {
        let y = {
            let st = self.st.borrow();
            st.var_picker
                .scroll_memo
                .get(&(var_picker_view_key(&st.var_picker), st.var_picker.page))
                .copied()
                .unwrap_or(0.0)
        };
        self.ui.set_var_picker_scroll_target(y);
        self.ui.set_var_picker_scroll_pos(y);
        let token = self.ui.get_var_picker_scroll_token().wrapping_add(1);
        self.ui.set_var_picker_scroll_token(token);
    }

    /// 库包列表变化后刷新选择器，保留当前视图/页码/滚动位置。
    fn refresh_var_picker(self: &Rc<Self>) {
        let before_view;
        let before_page;
        let before_y;
        {
            let st = self.st.borrow();
            if !st.var_picker.open {
                return;
            }
            before_view = var_picker_view_key(&st.var_picker);
            before_page = st.var_picker.page;
            before_y = self.ui.get_var_picker_scroll_pos().max(0.0);
        }
        {
            let mut st = self.st.borrow_mut();
            let roots: Vec<PathBuf> = st.libs.iter().map(|lib| lib.path.clone()).collect();
            validate_var_picker_dir(&mut st.var_picker, &roots);
            let selection = std::mem::take(&mut st.var_picker.selection);
            st.var_picker.selection = normalize_path_set(selection, &st.all);
        }
        self.rebuild_var_picker_cards();
        self.rebuild_var_picker_tree();
        let y = {
            let st = self.st.borrow();
            let view = var_picker_view_key(&st.var_picker);
            let page = st.var_picker.page;
            if view == before_view && page == before_page {
                before_y
            } else {
                st.var_picker
                    .scroll_memo
                    .get(&(view, page))
                    .copied()
                    .unwrap_or(0.0)
            }
        };
        self.ui.set_var_picker_scroll_target(y);
        self.ui.set_var_picker_scroll_pos(y);
        let token = self.ui.get_var_picker_scroll_token().wrapping_add(1);
        self.ui.set_var_picker_scroll_token(token);
    }

    fn save_var_picker_page(self: &Rc<Self>) {
        let key_page = {
            let st = self.st.borrow();
            if !st.var_picker.open {
                return;
            }
            (var_picker_view_key(&st.var_picker), st.var_picker.page)
        };
        self.st
            .borrow_mut()
            .var_picker
            .page_memo
            .insert(key_page.0, key_page.1);
    }

    fn save_var_picker_scroll(self: &Rc<Self>) {
        let key_page = {
            let st = self.st.borrow();
            if !st.var_picker.open {
                return;
            }
            (var_picker_view_key(&st.var_picker), st.var_picker.page)
        };
        let y = self.ui.get_var_picker_scroll_pos();
        self.st
            .borrow_mut()
            .var_picker
            .scroll_memo
            .insert(key_page, y.max(0.0));
    }

    fn close_var_picker(self: &Rc<Self>) {
        self.save_var_picker_scroll();
        {
            let mut st = self.st.borrow_mut();
            if !st.var_picker.open {
                return;
            }
            st.var_picker.open = false;
            st.var_picker.selection.clear();
            st.var_picker.paths.clear();
            st.var_picker_key_index.clear();
            st.var_picker_cards.set_vec(Vec::new());
            st.var_picker_tree.set_vec(Vec::new());
        }
        self.pool.cancel_scope(Scope::VarPicker);
        self.ui.set_var_picker_open(false);
        self.sync_var_picker_checks(&self.st.borrow());
    }

    fn reset_var_picker_session(self: &Rc<Self>) {
        self.close_var_picker();
        {
            let mut st = self.st.borrow_mut();
            st.var_picker.selected_dir.clear();
            st.var_picker.selected_lib = None;
            st.var_picker.search.clear();
            st.var_picker.page = 0;
            st.var_picker.scroll_memo.clear();
            st.var_picker.page_memo.clear();
            st.var_picker.selection.clear();
            st.var_picker.expanded.clear();
            st.var_picker.expanded_seeded = false;
        }
        self.ui.set_var_picker_search_text("".into());
        self.ui.set_var_picker_scroll_target(0.0);
        self.ui.set_var_picker_scroll_pos(0.0);
        let token = self.ui.get_var_picker_scroll_token().wrapping_add(1);
        self.ui.set_var_picker_scroll_token(token);
        self.sync_var_picker_checks(&self.st.borrow());
    }

    fn confirm_var_picker(self: &Rc<Self>) {
        self.save_var_picker_scroll();
        let mut count;
        {
            let mut st = self.st.borrow_mut();
            if !st.var_picker.open {
                return;
            }
            let selection = normalize_path_set(st.var_picker.selection.clone(), &st.all);
            let mut paths: Vec<PathBuf> = selection.into_iter().collect();
            paths.sort_by_key(|path| path_key(path));
            count = paths.len();
            if let Some(draft) = st.rule_draft.as_mut() {
                draft.manual_vars = paths;
            } else {
                count = 0;
            }
            st.var_picker.open = false;
            st.var_picker.paths.clear();
            st.var_picker_key_index.clear();
            st.var_picker_cards.set_vec(Vec::new());
            st.var_picker_tree.set_vec(Vec::new());
        }
        self.pool.cancel_scope(Scope::VarPicker);
        self.ui.set_var_picker_open(false);
        self.ui.set_rule_manual_count(count as i32);
        self.ui.set_rule_error(0);
        self.sync_rule_dialog();
    }

    fn var_picker_toggle_expand(self: &Rc<Self>, path: String) {
        let dir = PathBuf::from(path);
        {
            let mut st = self.st.borrow_mut();
            if !st.var_picker.expanded.remove(&dir) {
                st.var_picker.expanded.insert(dir);
            }
        }
        self.rebuild_var_picker_tree();
    }

    fn var_picker_tree_select(self: &Rc<Self>, path: String, row_index: i32) {
        let dir = if path == ALL_LIBS {
            PathBuf::new()
        } else {
            PathBuf::from(path)
        };
        {
            let st = self.st.borrow();
            let selected_lib = picker_tree_library_root(&st, row_index.max(0) as usize);
            if st.var_picker.selected_dir == dir
                && st.var_picker.selected_lib == selected_lib
                && st.var_picker.search.is_empty()
            {
                return;
            }
        }
        self.save_var_picker_scroll();
        self.save_var_picker_page();
        {
            let mut st = self.st.borrow_mut();
            let selected_lib = picker_tree_library_root(&st, row_index.max(0) as usize);
            st.var_picker.selected_dir = dir;
            st.var_picker.selected_lib = selected_lib;
            st.var_picker.search.clear();
            let key = var_picker_view_key(&st.var_picker);
            st.var_picker.page = st.var_picker.page_memo.get(&key).copied().unwrap_or(0);
        }
        self.ui.set_var_picker_search_text("".into());
        self.rebuild_var_picker_tree();
        self.rebuild_var_picker_cards();
        self.restore_var_picker_scroll();
    }

    fn var_picker_clear_selection(self: &Rc<Self>) {
        {
            let mut st = self.st.borrow_mut();
            if !st.var_picker.open {
                return;
            }
            st.var_picker.selection.clear();
            for i in 0..st.var_picker_cards.row_count() {
                if let Some(mut card) = st.var_picker_cards.row_data(i)
                    && card.selected
                {
                    card.selected = false;
                    st.var_picker_cards.set_row_data(i, card);
                }
            }
        }
        self.rebuild_var_picker_tree();
        self.sync_var_picker_checks(&self.st.borrow());
    }

    fn var_picker_tree_toggle_all(self: &Rc<Self>, path: String) {
        let all = path == ALL_LIBS;
        let dir = PathBuf::from(path);
        {
            let mut st = self.st.borrow_mut();
            let paths: Vec<PathBuf> = st
                .all
                .iter()
                .filter(|p| all || under(&p.path, &dir))
                .map(|p| p.path.clone())
                .collect();
            if paths.is_empty() {
                return;
            }
            if all {
                toggle_all_paths(&mut st.var_picker.selection, &paths);
            } else {
                let direct: Vec<PathBuf> = paths
                    .iter()
                    .filter(|p| is_direct_child(p, &dir))
                    .cloned()
                    .collect();
                toggle_dir_selection(&mut st.var_picker.selection, &paths, &direct);
            }
            let offset = st.var_picker.page * st.var_picker.page_size.max(1);
            for i in 0..st.var_picker_cards.row_count() {
                let selected = {
                    let Some(&pi) = st.var_picker.paths.get(offset + i) else {
                        break;
                    };
                    st.all
                        .get(pi as usize)
                        .is_some_and(|p| st.var_picker.selection.contains(&p.path))
                };
                if let Some(mut card) = st.var_picker_cards.row_data(i)
                    && card.selected != selected
                {
                    card.selected = selected;
                    st.var_picker_cards.set_row_data(i, card);
                }
            }
        }
        self.rebuild_var_picker_tree();
        self.sync_var_picker_checks(&self.st.borrow());
    }

    fn var_picker_card_toggle(self: &Rc<Self>, index: usize) {
        {
            let mut st = self.st.borrow_mut();
            let offset = st.var_picker.page * st.var_picker.page_size.max(1);
            let Some(path) = st
                .var_picker
                .paths
                .get(offset + index)
                .and_then(|&pi| st.all.get(pi as usize))
                .map(|p| p.path.clone())
            else {
                return;
            };
            let selected = if st.var_picker.selection.remove(&path) {
                false
            } else {
                st.var_picker.selection.insert(path);
                true
            };
            if let Some(mut card) = st.var_picker_cards.row_data(index)
                && card.selected != selected
            {
                card.selected = selected;
                st.var_picker_cards.set_row_data(index, card);
            }
        }
        self.rebuild_var_picker_tree();
        self.sync_var_picker_checks(&self.st.borrow());
    }

    fn var_picker_page_toggle(self: &Rc<Self>) {
        let items = {
            let st = self.st.borrow();
            if !st.var_picker.open {
                return;
            }
            let page_size = st.var_picker.page_size.max(1);
            let start = st.var_picker.page.saturating_mul(page_size);
            let end = (start + page_size).min(st.var_picker.paths.len());
            if start >= st.var_picker.paths.len() {
                Vec::new()
            } else {
                st.var_picker.paths[start..end].to_vec()
            }
        };
        self.var_picker_toggle_indices(&items);
    }

    fn var_picker_search_toggle(self: &Rc<Self>) {
        let items = {
            let st = self.st.borrow();
            if !st.var_picker.open
                || search_terms(&st.var_picker.search).is_empty()
            {
                return;
            }
            st.var_picker.paths.clone()
        };
        self.var_picker_toggle_indices(&items);
    }

    fn var_picker_toggle_indices(self: &Rc<Self>, indices: &[u32]) {
        if indices.is_empty() {
            return;
        }
        let mut st = self.st.borrow_mut();
        if !st.var_picker.open {
            return;
        }
        let paths: Vec<PathBuf> = indices
            .iter()
            .filter_map(|&pi| st.all.get(pi as usize).map(|p| p.path.clone()))
            .collect();
        if paths.is_empty() {
            return;
        }
        let all_selected = paths
            .iter()
            .all(|p| st.var_picker.selection.contains(p));
        for p in paths {
            if all_selected {
                st.var_picker.selection.remove(&p);
            } else {
                st.var_picker.selection.insert(p);
            }
        }
        let offset = st.var_picker.page * st.var_picker.page_size.max(1);
        for i in 0..st.var_picker_cards.row_count() {
            let selected = {
                let Some(&pi) = st.var_picker.paths.get(offset + i) else {
                    break;
                };
                st.all
                    .get(pi as usize)
                    .is_some_and(|p| st.var_picker.selection.contains(&p.path))
            };
            if let Some(mut card) = st.var_picker_cards.row_data(i)
                && card.selected != selected
            {
                card.selected = selected;
                st.var_picker_cards.set_row_data(i, card);
            }
        }
        drop(st);
        self.rebuild_var_picker_tree();
        self.sync_var_picker_checks(&self.st.borrow());
    }

    fn var_picker_search_edited(self: &Rc<Self>, text: String) {
        {
            let st = self.st.borrow();
            if st.var_picker.search == text {
                return;
            }
        }
        self.save_var_picker_scroll();
        {
            let mut st = self.st.borrow_mut();
            st.var_picker.search = text;
            st.var_picker.page = 0;
        }
        self.rebuild_var_picker_cards();
        self.restore_var_picker_scroll();
    }

    fn var_picker_page_selected(self: &Rc<Self>, page: i32) {
        let current;
        let page = {
            let st = self.st.borrow();
            let page_size = st.var_picker.page_size.max(1);
            let page_count = st.var_picker.paths.len().div_ceil(page_size).max(1);
            current = st.var_picker.page;
            (page.max(1) as usize - 1).min(page_count - 1)
        };
        if page == current {
            return;
        }
        self.save_var_picker_scroll();
        self.st.borrow_mut().var_picker.page = page;
        self.rebuild_var_picker_cards();
        self.restore_var_picker_scroll();
    }

    fn var_picker_page_size_changed(self: &Rc<Self>, size: i32) {
        let size = settings::normalize_page_size(size.max(0) as u32) as usize;
        {
            let mut st = self.st.borrow_mut();
            if st.var_picker.page_size == size {
                return;
            }
            st.var_picker.page_size = size;
            st.var_picker.page = 0;
        }
        self.rebuild_var_picker_cards();
        self.reset_var_picker_scroll();
    }

    fn rebuild_var_picker_tree(self: &Rc<Self>) {
        let all_label = self.ui.global::<I18n>().get_all_libraries().to_string();
        let st = self.st.borrow();
        let selected_lib = if st.var_picker.selected_dir.as_os_str().is_empty() {
            None
        } else {
            st.var_picker
                .selected_lib
                .filter(|i| {
                    st.libs
                        .get(*i)
                        .is_some_and(|lib| under(&st.var_picker.selected_dir, &lib.path))
                })
                .or_else(|| library_index_for_path(&st.libs, &st.var_picker.selected_dir))
        };
        let ctx = TreeCtx {
            all: &st.all,
            expanded: &st.var_picker.expanded,
            selected: &st.var_picker.selected_dir,
            selected_lib,
            select_within_lib: true,
            selection: &st.var_picker.selection,
            allowed: None,
            count_allowed: None,
            hide_empty: false,
        };
        let mut rows = Vec::new();
        let count = st.all.len() as i32;
        let selected_count = st
            .all
            .iter()
            .filter(|p| st.var_picker.selection.contains(&p.path))
            .count() as i32;
        let check_state = if selected_count == 0 {
            0
        } else if selected_count >= count {
            1
        } else {
            2
        };
        rows.push(TreeRow {
            label: all_label.into(),
            path: ALL_LIBS.into(),
            depth: 0,
            has_children: false,
            expanded: false,
            selected: st.var_picker.selected_dir.as_os_str().is_empty(),
            header: false,
            preset: false,
            rule: false,
            rule_group: false,
            ancestor: false,
            check_disabled: false,
            fresh: false,
            count,
            selected_count,
            check_state,
        });
        for (i, lib) in st.libs.iter().enumerate() {
            if lib.path.as_os_str().is_empty() {
                continue;
            }
            flatten_tree(
                &lib.path,
                0,
                &lib.name,
                i,
                RootMark { scanning: false, fresh: false },
                &ctx,
                &mut rows,
            );
        }
        st.var_picker_tree.set_vec(rows);
    }

    fn rebuild_var_picker_cards(self: &Rc<Self>) {
        let mut jobs = Vec::new();
        let page_info;
        {
            let mut st = self.st.borrow_mut();
            st.var_picker_key_index.clear();
            let search = st.var_picker.search.clone();
            let terms = search_terms(&search);
            let joined = terms.join(" ");
            let dot_hit = search.contains('.');
            let search_active = !terms.is_empty();
            let dir = st.var_picker.selected_dir.clone();
            let all = std::mem::take(&mut st.all);
            let mut refs: Vec<(usize, u16)> = if search_active {
                all.iter()
                    .enumerate()
                    .filter_map(|(i, p)| package_search_score(p, &terms).map(|score| (i, score)))
                    .collect()
            } else {
                all.iter()
                    .enumerate()
                    .filter(|(_, p)| dir.as_os_str().is_empty() || under(&p.path, &dir))
                    .map(|(i, _)| (i, 0))
                    .collect()
            };
            if !search_active {
                refs.sort_by(|a, b| card_order(&all[a.0], &all[b.0]));
            } else {
                refs.sort_by(|a, b| {
                    b.1.cmp(&a.1)
                        .then_with(|| {
                            crate::sort::natural_cmp(&all[a.0].package, &all[b.0].package)
                        })
                        .then_with(|| all[a.0].path.cmp(&all[b.0].path))
                });
            }

            let total = refs.len();
            let page_size = st.var_picker.page_size.max(1);
            let page_count = total.div_ceil(page_size).max(1);
            if st.var_picker.page >= page_count {
                st.var_picker.page = page_count - 1;
            }
            let start = st.var_picker.page * page_size;
            let end = (start + page_size).min(total);
            let mut cards = Vec::with_capacity(end.saturating_sub(start));
            for (idx, &(pi, _)) in refs[start..end].iter().enumerate() {
                let p = &all[pi];
                let cached = cached_image(&mut st, p.key);
                let has = cached.is_some();
                let (r, g, b) = p.kind.rgb();
                let name_hl = mark_dot_hits(
                    &crate::search::highlight_parts(&p.package, &p.pinyin, &joined),
                    &search,
                );
                let name_parts = text_parts(&name_hl);
                let creator_hl = mark_dot_hits(
                    &crate::search::highlight_parts(&p.creator, &p.creator_pinyin, &joined),
                    &search,
                );
                let (tip_lines, tip_measure) = build_tip_lines(
                    &p.creator,
                    &p.package,
                    &creator_hl,
                    &name_hl,
                    false,
                    dot_hit,
                );
                let mut creator = creator_hl;
                creator.push((".".to_string(), dot_hit));
                cards.push(VarCard {
                    key: p.key.to_string().into(),
                    creator: p.creator.clone().into(),
                    name: p.package.clone().into(),
                    version: version_text(&p.version).into(),
                    dir_path: card_dir_display(&st.libs, &p.path).into(),
                    kind: p.kind.index(),
                    badge_color: slint::Color::from_rgb_u8(r, g, b),
                    selected: st.var_picker.selection.contains(&p.path),
                    dependency: false,
                    has_preview: has,
                    image: cached.unwrap_or_default(),
                    size_text: var_pkg::human_size(p.size).into(),
                    deps: p.dependencies.len() as i32,
                    preset: false,
                    preset_kind: -1,
                    name_parts,
                    creator_parts: text_parts(&creator),
                    tip_lines,
                    tip_measure: tip_measure.into(),
                });
                let key = p.key;
                st.var_picker_key_index.insert(key, idx);
                if !has
                    && !st.failed.contains(&key)
                    && let Some(preview) = &p.preview
                {
                    jobs.push(Job {
                        key,
                        var: p.path.clone(),
                        preview: preview.clone(),
                    });
                }
            }
            st.var_picker.paths = refs.iter().map(|(i, _)| *i as u32).collect();
            st.var_picker_cards.set_vec(cards);
            st.all = all;
            page_info = (page_count, st.var_picker.page + 1, page_size);
        }
        let (page_count, page_index, page_size) = page_info;
        self.ui.set_var_picker_page_count(page_count as i32);
        self.ui.set_var_picker_page_index(page_index as i32);
        self.ui.set_var_picker_page_size(page_size as i32);
        self.ui
            .set_var_picker_page_tokens(ModelRc::from(Rc::new(VecModel::from(page_tokens(
                page_index,
                page_count,
            )))));
        self.schedule_thumbs(Scope::VarPicker, jobs);
        self.sync_var_picker_checks(&self.st.borrow());
    }

    /// 侧栏行拖拽（分区标题 / 规则；phase：0 按下 / 1 拖动 / 2 松开）。
    /// 行高、间距与顶部内边距来自界面布局，指针的内容坐标按行号算出。
    fn tree_row_pointer(self: &Rc<Self>, index: usize, phase: i32, y_in_row: f32) {
        let metrics = tree_row_metrics(&self.ui, &self.st.borrow());
        let gap = self.ui.get_tree_row_gap();
        let Some(&(row_top, _)) = metrics.get(index) else {
            self.cancel_tree_row_drag();
            return;
        };
        let pointer_y = row_top + y_in_row;
        let (is_rule, is_rule_group, is_library_root) = self
            .st
            .borrow()
            .tree
            .row_data(index)
            .map_or((false, false, false), |row| {
                let is_root = row.depth == 0
                    && row.path != ALL_LIBS
                    && !row.header
                    && !row.preset
                    && !row.rule
                    && !row.rule_group;
                (row.rule, row.rule_group, is_root)
            });
        if is_rule {
            self.tree_rule_pointer(index, phase, pointer_y, &metrics, gap);
            return;
        }
        if is_rule_group {
            self.tree_rule_group_pointer(index, phase, pointer_y, &metrics, gap);
            return;
        }
        if is_library_root {
            self.tree_library_pointer(index, phase, pointer_y, &metrics, gap);
            return;
        }

        match phase {
            0 => {
                let follow;
                {
                    let mut st = self.st.borrow_mut();
                    let Some(row) = st.tree.row_data(index) else { return };
                    if !row.header {
                        return;
                    }
                    let members = tree_header_rows(&st);
                    if !members.contains(&index) {
                        return;
                    }
                    let n = st.tree.row_count();
                    let mut marks = vec![false; n];
                    for (j, mark) in marks.iter_mut().enumerate().skip(index + 1) {
                        let Some(r) = st.tree.row_data(j) else { break };
                        if r.header {
                            break;
                        }
                        *mark = true;
                    }
                    let tops = members.iter().map(|i| metrics[*i].0).collect();
                    st.rule_drag = None;
                    st.rule_group_drag = None;
                    st.tree_drag = Some(TreeDrag {
                        from: index,
                        members,
                        tops,
                        start_y: pointer_y,
                        moved: false,
                    });
                    follow = marks;
                }
                self.ui
                    .set_tree_row_follow(ModelRc::from(Rc::new(VecModel::from(follow))));
            }
            1 => {
                let mut visual = None;
                {
                    let mut st = self.st.borrow_mut();
                    let Some(mut drag) = st.tree_drag.take() else { return };
                    drag.moved = drag.moved || (pointer_y - drag.start_y).abs() > DRAG_THRESHOLD;
                    if drag.moved {
                        st.suppress_tree_click = Some(Instant::now());
                        let from_pos = drag
                            .members
                            .iter()
                            .position(|i| *i == drag.from)
                            .unwrap_or(0);
                        let slot =
                            header_drop_slot(&metrics, &drag.members, drag.from, pointer_y, gap);
                        let slides = tree_group_slides(
                            &metrics,
                            &drag.members,
                            &drag.tops,
                            from_pos,
                            slot,
                            st.tree.row_count(),
                            gap,
                        );
                        visual = Some((drag.from as i32, pointer_y - drag.start_y, slides));
                    }
                    st.tree_drag = Some(drag);
                }
                if let Some((row, dy, slides)) = visual {
                    self.ui.set_tree_drag_row(row);
                    self.ui.set_tree_drag_dy(dy);
                    self.ui
                        .set_tree_row_slides(ModelRc::from(Rc::new(VecModel::from(slides))));
                }
            }
            2 => {
                let finish;
                {
                    let mut st = self.st.borrow_mut();
                    let drag = st.tree_drag.take();
                    finish = drag.and_then(|drag| {
                        drag.moved.then(|| {
                            st.suppress_tree_click = Some(Instant::now());
                            let slot = header_drop_slot(
                                &metrics,
                                &drag.members,
                                drag.from,
                                pointer_y,
                                gap,
                            );
                            (drag.from, slot)
                        })
                    });
                }
                self.clear_tree_drag_visuals();
                if let Some((from, slot)) = finish {
                    self.apply_tree_header_order(from, slot);
                }
                self.rebuild_tree_if_dirty();
            }
            _ => {}
        }
    }

    fn tree_rule_pointer(
        self: &Rc<Self>,
        index: usize,
        phase: i32,
        pointer_y: f32,
        metrics: &[(f32, f32)],
        gap: f32,
    ) {
        match phase {
            0 => {
                {
                    let mut st = self.st.borrow_mut();
                    let Some(row) = st.tree.row_data(index) else {
                        return;
                    };
                    if !row.rule {
                        return;
                    }
                    st.tree_drag = None;
                    st.rule_group_drag = None;
                    let display = rule_display_order(&st);
                    st.rule_drag = Some(RuleDrag {
                        from: index,
                        start_y: pointer_y,
                        moved: false,
                        display,
                    });
                }
                self.ui.set_tree_row_follow(ModelRc::from(Rc::new(VecModel::from(
                    Vec::<bool>::new(),
                ))));
            }
            1 => {
                let visual;
                {
                    let mut st = self.st.borrow_mut();
                    let Some(mut drag) = st.rule_drag.take() else {
                        return;
                    };
                    drag.moved = drag.moved || (pointer_y - drag.start_y).abs() > DRAG_THRESHOLD;
                    visual = drag.moved.then(|| {
                        st.suppress_tree_click = Some(Instant::now());
                        let target = rule_drop_target(
                            &st,
                            metrics,
                            &drag.display,
                            drag.from,
                            pointer_y,
                            gap,
                        );
                        let slides = target.as_ref().map_or_else(
                            || vec![0.0_f32; metrics.len()],
                            |target| {
                                rule_drag_slides(
                                    metrics,
                                    drag.from,
                                    target.row,
                                    target.section_end,
                                    gap,
                                )
                            },
                        );
                        (drag.from as i32, pointer_y - drag.start_y, slides)
                    });
                    st.rule_drag = Some(drag);
                }
                if let Some((row, dy, slides)) = visual {
                    self.ui.set_tree_drag_row(row);
                    self.ui.set_tree_drag_dy(dy);
                    self.ui
                        .set_tree_row_slides(ModelRc::from(Rc::new(VecModel::from(slides))));
                }
            }
            2 => {
                let finish;
                {
                    let mut st = self.st.borrow_mut();
                    let drag = st.rule_drag.take();
                    finish = drag.and_then(|drag| {
                        if !drag.moved {
                            return None;
                        }
                        st.suppress_tree_click = Some(Instant::now());
                        rule_drop_target(&st, metrics, &drag.display, drag.from, pointer_y, gap)
                            .map(|target| (drag.from, target))
                    });
                }
                self.clear_tree_drag_visuals();
                if let Some((from, target)) = finish {
                    self.apply_rule_order(from, target);
                }
                self.rebuild_tree_if_dirty();
            }
            _ => {}
        }
    }

    fn tree_library_pointer(
        self: &Rc<Self>,
        index: usize,
        phase: i32,
        pointer_y: f32,
        metrics: &[(f32, f32)],
        gap: f32,
    ) {
        match phase {
            0 => {
                let follow;
                {
                    let mut st = self.st.borrow_mut();
                    let Some(row) = st.tree.row_data(index) else {
                        return;
                    };
                    if row.depth != 0
                        || row.path == ALL_LIBS
                        || row.header
                        || row.preset
                        || row.rule
                        || row.rule_group
                    {
                        return;
                    }
                    let n = st.tree.row_count();
                    let Some(header) = (0..n).find(|i| {
                        st.tree
                            .row_data(*i)
                            .is_some_and(|row| row.header && row.path == "header:libs")
                    }) else {
                        return;
                    };
                    let section_end = (header + 1..n)
                        .find(|i| st.tree.row_data(*i).is_some_and(|row| row.header))
                        .unwrap_or(n);
                    let members: Vec<usize> = (header + 1..section_end)
                        .filter(|i| {
                            st.tree.row_data(*i).is_some_and(|row| {
                                row.depth == 0
                                    && row.path != ALL_LIBS
                                    && !row.header
                                    && !row.preset
                                    && !row.rule
                                    && !row.rule_group
                            })
                        })
                        .collect();
                    if members.len() < 2 || !members.contains(&index) {
                        return;
                    }
                    let tops = members.iter().map(|i| metrics[*i].0).collect();
                    let mut marks = vec![false; n];
                    for (j, mark) in marks.iter_mut().enumerate().take(section_end).skip(index + 1) {
                        let Some(r) = st.tree.row_data(j) else {
                            break;
                        };
                        if r.depth == 0 && r.path != ALL_LIBS {
                            break;
                        }
                        *mark = true;
                    }
                    st.tree_drag = None;
                    st.rule_drag = None;
                    st.rule_group_drag = None;
                    st.library_drag = Some(RuleGroupDrag {
                        from: index,
                        members,
                        tops,
                        section_end,
                        start_y: pointer_y,
                        moved: false,
                    });
                    follow = marks;
                }
                self.ui
                    .set_tree_row_follow(ModelRc::from(Rc::new(VecModel::from(follow))));
            }
            1 => {
                let visual;
                {
                    let mut st = self.st.borrow_mut();
                    let Some(mut drag) = st.library_drag.take() else {
                        return;
                    };
                    drag.moved = drag.moved || (pointer_y - drag.start_y).abs() > DRAG_THRESHOLD;
                    visual = drag.moved.then(|| {
                        st.suppress_tree_click = Some(Instant::now());
                        let from_pos = drag
                            .members
                            .iter()
                            .position(|i| *i == drag.from)
                            .unwrap_or(0);
                        let slot = rule_group_drop_slot(
                            metrics,
                            &drag.members,
                            drag.from,
                            pointer_y,
                            drag.section_end,
                            gap,
                        );
                        let mut slides = tree_group_slides(
                            metrics,
                            &drag.members,
                            &drag.tops,
                            from_pos,
                            slot,
                            drag.section_end,
                            gap,
                        );
                        slides.resize(metrics.len(), 0.0);
                        (drag.from as i32, pointer_y - drag.start_y, slides)
                    });
                    st.library_drag = Some(drag);
                }
                if let Some((row, dy, slides)) = visual {
                    self.ui.set_tree_drag_row(row);
                    self.ui.set_tree_drag_dy(dy);
                    self.ui
                        .set_tree_row_slides(ModelRc::from(Rc::new(VecModel::from(slides))));
                }
            }
            2 => {
                let finish;
                {
                    let mut st = self.st.borrow_mut();
                    let drag = st.library_drag.take();
                    finish = drag.and_then(|drag| {
                        if !drag.moved {
                            return None;
                        }
                        st.suppress_tree_click = Some(Instant::now());
                        let slot = rule_group_drop_slot(
                            metrics,
                            &drag.members,
                            drag.from,
                            pointer_y,
                            drag.section_end,
                            gap,
                        );
                        Some((drag.from, slot))
                    });
                }
                self.clear_tree_drag_visuals();
                if let Some((from, slot)) = finish {
                    self.apply_library_order(from, slot);
                }
                self.rebuild_tree_if_dirty();
            }
            _ => {}
        }
    }

    fn apply_library_order(self: &Rc<Self>, from_row: usize, slot: usize) {
        let changed;
        {
            let mut st = self.st.borrow_mut();
            let Some(row) = st.tree.row_data(from_row) else {
                return;
            };
            let key = path_key(Path::new(row.path.as_str()));
            let Some(from_pos) = st
                .libs
                .iter()
                .position(|lib| path_key(&lib.path) == key)
            else {
                return;
            };
            let mut order: Vec<usize> = (0..st.libs.len()).collect();
            order.remove(from_pos);
            let slot = slot.min(order.len());
            order.insert(slot, from_pos);
            changed = order.iter().enumerate().any(|(i, &p)| i != p);
            if changed {
                let old_libs = st.libs.clone();
                st.libs = order.iter().map(|&i| old_libs[i].clone()).collect();
                library::save(&st.libs);
                st.selected_lib = if st.selected_dir.as_os_str().is_empty() {
                    None
                } else {
                    library_index_for_path(&st.libs, &st.selected_dir)
                };
            }
        }
        if changed {
            self.rebuild_tree();
            self.rebuild_libraries();
        }
    }

    fn tree_rule_group_pointer(
        self: &Rc<Self>,
        index: usize,
        phase: i32,
        pointer_y: f32,
        metrics: &[(f32, f32)],
        gap: f32,
    ) {
        match phase {
            0 => {
                let follow;
                {
                    let mut st = self.st.borrow_mut();
                    let Some(row) = st.tree.row_data(index) else {
                        return;
                    };
                    if !row.rule_group {
                        return;
                    }
                    let n = st.tree.row_count();
                    let Some(header) = (0..n).find(|i| {
                        st.tree
                            .row_data(*i)
                            .is_some_and(|row| row.header && row.path == "header:rules")
                    }) else {
                        return;
                    };
                    let section_end = (header + 1..n)
                        .find(|i| st.tree.row_data(*i).is_some_and(|row| row.header))
                        .unwrap_or(n);
                    let members: Vec<usize> = (header + 1..section_end)
                        .filter(|i| {
                            st.tree
                                .row_data(*i)
                                .is_some_and(|row| row.rule_group)
                        })
                        .collect();
                    if members.len() < 2 || !members.contains(&index) {
                        return;
                    }
                    let tops = members.iter().map(|i| metrics[*i].0).collect();
                    let mut marks = vec![false; n];
                    for (j, mark) in marks
                        .iter_mut()
                        .enumerate()
                        .take(section_end)
                        .skip(index + 1)
                    {
                        let Some(row) = st.tree.row_data(j) else {
                            break;
                        };
                        if row.rule_group {
                            break;
                        }
                        *mark = true;
                    }
                    st.tree_drag = None;
                    st.rule_drag = None;
                    st.rule_group_drag = Some(RuleGroupDrag {
                        from: index,
                        members,
                        tops,
                        section_end,
                        start_y: pointer_y,
                        moved: false,
                    });
                    follow = marks;
                }
                self.ui
                    .set_tree_row_follow(ModelRc::from(Rc::new(VecModel::from(follow))));
            }
            1 => {
                let visual;
                {
                    let mut st = self.st.borrow_mut();
                    let Some(mut drag) = st.rule_group_drag.take() else {
                        return;
                    };
                    drag.moved = drag.moved || (pointer_y - drag.start_y).abs() > DRAG_THRESHOLD;
                    visual = drag.moved.then(|| {
                        st.suppress_tree_click = Some(Instant::now());
                        let from_pos = drag
                            .members
                            .iter()
                            .position(|i| *i == drag.from)
                            .unwrap_or(0);
                        let slot = rule_group_drop_slot(
                            metrics,
                            &drag.members,
                            drag.from,
                            pointer_y,
                            drag.section_end,
                            gap,
                        );
                        let mut slides = tree_group_slides(
                            metrics,
                            &drag.members,
                            &drag.tops,
                            from_pos,
                            slot,
                            drag.section_end,
                            gap,
                        );
                        slides.resize(metrics.len(), 0.0);
                        (
                            drag.from as i32,
                            pointer_y - drag.start_y,
                            slides,
                        )
                    });
                    st.rule_group_drag = Some(drag);
                }
                if let Some((row, dy, slides)) = visual {
                    self.ui.set_tree_drag_row(row);
                    self.ui.set_tree_drag_dy(dy);
                    self.ui
                        .set_tree_row_slides(ModelRc::from(Rc::new(VecModel::from(slides))));
                }
            }
            2 => {
                let finish;
                {
                    let mut st = self.st.borrow_mut();
                    let drag = st.rule_group_drag.take();
                    finish = drag.and_then(|drag| {
                        if !drag.moved {
                            return None;
                        }
                        st.suppress_tree_click = Some(Instant::now());
                        let slot = rule_group_drop_slot(
                            metrics,
                            &drag.members,
                            drag.from,
                            pointer_y,
                            drag.section_end,
                            gap,
                        );
                        Some((drag.from, slot))
                    });
                }
                self.clear_tree_drag_visuals();
                if let Some((from, slot)) = finish {
                    self.apply_rule_group_order(from, slot);
                }
                self.rebuild_tree_if_dirty();
            }
            _ => {}
        }
    }

    fn clear_tree_drag_visuals(&self) {
        self.ui.set_tree_drag_row(-1);
        self.ui.set_tree_drag_dy(0.0);
        self.ui.set_tree_row_follow(ModelRc::from(Rc::new(VecModel::from(Vec::<bool>::new()))));
        self.ui.set_tree_row_slides(ModelRc::from(Rc::new(VecModel::from(Vec::<f32>::new()))));
    }

    fn cancel_tree_row_drag(self: &Rc<Self>) {
        {
            let mut st = self.st.borrow_mut();
            st.tree_drag = None;
            st.rule_drag = None;
            st.rule_group_drag = None;
            st.library_drag = None;
        }
        self.clear_tree_drag_visuals();
        self.rebuild_tree_if_dirty();
    }

    fn rebuild_tree_if_dirty(&self) {
        if self.st.borrow_mut().tree_dirty {
            self.st.borrow_mut().tree_dirty = false;
            self.rebuild_tree();
        }
    }

    fn apply_tree_header_order(self: &Rc<Self>, from: usize, slot: usize) {
        let changed;
        {
            let mut st = self.st.borrow_mut();
            let Some(row) = st.tree.row_data(from) else { return };
            if !row.header {
                return;
            }
            let Some(key) = row.path.strip_prefix("header:") else { return };
            let key = key.to_string();
            let mut order: Vec<String> = st
                .settings
                .preview_sections
                .iter()
                .filter(|k| k.as_str() != key)
                .cloned()
                .collect();
            order.insert(slot.min(order.len()), key);
            changed = order != st.settings.preview_sections;
            if changed {
                st.settings.preview_sections = order;
                settings::save(&st.settings);
            }
        }
        if changed {
            self.rebuild_tree();
        }
    }

    fn apply_rule_order(self: &Rc<Self>, from_row: usize, drop: RuleDrop) {
        let changed;
        let source_group;
        let target_group = drop.group;
        {
            let mut st = self.st.borrow_mut();
            let Some(row) = st.tree.row_data(from_row) else {
                return;
            };
            let Some(id) = rule_row_id(&row) else {
                return;
            };
            let display = rule_display_order(&st);
            let Some(source_pos) = display.iter().position(|(rule_id, _)| *rule_id == id) else {
                return;
            };
            source_group = display[source_pos].1.clone();
            let ordered = move_rule_entry(&display, id, &target_group, drop.index);
            changed = ordered != display;
            if changed {
                let mut by_id: HashMap<u64, settings::PackageRule> = st
                    .settings
                    .rules
                    .drain(..)
                    .map(|rule| (rule.id, rule))
                    .collect();
                let mut rules = Vec::with_capacity(ordered.len());
                for (rule_id, group) in ordered {
                    if let Some(mut rule) = by_id.remove(&rule_id) {
                        rule.group = group;
                        rules.push(rule);
                    }
                }
                st.settings.rules = rules;
                prune_rule_groups(&mut st.settings);
                settings::save(&st.settings);
            }
        }
        if !changed {
            return;
        }
        let refresh_cards = {
            let mut st = self.st.borrow_mut();
            let mut refresh = false;
            if let Some(active) = st.active_rule_group.clone()
                && active != ALL_RULE_GROUP
            {
                if !st
                    .settings
                    .rules
                    .iter()
                    .any(|rule| rule.group.trim() == active)
                {
                    st.active_rule_group = None;
                    refresh = true;
                    remember_nav(&mut st);
                } else if source_group != target_group
                    && (active == source_group || active == target_group)
                {
                    refresh = true;
                }
            }
            refresh
        };
        self.rebuild_tree();
        if refresh_cards {
            if self.st.borrow().page == 1 {
                self.rebuild_cards();
            } else {
                self.st.borrow_mut().cards_dirty = true;
            }
        }
    }

    fn apply_rule_group_order(self: &Rc<Self>, from_row: usize, slot: usize) {
        let changed;
        {
            let mut st = self.st.borrow_mut();
            let Some(row) = st.tree.row_data(from_row) else {
                return;
            };
            let Some(group) = row.path.strip_prefix("rule-group:") else {
                return;
            };
            let group = group.to_string();
            let mut groups: Vec<String> = Vec::new();
            for rule in &st.settings.rules {
                let name = rule.group.trim();
                if !name.is_empty() && !groups.iter().any(|g| g == name) {
                    groups.push(name.to_string());
                }
            }
            let Some(from_pos) = groups.iter().position(|g| *g == group) else {
                return;
            };
            let mut order = groups.clone();
            order.remove(from_pos);
            let slot = slot.min(order.len());
            order.insert(slot, group);
            changed = order != groups;
            if changed {
                let mut rules = Vec::with_capacity(st.settings.rules.len());
                rules.extend(
                    st.settings
                        .rules
                        .iter()
                        .filter(|rule| rule.group.trim().is_empty())
                        .cloned(),
                );
                for name in &order {
                    rules.extend(
                        st.settings
                            .rules
                            .iter()
                            .filter(|rule| rule.group.trim() == name)
                            .cloned(),
                    );
                }
                st.settings.rules = rules;
                settings::save(&st.settings);
            }
        }
        if changed {
            self.rebuild_tree();
        }
    }

    fn clear_selection(self: &Rc<Self>) {
        let mut st = self.st.borrow_mut();
        let mode = st.preview_mode;
        match mode {
            0 => {
                st.selection.clear();
                st.preset_selection.clear();
            }
            1 => {
                st.complete_selection.clear();
                st.complete_preset_selection.clear();
            }
            2 => {
                st.orphan_selection.clear();
            }
            _ => {
                st.duplicate_selection.clear();
            }
        }
        st.pending_preset_toggle = None;
        self.selection_changed(&mut st);
        forget_dep_paths(&mut st);
        for i in 0..st.cards.row_count() {
            if let Some(mut card) = st.cards.row_data(i)
                && card.selected {
                    card.selected = false;
                    st.cards.set_row_data(i, card);
                }
        }
        self.ui.set_selected_count(0);
        remember_selection(&mut st);
        if mode < 2 {
            remember_preset_selection(&mut st);
        }
    }

    // ── 库管理 ───────────────────────────────────────────────

    fn launch_game(self: &Rc<Self>, mode: i32) {
        let Some(game) = self.st.borrow().settings.selected_game().cloned() else {
            return;
        };
        let root = PathBuf::from(game.path);
        let name = match mode {
            0 => "VaM (OpenVR).bat",
            1 => "VaM (Desktop Mode).bat",
            2 => "VaM (Config).bat",
            _ => return,
        };
        let bat = root.join(name);
        if !bat.is_file() {
            eprintln!("launch: 找不到 {:?}", bat);
            return;
        }
        let close_after = self.st.borrow().settings.close_after_launch;
        // 窗口马上会隐藏/退出，游戏由 .bat 的下一级进程启动，
        // 需要提前允许它把窗口切到前台，否则 Windows 会拦下并让任务栏闪烁。
        #[cfg(windows)]
        unsafe {
            use windows_sys::Win32::UI::WindowsAndMessaging::{
                ASFW_ANY, AllowSetForegroundWindow,
            };
            AllowSetForegroundWindow(ASFW_ANY);
        }
        std::thread::spawn(move || match shell_open(&bat, &root) {
            Ok(()) => {
                if close_after {
                    let _ = slint::invoke_from_event_loop(|| {
                        if let Some(app) = current_app() {
                            app.close_after_launch();
                        }
                    });
                }
            }
            Err(e) => eprintln!("launch: {e}"),
        });
    }

    fn close_after_launch(self: &Rc<Self>) {
        if TRAY_ENABLED.load(Ordering::Acquire) {
            if self.update_ready() {
                self.restart_into_update(true);
            } else if LOW_MEMORY.load(Ordering::Acquire) {
                self.release_for_tray();
            }
        } else {
            let _ = slint::quit_event_loop();
        }
        let _ = self.ui.window().hide();
    }

    fn open_game_settings(self: &Rc<Self>) {
        self.nav(2);
        self.ui.set_settings_game_open(true);
    }

    fn add_library(self: &Rc<Self>) {
        let start = self
            .st
            .borrow()
            .libs
            .last()
            .map(|l| l.path.clone())
            .filter(|p| p.is_dir())
            .unwrap_or_default();
        let title = self
            .ui
            .global::<I18n>()
            .get_choose_library_dir();
        let Some(dir) = rfd::FileDialog::new()
            .set_title(title.as_str())
            .set_directory(&start)
            .pick_folder()
        else {
            return;
        };
        let name = dir
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_default();
        self.st.borrow_mut().dialog = DialogKind::Add;
        self.ui.set_dialog_kind(0);
        self.ui.set_dialog_mode(1);
        self.ui.set_dialog_name(name.into());
        self.ui
            .set_dialog_path(dir.display().to_string().into());
        self.ui.set_dialog_error_code(0);
        self.ui.set_dialog_open(true);
    }

    fn edit_library(self: &Rc<Self>, i: usize) {
        let (name, path) = {
            let st = self.st.borrow();
            let Some(l) = st.libs.get(i) else { return };
            (l.name.clone(), l.path.display().to_string())
        };
        self.st.borrow_mut().dialog = DialogKind::Edit(i);
        self.ui.set_dialog_kind(0);
        self.ui.set_dialog_mode(2);
        self.ui.set_dialog_name(name.into());
        self.ui.set_dialog_path(path.into());
        self.ui.set_dialog_error_code(0);
        self.ui.set_dialog_open(true);
    }

    fn delete_library(self: &Rc<Self>, i: usize) {
        let name = {
            let st = self.st.borrow();
            let Some(l) = st.libs.get(i) else { return };
            l.name.clone()
        };
        self.st.borrow_mut().dialog = DialogKind::Delete(i);
        self.ui.set_delete_kind(0);
        self.ui.set_delete_target(name.into());
        self.ui.set_delete_open(true);
    }

    fn open_library(self: &Rc<Self>, i: usize) {
        let path = {
            let st = self.st.borrow();
            let Some(l) = st.libs.get(i) else { return };
            l.path.clone()
        };
        if path.is_dir() {
            let _ = open_in_explorer(&path);
        } else {
            self.ui.set_status_code(2);
        }
    }

    fn browse_path(self: &Rc<Self>) {
        let is_game = matches!(
            self.st.borrow().dialog,
            DialogKind::AddGame | DialogKind::EditGame(_)
        );
        let current = PathBuf::from(self.ui.get_dialog_path().as_str());
        let start = if current.is_dir() {
            current
        } else if is_game {
            self.st
                .borrow()
                .settings
                .games
                .last()
                .map(|g| PathBuf::from(&g.path))
                .unwrap_or_default()
        } else {
            self.st
                .borrow()
                .libs
                .last()
                .map(|l| l.path.clone())
                .unwrap_or_default()
        };
        let i18n = self.ui.global::<I18n>();
        let title = if is_game {
            i18n.get_choose_game_dir()
        } else {
            i18n.get_choose_library_dir()
        };
        if let Some(dir) = rfd::FileDialog::new()
            .set_title(title.as_str())
            .set_directory(&start)
            .pick_folder()
        {
            self.ui
                .set_dialog_path(dir.display().to_string().into());
            if self.ui.get_dialog_name().trim().is_empty()
                && let Some(name) = dir.file_name() {
                    self.ui
                        .set_dialog_name(name.to_string_lossy().to_string().into());
                }
            self.ui.set_dialog_error_code(0);
        }
    }

    // ── 游戏本体 ─────────────────────────────────────────────

    fn rebuild_games(self: &Rc<Self>) {
        let (names, index, name, path) = {
            let st = self.st.borrow();
            let mut names: Vec<slint::SharedString> = st
                .settings
                .games
                .iter()
                .map(|g| g.name.clone().into())
                .collect();
            if names.is_empty() {
                names.push(self.ui.global::<I18n>().get_game_none());
            }
            let (name, path) = st
                .settings
                .selected_game()
                .map(|g| (g.name.clone(), g.path.clone()))
                .unwrap_or_default();
            (names, st.settings.game_index as i32, name, path)
        };
        let bat = |file: &str| {
            if path.is_empty() {
                String::new()
            } else {
                Path::new(&path)
                    .join(file)
                    .display()
                    .to_string()
            }
        };
        self.ui.set_vr_bat(bat("VaM (OpenVR).bat").into());
        self.ui
            .set_desktop_bat(bat("VaM (Desktop Mode).bat").into());
        self.ui.set_config_bat(bat("VaM (Config).bat").into());
        self.ui.set_game_name(name.into());
        self.st.borrow().games_model.set_vec(names);
        self.ui.set_has_games(!self.st.borrow().settings.games.is_empty());
        self.ui.set_game_index(index);
        self.ui.set_game_path(path.into());
    }

    fn add_game(self: &Rc<Self>) {
        self.st.borrow_mut().dialog = DialogKind::AddGame;
        self.ui.set_dialog_kind(1);
        self.ui.set_dialog_mode(1);
        self.ui.set_dialog_name("".into());
        self.ui.set_dialog_path("".into());
        self.ui.set_dialog_error_code(0);
        self.ui.set_dialog_open(true);
    }

    fn edit_game(self: &Rc<Self>, i: usize) {
        let (name, path) = {
            let st = self.st.borrow();
            let Some(g) = st.settings.games.get(i) else { return };
            (g.name.clone(), g.path.clone())
        };
        self.st.borrow_mut().dialog = DialogKind::EditGame(i);
        self.ui.set_dialog_kind(1);
        self.ui.set_dialog_mode(2);
        self.ui.set_dialog_name(name.into());
        self.ui.set_dialog_path(path.into());
        self.ui.set_dialog_error_code(0);
        self.ui.set_dialog_open(true);
    }

    fn delete_game(self: &Rc<Self>, i: usize) {
        let name = {
            let st = self.st.borrow();
            let Some(g) = st.settings.games.get(i) else { return };
            g.name.clone()
        };
        self.st.borrow_mut().dialog = DialogKind::DeleteGame(i);
        self.ui.set_delete_kind(1);
        self.ui.set_delete_target(name.into());
        self.ui.set_delete_open(true);
    }

    fn rebuild_proxies(self: &Rc<Self>) {
        let gi = self.ui.global::<I18n>();
        let mut names: Vec<slint::SharedString> =
            vec![gi.get_proxy_none(), gi.get_proxy_system()];
        let (index, has_proxies) = {
            let st = self.st.borrow();
            names.extend(
                st.settings
                    .proxies
                    .iter()
                    .map(|p| p.display_name().into()),
            );
            let max = 1 + st.settings.proxies.len();
            let index = if st.settings.proxy_index <= max {
                st.settings.proxy_index
            } else {
                1
            };
            (index as i32, !st.settings.proxies.is_empty())
        };
        self.ui
            .set_proxy_options(ModelRc::from(Rc::new(VecModel::from(names))));
        self.ui.set_has_proxies(has_proxies);
        self.ui.set_proxy_index(index);
    }

    fn add_proxy(self: &Rc<Self>) {
        self.st.borrow_mut().dialog = DialogKind::AddProxy;
        self.ui.set_proxy_edit_mode(false);
        self.ui.set_proxy_edit_name("".into());
        self.ui.set_proxy_edit_url("".into());
        self.ui.set_proxy_edit_error(0);
        self.ui.set_proxy_edit_open(true);
    }

    fn edit_proxy(self: &Rc<Self>, option_index: usize) {
        let Some(i) = option_index.checked_sub(2) else {
            return;
        };
        let (name, url) = {
            let st = self.st.borrow();
            let Some(p) = st.settings.proxies.get(i) else {
                return;
            };
            (p.name.clone(), p.url.clone())
        };
        self.st.borrow_mut().dialog = DialogKind::EditProxy(i);
        self.ui.set_proxy_edit_mode(true);
        self.ui.set_proxy_edit_name(name.into());
        self.ui.set_proxy_edit_url(url.into());
        self.ui.set_proxy_edit_error(0);
        self.ui.set_proxy_edit_open(true);
    }

    fn delete_proxy(self: &Rc<Self>, option_index: usize) {
        let Some(i) = option_index.checked_sub(2) else {
            return;
        };
        let name = {
            let st = self.st.borrow();
            let Some(p) = st.settings.proxies.get(i) else {
                return;
            };
            p.display_name()
        };
        self.st.borrow_mut().dialog = DialogKind::DeleteProxy(i);
        self.ui.set_delete_kind(3);
        self.ui.set_delete_target(name.into());
        self.ui.set_delete_open(true);
    }

    fn change_proxy(self: &Rc<Self>, i: i32) {
        {
            let mut st = self.st.borrow_mut();
            let max = (1 + st.settings.proxies.len()) as i32;
            st.settings.proxy_index = i.clamp(0, max) as usize;
            settings::save(&st.settings);
        }
        self.rebuild_proxies();
    }

    fn proxy_edit_changed(&self) {
        if matches!(
            self.st.borrow().dialog,
            DialogKind::AddProxy | DialogKind::EditProxy(_)
        ) {
            self.ui.set_proxy_edit_error(0);
        }
    }

    fn save_proxy_edit(self: &Rc<Self>) {
        let name = self.ui.get_proxy_edit_name().trim().to_string();
        let url = self.ui.get_proxy_edit_url().trim().to_string();
        if url.is_empty() {
            self.ui.set_proxy_edit_error(1);
            return;
        }
        if crate::update::validate_proxy(&url).is_err() {
            self.ui.set_proxy_edit_error(3);
            return;
        }
        let kind = self.st.borrow().dialog;
        if !matches!(kind, DialogKind::AddProxy | DialogKind::EditProxy(_)) {
            return;
        }
        let dup = self
            .st
            .borrow()
            .settings
            .proxies
            .iter()
            .enumerate()
            .any(|(i, p)| {
                p.url.trim().eq_ignore_ascii_case(&url)
                    && !matches!(kind, DialogKind::EditProxy(j) if i == j)
            });
        if dup {
            self.ui.set_proxy_edit_error(2);
            return;
        }
        {
            let mut st = self.st.borrow_mut();
            match kind {
                DialogKind::AddProxy => {
                    st.settings.proxies.push(crate::settings::Proxy { name, url });
                    st.settings.proxy_index = st.settings.proxies.len() + 1;
                }
                DialogKind::EditProxy(i) => {
                    if let Some(p) = st.settings.proxies.get_mut(i) {
                        p.name = name;
                        p.url = url;
                    }
                }
                _ => return,
            }
            st.settings.normalize();
            st.dialog = DialogKind::None;
            crate::settings::save(&st.settings);
        }
        self.ui.set_proxy_edit_open(false);
        self.ui.set_proxy_edit_error(0);
        self.rebuild_proxies();
    }

    fn cancel_proxy_edit(self: &Rc<Self>) {
        self.st.borrow_mut().dialog = DialogKind::None;
        self.ui.set_proxy_edit_open(false);
        self.ui.set_proxy_edit_error(0);
    }

    fn change_game(self: &Rc<Self>, i: i32) {
        {
            let mut st = self.st.borrow_mut();
            if st.settings.games.is_empty() {
                return;
            }
            // 先把当前游戏的勾选存回去，再切到目标游戏自己的勾选。
            remember_all_selections(&mut st);
            st.settings.game_index = i.max(0) as usize;
            st.settings.normalize();
            st.selection = load_selection(&st.settings);
            st.preset_selection = load_preset_selection(&st.settings);
            st.complete_selection = load_complete_selection(&st.settings);
            st.complete_preset_selection = load_complete_preset_selection(&st.settings);
            st.orphan_selection = load_orphan_selection(&st.settings);
            st.duplicate_selection = load_duplicate_selection(&st.settings);
            st.selection_gen = st.selection_gen.wrapping_add(1);
            self.selection_changed(&mut st);
            st.dep_paths = load_dep_paths(&st.settings);
            crate::settings::save(&st.settings);
        }
        self.rebuild_games();
        self.sync_selection_counts(&self.st.borrow());
        self.presets_game_changed();
        if self.st.borrow().page == 1 {
            self.rebuild_tree();
            self.rebuild_cards();
        }
    }

    fn confirm_dialog(self: &Rc<Self>) {
        let name = self.ui.get_dialog_name().trim().to_string();
        let path_text = self.ui.get_dialog_path().trim().to_string();

        if name.is_empty() {
            self.ui.set_dialog_error_code(1);
            return;
        }
        if path_text.is_empty() {
            self.ui.set_dialog_error_code(2);
            return;
        }
        let path = PathBuf::from(&path_text);
        if !path.is_dir() {
            self.ui.set_dialog_error_code(3);
            return;
        }

        let kind = self.st.borrow().dialog;
        let is_game = matches!(kind, DialogKind::AddGame | DialogKind::EditGame(_));

        if is_game {
            let dup = self.st.borrow().settings.games.iter().enumerate().any(|(i, g)| {
                let a = path_key(Path::new(&g.path));
                let b = path_key(&path);
                a.trim_end_matches('\\') == b.trim_end_matches('\\')
                    && !matches!(kind, DialogKind::EditGame(j) if i == j)
            });
            if dup {
                self.ui.set_dialog_error_code(4);
                return;
            }

            {
                let mut st = self.st.borrow_mut();
                match kind {
                    DialogKind::AddGame => {
                        st.settings.games.push(crate::settings::Game {
                            name,
                            path: path_text,
                        });
                        st.settings.game_index = st.settings.games.len() - 1;
                        // 切到新游戏后要显示它自己的勾选，不能沿用上一个游戏的。
                        st.selection = load_selection(&st.settings);
                        st.preset_selection = load_preset_selection(&st.settings);
                        st.complete_selection = load_complete_selection(&st.settings);
                        st.complete_preset_selection =
                            load_complete_preset_selection(&st.settings);
                        st.orphan_selection = load_orphan_selection(&st.settings);
                        st.duplicate_selection = load_duplicate_selection(&st.settings);
                        st.selection_gen = st.selection_gen.wrapping_add(1);
                        self.selection_changed(&mut st);
                        st.dep_paths = load_dep_paths(&st.settings);
                    }
                    DialogKind::EditGame(i) => {
                        let old_path = st.settings.games.get(i).map(|g| g.path.clone());
                        if let Some(g) = st.settings.games.get_mut(i) {
                            g.name = name;
                            g.path = path_text.clone();
                        }
                        // 游戏改名/换路径时把该游戏记住的勾选一起搬过去，
                        // 否则下次切回来勾选就全没了（.var 路径其实没变）。
                        if let Some(old) = old_path
                            && old != path_text
                        {
                            if let Some(list) = st.settings.selections.remove(&old) {
                                st.settings.selections.insert(path_text.clone(), list);
                            }
                            if let Some(list) = st.settings.preset_selections.remove(&old) {
                                st.settings
                                    .preset_selections
                                    .insert(path_text.clone(), list);
                            }
                            if let Some(list) = st.settings.complete_selections.remove(&old) {
                                st.settings
                                    .complete_selections
                                    .insert(path_text.clone(), list);
                            }
                            if let Some(list) =
                                st.settings.complete_preset_selections.remove(&old)
                            {
                                st.settings
                                    .complete_preset_selections
                                    .insert(path_text.clone(), list);
                            }
                            if let Some(list) = st.settings.orphan_selections.remove(&old) {
                                st.settings
                                    .orphan_selections
                                    .insert(path_text.clone(), list);
                            }
                            if let Some(list) = st.settings.duplicate_selections.remove(&old) {
                                st.settings
                                    .duplicate_selections
                                    .insert(path_text.clone(), list);
                            }
                            if let Some(list) = st.settings.sync_deps.remove(&old) {
                                st.settings.sync_deps.insert(path_text.clone(), list);
                            }
                        }
                        // 路径变了以后旧勾选可能已不存在，按新路径重新过滤。
                        st.selection = load_selection(&st.settings);
                        st.preset_selection = load_preset_selection(&st.settings);
                        st.complete_selection = load_complete_selection(&st.settings);
                        st.complete_preset_selection =
                            load_complete_preset_selection(&st.settings);
                        st.orphan_selection = load_orphan_selection(&st.settings);
                        st.duplicate_selection = load_duplicate_selection(&st.settings);
                        st.selection_gen = st.selection_gen.wrapping_add(1);
                        self.selection_changed(&mut st);
                        st.dep_paths = load_dep_paths(&st.settings);
                    }
                    _ => return,
                }
                st.settings.normalize();
                st.dialog = DialogKind::None;
                crate::settings::save(&st.settings);
            }

            self.ui.set_dialog_open(false);
            self.sync_selection_counts(&self.st.borrow());
            self.presets_game_changed();
            if self.st.borrow().page == 1 {
                self.rebuild_tree();
                self.rebuild_cards();
            }
            self.rebuild_games();
            return;
        }

        let dup = self
            .st
            .borrow()
            .libs
            .iter()
            .enumerate()
            .any(|(i, l)| {
                path_key(&l.path) == path_key(&path)
                    && !matches!(kind, DialogKind::Edit(j) if i == j)
            });
        if dup {
            self.ui.set_dialog_error_code(4);
            return;
        }

        let mut new_root_scan = None;
        {
            let mut st = self.st.borrow_mut();
            match kind {
                DialogKind::Add => {
                    let id = st.libs.iter().map(|l| l.id).max().unwrap_or(0) + 1;
                    st.libs.push(Library {
                        id,
                        name,
                        path: path.clone(),
                        cover: None,
                    });
                    st.new_libs.insert(path_key(&path));
                    st.pending_lib_reveal = Some(path_key(&path));
                    new_root_scan = Some(path);
                    // 「库目录」分区收着时新库看不见，容易以为添加失败。
                    st.settings.preview_libs_expanded = true;
                }
                DialogKind::Edit(i) => {
                    if let Some(l) = st.libs.get_mut(i) {
                        let old = l.path.clone();
                        l.name = name;
                        l.path = path.clone();
                        // 改名保留封面；换路径后旧封面没有意义，退回自动封面。
                        let old_key = path_key(&old);
                        let new_key = path_key(&path);
                        if old_key != new_key {
                            l.cover = None;
                            if st.new_libs.remove(&old_key) {
                                st.new_libs.insert(new_key.clone());
                            }
                            if st.pending_lib_reveal.as_deref() == Some(old_key.as_str()) {
                                st.pending_lib_reveal = Some(new_key);
                            }
                        }
                        if let Some(rel) = strip_prefix_ci(&st.selected_dir, &old) {
                            st.selected_dir = path.join(rel);
                        }
                        if st.expanded.remove(&old) {
                            st.expanded.insert(path.clone());
                        }
                    }
                }
                _ => return,
            }
            st.dialog = DialogKind::None;
            st.cards_dirty = true;
            remember_nav(&mut st);
            library::save(&st.libs);
        }

        self.ui.set_dialog_open(false);
        self.rebuild_libraries();
        self.restart_watchers();
        if let Some(root) = new_root_scan {
            self.start_scan_new_root(root);
            self.reveal_pending_library();
        } else {
            self.start_scan_all(true);
        }
    }

    fn cancel_dialog(self: &Rc<Self>) {
        self.st.borrow_mut().dialog = DialogKind::None;
        self.ui.set_dialog_open(false);
    }

    fn confirm_delete(self: &Rc<Self>) {
        let kind = self.st.borrow().dialog;

        if let DialogKind::DeleteRule(id) = kind {
            let refresh;
            {
                let mut st = self.st.borrow_mut();
                let removed_group = st
                    .settings
                    .rules
                    .iter()
                    .find(|r| r.id == id)
                    .map(|r| r.group.trim().to_string())
                    .unwrap_or_default();
                st.settings.rules.retain(|r| r.id != id);
                prune_rule_groups(&mut st.settings);
                settings::save(&st.settings);
                let mut refresh_any = st.active_rule == Some(id);
                if refresh_any {
                    st.active_rule = None;
                }
                if let Some(active) = st.active_rule_group.clone() {
                    if active == ALL_RULE_GROUP {
                        if st.settings.rules.is_empty() {
                            st.active_rule_group = None;
                        }
                        refresh_any = true;
                    } else if !st
                        .settings
                        .rules
                        .iter()
                        .any(|rule| rule.group.trim() == active)
                    {
                        st.active_rule_group = None;
                        refresh_any = true;
                    } else if active == removed_group {
                        refresh_any = true;
                    }
                }
                if refresh_any {
                    st.card_page = 0;
                    st.search_return_page = None;
                    remember_nav(&mut st);
                }
                refresh = refresh_any;
                st.dialog = DialogKind::None;
            }
            self.ui.set_delete_open(false);
            self.cancel_rule();
            self.rebuild_tree();
            if refresh {
                if self.st.borrow().page == 1 {
                    self.rebuild_cards();
                } else {
                    self.st.borrow_mut().cards_dirty = true;
                }
            }
            return;
        }

        if let DialogKind::DeleteGroup = kind {
            let refresh;
            {
                let mut st = self.st.borrow_mut();
                let group = st
                    .group_edit
                    .clone()
                    .unwrap_or_default()
                    .trim()
                    .to_string();
                let mut removed_group = false;
                for rule in &mut st.settings.rules {
                    if rule.group.trim() == group {
                        rule.group.clear();
                        removed_group = true;
                    }
                }
                if removed_group {
                    prune_rule_groups(&mut st.settings);
                    settings::save(&st.settings);
                }
                let mut refresh_any = false;
                if st.active_rule_group.as_deref() == Some(group.as_str()) {
                    st.active_rule_group = None;
                    refresh_any = true;
                } else if st.active_rule_group.as_deref() == Some(ALL_RULE_GROUP) {
                    refresh_any = true;
                }
                if refresh_any {
                    st.card_page = 0;
                    st.search_return_page = None;
                    remember_nav(&mut st);
                }
                st.group_edit = None;
                st.dialog = DialogKind::None;
                refresh = refresh_any;
            }
            self.ui.set_delete_open(false);
            self.ui.set_group_edit_open(false);
            self.ui.set_group_edit_error(0);
            self.rebuild_tree();
            if refresh {
                if self.st.borrow().page == 1 {
                    self.rebuild_cards();
                } else {
                    self.st.borrow_mut().cards_dirty = true;
                }
            }
            return;
        }

        if let DialogKind::DeleteProxy(i) = kind {
            {
                let mut st = self.st.borrow_mut();
                if i < st.settings.proxies.len() {
                    st.settings.proxies.remove(i);
                    let removed = i + 2;
                    if st.settings.proxy_index == removed {
                        st.settings.proxy_index = 1;
                    } else if st.settings.proxy_index > removed {
                        st.settings.proxy_index -= 1;
                    }
                    st.settings.normalize();
                    crate::settings::save(&st.settings);
                }
                st.dialog = DialogKind::None;
            }
            self.ui.set_delete_open(false);
            self.rebuild_proxies();
            return;
        }

        if let DialogKind::DeleteGame(i) = kind {
            {
                let mut st = self.st.borrow_mut();
                if i < st.settings.games.len() {
                    remember_all_selections(&mut st);
                    let removed = st.settings.games.remove(i);
                    st.settings.selections.remove(&removed.path);
                    st.settings.preset_selections.remove(&removed.path);
                    st.settings.complete_selections.remove(&removed.path);
                    st.settings.complete_preset_selections.remove(&removed.path);
                    st.settings.orphan_selections.remove(&removed.path);
                    st.settings.duplicate_selections.remove(&removed.path);
                    st.settings.sync_deps.remove(&removed.path);
                    if st.settings.game_index > i {
                        st.settings.game_index -= 1;
                    }
                    if st.settings.game_index >= st.settings.games.len() {
                        st.settings.game_index = 0;
                    }
                    st.settings.normalize();
                    st.selection = load_selection(&st.settings);
                    st.preset_selection = load_preset_selection(&st.settings);
                    st.complete_selection = load_complete_selection(&st.settings);
                    st.complete_preset_selection =
                        load_complete_preset_selection(&st.settings);
                    st.orphan_selection = load_orphan_selection(&st.settings);
                    st.duplicate_selection = load_duplicate_selection(&st.settings);
                    st.selection_gen = st.selection_gen.wrapping_add(1);
                    self.selection_changed(&mut st);
                    st.dep_paths = load_dep_paths(&st.settings);
                    crate::settings::save(&st.settings);
                }
                st.dialog = DialogKind::None;
            }
            self.ui.set_delete_open(false);
            self.sync_selection_counts(&self.st.borrow());
            self.rebuild_games();
            self.presets_game_changed();
            if self.st.borrow().page == 1 {
                self.rebuild_tree();
                self.rebuild_cards();
            }
            return;
        }

        let DialogKind::Delete(i) = kind else {
            self.ui.set_delete_open(false);
            return;
        };

        {
            let mut st = self.st.borrow_mut();
            if i < st.libs.len() {
                let lib = st.libs.remove(i);
                let key = path_key(&lib.path);
                st.expanded.remove(&lib.path);
                st.new_libs.remove(&key);
                if st.pending_lib_reveal.as_deref() == Some(key.as_str()) {
                    st.pending_lib_reveal = None;
                }
                if under(&st.selected_dir, &lib.path) {
                    st.selected_dir.clear();
                    st.selection.clear();
                    st.complete_selection.clear();
                    st.orphan_selection.clear();
                    st.duplicate_selection.clear();
                    st.selection_gen = st.selection_gen.wrapping_add(1);
                    forget_sync_dep_paths(&mut st);
                }
                remember_all_selections(&mut st);
                remember_nav(&mut st);
                st.cards_dirty = true;
                library::save(&st.libs);
            }
            st.dialog = DialogKind::None;
        }

        self.ui.set_delete_open(false);
        self.sync_selection_counts(&self.st.borrow());
        self.rebuild_libraries();
        self.restart_watchers();
        self.ensure_selection();
        self.rebuild_tree();
        self.start_scan_all(true);
        if self.st.borrow().page == 1 {
            self.rebuild_cards();
        }
    }
}

fn move_orphan_file(src: &Path, target_dir: &Path) -> Result<PathBuf, String> {
    if !src.is_file() {
        return Err("原文件不存在".into());
    }
    if !target_dir.is_dir() {
        return Err("目标文件夹不存在".into());
    }
    let Some(name) = src.file_name() else {
        return Err("文件名无效".into());
    };
    let parent = src.parent().unwrap_or(Path::new(""));
    if path_key(parent).trim_end_matches('\\')
        == path_key(target_dir).trim_end_matches('\\')
    {
        return Ok(src.to_path_buf());
    }
    let dest = target_dir.join(name);
    if dest.exists() {
        return Err("目标位置已有同名文件".into());
    }
    if std::fs::rename(src, &dest).is_ok() {
        return Ok(dest);
    }
    let stage = target_dir.join(format!(".{}.vvr-move.part", name.to_string_lossy()));
    if let Err(err) = std::fs::copy(src, &stage) {
        let _ = std::fs::remove_file(&stage);
        return Err(format!("复制文件失败：{err}"));
    }
    if dest.exists() {
        let _ = std::fs::remove_file(&stage);
        return Err("目标位置已有同名文件".into());
    }
    if let Err(err) = std::fs::rename(&stage, &dest) {
        let _ = std::fs::remove_file(&stage);
        return Err(format!("保存移动文件失败：{err}"));
    }
    if let Err(err) = std::fs::remove_file(src) {
        let _ = std::fs::remove_file(&dest);
        return Err(format!("删除原文件失败：{err}"));
    }
    Ok(dest)
}

fn open_in_explorer(path: &Path) -> Result<(), String> {
    if !path.is_dir() {
        return Err("目录不存在".into());
    }
    #[cfg(windows)]
    {
        std::process::Command::new("explorer")
            .arg(path)
            .spawn()
            .map(|_| ())
            .map_err(|err| format!("打开资源管理器失败：{err}"))
    }
    #[cfg(not(windows))]
    {
        let _ = path;
        Err("仅支持 Windows".into())
    }
}

/// 用资源管理器的方式启动 `.bat`，并显式设置工作目录。
/// 脚本里的相对路径（例如 `START "VaM" VaM.exe`）依赖工作目录，不能继承 vvr 的目录。
#[cfg(windows)]
fn shell_open(program: &Path, workdir: &Path) -> Result<(), String> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Foundation::GetLastError;
    use windows_sys::Win32::UI::Shell::{
        SEE_MASK_FLAG_NO_UI, SEE_MASK_NOASYNC, SHELLEXECUTEINFOW, ShellExecuteExW,
    };
    use windows_sys::Win32::UI::WindowsAndMessaging::SW_SHOWNORMAL;

    let file: Vec<u16> = program
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let dir: Vec<u16> = workdir
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let verb: Vec<u16> = "open".encode_utf16().chain(std::iter::once(0)).collect();

    let mut info: SHELLEXECUTEINFOW = unsafe { std::mem::zeroed() };
    info.cbSize = std::mem::size_of::<SHELLEXECUTEINFOW>() as u32;
    info.fMask = SEE_MASK_NOASYNC | SEE_MASK_FLAG_NO_UI;
    info.lpVerb = verb.as_ptr();
    info.lpFile = file.as_ptr();
    info.lpDirectory = dir.as_ptr() as *mut u16;
    info.nShow = SW_SHOWNORMAL;
    if unsafe { ShellExecuteExW(&mut info) } == 0 {
        let code = unsafe { GetLastError() };
        return Err(std::io::Error::from_raw_os_error(code as i32).to_string());
    }
    Ok(())
}

#[cfg(not(windows))]
fn shell_open(_program: &Path, _workdir: &Path) -> Result<(), String> {
    Err("仅支持 Windows".into())
}

/// 把库根目录换算成卷名（`C:`）；UNC / 网络路径不参与 USN。
fn volume_of(path: &Path) -> Option<String> {
    let text = path.to_string_lossy();
    let bytes = text.as_bytes();
    if bytes.len() >= 2 && bytes[1] == b':' && bytes[0].is_ascii_alphabetic() {
        Some(text[..2].to_ascii_uppercase())
    } else {
        None
    }
}

/// 启动扫描：能读 USN 的卷只应用日志增量，其余卷才遍历目录。
fn scan_roots(
    roots: Vec<PathBuf>,
    cache: &HashMap<u64, VarPackage>,
    checkpoints: HashMap<String, UsnCheckpoint>,
    force_full: bool,
) -> ScanOutput {
    let root_strs: Vec<String> = roots
        .iter()
        .map(|p| p.to_string_lossy().to_string())
        .collect();
    let mut volumes: Vec<String> = roots.iter().filter_map(|p| volume_of(p)).collect();
    volumes.sort();
    volumes.dedup();

    let mut results = None;
    if !force_full && !volumes.is_empty() && crate::service::usn_ready() {
        let requests: Vec<usn::VolRequest> = volumes
            .iter()
            .map(|v| {
                let cp = checkpoints.get(v);
                usn::VolRequest {
                    volume: v.clone(),
                    journal_id: cp.map(|c| c.journal_id).unwrap_or(0),
                    usn: cp.map(|c| c.usn).unwrap_or(0),
                }
            })
            .collect();
        match crate::service::usn_scan(&root_strs, &requests) {
            Ok(v) => {
                #[cfg(debug_assertions)]
                for r in &v {
                    eprintln!(
                        "usn {}: rebuild={} incomplete={} changes={} journal={} usn={} {}",
                        r.volume, r.rebuild, r.incomplete, r.changes.len(), r.journal_id, r.usn, r.message
                    );
                }
                results = Some(v);
            }
            Err(_e) => {
                #[cfg(debug_assertions)]
                eprintln!("usn scan failed: {_e}");
            }
        }
    }

    let mut map: HashMap<PathBuf, VarPackage> = cache
        .values()
        .filter(|p| roots.iter().any(|r| under(&p.path, r)))
        .map(|p| {
            // 旧版本缓存没有修改时间 / 拼音：这里补齐，避免按时间排序或搜索失效。
            let mut pkg = if p.modified.is_none() {
                var_pkg::inspect_file(&p.path)
            } else {
                p.clone()
            };
            pkg.ensure_pinyin();
            (pkg.path.clone(), pkg)
        })
        .collect();

    let mut ok_volumes: HashSet<String> = HashSet::new();
    let mut new_checkpoints: HashMap<String, UsnCheckpoint> = HashMap::new();

    if let Some(results) = &results {
        for r in results {
            if r.journal_id != 0 {
                new_checkpoints.insert(
                    r.volume.clone(),
                    UsnCheckpoint {
                        journal_id: r.journal_id,
                        usn: r.usn,
                    },
                );
            }
            if !r.rebuild && !r.incomplete && r.changes.len() <= 20_000 {
                apply_usn_changes(&mut map, cache, &r.changes);
                ok_volumes.insert(r.volume.clone());
            }
        }
    }

    for root in &roots {
        // 缓存里这个库是空的（首次运行 / 缓存被删）时不能只信增量：
        // 否则只有「自上次以来变过的那几个包」会显示出来。
        let has_cached = cache.values().any(|p| under(&p.path, root));
        let needs_scan = results.is_none()
            || !has_cached
            || volume_of(root)
                .map(|v| !ok_volumes.contains(&v))
                .unwrap_or(true);
        if !needs_scan || !root.is_dir() {
            continue;
        }
        retain_outside(&mut map, std::slice::from_ref(root));
        for pkg in var_pkg::scan_cached(root, cache) {
            map.insert(pkg.path.clone(), pkg);
        }
    }

    let mut by_path: HashMap<String, VarPackage> = HashMap::new();
    for pkg in map.into_values() {
        by_path.entry(path_key(&pkg.path)).or_insert(pkg);
    }
    let mut packages: Vec<VarPackage> = by_path.into_values().collect();
    packages.sort_by(|a, b| a.path.cmp(&b.path));

    ScanOutput {
        packages,
        usn: results.map(|_| new_checkpoints),
    }
}

fn apply_usn_changes(
    map: &mut HashMap<PathBuf, VarPackage>,
    cache: &HashMap<u64, VarPackage>,
    changes: &[usn::Change],
) {
    let mut removed_files = Vec::new();
    let mut removed_prefixes = Vec::new();
    for change in changes.iter().filter(|c| c.removed) {
        let path = PathBuf::from(&change.path);
        if is_var(&path) {
            removed_files.push(path);
        } else {
            removed_prefixes.push(path);
        }
    }
    remove_paths(map, &removed_files, &removed_prefixes);

    for change in changes.iter().filter(|c| !c.removed) {
        let path = PathBuf::from(&change.path);
        if path.is_dir() {
            retain_outside(map, std::slice::from_ref(&path));
            for pkg in var_pkg::scan_cached(&path, cache) {
                map.insert(pkg.path.clone(), pkg);
            }
        } else if is_var(&path) && path.is_file() {
            let key = var_pkg::cache_key(&path);
            let mut pkg = cache
                .get(&key)
                .filter(|p| p.modified.is_some())
                .cloned()
                .unwrap_or_else(|| var_pkg::inspect_file(&path));
            pkg.ensure_pinyin();
            // 同一个文件可能因为大小写差异以另一个 key 留在缓存里。
            remove_paths(map, std::slice::from_ref(&pkg.path), &[]);
            map.insert(pkg.path.clone(), pkg);
        }
    }
}

fn component_eq(a: &std::ffi::OsStr, b: &std::ffi::OsStr) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        let mut a = a.encode_wide();
        let mut b = b.encode_wide();
        loop {
            match (a.next(), b.next()) {
                (None, None) => return true,
                (Some(x), Some(y)) if x == y => {}
                (Some(x), Some(y)) if x < 128 && y < 128 => {
                    if !(x as u8).eq_ignore_ascii_case(&(y as u8)) {
                        return false;
                    }
                }
                _ => return false,
            }
        }
    }
    #[cfg(not(windows))]
    {
        a == b
    }
}

/// 大小写不敏感的「在目录下」判断（Windows 路径大小写不敏感）。
fn under(path: &Path, root: &Path) -> bool {
    if root.as_os_str().is_empty() {
        return false;
    }
    if path.starts_with(root) {
        return true;
    }
    let mut p = path.components();
    let mut r = root.components();
    loop {
        match r.next() {
            None => return true,
            Some(rc) => match p.next() {
                Some(pc) if component_eq(pc.as_os_str(), rc.as_os_str()) => {}
                _ => return false,
            },
        }
    }
}

/// 大小写不敏感地去掉前缀，返回相对路径。
fn strip_prefix_ci(path: &Path, base: &Path) -> Option<PathBuf> {
    let pcs: Vec<_> = path.components().collect();
    let bcs: Vec<_> = base.components().collect();
    if pcs.len() < bcs.len() {
        return None;
    }
    for (p, b) in pcs.iter().zip(bcs.iter()) {
        if !component_eq(p.as_os_str(), b.as_os_str()) {
            return None;
        }
    }
    let mut out = PathBuf::new();
    for c in &pcs[bcs.len()..] {
        out.push(c.as_os_str());
    }
    Some(out)
}

/// Windows 路径大小写不敏感：比较前统一成小写反斜杠。
fn path_key(path: &Path) -> String {
    path.to_string_lossy()
        .replace('/', "\\")
        .to_lowercase()
}

/// 手动 VAR 路径按当前库包规范成实际路径（大小写/分隔符可能不同）。
fn normalize_path_set(set: HashSet<PathBuf>, all: &[VarPackage]) -> HashSet<PathBuf> {
    if all.is_empty() || set.is_empty() {
        return set;
    }
    let by_key: HashMap<String, PathBuf> = all
        .iter()
        .map(|p| (path_key(&p.path), p.path.clone()))
        .collect();
    set.into_iter()
        .map(|raw| by_key.get(&path_key(&raw)).cloned().unwrap_or(raw))
        .collect()
}

/// 选中的库目录已不存在时退回「全部」，避免选择器停在空目录。
fn validate_var_picker_dir(picker: &mut VarPickerState, roots: &[PathBuf]) {
    if picker.selected_dir.as_os_str().is_empty() {
        return;
    }
    if !roots
        .iter()
        .any(|root| under(&picker.selected_dir, root))
    {
        picker.selected_dir.clear();
        picker.selected_lib = None;
        picker.page = 0;
    }
}

fn preset_kind_rgb(index: usize) -> (u8, u8, u8) {
    match index {
        0 => (236, 72, 153),
        1 => (245, 158, 11),
        2 => (59, 130, 246),
        3 => (139, 92, 246),
        _ => (107, 114, 128),
    }
}

fn starts_with_key(path: &Path, prefix: &Path) -> bool {
    let key = path_key(path);
    let prefix = path_key(prefix);
    key == prefix || key.starts_with(&(prefix.trim_end_matches('\\').to_string() + "\\"))
}

fn retain_outside(map: &mut HashMap<PathBuf, VarPackage>, prefixes: &[PathBuf]) {
    map.retain(|path, _| !prefixes.iter().any(|prefix| starts_with_key(path, prefix)));
}

fn remove_paths(
    map: &mut HashMap<PathBuf, VarPackage>,
    files: &[PathBuf],
    prefixes: &[PathBuf],
) {
    if files.is_empty() && prefixes.is_empty() {
        return;
    }
    let file_keys: HashSet<String> = files.iter().map(|p| path_key(p)).collect();
    let prefix_keys: Vec<String> = prefixes
        .iter()
        .map(|p| path_key(p).trim_end_matches('\\').to_string())
        .collect();
    map.retain(|path, _| {
        let key = path_key(path);
        if file_keys.contains(&key) {
            return false;
        }
        !prefix_keys
            .iter()
            .any(|prefix| key == *prefix || key.starts_with(&(prefix.clone() + "\\")))
    });
}

fn is_var(path: &Path) -> bool {
    path.extension()
        .map(|e| e.eq_ignore_ascii_case("var"))
        .unwrap_or(false)
}

fn is_image(path: &Path) -> bool {
    path.extension()
        .map(|e| {
            matches!(
                e.to_string_lossy().to_ascii_lowercase().as_str(),
                "jpg" | "jpeg" | "png" | "webp" | "bmp"
            )
        })
        .unwrap_or(false)
}

/// 把一批路径变更翻译成「读哪几个包、删哪几个路径、重扫哪几个目录」。
/// 全部在后台线程里做：打开 zip 读 meta.json 可能要几十毫秒。
fn compute_delta(pending: Vec<(PathBuf, bool)>, roots: Vec<PathBuf>) -> DeltaResult {
    // 库可能刚被删掉，后台任务里的旧路径不能再扫回来。
    let pending: Vec<(PathBuf, bool)> = pending
        .into_iter()
        .filter(|(p, _)| roots.iter().any(|r| under(p, r)))
        .collect();
    if pending.len() > 800 {
        return DeltaResult::RescanAll;
    }

    let mut changed = Vec::new();
    let mut removed_files = Vec::new();
    let mut removed_prefixes: Vec<PathBuf> = Vec::new();
    let mut dirs: Vec<PathBuf> = Vec::new();
    let mut seen_vars: HashSet<PathBuf> = HashSet::new();
    let mut seen_prefixes: HashSet<PathBuf> = HashSet::new();

    let mut push_inspect = |path: PathBuf, changed: &mut Vec<VarPackage>| {
        if !seen_vars.insert(path.clone()) {
            return;
        }
        changed.push(var_pkg::inspect_file(&path));
    };

    for (path, removed) in pending {
        if is_var(&path) {
            if removed {
                removed_files.push(path);
            } else if path.is_file() {
                push_inspect(path, &mut changed);
            } else {
                removed_files.push(path);
            }
            continue;
        }

        if is_image(&path) {
            // 同名封面图变了：重新读它旁边的 .var（预览可能从 zip 内切到外挂图）。
            let var = path.with_extension("var");
            if var.is_file() {
                push_inspect(var, &mut changed);
            }
            continue;
        }

        if removed {
            if path.exists() {
                // 改名事件可能先报「旧名删除」，但路径又被别的文件占了。
                continue;
            }
            if seen_prefixes.insert(path.clone()) {
                removed_prefixes.push(path);
            }
            continue;
        }

        if path.is_dir() {
            dirs.push(path);
        }
    }

    // 只保留最外层目录：复制一整棵树时不要对每个子目录各扫一遍。
    dirs.sort_by_key(|p| p.components().count());
    let mut scanned = Vec::new();
    for dir in dirs {
        if scanned.iter().any(|(kept, _): &(PathBuf, Vec<VarPackage>)| under(&dir, kept)) {
            continue;
        }
        let list = var_pkg::scan(&dir);
        scanned.push((dir, list));
    }
    if changed.len() > 400 {
        return DeltaResult::RescanAll;
    }

    DeltaResult::Patch(DeltaPatch {
        removed_files,
        removed_prefixes,
        scanned,
        changed,
    })
}


fn prune_duplicate_dialog_paths(st: &mut State, known: &HashSet<String>) {
    for g in &mut st.duplicate.groups {
        g.paths.retain(|p| known.contains(&path_key(p)));
    }
    st.duplicate.groups.retain(|g| g.paths.len() > 1);
    st.duplicate.duplicate_keys.retain(|k| known.contains(k));
    st.duplicate.selection.retain(|p| known.contains(&path_key(p)));
    st.duplicate.base_selection.retain(|p| known.contains(&path_key(p)));
    st.duplicate.scan_scope.retain(|p| known.contains(&path_key(p)));
    st.duplicate.visible_groups.clear();
}

fn duplicate_visible_key_set(d: &DuplicateState) -> HashSet<String> {
    let mut keys = HashSet::new();
    for &gi in &d.visible_groups {
        let Some(g) = d.groups.get(gi) else { continue };
        for p in &g.paths {
            let key = path_key(p);
            if d.duplicate_keys.contains(&key) {
                keys.insert(key);
            }
        }
    }
    keys
}

fn duplicate_tree_library_root(st: &State, mut index: usize) -> Option<usize> {
    loop {
        let row = st.duplicate_tree.row_data(index)?;
        if row.depth == 0 {
            let path = Path::new(row.path.as_str());
            return st
                .libs
                .iter()
                .position(|lib| path_key(&lib.path) == path_key(path));
        }
        index = index.checked_sub(1)?;
    }
}

fn path_display_parts(path: &Path) -> Vec<String> {
    let mut parts = Vec::new();
    for c in path.components() {
        let text = c.as_os_str().to_string_lossy().to_string();
        if matches!(c, std::path::Component::RootDir) || text.is_empty() {
            continue;
        }
        parts.push(text);
    }
    if parts.is_empty() {
        parts.push(path.display().to_string());
    }
    parts
}

fn unique_path_labels(paths: &[PathBuf]) -> Vec<String> {
    let all_parts: Vec<Vec<String>> = paths
        .iter()
        .map(|p| path_display_parts(p))
        .collect();
    let mut depth: Vec<usize> = vec![1; paths.len()];
    let labels_for = |parts: &[String], depth: usize| -> String {
        let start = parts.len().saturating_sub(depth);
        parts[start..].join("/")
    };
    loop {
        let labels: Vec<String> = all_parts
            .iter()
            .enumerate()
            .map(|(i, parts)| labels_for(parts, depth[i]))
            .collect();
        let mut counts: HashMap<String, usize> = HashMap::new();
        for label in &labels {
            *counts.entry(label.clone()).or_default() += 1;
        }
        let mut changed = false;
        for i in 0..paths.len() {
            if counts[&labels[i]] > 1 && depth[i] < all_parts[i].len() {
                depth[i] += 1;
                changed = true;
            }
        }
        if !changed {
            return labels;
        }
    }
}

fn duplicate_filter_order_key(libs: &[Library], path: &Path) -> (usize, Vec<String>) {
    let lib_idx = libs
        .iter()
        .position(|lib| !lib.path.as_os_str().is_empty() && under(path, &lib.path))
        .unwrap_or(usize::MAX);
    let rel = libs
        .get(lib_idx)
        .and_then(|lib| strip_prefix_ci(path, &lib.path))
        .unwrap_or_else(|| path.to_path_buf());
    let mut parts: Vec<String> = path_display_parts(&rel)
        .into_iter()
        .map(|part| part.to_lowercase())
        .collect();
    if lib_idx == usize::MAX {
        parts = path_display_parts(path)
            .into_iter()
            .map(|part| part.to_lowercase())
            .collect();
    }
    (lib_idx, parts)
}

fn duplicate_group_modified(
    g: &duplicate::DuplicateGroup,
    all: &[VarPackage],
    by_key: &HashMap<String, usize>,
) -> Option<std::time::SystemTime> {
    g.paths
        .iter()
        .filter_map(|p| by_key.get(&path_key(p)).and_then(|&i| all[i].modified))
        .max()
}

fn duplicate_modified_cmp(
    a: Option<std::time::SystemTime>,
    b: Option<std::time::SystemTime>,
) -> std::cmp::Ordering {
    match (a, b) {
        (Some(a), Some(b)) => a.cmp(&b),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    }
}


fn duplicate_sidebar_path_color() -> slint::Color {
    slint::Color::from_rgb_u8(0x9b, 0x7b, 0xff)
}

fn duplicate_default_path_color() -> slint::Color {
    slint::Color::from_rgb_u8(0x9a, 0x9a, 0xa6)
}

fn duplicate_filter_color(index: usize) -> slint::Color {
    const COLORS: [(u8, u8, u8); 5] = [
        (0x79, 0xc7, 0x8d),
        (0x79, 0xb8, 0xe8),
        (0x4c, 0xc9, 0xf0),
        (0x64, 0xd8, 0xcb),
        (0xa3, 0xd9, 0x77),
    ];
    let (r, g, b) = COLORS[index % COLORS.len()];
    slint::Color::from_rgb_u8(r, g, b)
}

fn kind_badge_est_width(kind: var_pkg::VarKind) -> f32 {
    match kind {
        var_pkg::VarKind::Scene => 40.0,
        var_pkg::VarKind::Look => 39.0,
        var_pkg::VarKind::Hair => 40.0,
        var_pkg::VarKind::Clothing => 59.0,
        var_pkg::VarKind::Appearance => 71.0,
        var_pkg::VarKind::Asset => 40.0,
        var_pkg::VarKind::Plugin => 46.0,
        var_pkg::VarKind::Other => 40.0,
        var_pkg::VarKind::Broken => 53.0,
    }
}

fn est_text_width(s: &str) -> f32 {
    s.chars()
        .map(|c| if (c as u32) < 0x2e80 { 6.1 } else { 12.2 })
        .sum()
}

fn format_local_time(time: Option<std::time::SystemTime>) -> String {
    let Some(time) = time else {
        return String::new();
    };
    let Ok(duration) = time.duration_since(std::time::UNIX_EPOCH) else {
        return String::new();
    };
    let total = duration.as_secs();
    let days = (total / 86_400) as i64;
    let secs_of_day = total % 86_400;
    let (year, month, day) = civil_from_days(days);
    let (year, month, day, hour, minute) = {
        #[cfg(windows)]
        {
            use windows_sys::Win32::Foundation::SYSTEMTIME;
            use windows_sys::Win32::System::Time::SystemTimeToTzSpecificLocalTime;
            let utc = SYSTEMTIME {
                wYear: year as u16,
                wMonth: month as u16,
                wDayOfWeek: 0,
                wDay: day as u16,
                wHour: (secs_of_day / 3600) as u16,
                wMinute: ((secs_of_day % 3600) / 60) as u16,
                wSecond: (secs_of_day % 60) as u16,
                wMilliseconds: 0,
            };
            let mut local = SYSTEMTIME {
                wYear: 0,
                wMonth: 0,
                wDayOfWeek: 0,
                wDay: 0,
                wHour: 0,
                wMinute: 0,
                wSecond: 0,
                wMilliseconds: 0,
            };
            let ok = unsafe {
                SystemTimeToTzSpecificLocalTime(std::ptr::null(), &utc, &mut local)
            };
            if ok != 0 {
                (
                    local.wYear as i64,
                    local.wMonth as u32,
                    local.wDay as u32,
                    local.wHour as u64,
                    local.wMinute as u64,
                )
            } else {
                (
                    year,
                    month,
                    day,
                    secs_of_day / 3600,
                    (secs_of_day % 3600) / 60,
                )
            }
        }
        #[cfg(not(windows))]
        {
            (
                year,
                month,
                day,
                secs_of_day / 3600,
                (secs_of_day % 3600) / 60,
            )
        }
    };
    format!(
        "{:04}-{:02}-{:02} {:02}:{:02}",
        year, month, day, hour, minute
    )
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn version_text(version: &str) -> String {
    if version.is_empty() {
        String::new()
    } else {
        format!("v{version}")
    }
}

/// 库卡片顺序：修改时间最新在前，同一时间按包名/作者/版本/路径兜底。
fn card_order(a: &VarPackage, b: &VarPackage) -> std::cmp::Ordering {
    crate::sort::modified_desc(a.modified, b.modified)
        .then_with(|| crate::sort::natural_cmp(&a.package, &b.package))
        .then_with(|| crate::sort::natural_cmp(&a.creator, &b.creator))
        .then_with(|| a.version.cmp(&b.version))
        .then_with(|| a.path.cmp(&b.path))
}

/// 搜索命中片段 → Slint 文本段；命中段统一显示粉色。
fn text_parts(parts: &[(String, bool)]) -> ModelRc<TextPart> {
    let rows: Vec<TextPart> = parts
        .iter()
        .map(|(text, hit)| TextPart {
            text: text.clone().into(),
            hl: if *hit { 1 } else { 0 },
        })
        .collect();
    ModelRc::from(Rc::new(VecModel::from(rows)))
}

/// 名称条浮层的逐行分段：作者普通紫、名称普通白、搜索命中粉。
fn build_tip_lines(
    creator: &str,
    name: &str,
    creator_parts: &[(String, bool)],
    name_parts: &[(String, bool)],
    preset: bool,
    dot_hit: bool,
) -> (ModelRc<TipLine>, String) {
    let mut parts: Vec<(String, u8)> = Vec::new();
    if !preset {
        if creator_parts.is_empty() {
            if !creator.is_empty() {
                parts.push((creator.to_string(), 2));
            }
        } else {
            for (text, hit) in creator_parts {
                parts.push((text.clone(), if *hit { 1 } else { 2 }));
            }
        }
        parts.push((".".to_string(), if dot_hit { 1 } else { 2 }));
    }
    if name_parts.is_empty() {
        if !name.is_empty() {
            parts.push((name.to_string(), 0));
        }
    } else {
        for (text, hit) in name_parts {
            parts.push((text.clone(), if *hit { 1 } else { 0 }));
        }
    }

    const BUDGET: f32 = 300.0;
    let chars: Vec<(char, u8)> = parts
        .iter()
        .flat_map(|(text, hl)| text.chars().map(move |c| (c, *hl)))
        .collect();
    if chars.is_empty() {
        return (Default::default(), String::new());
    }

    let breakable = |c: char| -> bool {
        if c.is_ascii() {
            matches!(
                c,
                ' ' | '\t'
                    | '-'
                    | '_'
                    | '/'
                    | '\\'
                    | ','
                    | ';'
                    | ')'
                    | ']'
                    | '}'
                    | '+'
                    | '&'
                    | '='
                    | '~'
                    | '|'
            )
        } else {
            true
        }
    };
    let char_w = |c: char| -> f32 {
        if c.is_ascii() {
            if c == ' ' { 3.2 } else { 6.8 }
        } else {
            12.0
        }
    };

    let mut ranges: Vec<(usize, usize)> = Vec::new();
    let mut i = 0usize;
    while i < chars.len() {
        let mut used = 0.0f32;
        let mut j = 0usize;
        let mut last_break = 0usize;
        while i + j < chars.len() {
            let c = chars[i + j].0;
            if j > 0 && used + char_w(c) > BUDGET {
                break;
            }
            used += char_w(c);
            j += 1;
            if breakable(c) {
                last_break = j;
            }
        }
        let rest_fits = i + j >= chars.len();
        let take = if rest_fits {
            j
        } else if last_break > 0 {
            last_break
        } else {
            j.max(1)
        };
        let mut end = (i + take).min(chars.len());
        while end > i && chars[end - 1].0.is_whitespace() {
            end -= 1;
        }
        if end > i {
            ranges.push((i, end));
        }
        i += take;
        while i < chars.len() && chars[i].0.is_whitespace() {
            i += 1;
        }
    }

    let mut lines = Vec::new();
    let mut measure = String::new();
    let mut max_w = 0.0f32;
    for (start, end) in ranges {
        let mut grouped: Vec<(String, i32)> = Vec::new();
        let mut width = 0.0f32;
        for &(c, hl) in &chars[start..end] {
            width += char_w(c);
            match grouped.last_mut() {
                Some((text, part_hl)) if *part_hl == hl as i32 => text.push(c),
                _ => grouped.push((c.to_string(), hl as i32)),
            }
        }
        if width > max_w {
            max_w = width;
            measure = chars[start..end].iter().map(|(c, _)| *c).collect();
        }
        let row: Vec<TextPart> = grouped
            .into_iter()
            .map(|(text, hl)| TextPart {
                text: text.into(),
                hl,
            })
            .collect();
        lines.push(TipLine {
            parts: ModelRc::from(Rc::new(VecModel::from(row))),
        });
    }
    (
        ModelRc::from(Rc::new(VecModel::from(lines))),
        measure,
    )
}

/// 搜索词：空格和 `.` 都当分隔符；`作者.包名` 或末尾多打的点都能正常搜。
fn search_terms(text: &str) -> Vec<String> {
    text.split(|c: char| c.is_whitespace() || c == '.')
        .filter(|part| !part.is_empty())
        .map(|part| part.to_string())
        .collect()
}

/// 查询里带 `.` 时，把文本里的点也标成命中（和分隔符点保持一致）。
fn mark_dot_hits(parts: &[(String, bool)], query: &str) -> Vec<(String, bool)> {
    if !query.contains('.') {
        return parts.to_vec();
    }
    let mut out = Vec::new();
    for (text, hit) in parts {
        let mut cur = String::new();
        for ch in text.chars() {
            if ch == '.' {
                if !cur.is_empty() {
                    out.push((std::mem::take(&mut cur), *hit));
                }
                out.push((".".to_string(), true));
            } else {
                cur.push(ch);
            }
        }
        if !cur.is_empty() {
            out.push((cur, *hit));
        }
    }
    out
}

/// 规则命中：多条条件取并集；名称条件复用搜索框的匹配（作者 + 包名，忽略大小写）。
fn rule_matches(rule: &settings::PackageRule, p: &VarPackage) -> bool {
    if !rule.manual_vars.is_empty() {
        let key = path_key(&p.path);
        if rule
            .manual_vars
            .iter()
            .any(|path| path_key(Path::new(path)) == key)
        {
            return true;
        }
    }
    rule.conditions.iter().any(|cond| match cond.kind {
        0 => {
            let terms = search_terms(&cond.value);
            if package_search_score(p, &terms).is_some() {
                return true;
            }
            // 名称规则也匹配“作者.包名”整串，包含跨作者/包名边界的情况。
            format!("{}.{}", p.creator, p.package)
                .to_lowercase()
                .contains(&cond.value.to_lowercase())
        }
        _ => under(&p.path, Path::new(&cond.value)),
    })
}

/// 规则分区里的一条规则行；depth 0 = 未分组，1 = 组内。
fn rule_tree_row(st: &State, rule: &settings::PackageRule, depth: i32) -> TreeRow {
    let matched = rule_paths(st, rule);
    let count = matched.len() as i32;
    let selected_count = matched
        .iter()
        .filter(|p| mode_vars(st).contains(*p))
        .count() as i32;
    let check_state = if selected_count == 0 {
        0
    } else if selected_count >= count {
        1
    } else {
        2
    };
    TreeRow {
        label: rule.name.clone().into(),
        path: format!("rule:{}", rule.id).into(),
        depth,
        has_children: false,
        expanded: false,
        selected: st.active_rule == Some(rule.id),
        header: false,
        preset: false,
        rule: true,
        rule_group: false,
        ancestor: false,
        check_disabled: false,
        fresh: false,
        count,
        selected_count,
        check_state,
    }
}

/// 一条规则命中的库包路径。
fn rule_paths(st: &State, rule: &settings::PackageRule) -> Vec<PathBuf> {
    st.all
        .iter()
        .filter(|p| rule_matches(rule, p))
        .map(|p| p.path.clone())
        .collect()
}

/// 所有规则命中包的并集。
fn rules_union_paths(st: &State) -> Vec<PathBuf> {
    st.all
        .iter()
        .filter(|p| st.settings.rules.iter().any(|rule| rule_matches(rule, p)))
        .map(|p| p.path.clone())
        .collect()
}

/// 某分组内所有规则命中包的并集。
fn rule_group_paths(st: &State, group: &str) -> Vec<PathBuf> {
    st.all
        .iter()
        .filter(|p| {
            st.settings
                .rules
                .iter()
                .any(|rule| rule.group.trim() == group && rule_matches(rule, p))
        })
        .map(|p| p.path.clone())
        .collect()
}

/// 规则分组下拉里已有的分组：按首次出现顺序，区分大小写。
fn rule_group_options(st: &State) -> Vec<slint::SharedString> {
    let mut options: Vec<slint::SharedString> = Vec::new();
    for rule in &st.settings.rules {
        let group = rule.group.trim();
        if group.is_empty() || options.iter().any(|opt| opt.as_str() == group) {
            continue;
        }
        options.push(group.into());
    }
    options
}

/// 组被删空/改名后，清掉它留下的折叠记录，避免同名新组继承旧状态。
fn prune_rule_groups(settings: &mut settings::Settings) {
    let mut groups: Vec<String> = Vec::new();
    for rule in &settings.rules {
        let group = rule.group.trim();
        if !group.is_empty() && !groups.iter().any(|g| g == group) {
            groups.push(group.to_string());
        }
    }
    let mut collapsed: Vec<String> = Vec::new();
    for name in &settings.rule_groups_collapsed {
        let name = name.trim();
        if !name.is_empty()
            && groups.iter().any(|g| g == name)
            && !collapsed.iter().any(|c| c == name)
        {
            collapsed.push(name.to_string());
        }
    }
    settings.rule_groups_collapsed = collapsed;
}

/// 包的搜索分：按文件名解析出的名称和作者各自算分，取较高的一档。
fn package_search_score(p: &VarPackage, terms: &[String]) -> Option<u16> {
    let first = terms.first()?;
    if terms.len() == 1 {
        let name = crate::search::score_ranked(&p.package, &p.pinyin, first, false);
        let creator =
            crate::search::score_ranked(&p.creator, &p.creator_pinyin, first, false);
        return name.max(creator);
    }
    let mut worst = u16::MAX;
    for word in terms {
        let name = crate::search::score_ranked(&p.package, &p.pinyin, word, false);
        let creator = crate::search::score_ranked(&p.creator, &p.creator_pinyin, word, false);
        let tier = name.max(creator)?;
        worst = worst.min(tier);
    }
    Some(worst)
}

const SEARCH_VIEW_KEY: &str = "search";
const ALL_LIBS: &str = "all:libs";
const ALL_PRESETS: &str = "all:presets";
const ALL_RULES: &str = "all:rules";
/// `active_rule_group` 里的虚拟「全部规则」页标记；用 NUL 前缀避免和真实分组重名。
const ALL_RULE_GROUP: &str = "\u{0}all:rules";

/// 封面选择器按当前目录区分滚动位置。
fn cover_scroll_key(st: &State) -> Option<String> {
    (!st.cover.selected_dir.as_os_str().is_empty())
        .then(|| path_key(&st.cover.selected_dir))
}

fn orphan_view_key(d: &OrphanState) -> String {
    if !search_terms(&d.search).is_empty() {
        format!("search:{}", d.search)
    } else if d.selected_dir.as_os_str().is_empty() {
        ALL_LIBS.to_string()
    } else {
        d.selected_dir.to_string_lossy().to_string()
    }
}

fn duplicate_view_key(d: &DuplicateState) -> String {
    let base = if !search_terms(&d.search).is_empty() {
        format!("search:{}", d.search)
    } else if d.selected_dir.as_os_str().is_empty() {
        ALL_LIBS.to_string()
    } else {
        d.selected_dir.to_string_lossy().to_string()
    };
    if d.path_filter.is_empty() {
        base
    } else {
        let mut keys: Vec<String> = d.path_filter.keys().cloned().collect();
        keys.sort();
        format!("{base}|filter:{}", keys.join(","))
    }
}

fn var_picker_view_key(picker: &VarPickerState) -> String {
    if !search_terms(&picker.search).is_empty() {
        format!("search:{}", picker.search)
    } else if picker.selected_dir.as_os_str().is_empty() {
        ALL_LIBS.to_string()
    } else {
        picker.selected_dir.to_string_lossy().to_string()
    }
}

fn save_cards_page(st: &mut State) {
    if let Some(key) = cards_view_key(st) {
        st.card_page_memo.insert(key, st.card_page);
    }
}

fn restore_cards_page(st: &mut State) {
    let page = cards_view_key(st)
        .and_then(|key| st.card_page_memo.get(&key).copied())
        .unwrap_or(0);
    st.card_page = page;
}

/// 当前卡片视图的稳定键：搜索、预设分类或库目录。
fn cards_view_key(st: &State) -> Option<String> {
    if st.search_active {
        return Some(SEARCH_VIEW_KEY.to_string());
    }
    if let Some(group) = &st.active_rule_group {
        if group == ALL_RULE_GROUP {
            return Some("rule-all".to_string());
        }
        return Some(format!("rule-group:{group}"));
    }
    if let Some(id) = st.active_rule {
        return Some(format!("rule:{id}"));
    }
    if let Some(cat) = &st.preset_cat {
        return Some(format!("preset:{cat}"));
    }
    if st.selected_dir.as_os_str().is_empty() {
        Some(ALL_LIBS.to_string())
    } else {
        Some(st.selected_dir.to_string_lossy().to_string())
    }
}

/// 离开当前视图前，把 Slint 里的滚动偏移存进内存（只在预览页有效）。
fn save_cards_scroll(ui: &MainWindow, st: &mut State) {
    if st.page != 1 {
        return;
    }
    let Some(key) = cards_view_key(st) else {
        return;
    };
    let y = match &st.pending_scroll {
        Some(p) if p.key == key && p.page == st.card_page => p.y,
        _ => ui.get_cards_scroll_pos().max(0.0),
    };
    st.scroll_memo.insert((key, st.card_page), y.max(0.0));
}

/// 预览侧栏每行的内容坐标（顶 y、行高），几何来自界面布局属性。
fn tree_row_metrics(ui: &MainWindow, st: &State) -> Vec<(f32, f32)> {
    let n = st.tree.row_count();
    let mut out = Vec::with_capacity(n);
    let height = ui.get_tree_row_height();
    let step = height + ui.get_tree_row_gap();
    let mut y = ui.get_tree_pad_top();
    for _ in 0..n {
        out.push((y, height));
        y += step;
    }
    out
}

/// 当前模型里的分区标题行下标（按视觉顺序）。
fn tree_header_rows(st: &State) -> Vec<usize> {
    (0..st.tree.row_count())
        .filter(|i| st.tree.row_data(*i).is_some_and(|row| row.header))
        .collect()
}

/// 分区落点：按「分区中心」判。返回应插入到其余分区里的槽位。
fn header_drop_slot(
    metrics: &[(f32, f32)],
    members: &[usize],
    from: usize,
    pointer_y: f32,
    gap: f32,
) -> usize {
    let list_end = metrics
        .last()
        .map(|(top, height)| top + height + gap)
        .unwrap_or(0.0);
    block_drop_slot(metrics, members, from, pointer_y, list_end)
}

/// 规则分组落点：只比较分组标题，最后一个分组的底部止于规则分区末尾。
fn rule_group_drop_slot(
    metrics: &[(f32, f32)],
    members: &[usize],
    from: usize,
    pointer_y: f32,
    section_end: usize,
    gap: f32,
) -> usize {
    let list_end = metrics
        .get(section_end)
        .map(|(top, _)| *top)
        .unwrap_or_else(|| {
            metrics
                .last()
                .map(|(top, height)| top + height + gap)
                .unwrap_or(0.0)
        });
    block_drop_slot(metrics, members, from, pointer_y, list_end)
}

fn block_drop_slot(
    metrics: &[(f32, f32)],
    members: &[usize],
    from: usize,
    pointer_y: f32,
    list_end: f32,
) -> usize {
    let section_end = |start: usize| -> f32 {
        members
            .iter()
            .copied()
            .find(|i| *i > start)
            .map(|next| metrics[next].0)
            .unwrap_or(list_end)
    };
    let drag_slot = members.iter().position(|i| *i == from).unwrap_or(0);
    let remaining: Vec<usize> = members
        .iter()
        .enumerate()
        .filter(|(slot, _)| *slot != drag_slot)
        .map(|(_, i)| *i)
        .collect();
    remaining
        .iter()
        .filter(|start| {
            let top = metrics[**start].0;
            top + (section_end(**start) - top) / 2.0 < pointer_y
        })
        .count()
}

fn rule_row_id(row: &TreeRow) -> Option<u64> {
    row.path.strip_prefix("rule:").and_then(|id| id.parse().ok())
}

/// 规则在树里的完整显示顺序：无分组在前，然后按分组首次出现顺序。
fn rule_display_order(st: &State) -> Vec<(u64, String)> {
    let mut out = Vec::new();
    for rule in &st.settings.rules {
        if rule.group.trim().is_empty() {
            out.push((rule.id, String::new()));
        }
    }
    let mut groups: Vec<String> = Vec::new();
    for rule in &st.settings.rules {
        let group = rule.group.trim();
        if !group.is_empty() && !groups.iter().any(|g| g == group) {
            groups.push(group.to_string());
        }
    }
    for group in groups {
        for rule in &st.settings.rules {
            if rule.group.trim() == group {
                out.push((rule.id, group.clone()));
            }
        }
    }
    out
}

fn move_rule_entry(
    display: &[(u64, String)],
    id: u64,
    target_group: &str,
    insert: usize,
) -> Vec<(u64, String)> {
    let Some(source_pos) = display.iter().position(|(rule_id, _)| *rule_id == id) else {
        return display.to_vec();
    };
    let mut ordered = display.to_vec();
    ordered.remove(source_pos);
    let mut insert = insert;
    if source_pos < insert {
        insert -= 1;
    }
    let insert = insert.min(ordered.len());
    ordered.insert(insert, (id, target_group.to_string()));
    ordered
}

fn display_group_bounds(display: &[(u64, String)], group: &str) -> (usize, usize) {
    let start = display
        .iter()
        .position(|(_, g)| g == group)
        .unwrap_or(0);
    let end = display
        .iter()
        .rposition(|(_, g)| g == group)
        .map(|i| i + 1)
        .unwrap_or(start);
    (start, end)
}

/// 规则拖动落点：返回让位槽位、目标分组，以及完整规则顺序里的插入下标。
fn rule_drop_target(
    st: &State,
    metrics: &[(f32, f32)],
    display: &[(u64, String)],
    from_row: usize,
    pointer_y: f32,
    gap: f32,
) -> Option<RuleDrop> {
    let row_count = st.tree.row_count();
    let header = (0..row_count).find(|i| {
        st.tree
            .row_data(*i)
            .is_some_and(|row| row.header && row.path == "header:rules")
    })?;
    let section_end = (header + 1..row_count)
        .find(|i| st.tree.row_data(*i).is_some_and(|row| row.header))
        .unwrap_or(row_count);
    let all_row = (header + 1..section_end)
        .find(|i| st.tree.row_data(*i).is_some_and(|row| row.path == ALL_RULES))
        .unwrap_or(header + 1);
    if !(all_row + 1..section_end)
        .any(|i| st.tree.row_data(i).is_some_and(|row| row.rule))
    {
        return None;
    }
    let top_row = all_row + 1;
    if display.is_empty() || from_row >= row_count {
        return None;
    }
    let top = metrics.get(top_row)?.0;
    let top_drop = || RuleDrop {
        row: top_row,
        section_end,
        group: String::new(),
        index: 0,
    };
    if pointer_y < top {
        return Some(top_drop());
    }
    let section_bottom = metrics
        .get(section_end)
        .map(|(top, _)| *top)
        .unwrap_or_else(|| {
            metrics
                .last()
                .map(|(top, height)| top + height + gap)
                .unwrap_or(pointer_y)
        });
    if pointer_y >= section_bottom {
        let group = (all_row..section_end)
            .rev()
            .find_map(|i| {
                let row = st.tree.row_data(i)?;
                row.rule_group
                    .then(|| row.path.strip_prefix("rule-group:").map(str::to_string))
                    .flatten()
            })
            .unwrap_or_default();
        return Some(RuleDrop {
            row: section_end,
            section_end,
            group,
            index: display.len(),
        });
    }
    for i in all_row..section_end {
        let (top, height) = *metrics.get(i)?;
        if pointer_y >= top + height + gap {
            continue;
        }
        let row = st.tree.row_data(i)?;
        if row.path == ALL_RULES {
            return Some(top_drop());
        }
        if row.rule_group {
            let group = row.path.strip_prefix("rule-group:")?.to_string();
            let (start, end) = display_group_bounds(display, &group);
            if row.expanded && pointer_y < top + height / 2.0 {
                let prev_group = if start == 0 {
                    String::new()
                } else {
                    display[start - 1].1.clone()
                };
                return Some(RuleDrop {
                    row: i,
                    section_end,
                    group: prev_group,
                    index: start,
                });
            }
            let index = if row.expanded { start } else { end };
            return Some(RuleDrop {
                row: i + 1,
                section_end,
                group,
                index,
            });
        }
        if row.rule {
            let id = rule_row_id(&row)?;
            let pos = display.iter().position(|(rule_id, _)| *rule_id == id)?;
            let before = pointer_y < top + height / 2.0;
            return Some(RuleDrop {
                row: if before { i } else { i + 1 },
                section_end,
                group: display[pos].1.clone(),
                index: if before { pos } else { pos + 1 },
            });
        }
    }
    None
}

fn rule_drag_slides(
    metrics: &[(f32, f32)],
    from: usize,
    target: usize,
    section_end: usize,
    gap: f32,
) -> Vec<f32> {
    let mut out = vec![0.0_f32; metrics.len()];
    if from >= out.len() || target == from || target == from + 1 {
        return out;
    }
    let step = metrics
        .first()
        .map(|(_, height)| *height + gap)
        .unwrap_or(0.0);
    let end = section_end.min(out.len());
    if target > from {
        for slot in out.iter_mut().take(target.min(end)).skip(from + 1) {
            *slot = -step;
        }
    } else {
        for slot in out.iter_mut().take(from.min(end)).skip(target) {
            *slot = step;
        }
    }
    out
}

/// 组内让位偏移表（下标 = 模型行下标）。被拖行跟手，不在这里。
fn tree_group_slides(
    metrics: &[(f32, f32)],
    members: &[usize],
    tops: &[f32],
    from_pos: usize,
    slot: usize,
    n_rows: usize,
    gap: f32,
) -> Vec<f32> {
    let mut out = vec![0.0_f32; n_rows];
    let m = members.len();
    if m == 0 || from_pos >= m || tops.len() != m {
        return out;
    }
    let block_h = |p: usize| -> f32 {
        let start = members[p];
        let end = if p + 1 < m { members[p + 1] } else { n_rows };
        let start_top = metrics.get(start).map(|(t, _)| *t).unwrap_or(0.0);
        let mut bottom = start_top;
        for r in start..end {
            if let Some(&(t, h)) = metrics.get(r) {
                bottom = bottom.max(t + h);
            }
        }
        (bottom - start_top).max(0.0) + gap
    };
    let mut order: Vec<usize> = (0..m).filter(|p| *p != from_pos).collect();
    order.insert(slot.min(order.len()), from_pos);
    let mut y = tops.first().copied().unwrap_or(0.0);
    let mut final_top = vec![0.0_f32; m];
    for p in &order {
        final_top[*p] = y;
        y += block_h(*p);
    }
    for p in 0..m {
        if p != from_pos {
            out[members[p]] = final_top[p] - tops[p];
        }
    }
    let mut owner: Option<usize> = None;
    for r in 0..n_rows {
        if members.contains(&r) {
            owner = Some(r);
        } else if let Some(h) = owner {
            out[r] = out[h];
        }
    }
    out
}

#[derive(Clone, Copy)]
struct RootMark {
    scanning: bool,
    fresh: bool,
}

struct TreeCtx<'a> {
    all: &'a [VarPackage],
    expanded: &'a HashSet<PathBuf>,
    selected: &'a Path,
    selected_lib: Option<usize>,
    select_within_lib: bool,
    selection: &'a HashSet<PathBuf>,
    allowed: Option<&'a HashSet<String>>,
    count_allowed: Option<&'a HashSet<String>>,
    hide_empty: bool,
}

impl TreeCtx<'_> {
    fn allows(&self, p: &VarPackage) -> bool {
        self.allowed
            .is_none_or(|allowed| allowed.contains(&path_key(&p.path)))
    }

    fn counts(&self, p: &VarPackage) -> bool {
        self.count_allowed
            .is_none_or(|allowed| allowed.contains(&path_key(&p.path)))
    }
}

fn flatten_tree(
    dir: &Path,
    depth: usize,
    label: &str,
    lib_index: usize,
    mark: RootMark,
    ctx: &TreeCtx<'_>,
    rows: &mut Vec<TreeRow>,
) {
    let base_total = ctx
        .all
        .iter()
        .filter(|p| ctx.allows(p) && under(&p.path, dir))
        .count();
    if ctx.hide_empty && base_total == 0 {
        return;
    }
    let children = child_dirs_filtered(ctx.all, dir, ctx.allowed);
    let total = ctx
        .all
        .iter()
        .filter(|p| ctx.allows(p) && ctx.counts(p) && under(&p.path, dir))
        .count();
    let selected_count = ctx
        .all
        .iter()
        .filter(|p| {
            ctx.allows(p)
                && ctx.counts(p)
                && under(&p.path, dir)
                && ctx.selection.contains(&p.path)
        })
        .count();
    let check_state = if selected_count == 0 {
        0
    } else if selected_count >= total {
        1
    } else {
        2
    };

    let in_selected_lib = !ctx.select_within_lib || ctx.selected_lib == Some(lib_index);
    let is_selected = in_selected_lib && dir == ctx.selected;
    rows.push(TreeRow {
        label: label.into(),
        path: dir.display().to_string().into(),
        depth: depth as i32,
        has_children: !children.is_empty(),
        expanded: ctx.expanded.contains(dir),
        selected: is_selected,
        header: false,
        preset: false,
        rule: false,
        rule_group: false,
        ancestor: in_selected_lib
            && !is_selected
            && dir != ctx.selected
            && !ctx.selected.as_os_str().is_empty()
            && under(ctx.selected, dir),
        check_disabled: false,
        count: if mark.scanning && total == 0 { -1 } else { total as i32 },
        fresh: depth == 0 && mark.fresh,
        selected_count: selected_count as i32,
        check_state,
    });

    if !ctx.expanded.contains(dir) {
        return;
    }
    for child in children {
        let child_label = child
            .file_name()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_default();
        flatten_tree(
            &child,
            depth + 1,
            &child_label,
            lib_index,
            RootMark { scanning: false, fresh: false },
            ctx,
            rows,
        );
    }
}

fn child_dirs(all: &[VarPackage], dir: &Path) -> Vec<PathBuf> {
    child_dirs_filtered(all, dir, None)
}

fn child_dirs_filtered(
    all: &[VarPackage],
    dir: &Path,
    allowed: Option<&HashSet<String>>,
) -> Vec<PathBuf> {
    let mut set = BTreeSet::new();
    for p in all {
        if allowed.is_some_and(|allowed| !allowed.contains(&path_key(&p.path))) {
            continue;
        }
        if let Some(rel) = strip_prefix_ci(&p.path, dir) {
            let mut it = rel.components();
            if let (Some(first), Some(_)) = (it.next(), it.next()) {
                set.insert(dir.join(first.as_os_str()));
            }
        }
    }
    let mut v: Vec<PathBuf> = set.into_iter().collect();
    v.sort_by_key(|p| {
        p.file_name()
            .map(|s| s.to_string_lossy().to_lowercase())
            .unwrap_or_default()
    });
    v
}

/// 从点击行向上找到所属库根，用于区分嵌套库产生的同路径行。
fn tree_library_root(st: &State, mut index: usize) -> Option<usize> {
    loop {
        let row = st.tree.row_data(index)?;
        if row.depth == 0 {
            let path = Path::new(row.path.as_str());
            return st
                .libs
                .iter()
                .position(|lib| path_key(&lib.path) == path_key(path));
        }
        index = index.checked_sub(1)?;
    }
}

fn picker_tree_library_root(st: &State, mut index: usize) -> Option<usize> {
    loop {
        let row = st.var_picker_tree.row_data(index)?;
        if row.depth == 0 {
            let path = Path::new(row.path.as_str());
            return st
                .libs
                .iter()
                .position(|lib| path_key(&lib.path) == path_key(path));
        }
        index = index.checked_sub(1)?;
    }
}

fn orphan_tree_library_root(st: &State, mut index: usize) -> Option<usize> {
    loop {
        let row = st.orphan_tree.row_data(index)?;
        if row.depth == 0 {
            let path = Path::new(row.path.as_str());
            return st
                .libs
                .iter()
                .position(|lib| path_key(&lib.path) == path_key(path));
        }
        index = index.checked_sub(1)?;
    }
}

fn card_dir_display(libs: &[Library], path: &Path) -> String {
    let parent = path.parent().unwrap_or(Path::new(""));
    let best = libs
        .iter()
        .filter(|lib| !lib.path.as_os_str().is_empty() && under(parent, &lib.path))
        .max_by_key(|lib| lib.path.components().count());
    match best {
        Some(lib) => {
            let rel = strip_prefix_ci(parent, &lib.path)
                .map(|rel| {
                    rel.components()
                        .map(|c| c.as_os_str().to_string_lossy().to_string())
                        .collect::<Vec<_>>()
                        .join("/")
                })
                .unwrap_or_default();
            if rel.is_empty() {
                lib.name.clone()
            } else {
                format!("{}/{}", lib.name, rel)
            }
        }
        None => parent
            .to_string_lossy()
            .replace('\\', "/"),
    }
}

fn library_index_for_path(libs: &[Library], path: &Path) -> Option<usize> {
    let key = path_key(path);
    libs.iter()
        .position(|lib| path_key(&lib.path) == key)
        .or_else(|| {
            libs.iter()
                .enumerate()
                .filter(|(_, lib)| under(path, &lib.path))
                .max_by_key(|(_, lib)| lib.path.components().count())
                .map(|(i, _)| i)
        })
}

fn rule_path_rows(st: &State, draft: &RuleDraft) -> Vec<TreeRow> {
    let selected = draft
        .path_open
        .and_then(|index| draft.conditions.get(index))
        .map(|cond| cond.value.clone())
        .unwrap_or_default();
    library_path_rows(st, &selected, &draft.path_expanded)
}

fn library_path_rows(
    st: &State,
    selected: &str,
    expanded: &HashSet<PathBuf>,
) -> Vec<TreeRow> {
    let mut rows = Vec::new();
    for lib in &st.libs {
        if lib.path.as_os_str().is_empty() {
            continue;
        }
        push_rule_path_rows(
            &mut rows,
            &st.all,
            &lib.path,
            &lib.name,
            0,
            expanded,
            selected,
        );
    }
    rows
}

fn seed_expanded_for_path(
    expanded: &mut HashSet<PathBuf>,
    libs: &[Library],
    path: &Path,
) {
    if path.as_os_str().is_empty() {
        return;
    }
    let mut cur = Some(path);
    while let Some(p) = cur {
        if libs
            .iter()
            .any(|lib| !lib.path.as_os_str().is_empty() && under(p, &lib.path))
        {
            expanded.insert(p.to_path_buf());
        }
        cur = p.parent();
    }
}

fn push_rule_path_rows(
    rows: &mut Vec<TreeRow>,
    all: &[VarPackage],
    dir: &Path,
    label: &str,
    depth: usize,
    expanded: &HashSet<PathBuf>,
    selected: &str,
) {
    let children = child_dirs(all, dir);
    rows.push(TreeRow {
        label: label.into(),
        path: dir.display().to_string().into(),
        depth: depth as i32,
        has_children: !children.is_empty(),
        expanded: expanded.contains(dir),
        selected: !selected.is_empty()
            && path_key(Path::new(selected)) == path_key(dir),
        header: false,
        preset: false,
        rule: false,
        rule_group: false,
        ancestor: false,
        check_disabled: false,
        fresh: false,
        count: 0,
        selected_count: 0,
        check_state: 0,
    });
    if !expanded.contains(dir) {
        return;
    }
    for child in children {
        let child_label = child
            .file_name()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_default();
        push_rule_path_rows(
            rows,
            all,
            &child,
            &child_label,
            depth + 1,
            expanded,
            selected,
        );
    }
}

/// 页码列表：最多 7 个位置，-1 表示省略号。
fn page_tokens(current: usize, total: usize) -> Vec<i32> {
    let total = total.max(1);
    let current = current.clamp(1, total);
    if total <= 7 {
        return (1..=total).map(|p| p as i32).collect();
    }
    let mut out = Vec::with_capacity(7);
    if current <= 4 {
        out.extend([1, 2, 3, 4, 5]);
        out.push(-1);
        out.push(total as i32);
    } else if current + 3 >= total {
        out.push(1);
        out.push(-1);
        out.extend((total - 4..=total).map(|p| p as i32));
    } else {
        out.push(1);
        out.push(-1);
        out.extend([current - 1, current, current + 1].map(|p| p as i32));
        out.push(-1);
        out.push(total as i32);
    }
    out
}

fn count_in(all: &[VarPackage], dir: &Path) -> usize {
    if dir.as_os_str().is_empty() {
        return 0;
    }
    all.iter().filter(|p| under(&p.path, dir)).count()
}

fn apply_sync_outcome(ui: &MainWindow, outcome: link_sync::Outcome) {
    match outcome {
        link_sync::Outcome::Synced(r) => {
            ui.set_sync_added(r.added as i32);
            ui.set_sync_removed(r.removed as i32);
            ui.set_sync_dir_removed(false);
            ui.set_sync_code(1);
        }
        link_sync::Outcome::Cleared(r) => {
            ui.set_sync_added(0);
            ui.set_sync_removed(r.removed as i32);
            ui.set_sync_dir_removed(r.dir_removed);
            ui.set_sync_code(2);
        }
        link_sync::Outcome::RootMissing => {
            ui.set_sync_code(4);
        }
        link_sync::Outcome::Failed(e) => {
            eprintln!("同步符号链接失败: {e}");
            ui.set_sync_code(3);
        }
    }
}


/// 当前游戏已经记下的勾选（只保留磁盘上还存在的文件）。
fn load_selection_map(cfg: &Settings, map: &HashMap<String, Vec<String>>) -> HashSet<PathBuf> {
    cfg.selected_game()
        .and_then(|g| map.get(&g.path))
        .map(|list| {
            list.iter()
                .filter(|p| Path::new(p).is_file())
                .map(PathBuf::from)
                .collect()
        })
        .unwrap_or_default()
}

fn load_selection(cfg: &Settings) -> HashSet<PathBuf> {
    load_selection_map(cfg, &cfg.selections)
}

/// 当前游戏已经记下的预设勾选（只保留磁盘上还存在的 `.vap`）。
fn load_preset_selection(cfg: &Settings) -> HashSet<PathBuf> {
    load_selection_map(cfg, &cfg.preset_selections)
}

fn load_complete_selection(cfg: &Settings) -> HashSet<PathBuf> {
    load_selection_map(cfg, &cfg.complete_selections)
}

fn load_complete_preset_selection(cfg: &Settings) -> HashSet<PathBuf> {
    load_selection_map(cfg, &cfg.complete_preset_selections)
}

fn load_orphan_selection(cfg: &Settings) -> HashSet<PathBuf> {
    load_selection_map(cfg, &cfg.orphan_selections)
}

fn load_duplicate_selection(cfg: &Settings) -> HashSet<PathBuf> {
    load_selection_map(cfg, &cfg.duplicate_selections)
}

/// 当前游戏上次同步算出的依赖包路径键（用于重建粉框）。
fn load_dep_paths(cfg: &Settings) -> HashSet<String> {
    cfg.selected_game()
        .and_then(|g| cfg.sync_deps.get(&g.path))
        .map(|list| list.iter().cloned().collect())
        .unwrap_or_default()
}

/// 把这次同步算出的依赖写进设置；重启后直接恢复粉框。
fn remember_dep_paths(st: &mut State) {
    let Some(game) = st.settings.selected_game() else {
        return;
    };
    let key = game.path.clone();
    let mut list: Vec<String> = st.dep_paths.iter().cloned().collect();
    list.sort();
    st.settings.sync_deps.insert(key, list);
    crate::settings::save(&st.settings);
}

fn complete_progress(c: &CompleteState) -> f32 {
    if c.bytes_total > 0 {
        (c.bytes_done as f64 / c.bytes_total as f64).clamp(0.0, 1.0) as f32
    } else {
        0.0
    }
}

fn complete_row(item: &MissingDep) -> MissingDepRow {
    MissingDepRow {
        name: item.display_name().into(),
        required: item.required.clone().into(),
        status: item.status as i32,
        progress: item.progress.clamp(0.0, 1.0),
        size_text: if item.size > 0 {
            var_pkg::human_size_gb(item.size).into()
        } else {
            "".into()
        },
        error: item.error.clone().into(),
    }
}

fn prune_selection_sets(
    st: &mut State,
    known: &HashSet<String>,
) -> (bool, bool, bool, bool) {
    let sync_before = st.selection.len();
    st.selection.retain(|p| known.contains(&path_key(p)));
    let complete_before = st.complete_selection.len();
    st.complete_selection.retain(|p| known.contains(&path_key(p)));
    let orphan_before = st.orphan_selection.len();
    st.orphan_selection.retain(|p| known.contains(&path_key(p)));
    let duplicate_before = st.duplicate_selection.len();
    st.duplicate_selection.retain(|p| known.contains(&path_key(p)));
    (
        st.selection.len() != sync_before,
        st.complete_selection.len() != complete_before,
        st.orphan_selection.len() != orphan_before,
        st.duplicate_selection.len() != duplicate_before,
    )
}

fn prune_orphan_dialog_paths(st: &mut State, known: &HashSet<String>) {
    st.orphan.orphans.retain(|p| known.contains(&path_key(p)));
    st.orphan.orphan_keys.retain(|k| known.contains(k));
    st.orphan.selection.retain(|p| known.contains(&path_key(p)));
    st.orphan.scan_scope.retain(|p| known.contains(&path_key(p)));
    st.orphan.paths.retain(|p| known.contains(&path_key(p)));
}

/// 勾选变了：粉框已失效，上次同步记下的依赖也一起忘掉。
fn forget_dep_paths(st: &mut State) {
    if st.preview_mode != 0 {
        return;
    }
    forget_sync_dep_paths(st);
}

fn forget_sync_dep_paths(st: &mut State) {
    if let Some(key) = st.settings.selected_game().map(|g| g.path.clone())
        && st.settings.sync_deps.remove(&key).is_some()
    {
        crate::settings::save(&st.settings);
    }
    if !st.dep_paths.is_empty() {
        st.dep_paths.clear();
        for i in 0..st.cards.row_count() {
            if let Some(mut card) = st.cards.row_data(i)
                && card.dependency
            {
                card.dependency = false;
                st.cards.set_row_data(i, card);
            }
        }
    }
}

/// 把当前页卡片的勾选状态从当前模式的选择同步回来，不重建模型、不影响滚动位置。
fn refresh_selected_cards(st: &mut State) {
    let offset = st.card_page * st.settings.page_size as usize;
    let mode = st.preview_mode;
    for i in 0..st.cards.row_count() {
        let Some(&item) = st.visible.get(offset + i) else {
            break;
        };
        let path = visible_item_path(st, item).map(|p| p.to_path_buf());
        let selected = match item {
            VisibleItem::Preset(..) => path
                .as_ref()
                .is_some_and(|p| presets_for_mode(st, mode).contains(p)),
            VisibleItem::Package(..) => path
                .as_ref()
                .is_some_and(|p| vars_for_mode(st, mode).contains(p)),
        };
        let dependency = mode == 0
            && path
                .as_ref()
                .is_some_and(|p| st.dep_paths.contains(&crate::deps::path_key(p)));
        if let Some(mut card) = st.cards.row_data(i)
            && (card.selected != selected || card.dependency != dependency)
        {
            card.selected = selected;
            card.dependency = dependency;
            st.cards.set_row_data(i, card);
        }
    }
}

/// 刷新目录树的三态勾选（全选 / 部分 / 未选）。
fn refresh_tree_checks(st: &mut State) {
    let vars = mode_vars(st);
    let presets = mode_presets(st);
    let updates: Vec<(usize, i32, i32)> = (0..st.tree.row_count())
        .filter_map(|i| {
            let row = st.tree.row_data(i)?;
            if row.header {
                return None;
            }
            if row.path == ALL_RULES {
                let matched = rules_union_paths(st);
                let total = matched.len();
                let selected = matched
                    .iter()
                    .filter(|p| vars.contains(*p))
                    .count();
                let state = if selected == 0 {
                    0
                } else if selected >= total {
                    1
                } else {
                    2
                };
                return (row.check_state != state || row.selected_count != selected as i32)
                    .then_some((i, selected as i32, state));
            }
            if row.rule_group {
                let group = row.path.strip_prefix("rule-group:")?;
                let matched = rule_group_paths(st, group);
                let total = matched.len();
                let selected = matched
                    .iter()
                    .filter(|p| vars.contains(*p))
                    .count();
                let state = if selected == 0 {
                    0
                } else if selected >= total {
                    1
                } else {
                    2
                };
                return (row.check_state != state || row.selected_count != selected as i32)
                    .then_some((i, selected as i32, state));
            }
            if row.rule {
                let id = row
                    .path
                    .strip_prefix("rule:")
                    .and_then(|s| s.parse::<u64>().ok())?;
                let rule = st.settings.rules.iter().find(|r| r.id == id)?;
                let matched = rule_paths(st, rule);
                let total = matched.len();
                let selected = matched
                    .iter()
                    .filter(|p| vars.contains(*p))
                    .count();
                let state = if selected == 0 {
                    0
                } else if selected >= total {
                    1
                } else {
                    2
                };
                return (row.check_state != state || row.selected_count != selected as i32)
                    .then_some((i, selected as i32, state));
            }
            if row.preset {
                let key = row.path.as_str().strip_prefix("preset:").unwrap_or("");
                let items: Vec<&PresetItem> = if key == ALL_PRESETS {
                    st.presets.values().flatten().collect()
                } else {
                    st.presets.get(key)?.iter().collect()
                };
                let total = items.len();
                let selected = items
                    .iter()
                    .filter(|p| presets.contains(&p.vap))
                    .count();
                let state = if selected == 0 {
                    0
                } else if selected >= total {
                    1
                } else {
                    2
                };
                return (row.check_state != state || row.selected_count != selected as i32)
                    .then_some((i, selected as i32, state));
            }
            if row.path == ALL_LIBS {
                let total = st.all.len();
                let selected = st
                    .all
                    .iter()
                    .filter(|p| vars.contains(&p.path))
                    .count();
                let state = if selected == 0 {
                    0
                } else if selected >= total {
                    1
                } else {
                    2
                };
                return (row.check_state != state || row.selected_count != selected as i32)
                    .then_some((i, selected as i32, state));
            }
            let dir = PathBuf::from(row.path.as_str());
            let total = count_in(&st.all, &dir);
            let selected = st
                .all
                .iter()
                .filter(|p| under(&p.path, &dir) && vars.contains(&p.path))
                .count();
            let state = if selected == 0 {
                0
            } else if selected >= total {
                1
            } else {
                2
            };
            (row.check_state != state || row.selected_count != selected as i32)
                .then_some((i, selected as i32, state))
        })
        .collect();
    for (i, selected, state) in updates {
        if let Some(mut row) = st.tree.row_data(i) {
            row.selected_count = selected;
            row.check_state = state;
            st.tree.set_row_data(i, row);
        }
    }
}

/// 记住当前页面、预览页选中的目录和展开状态，下次启动直接恢复。
fn remember_nav(st: &mut State) {
    st.settings.last_page = st.page.clamp(0, 2) as u32;
    st.settings.last_dir = st.selected_dir.to_string_lossy().to_string();
    st.settings.last_view = preview_view_key(st);
    let mut dirs: Vec<String> = st
        .expanded
        .iter()
        .map(|p| p.to_string_lossy().to_string())
        .collect();
    dirs.sort();
    st.settings.expanded_dirs = dirs;
    crate::settings::save(&st.settings);
}

/// 当前预览页选中的非库目录视图；空字符串表示普通库目录。
fn preview_view_key(st: &State) -> String {
    if let Some(group) = &st.active_rule_group {
        if group == ALL_RULE_GROUP {
            return ALL_RULES.to_string();
        }
        return format!("rule-group:{group}");
    }
    if let Some(id) = st.active_rule {
        return format!("rule:{id}");
    }
    if let Some(cat) = &st.preset_cat {
        return format!("preset:{cat}");
    }
    String::new()
}

/// 启动时恢复上次选中的预设或规则；目标已不存在则回退到库目录。
fn preview_view_from_settings(cfg: &Settings) -> (Option<String>, Option<u64>, Option<String>) {
    let view = cfg.last_view.trim();
    if view.is_empty() {
        return (None, None, None);
    }
    if let Some(key) = view.strip_prefix("preset:") {
        if key == ALL_PRESETS || presets::Category::find(key).is_some() {
            return (Some(key.to_string()), None, None);
        }
    } else if view == ALL_RULES {
        if !cfg.rules.is_empty() {
            return (None, None, Some(ALL_RULE_GROUP.to_string()));
        }
    } else if let Some(group) = view.strip_prefix("rule-group:") {
        if !group.is_empty() && cfg.rules.iter().any(|r| r.group.trim() == group) {
            return (None, None, Some(group.to_string()));
        }
    } else if let Some(id) = view
        .strip_prefix("rule:")
        .and_then(|s| s.parse::<u64>().ok())
        && cfg.rules.iter().any(|r| r.id == id)
    {
        return (None, Some(id), None);
    }
    (None, None, None)
}

fn is_direct_child(path: &Path, dir: &Path) -> bool {
    path.parent()
        .is_some_and(|parent| path_key(parent).trim_end_matches('\\') == path_key(dir).trim_end_matches('\\'))
}

fn toggle_dir_selection(
    set: &mut HashSet<PathBuf>,
    paths: &[PathBuf],
    direct: &[PathBuf],
) {
    if paths.is_empty() {
        return;
    }
    if paths.iter().all(|p| set.contains(p)) {
        for p in paths {
            set.remove(p);
        }
        return;
    }
    let any_selected = paths.iter().any(|p| set.contains(p));
    let has_nested = direct.len() < paths.len();
    if !any_selected && has_nested && !direct.is_empty() {
        for p in direct {
            set.insert(p.clone());
        }
    } else {
        for p in paths {
            set.insert(p.clone());
        }
    }
}

/// 已全选则全部取消，否则全部选中。
fn toggle_all_paths(set: &mut HashSet<PathBuf>, paths: &[PathBuf]) {
    let all_selected = paths.iter().all(|p| set.contains(p));
    for p in paths {
        if all_selected {
            set.remove(p);
        } else {
            set.insert(p.clone());
        }
    }
}

fn empty_preset_set() -> &'static HashSet<PathBuf> {
    static EMPTY: OnceLock<HashSet<PathBuf>> = OnceLock::new();
    EMPTY.get_or_init(HashSet::new)
}

fn mode_vars(st: &State) -> &HashSet<PathBuf> {
    vars_for_mode(st, st.preview_mode)
}

fn mode_vars_mut(st: &mut State) -> &mut HashSet<PathBuf> {
    match st.preview_mode {
        0 => &mut st.selection,
        1 => &mut st.complete_selection,
        2 => &mut st.orphan_selection,
        _ => &mut st.duplicate_selection,
    }
}

fn mode_presets(st: &State) -> &HashSet<PathBuf> {
    presets_for_mode(st, st.preview_mode)
}

fn vars_for_mode(st: &State, mode: u8) -> &HashSet<PathBuf> {
    match mode {
        0 => &st.selection,
        1 => &st.complete_selection,
        2 => &st.orphan_selection,
        _ => &st.duplicate_selection,
    }
}

fn selected_total(st: &State) -> usize {
    mode_vars(st).len() + mode_presets(st).len()
}

fn presets_for_mode(st: &State, mode: u8) -> &HashSet<PathBuf> {
    match mode {
        0 => &st.preset_selection,
        1 => &st.complete_preset_selection,
        _ => empty_preset_set(),
    }
}

fn presets_for_mode_mut(st: &mut State, mode: u8) -> Option<&mut HashSet<PathBuf>> {
    match mode {
        0 => Some(&mut st.preset_selection),
        1 => Some(&mut st.complete_preset_selection),
        _ => None,
    }
}

fn write_vars_for_mode(st: &mut State, mode: u8) {
    let Some(game) = st.settings.selected_game() else {
        return;
    };
    let key = game.path.clone();
    let vars = vars_for_mode(st, mode);
    let mut list: Vec<String> = vars
        .iter()
        .map(|p| p.to_string_lossy().to_string())
        .collect();
    list.sort();
    match mode {
        0 => {
            st.settings.selections.insert(key, list);
        }
        1 => {
            st.settings.complete_selections.insert(key, list);
        }
        2 => {
            st.settings.orphan_selections.insert(key, list);
        }
        _ => {
            st.settings.duplicate_selections.insert(key, list);
        }
    }
}

fn write_presets_for_mode(st: &mut State, mode: u8) {
    let Some(game) = st.settings.selected_game() else {
        return;
    };
    let key = game.path.clone();
    let presets = match mode {
        0 => &st.preset_selection,
        1 => &st.complete_preset_selection,
        _ => return,
    };
    let mut list: Vec<String> = presets
        .iter()
    .map(|p| p.to_string_lossy().to_string())
    .collect();
    list.sort();
    if mode == 0 {
        st.settings.preset_selections.insert(key, list);
    } else {
        st.settings.complete_preset_selections.insert(key, list);
    }
}

/// 把当前模式的勾选写进 settings（按游戏路径分开存），下次启动/切游戏时恢复。
fn remember_selection(st: &mut State) {
    write_vars_for_mode(st, st.preview_mode);
    crate::settings::save(&st.settings);
}

/// 预设勾选同样按游戏分别记住。
fn remember_preset_selection(st: &mut State) {
    if st.preview_mode >= 2 {
        return;
    }
    write_presets_for_mode(st, st.preview_mode);
    crate::settings::save(&st.settings);
}

fn remember_all_selections(st: &mut State) {
    write_vars_for_mode(st, 0);
    write_presets_for_mode(st, 0);
    write_vars_for_mode(st, 1);
    write_presets_for_mode(st, 1);
    write_vars_for_mode(st, 2);
    write_vars_for_mode(st, 3);
    crate::settings::save(&st.settings);
}

fn fill_template(template: &str, args: &[&str]) -> String {
    let mut text = template.to_string();
    for arg in args {
        text = text.replacen("{}", arg, 1);
    }
    text
}

fn open_url(url: &str) -> Result<(), String> {
    if !url.starts_with("https://") && !url.starts_with("http://") {
        return Err(format!("不是 http(s) 地址：{url}"));
    }
    #[cfg(windows)]
    unsafe {
        use windows_sys::Win32::UI::Shell::{
            SEE_MASK_FLAG_NO_UI, SEE_MASK_NOASYNC, SHELLEXECUTEINFOW, ShellExecuteExW,
        };
        use windows_sys::Win32::UI::WindowsAndMessaging::SW_SHOWNORMAL;
        let mut file: Vec<u16> = url.encode_utf16().chain([0]).collect();
        let verb: Vec<u16> = "open".encode_utf16().chain([0]).collect();
        let mut info: SHELLEXECUTEINFOW = std::mem::zeroed();
        info.cbSize = std::mem::size_of::<SHELLEXECUTEINFOW>() as u32;
        info.fMask = SEE_MASK_NOASYNC | SEE_MASK_FLAG_NO_UI;
        info.lpVerb = verb.as_ptr();
        info.lpFile = file.as_mut_ptr();
        info.nShow = SW_SHOWNORMAL;
        if ShellExecuteExW(&mut info) != 0 {
            return Ok(());
        }
        Err(format!(
            "打开链接失败：{}",
            std::io::Error::last_os_error()
        ))
    }
    #[cfg(not(windows))]
    {
        let _ = url;
        Ok(())
    }
}

fn set_clipboard_text(text: &str) -> Result<(), String> {
    #[cfg(windows)]
    unsafe {
        use windows_sys::Win32::System::DataExchange::{
            CloseClipboard, EmptyClipboard, OpenClipboard, SetClipboardData,
        };
        use windows_sys::Win32::Foundation::GlobalFree;
        use windows_sys::Win32::System::Memory::{GHND, GlobalAlloc, GlobalLock, GlobalUnlock};
        use windows_sys::Win32::System::Ole::CF_UNICODETEXT;
        let mut wide: Vec<u16> = text.encode_utf16().collect();
        wide.push(0);
        let bytes = wide.len() * 2;
        if OpenClipboard(std::ptr::null_mut()) == 0 {
            return Err("OpenClipboard failed".into());
        }
        let result = (|| -> Result<(), String> {
            if EmptyClipboard() == 0 {
                return Err("EmptyClipboard failed".into());
            }
            let handle = GlobalAlloc(GHND, bytes);
            if handle.is_null() {
                return Err("GlobalAlloc failed".into());
            }
            let ptr = GlobalLock(handle);
            if ptr.is_null() {
                GlobalFree(handle);
                return Err("GlobalLock failed".into());
            }
            std::ptr::copy_nonoverlapping(wide.as_ptr() as *const u8, ptr as *mut u8, bytes);
            let _ = GlobalUnlock(handle);
            if SetClipboardData(CF_UNICODETEXT as u32, handle).is_null() {
                GlobalFree(handle);
                return Err("SetClipboardData failed".into());
            }
            Ok(())
        })();
        let _ = CloseClipboard();
        result
    }
    #[cfg(not(windows))]
    {
        let _ = text;
        Ok(())
    }
}

fn fail_install(ui: &slint::Weak<MainWindow>, text: &str, reason: &str) {
    UPDATE_RESTARTING.store(false, Ordering::Release);
    UPDATE_APPLIED.store(false, Ordering::Release);
    eprintln!("[update] 换版中止：{reason}");
    if let Ok(mut state) = UPDATE_DL.lock() {
        state.state = UPDATE_DL_IDLE;
        state.path = None;
    }
    let text = text.to_string();
    let ui = ui.clone();
    let _ = slint::invoke_from_event_loop(move || {
        if let Some(app) = current_app() {
            app.st.borrow_mut().update_notice = text.clone();
        }
        if let Some(ui) = ui.upgrade() {
            ui.set_update_error(true);
            ui.set_update_notice(text.as_str().into());
            ui.set_download_status(Default::default());
        }
    });
}

fn report_update_error(ui: &slint::Weak<MainWindow>, text: &str) {
    UPDATE_RESTARTING.store(false, Ordering::Release);
    let text = text.to_string();
    let ui = ui.clone();
    let _ = slint::invoke_from_event_loop(move || {
        if let Some(app) = current_app() {
            app.st.borrow_mut().update_notice = text.clone();
        }
        if let Some(ui) = ui.upgrade() {
            ui.set_update_error(true);
            ui.set_update_notice(text.as_str().into());
        }
    });
}

fn spawn_handoff_child(background: bool) -> Option<std::process::Child> {
    let exe = std::env::current_exe().ok()?;
    let marker = crate::daemon::restart_marker_path();
    let _ = std::fs::remove_file(&marker);
    let mut cmd = std::process::Command::new(exe);
    if background {
        cmd.arg("--background");
    }
    cmd.arg("--await-pipe")
        .arg("--await-pid")
        .arg(std::process::id().to_string())
        .spawn()
        .ok()
}

fn archive_dir(exe: &Path) -> PathBuf {
    exe.parent()
        .unwrap_or_else(|| Path::new(""))
        .join("vvr_old")
}

fn archive_candidates(exe: &Path) -> Vec<PathBuf> {
    let Some(name) = exe.file_name().and_then(|n| n.to_str()) else {
        return Vec::new();
    };
    let dir = archive_dir(exe);
    let mut out = vec![dir.join(format!("{name}.old"))];
    for n in 2..=4 {
        out.push(dir.join(format!("{name}.old{n}")));
    }
    out
}

fn free_archive_path(exe: &Path) -> Option<PathBuf> {
    for candidate in archive_candidates(exe) {
        let _ = std::fs::remove_file(&candidate);
        if !candidate.exists() {
            return Some(candidate);
        }
    }
    None
}

fn remove_stale_exe(stale: &Path) {
    for attempt in 1..=20 {
        match std::fs::remove_file(stale) {
            Ok(()) => {
                eprintln!("[update] 清掉旧程序 {}", stale.display());
                return;
            }
            Err(err) if attempt == 20 => {
                eprintln!("[update] 旧程序删不掉（{err}）：{}", stale.display());
                return;
            }
            Err(_) => std::thread::sleep(Duration::from_millis(250)),
        }
    }
}

fn install_update_exe(new_exe: &Path) -> Result<PathBuf, String> {
    let current = std::env::current_exe().map_err(|err| format!("拿不到自身路径：{err}"))?;
    let old = free_archive_path(&current).ok_or("留档文件太多，腾不出名字")?;
    if let Some(dir) = old.parent() {
        std::fs::create_dir_all(dir).map_err(|err| format!("建留档目录失败：{err}"))?;
    }
    std::fs::rename(&current, &old).map_err(|err| format!("旧程序改名失败：{err}"))?;
    let placed = match std::fs::rename(new_exe, &current) {
        Ok(()) => Ok(()),
        Err(_) => match std::fs::copy(new_exe, &current) {
            Ok(_) => {
                let _ = std::fs::remove_file(new_exe);
                Ok(())
            }
            Err(err) => Err(err.to_string()),
        },
    };
    match placed {
        Ok(()) => Ok(old),
        Err(err) => {
            let _ = std::fs::rename(&old, &current);
            Err(format!("新程序就位失败：{err}"))
        }
    }
}

fn spawn_stale_exe_cleanup() {
    #[cfg(windows)]
    {
        let Ok(exe) = std::env::current_exe() else { return };
        let archives = archive_candidates(&exe);
        let downloads = crate::paths::data_dir().join("update");
        let folder = archive_dir(&exe);
        std::thread::spawn(move || {
            let mut removed = 0usize;
            for archive in &archives {
                if archive.is_file() {
                    remove_stale_exe(archive);
                    removed += 1;
                }
            }
            if removed > 0 {
                let _ = std::fs::remove_dir(&folder);
            }
            if downloads.is_dir() {
                prune_update_dir(&downloads);
            }
        });
    }
}

fn prune_update_dir(dir: &Path) {
    let mut removed = 0usize;
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else { continue };
        if !stale_download(name, crate::about::VERSION) {
            continue;
        }
        if std::fs::remove_file(&path).is_ok() {
            removed += 1;
        }
    }
    if removed > 0 {
        eprintln!("[update] 清掉 {removed} 个用不到的下载文件（{}）", dir.display());
    }
}

fn stale_download(name: &str, current: &str) -> bool {
    if name.ends_with(".part") {
        return true;
    }
    match name.strip_prefix("vvr-").and_then(|n| n.strip_suffix(".exe")) {
        Some(version) => !crate::update::is_newer(version, current),
        None => false,
    }
}

fn update_download_path(version: &str) -> PathBuf {
    crate::paths::data_dir()
        .join("update")
        .join(format!("vvr-{version}.exe"))
}

fn apply_downloaded_update(dest: &Path) {
    let Ok(_guard) = UPDATE_INSTALL.lock() else { return };
    if UPDATE_APPLIED.load(Ordering::Acquire) {
        return;
    }
    match install_update_exe(dest) {
        Ok(old) => {
            eprintln!("[update] 新版已就位，旧程序留档 {}；下次启动即新版", old.display());
            UPDATE_APPLIED.store(true, Ordering::Release);
            if let Ok(mut state) = UPDATE_DL.lock() {
                state.path = None;
            }
        }
        Err(err) => {
            eprintln!("[update] 现在就换没换成（{err}），等点「立即重启」时再试");
        }
    }
}

fn start_update_download(
    release: crate::update::Release,
    proxy: crate::settings::ProxyMode,
) {
    if release.asset_url.is_empty() {
        eprintln!("[update] {} 没有可下载的 exe 资产", release.version);
        return;
    }
    let dest = update_download_path(&release.version);
    let Ok(mut state) = UPDATE_DL.lock() else { return };
    if state.state == UPDATE_DL_RUNNING
        || (state.state == UPDATE_DL_READY && state.version == release.version)
    {
        return;
    }
    state.state = UPDATE_DL_RUNNING;
    state.pct = 0;
    state.version = release.version.clone();
    state.path = None;
    drop(state);
    // 新版本重新开始下载：之前那一版换好了，也不代表这一版已经换好。
    UPDATE_APPLIED.store(false, Ordering::Release);

    let version = release.version.clone();
    let size = release.asset_size;
    std::thread::spawn(move || {
        let already = std::fs::metadata(&dest).map(|m| m.len()).ok();
        if size > 0 && already == Some(size) {
            eprintln!("[update] 新版 {} 已经在本地，不用重下", version);
            if let Ok(mut state) = UPDATE_DL.lock() {
                state.state = UPDATE_DL_READY;
                state.pct = 100;
                state.path = Some(dest.clone());
            }
            apply_downloaded_update(&dest);
            return;
        }
        eprintln!("[update] 开始下载 {} → {}", version, dest.display());
        let mut attempt = 0;
        let result = loop {
            attempt += 1;
            let got = crate::update::download(&release.asset_url, &dest, &proxy, &|done, total| {
                let pct = done
                    .checked_mul(100)
                    .and_then(|v| v.checked_div(total))
                    .map(|v| v.min(99) as u8)
                    .unwrap_or(0);
                if let Ok(mut state) = UPDATE_DL.lock() {
                    state.pct = pct;
                }
            });
            match got {
                Ok(()) => break Ok(()),
                Err(err) if attempt < 3 => {
                    eprintln!("[update] 第 {attempt} 次下载失败（{err}），3 秒后重试");
                    std::thread::sleep(Duration::from_secs(3));
                    if let Ok(mut state) = UPDATE_DL.lock() {
                        state.pct = 0;
                    }
                }
                Err(err) => break Err(err),
            }
        };
        let Ok(mut state) = UPDATE_DL.lock() else { return };
        let got = std::fs::metadata(&dest).map(|m| m.len()).unwrap_or(0);
        match result {
            Ok(()) if size == 0 || got == size => {
                eprintln!("[update] 新版 {} 已下载（{got} 字节）", version);
                state.state = UPDATE_DL_READY;
                state.pct = 100;
                state.path = Some(dest.clone());
                drop(state);
                apply_downloaded_update(&dest);
            }
            Ok(()) => {
                eprintln!("[update] 下载长度不符（{got}/{size} 字节），丢掉");
                let _ = std::fs::remove_file(&dest);
                state.state = UPDATE_DL_IDLE;
                state.pct = 0;
                state.path = None;
            }
            Err(err) => {
                eprintln!("[update] 下载失败：{err}");
                let _ = std::fs::remove_file(&dest);
                state.state = UPDATE_DL_IDLE;
                state.pct = 0;
                state.path = None;
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_prefix_is_case_insensitive() {
        let root = Path::new("C:/VaM/AddonPackages");
        assert!(under(Path::new("c:/vam/addonpackages/a.var"), root));
        assert!(!under(Path::new("C:/VaM2/a.var"), root));
        assert!(under(root, root));
        assert!(!under(Path::new("C:/VaM"), root));
    }

    #[test]
    fn search_terms_split_creator_dots_and_trailing_dot() {
        assert_eq!(search_terms("Snow."), vec!["Snow"]);
        assert_eq!(search_terms("frk.snow"), vec!["frk", "snow"]);
        assert!(search_terms(".").is_empty());
    }

    #[test]
    fn toggle_all_paths_selects_then_clears() {
        let paths = vec![
            PathBuf::from("a.var"),
            PathBuf::from("b.var"),
            PathBuf::from("c.var"),
        ];
        let mut set = HashSet::new();
        set.insert(PathBuf::from("a.var"));
        toggle_all_paths(&mut set, &paths);
        assert_eq!(set.len(), 3);
        toggle_all_paths(&mut set, &paths);
        assert!(set.is_empty());
    }

    #[test]
    fn rule_drag_slides_only_moves_gap_rows() {
        let metrics = vec![(0.0, 30.0); 6];
        assert_eq!(
            rule_drag_slides(&metrics, 1, 4, 6, 3.0),
            vec![0.0, 0.0, -33.0, -33.0, 0.0, 0.0]
        );
        assert_eq!(
            rule_drag_slides(&metrics, 4, 1, 6, 3.0),
            vec![0.0, 33.0, 33.0, 33.0, 0.0, 0.0]
        );
        assert_eq!(
            rule_drag_slides(&metrics, 2, 3, 6, 3.0),
            vec![0.0, 0.0, 0.0, 0.0, 0.0, 0.0]
        );
    }

    #[test]
    fn move_rule_entry_handles_groups() {
        fn e(id: u64, group: &str) -> (u64, String) {
            (id, group.to_string())
        }
        let display = vec![
            e(1, ""),
            e(2, ""),
            e(3, "A"),
            e(4, "A"),
            e(5, "B"),
        ];
        assert_eq!(
            move_rule_entry(&display, 2, "", 0),
            vec![e(2, ""), e(1, ""), e(3, "A"), e(4, "A"), e(5, "B")]
        );
        assert_eq!(
            move_rule_entry(&display, 3, "B", 4),
            vec![e(1, ""), e(2, ""), e(4, "A"), e(3, "B"), e(5, "B")]
        );
        assert_eq!(
            move_rule_entry(&display, 5, "A", 4),
            vec![e(1, ""), e(2, ""), e(3, "A"), e(4, "A"), e(5, "A")]
        );
        assert_eq!(
            move_rule_entry(&display, 1, "B", 5),
            vec![e(2, ""), e(3, "A"), e(4, "A"), e(5, "B"), e(1, "B")]
        );
    }

    #[test]
    fn rule_matches_name_or_path() {
        fn pkg(creator: &str, name: &str, path: &str) -> VarPackage {
            VarPackage {
                path: PathBuf::from(path),
                creator: creator.to_string(),
                package: name.to_string(),
                version: "1".into(),
                kind: var_pkg::VarKind::Other,
                size: 0,
                modified: None,
                dependencies: Vec::new(),
                pinyin: crate::search::pinyin_fields(name),
                creator_pinyin: crate::search::pinyin_fields(creator),
                meta_creator: String::new(),
                meta_package: String::new(),
                preview: None,
                key: 0,
            }
        }
        let rule = settings::PackageRule {
            id: 1,
            name: "test".into(),
            group: String::new(),
            conditions: vec![
                settings::RuleCondition {
                    kind: 0,
                    value: "shadow venom".into(),
                },
                settings::RuleCondition {
                    kind: 1,
                    value: r"C:\Lib\A".into(),
                },
            ],
            manual_vars: vec![r"C:\Lib\Manual\x.var".into()],
        };
        assert!(rule_matches(&rule, &pkg("Shadow", "Venom", r"C:\Lib\B\x.var")));
        assert!(rule_matches(&rule, &pkg("Other", "Pack", r"C:\Lib\A\sub\x.var")));
        assert!(rule_matches(&rule, &pkg("Other", "Pack", r"C:\Lib\Manual\x.var")));
        assert!(!rule_matches(&rule, &pkg("Other", "Pack", r"C:\Lib\B\x.var")));
    }

    #[test]
    fn thumbnail_cache_controls_align_with_row() {
        use i_slint_backend_testing::ElementHandle;

        let options = i_slint_backend_testing::TestingBackendOptions {
            mock_time: true,
            threading: false,
            renderer_name: Some("software".into()),
        };
        slint::platform::set_platform(Box::new(
            i_slint_backend_testing::TestingBackend::new(options),
        ))
        .unwrap();
        let ui = MainWindow::new().unwrap();
        ui.set_page(2);
        ui.window().set_size(slint::LogicalSize::new(1000.0, 800.0));
        ui.set_thumb_cache_used("19.3 MB".into());
        ui.show().unwrap();

        // 无头软件渲染也能生成快照；这里确认渲染器可用，布局再按几何位置检查。
        let snap = ui.window().take_snapshot().expect("headless snapshot");
        assert!(snap.width() > 0 && snap.height() > 0);

        let find = |id: &str| {
            ElementHandle::find_by_element_id(&ui, id)
                .next()
                .unwrap_or_else(|| panic!("missing element {id}"))
        };
        let row = find("SettingsPage::cache-row");
        let controls = find("SettingsPage::cache-controls");
        let clear = find("SettingsPage::cache-clear");
        let plus = find("SettingsPage::cache-plus-ta");

        let row_pos = row.absolute_position();
        let row_size = row.size();
        let plus_pos = plus.absolute_position();
        let plus_size = plus.size();
        let clear_pos = clear.absolute_position();
        let clear_size = clear.size();

        let controls_pos = controls.absolute_position();
        let controls_size = controls.size();
        let right = row_pos.x + row_size.width - 16.0;
        let controls_right = controls_pos.x + controls_size.width;
        assert!(
            (right - controls_right).abs() < 1.0,
            "cache controls right edge {controls_right} should be {right}"
        );
        let plus_right = plus_pos.x + plus_size.width;
        assert!(
            (plus_right - controls_right).abs() < 1.0,
            "stepper right edge {plus_right} should be {controls_right}"
        );

        let center_y = row_pos.y + row_size.height / 2.0;
        assert!(
            (clear_pos.y + clear_size.height / 2.0 - center_y).abs() < 1.5,
            "clear button is not vertically centered"
        );
        assert!(
            (plus_pos.y + plus_size.height / 2.0 - center_y).abs() < 1.5,
            "stepper is not vertically centered"
        );
        assert!(clear_pos.x < plus_pos.x, "clear button must be left of stepper");

        // 卡片滚动恢复：Rust 通过 target + token 驱动 ScrollView 的 content-y。
        use slint::{ModelRc, VecModel};
        ui.set_page(1);
        ui.window()
            .set_size(slint::LogicalSize::new(900.0, 600.0));
        let cards: Vec<VarCard> = (0..40)
            .map(|i| VarCard {
                key: format!("{i}").into(),
                creator: "C".into(),
                name: format!("Pack{i}").into(),
                version: "v1".into(),
                dir_path: "".into(),
                kind: 5,
                badge_color: slint::Color::from_rgb_u8(0, 0, 0),
                selected: false,
                dependency: false,
                has_preview: false,
                image: slint::Image::default(),
                size_text: "".into(),
                deps: 0,
                preset: false,
                preset_kind: -1,
                name_parts: Default::default(),
                creator_parts: Default::default(),
                tip_lines: Default::default(),
                tip_measure: String::new().into(),
            })
            .collect();
        ui.set_cards(ModelRc::from(Rc::new(VecModel::from(cards))));
        ui.set_page_count(1);
        ui.set_page_index(1);
        let _ = ui.window().take_snapshot();

        ui.set_cards_scroll_target(300.0);
        ui.set_cards_scroll_token(ui.get_cards_scroll_token() + 1);
        slint::platform::update_timers_and_animations();
        let _ = ui.window().take_snapshot();
        let y = ui.get_cards_scroll_pos();
        assert!((y - 300.0).abs() < 1.0, "scroll pos = {y}");

        // 封面选择器：库列表 + 候选图 + 分页能正常渲染。
        ui.set_cover_target_name("Lib A".into());
        ui.set_cover_tree(ModelRc::from(Rc::new(VecModel::from(vec![TreeRow {
            label: "Lib A".into(),
            path: r"C:\LibA".into(),
            depth: 0,
            has_children: false,
            expanded: false,
            selected: true,
            header: false,
            preset: false,
            rule: false,
            rule_group: false,
            ancestor: false,
            check_disabled: false,
            fresh: false,
            count: 3,
            selected_count: 0,
            check_state: 0,
        }]))));
        ui.set_cover_options(ModelRc::from(Rc::new(VecModel::from(vec![CoverOption {
            name: "PackA".into(),
            image: slint::Image::default(),
            has_preview: false,
        }]))));
        ui.set_cover_page_index(1);
        ui.set_cover_page_count(1);
        ui.set_cover_page_tokens(ModelRc::from(Rc::new(VecModel::from(vec![1]))));
        ui.set_cover_page_size(50);
        ui.set_cover_open(true);
        let snap = ui.window().take_snapshot().expect("cover picker snapshot");
        assert!(snap.width() > 0 && snap.height() > 0);

        // 搜索态卡片：名称粉色命中 + 作者紫色命中都能渲染。
        ui.set_cover_open(false);
        ui.set_search_text("snow".into());
        ui.set_search_active(true);
        ui.set_cards(ModelRc::from(Rc::new(VecModel::from(vec![VarCard {
            key: "search".into(),
            creator: "FRK".into(),
            name: "Snow".into(),
            version: "v1".into(),
            dir_path: "".into(),
            kind: 5,
            badge_color: slint::Color::from_rgb_u8(0, 0, 0),
            selected: false,
            dependency: false,
            has_preview: false,
            image: slint::Image::default(),
            size_text: "1 MB".into(),
            deps: 1,
            preset: false,
            preset_kind: -1,
            name_parts: text_parts(&[("Snow".to_string(), true)]),
            creator_parts: text_parts(
                &[("FRK".to_string(), true), (".".to_string(), false)],
            ),
            tip_lines: Default::default(),
            tip_measure: String::new().into(),
        }]))));
        let snap = ui.window().take_snapshot().expect("search card snapshot");
        assert!(snap.width() > 0 && snap.height() > 0);
        assert_eq!(ui.get_search_text().as_str(), "snow");

        // 规则侧栏 + 规则编辑弹窗 + 路径下拉树能正常渲染。
        ui.set_search_active(false);
        ui.set_search_text("".into());
        ui.set_tree(ModelRc::from(Rc::new(VecModel::from(vec![
            TreeRow {
                label: "规则".into(),
                path: "header:rules".into(),
                depth: 0,
                has_children: true,
                expanded: true,
                selected: false,
                header: true,
                preset: false,
                rule: false,
                rule_group: false,
                ancestor: false,
                check_disabled: false,
                fresh: false,
                count: 0,
                selected_count: 0,
                check_state: 0,
            },
            TreeRow {
                label: "Combat".into(),
                path: "rule-group:Combat".into(),
                depth: 0,
                has_children: true,
                expanded: true,
                selected: false,
                header: false,
                preset: false,
                rule: false,
                rule_group: true,
                ancestor: false,
                check_disabled: false,
                fresh: false,
                count: 0,
                selected_count: 0,
                check_state: 0,
            },
            TreeRow {
                label: "Shadow Venom".into(),
                path: "rule:1".into(),
                depth: 1,
                has_children: false,
                expanded: false,
                selected: true,
                header: false,
                preset: false,
                rule: true,
                rule_group: false,
                ancestor: false,
                check_disabled: false,
                fresh: false,
                count: 0,
                selected_count: 0,
                check_state: 0,
            },
        ]))));
        ui.set_rule_edit_mode(true);
        ui.set_rule_name("Shadow Venom".into());
        ui.set_rule_group("Combat".into());
        ui.set_rule_group_options(ModelRc::from(Rc::new(VecModel::from(vec![
            slint::SharedString::from("Combat"),
            slint::SharedString::from("Utility"),
        ]))));
        ui.set_rule_conditions(ModelRc::from(Rc::new(VecModel::from(vec![
            RuleConditionRow {
                index: 0,
                kind: 0,
                value: "shadow".into(),
            },
            RuleConditionRow {
                index: 1,
                kind: 1,
                value: r"C:\Lib".into(),
            },
        ]))));
        ui.set_rule_new_kind(0);
        ui.set_rule_error(0);
        ui.set_rule_path_open(1);
        ui.set_rule_path_tree(ModelRc::from(Rc::new(VecModel::from(vec![TreeRow {
            label: "Lib".into(),
            path: r"C:\Lib".into(),
            depth: 0,
            has_children: false,
            expanded: true,
            selected: true,
            header: false,
            preset: false,
            rule: false,
            rule_group: false,
            ancestor: false,
            check_disabled: false,
            fresh: false,
            count: 0,
            selected_count: 0,
            check_state: 0,
        }]))));
        ui.set_rule_open(true);
        let snap = ui.window().take_snapshot().expect("rule dialog snapshot");
        assert!(snap.width() > 0 && snap.height() > 0);

        // 分组重命名弹窗也要能正常渲染。
        ui.set_rule_open(false);
        ui.set_group_edit_name("Combat".into());
        ui.set_group_edit_open(true);
        let snap = ui.window().take_snapshot().expect("group dialog snapshot");
        assert!(snap.width() > 0 && snap.height() > 0);
    }

    #[test]
    fn strip_prefix_keeps_relative_components() {
        let rel = strip_prefix_ci(
            Path::new("C:/VaM/AddonPackages/Sub/A.var"),
            Path::new("c:/vam/addonpackages"),
        )
        .unwrap();
        assert_eq!(rel, PathBuf::from("Sub").join("A.var"));
    }


}
