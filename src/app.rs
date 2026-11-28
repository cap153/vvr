//! 应用主体：库页面、预览页面、缩略图调度。

use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::mpsc::{channel, Receiver, TryRecvError};
use std::time::Duration;

use slint::{Model, ModelRc, VecModel};

use crate::library::{self, Library};
use crate::thumbs::{Job, Pool};
use crate::var_pkg::{self, VarPackage};

slint::include_modules!();

#[derive(Clone, Copy, PartialEq)]
enum DialogKind {
    None,
    Add,
    Edit(usize),
    Delete(usize),
}

struct State {
    libs: Vec<Library>,
    all: Vec<VarPackage>,
    expanded: HashSet<PathBuf>,
    selected_dir: PathBuf,
    /// 卡片顺序对应的包路径（下标 -> 路径）。
    visible: Vec<PathBuf>,
    selection: HashSet<PathBuf>,
    page: i32,
    cards: Rc<VecModel<VarCard>>,
    tree: Rc<VecModel<TreeRow>>,
    libs_model: Rc<VecModel<LibraryRow>>,
    cache: HashMap<u64, slint::Image>,
    failed: HashSet<u64>,
    pending: HashSet<u64>,
    key_index: HashMap<u64, usize>,
    /// 每个库的封面图用的包 key -> 库下标。
    cover_index: HashMap<u64, usize>,
    scan_rx: Option<Receiver<Vec<(usize, Vec<VarPackage>)>>>,
    dialog: DialogKind,
}

struct App {
    ui: MainWindow,
    st: RefCell<State>,
    pool: Pool,
}

pub fn run() {
    let libs = library::load();

    let cards = Rc::new(VecModel::<VarCard>::default());
    let tree = Rc::new(VecModel::<TreeRow>::default());
    let lib_rows = Rc::new(VecModel::<LibraryRow>::default());

    let ui = MainWindow::new().expect("创建窗口失败");
    ui.set_cards(ModelRc::from(cards.clone()));
    ui.set_tree(ModelRc::from(tree.clone()));
    ui.set_libraries(ModelRc::from(lib_rows.clone()));

    let app = Rc::new(App {
        ui,
        st: RefCell::new(State {
            libs,
            all: Vec::new(),
            expanded: HashSet::new(),
            selected_dir: PathBuf::new(),
            visible: Vec::new(),
            selection: HashSet::new(),
            page: 0,
            cards,
            tree,
            libs_model: lib_rows,
            cache: HashMap::new(),
            failed: HashSet::new(),
            pending: HashSet::new(),
            key_index: HashMap::new(),
            cover_index: HashMap::new(),
            scan_rx: None,
            dialog: DialogKind::None,
        }),
        pool: Pool::new(),
    });

    app.wire();
    app.ui.set_page(0);
    app.rebuild_libraries();
    app.rebuild_tree();
    if !app.st.borrow().libs.is_empty() {
        app.start_scan_all();
    }

    app.ui.show().expect("显示窗口失败");

    // 窗口 map 之后 winit 还会应用一次尺寸/位置，延迟一拍再做 DPI 修正。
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

    let tick = app.clone();
    let timer = slint::Timer::default();
    timer.start(
        slint::TimerMode::Repeated,
        Duration::from_millis(60),
        move || tick.poll(),
    );

    slint::run_event_loop_until_quit().expect("事件循环异常");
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
        SetWindowPos, SWP_NOACTIVATE, SWP_NOZORDER,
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

        let cur = w.outer_size();
        let w0 = (cur.width as f32).min(aw * 0.95);
        let h0 = (cur.height as f32).min(ah * 0.95);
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
    fn wire(self: &Rc<Self>) {
        let a = self.clone();
        self.ui.on_nav(move |page| a.nav(page));

        let a = self.clone();
        self.ui.on_add_library(move || a.add_library());

        let a = self.clone();
        self.ui.on_edit_library(move |i| a.edit_library(i as usize));

        let a = self.clone();
        self.ui.on_delete_library(move |i| a.delete_library(i as usize));

        let a = self.clone();
        self.ui.on_open_library(move |i| a.open_library(i as usize));

        let a = self.clone();
        self.ui.on_confirm_dialog(move || a.confirm_dialog());

        let a = self.clone();
        self.ui.on_cancel_dialog(move || a.cancel_dialog());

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
        self.ui.on_refresh(move || a.start_scan_all());

        let a = self.clone();
        self.ui
            .on_tree_select(move |path| a.select_dir(PathBuf::from(path.as_str())));

        let a = self.clone();
        self.ui
            .on_tree_toggle(move |path| a.toggle_dir(PathBuf::from(path.as_str())));

        let a = self.clone();
        self.ui.on_card_click(move |i| a.toggle_card(i as usize));

        let a = self.clone();
        self.ui.on_card_toggle(move |i| a.toggle_card(i as usize));

        let a = self.clone();
        self.ui.on_clear_selection(move || a.clear_selection());
    }

    // ── 页面切换 ─────────────────────────────────────────────

    fn nav(self: &Rc<Self>, page: i32) {
        {
            let mut st = self.st.borrow_mut();
            if st.page == page {
                return;
            }
            st.page = page;
        }
        self.ui.set_page(page);
        if page == 1 {
            self.ensure_selection();
            self.rebuild_tree();
            self.rebuild_cards();
        }
    }

    fn ensure_selection(self: &Rc<Self>) {
        let mut st = self.st.borrow_mut();
        if st.libs.is_empty() {
            st.selected_dir.clear();
            return;
        }
        let ok = !st.selected_dir.as_os_str().is_empty()
            && st.libs.iter().any(|l| {
                l.path.is_dir() && st.selected_dir.starts_with(&l.path)
            });
        if !ok {
            st.selected_dir = st
                .libs
                .iter()
                .find(|l| l.path.is_dir())
                .map(|l| l.path.clone())
                .unwrap_or_default();
        }
        if !st.selected_dir.as_os_str().is_empty() {
            let sel = st.selected_dir.clone();
            st.expanded.insert(sel);
        }
    }

    // ── 扫描 ─────────────────────────────────────────────────

    fn start_scan_all(self: &Rc<Self>) {
        let roots: Vec<(usize, PathBuf)> = self
            .st
            .borrow()
            .libs
            .iter()
            .enumerate()
            .filter(|(_, l)| l.path.is_dir())
            .map(|(i, l)| (i, l.path.clone()))
            .collect();

        if roots.is_empty() {
            self.st.borrow_mut().scan_rx = None;
            self.ui.set_status("".into());
            self.rebuild_libraries();
            self.rebuild_tree();
            if self.st.borrow().page == 1 {
                self.rebuild_cards();
            }
            return;
        }

        let (tx, rx) = channel();
        self.st.borrow_mut().scan_rx = Some(rx);
        self.ui.set_status("扫描中…".into());

        std::thread::spawn(move || {
            let mut out = Vec::new();
            for (i, root) in roots {
                out.push((i, var_pkg::scan(&root)));
            }
            let _ = tx.send(out);
        });
    }

    fn poll(self: &Rc<Self>) {
        let mut scanned = None;
        {
            let mut st = self.st.borrow_mut();
            if let Some(rx) = st.scan_rx.take() {
                match rx.try_recv() {
                    Ok(v) => scanned = Some(v),
                    Err(TryRecvError::Empty) => st.scan_rx = Some(rx),
                    Err(TryRecvError::Disconnected) => {}
                }
            }
        }
        if let Some(parts) = scanned {
            self.apply_scan(parts);
        }

        let mut results = Vec::new();
        while let Ok(r) = self.pool.rx.try_recv() {
            results.push(r);
        }
        if results.is_empty() {
            return;
        }

        let mut st = self.st.borrow_mut();
        let mut retry_cover = false;
        for r in results {
            st.pending.remove(&r.key);
            let decoded = r.rgba.map(|(w, h, rgba)| {
                let buf =
                    slint::SharedPixelBuffer::<slint::Rgba8Pixel>::clone_from_slice(&rgba, w, h);
                slint::Image::from_rgba8(buf)
            });

            if decoded.is_none() && r.error.is_some() {
                st.failed.insert(r.key);
            }
            if let Some(img) = &decoded {
                st.cache.insert(r.key, img.clone());
            }

            // 库封面
            if let Some(&idx) = st.cover_index.get(&r.key) {
                match &decoded {
                    Some(img) => {
                        if let Some(mut row) = st.libs_model.row_data(idx) {
                            row.cover = img.clone();
                            row.has_cover = true;
                            st.libs_model.set_row_data(idx, row);
                        }
                    }
                    None => retry_cover = true,
                }
            }

            // 卡片缩略图
            if let (Some(img), Some(&idx)) = (&decoded, st.key_index.get(&r.key)) {
                if let Some(mut card) = st.cards.row_data(idx) {
                    card.image = img.clone();
                    card.has_preview = true;
                    st.cards.set_row_data(idx, card);
                }
            }
        }
        drop(st);

        if retry_cover {
            self.rebuild_libraries();
        }

        let mut st = self.st.borrow_mut();
        if st.cache.len() > 600 {
            st.cache.clear();
        }
    }

    fn apply_scan(self: &Rc<Self>, parts: Vec<(usize, Vec<VarPackage>)>) {
        {
            let mut st = self.st.borrow_mut();
            st.all = parts.into_iter().flat_map(|(_, v)| v).collect();
            st.scan_rx = None;

            if !st.selected_dir.as_os_str().is_empty() {
                let ok = st.libs.iter().any(|l| st.selected_dir.starts_with(&l.path));
                if !ok {
                    st.selected_dir.clear();
                    st.selection.clear();
                }
            }
        }
        self.ui.set_status("".into());
        self.ensure_selection();
        self.rebuild_libraries();
        self.rebuild_tree();
        if self.st.borrow().page == 1 {
            self.rebuild_cards();
        }
    }

    // ── 模型重建 ─────────────────────────────────────────────

    fn rebuild_libraries(self: &Rc<Self>) {
        let mut jobs = Vec::new();
        {
            let mut st = self.st.borrow_mut();
            st.cover_index.clear();
            let all = std::mem::take(&mut st.all);
            let mut rows = Vec::with_capacity(st.libs.len());
            let libs: Vec<(String, PathBuf)> = st
                .libs
                .iter()
                .map(|l| (l.name.clone(), l.path.clone()))
                .collect();

            for (idx, (name, path)) in libs.iter().enumerate() {
                let missing = !path.is_dir();
                let mut cover_key = None;
                let mut cover_img = None;

                if !missing {
                    // 第一个有有效预览图的包作为封面。
                    for p in all.iter().filter(|p| p.path.starts_with(path)) {
                        let Some(preview) = &p.preview else { continue };
                        if st.failed.contains(&p.key) {
                            continue;
                        }
                        cover_key = Some(p.key);
                        if let Some(img) = st.cache.get(&p.key) {
                            cover_img = Some(img.clone());
                        } else if !st.pending.contains(&p.key) {
                            st.pending.insert(p.key);
                            jobs.push(Job {
                                key: p.key,
                                var: p.path.clone(),
                                preview: preview.clone(),
                            });
                        }
                        break;
                    }
                }

                if let Some(key) = cover_key {
                    st.cover_index.insert(key, idx);
                }

                rows.push(LibraryRow {
                    name: name.clone().into(),
                    path: path.display().to_string().into(),
                    vars: count_in(&all, path) as i32,
                    missing,
                    has_cover: cover_img.is_some(),
                    cover: cover_img.unwrap_or_default(),
                });
            }

            st.libs_model.set_vec(rows);
            st.all = all;
        }

        for job in jobs {
            self.pool.submit(job);
        }
    }

    fn rebuild_tree(&self) {
        let st = self.st.borrow();
        let mut rows = Vec::new();
        for lib in &st.libs {
            if lib.path.as_os_str().is_empty() {
                continue;
            }
            flatten_tree(
                &lib.path,
                0,
                &lib.name,
                &st.all,
                &st.expanded,
                &st.selected_dir,
                &mut rows,
            );
        }
        st.tree.set_vec(rows);
    }

    fn rebuild_cards(self: &Rc<Self>) {
        let mut st = self.st.borrow_mut();
        st.key_index.clear();

        let dir = st.selected_dir.clone();
        let all = std::mem::take(&mut st.all);
        let mut list: Vec<&VarPackage> = if dir.as_os_str().is_empty() {
            Vec::new()
        } else {
            all.iter().filter(|p| p.path.starts_with(&dir)).collect()
        };
        list.sort_by(|a, b| {
            a.package
                .to_lowercase()
                .cmp(&b.package.to_lowercase())
                .then_with(|| a.version.cmp(&b.version))
        });

        st.visible = list.iter().map(|p| p.path.clone()).collect();
        let mut cards = Vec::with_capacity(list.len());
        let mut jobs = Vec::new();

        for (idx, p) in list.iter().enumerate() {
            let cached = st.cache.get(&p.key).cloned();
            let has = cached.is_some();
            let (r, g, b) = p.kind.rgb();
            cards.push(VarCard {
                key: p.key.to_string().into(),
                creator: p.creator.clone().into(),
                name: p.package.clone().into(),
                version: version_text(&p.version).into(),
                badge: p.kind.label().into(),
                badge_color: slint::Color::from_rgb_u8(r, g, b),
                selected: st.selection.contains(&p.path),
                has_preview: has,
                image: cached.unwrap_or_default(),
                detail: format!("{} · 依赖 {}", var_pkg::human_size(p.size), p.deps).into(),
            });
            st.key_index.insert(p.key, idx);

            if !has && !st.failed.contains(&p.key) {
                if let Some(prev) = &p.preview {
                    st.pending.insert(p.key);
                    jobs.push(Job {
                        key: p.key,
                        var: p.path.clone(),
                        preview: prev.clone(),
                    });
                }
            }
        }

        let total = count_in(&all, &dir);
        st.cards.set_vec(cards);
        st.all = all;
        let shown = st.visible.len();
        let selected = st.selection.len();
        drop(st);

        for job in jobs {
            self.pool.submit(job);
        }

        self.ui.set_shown_count(shown as i32);
        self.ui.set_total_count(total as i32);
        self.ui.set_selected_count(selected as i32);
    }

    // ── 目录树 / 卡片交互 ─────────────────────────────────────

    fn select_dir(self: &Rc<Self>, dir: PathBuf) {
        {
            let mut st = self.st.borrow_mut();
            if st.selected_dir == dir {
                return;
            }
            st.selected_dir = dir;
        }
        self.rebuild_tree();
        self.rebuild_cards();
    }

    fn toggle_dir(self: &Rc<Self>, dir: PathBuf) {
        {
            let mut st = self.st.borrow_mut();
            if !st.expanded.remove(&dir) {
                st.expanded.insert(dir);
            }
        }
        self.rebuild_tree();
    }

    fn toggle_card(self: &Rc<Self>, idx: usize) {
        let mut st = self.st.borrow_mut();
        let Some(path) = st.visible.get(idx).cloned() else {
            return;
        };
        let selected = if st.selection.remove(&path) {
            false
        } else {
            st.selection.insert(path);
            true
        };
        if let Some(mut card) = st.cards.row_data(idx) {
            card.selected = selected;
            st.cards.set_row_data(idx, card);
        }
        self.ui.set_selected_count(st.selection.len() as i32);
    }

    fn clear_selection(self: &Rc<Self>) {
        let mut st = self.st.borrow_mut();
        st.selection.clear();
        for i in 0..st.cards.row_count() {
            if let Some(mut card) = st.cards.row_data(i) {
                if card.selected {
                    card.selected = false;
                    st.cards.set_row_data(i, card);
                }
            }
        }
        self.ui.set_selected_count(0);
    }

    // ── 库管理 ───────────────────────────────────────────────

    fn add_library(self: &Rc<Self>) {
        self.st.borrow_mut().dialog = DialogKind::Add;
        self.ui.set_dialog_mode(1);
        self.ui.set_dialog_name("".into());
        self.ui.set_dialog_path("".into());
        self.ui.set_dialog_error("".into());
        self.ui.set_dialog_open(true);
    }

    fn edit_library(self: &Rc<Self>, i: usize) {
        let (name, path) = {
            let st = self.st.borrow();
            let Some(l) = st.libs.get(i) else { return };
            (l.name.clone(), l.path.display().to_string())
        };
        self.st.borrow_mut().dialog = DialogKind::Edit(i);
        self.ui.set_dialog_mode(2);
        self.ui.set_dialog_name(name.into());
        self.ui.set_dialog_path(path.into());
        self.ui.set_dialog_error("".into());
        self.ui.set_dialog_open(true);
    }

    fn delete_library(self: &Rc<Self>, i: usize) {
        let name = {
            let st = self.st.borrow();
            let Some(l) = st.libs.get(i) else { return };
            l.name.clone()
        };
        self.st.borrow_mut().dialog = DialogKind::Delete(i);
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
            let _ = std::process::Command::new("explorer").arg(&path).spawn();
        } else {
            self.ui.set_status("目录不存在".into());
        }
    }

    fn browse_path(self: &Rc<Self>) {
        let current = PathBuf::from(self.ui.get_dialog_path().as_str());
        let start = if current.is_dir() {
            current
        } else {
            self.st
                .borrow()
                .libs
                .last()
                .map(|l| l.path.clone())
                .unwrap_or_default()
        };
        if let Some(dir) = rfd::FileDialog::new()
            .set_title("选择库目录")
            .set_directory(&start)
            .pick_folder()
        {
            self.ui
                .set_dialog_path(dir.display().to_string().into());
            if self.ui.get_dialog_name().trim().is_empty() {
                if let Some(name) = dir.file_name() {
                    self.ui
                        .set_dialog_name(name.to_string_lossy().to_string().into());
                }
            }
            self.ui.set_dialog_error("".into());
        }
    }

    fn confirm_dialog(self: &Rc<Self>) {
        let name = self.ui.get_dialog_name().trim().to_string();
        let path_text = self.ui.get_dialog_path().trim().to_string();

        if name.is_empty() {
            self.ui.set_dialog_error("请输入库名称".into());
            return;
        }
        if path_text.is_empty() {
            self.ui.set_dialog_error("请选择库目录".into());
            return;
        }
        let path = PathBuf::from(&path_text);
        if !path.is_dir() {
            self.ui.set_dialog_error("目录不存在，请选择有效目录".into());
            return;
        }

        let kind = self.st.borrow().dialog;
        let dup = self
            .st
            .borrow()
            .libs
            .iter()
            .enumerate()
            .any(|(i, l)| l.path == path && !matches!(kind, DialogKind::Edit(j) if i == j));
        if dup {
            self.ui.set_dialog_error("该目录已经在库中".into());
            return;
        }

        {
            let mut st = self.st.borrow_mut();
            match kind {
                DialogKind::Add => {
                    let id = st.libs.iter().map(|l| l.id).max().unwrap_or(0) + 1;
                    st.libs.push(Library {
                        id,
                        name,
                        path: path.clone(),
                    });
                    st.expanded.insert(path.clone());
                    st.selected_dir = path;
                }
                DialogKind::Edit(i) => {
                    if let Some(l) = st.libs.get_mut(i) {
                        let old = l.path.clone();
                        l.name = name;
                        l.path = path.clone();
                        if let Ok(rel) = st.selected_dir.strip_prefix(&old) {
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
            library::save(&st.libs);
        }

        self.ui.set_dialog_open(false);
        self.rebuild_libraries();
        self.start_scan_all();
    }

    fn cancel_dialog(self: &Rc<Self>) {
        self.st.borrow_mut().dialog = DialogKind::None;
        self.ui.set_dialog_open(false);
    }

    fn confirm_delete(self: &Rc<Self>) {
        let kind = self.st.borrow().dialog;
        let DialogKind::Delete(i) = kind else {
            self.ui.set_delete_open(false);
            return;
        };

        {
            let mut st = self.st.borrow_mut();
            if i < st.libs.len() {
                let lib = st.libs.remove(i);
                st.expanded.remove(&lib.path);
                if st.selected_dir.starts_with(&lib.path) {
                    st.selected_dir.clear();
                    st.selection.clear();
                }
                library::save(&st.libs);
            }
            st.dialog = DialogKind::None;
        }

        self.ui.set_delete_open(false);
        self.rebuild_libraries();
        self.ensure_selection();
        self.rebuild_tree();
        self.start_scan_all();
        if self.st.borrow().page == 1 {
            self.rebuild_cards();
        }
    }
}

fn version_text(version: &str) -> String {
    if version.is_empty() {
        String::new()
    } else {
        format!("v{version}")
    }
}

fn flatten_tree(
    dir: &Path,
    depth: usize,
    label: &str,
    all: &[VarPackage],
    expanded: &HashSet<PathBuf>,
    selected: &Path,
    rows: &mut Vec<TreeRow>,
) {
    let children = child_dirs(all, dir);

    rows.push(TreeRow {
        label: label.into(),
        path: dir.display().to_string().into(),
        depth: depth as i32,
        has_children: !children.is_empty(),
        expanded: expanded.contains(dir),
        selected: dir == selected,
        count: count_in(all, dir) as i32,
    });

    if !expanded.contains(dir) {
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
            all,
            expanded,
            selected,
            rows,
        );
    }
}

fn child_dirs(all: &[VarPackage], dir: &Path) -> Vec<PathBuf> {
    let mut set = BTreeSet::new();
    for p in all {
        if let Ok(rel) = p.path.strip_prefix(dir) {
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

fn count_in(all: &[VarPackage], dir: &Path) -> usize {
    if dir.as_os_str().is_empty() {
        return 0;
    }
    all.iter().filter(|p| p.path.starts_with(dir)).count()
}
