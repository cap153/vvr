//! 依赖补全：本地缺失依赖闭包 + VaM Hub 免费资源递归解析。

use std::cell::Cell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::Sender;

use crate::deps::version_cmp;
use crate::hub::{DepKey, HubClient, HubInfo, VersionReq};
use crate::settings::ProxyMode;
use crate::var_pkg::VarPackage;

pub const STATUS_DOWNLOADABLE: u8 = 1;
pub const STATUS_UNAVAILABLE: u8 = 2;
pub const STATUS_DOWNLOADING: u8 = 3;
pub const STATUS_DOWNLOADED: u8 = 4;
pub const STATUS_FAILED: u8 = 5;
const PACKAGE_INDEX_THRESHOLD: usize = 900;

#[derive(Clone)]
pub struct MissingDep {
    pub creator: String,
    pub package: String,
    pub required: String,
    pub base: String,
    pub status: u8,
    pub progress: f32,
    pub size: u64,
    pub download_url: String,
    pub filename: String,
    pub error: String,
}

impl MissingDep {
    fn new(key: &DepKey) -> Self {
        Self {
            creator: key.creator.clone(),
            package: key.package.clone(),
            required: key.raw_version.clone(),
            base: key.base(),
            status: STATUS_UNAVAILABLE,
            progress: 0.0,
            size: 0,
            download_url: String::new(),
            filename: String::new(),
            error: String::new(),
        }
    }

    pub fn display_name(&self) -> String {
        format!("{}.{}", self.creator, self.package)
    }

    pub fn dep_key(&self) -> Option<DepKey> {
        DepKey::parse(&format!("{}.{}.{}", self.creator, self.package, self.required))
    }
}

struct Candidate {
    idx: usize,
    version: String,
}

struct InstalledPkg {
    dependencies: Vec<String>,
}

pub struct InstalledIndex {
    packages: Vec<InstalledPkg>,
    exact: HashMap<String, usize>,
    by_base: HashMap<String, Vec<Candidate>>,
    by_path: HashMap<String, usize>,
}

impl InstalledIndex {
    pub fn from_packages(packages: &[VarPackage], libraries: &[PathBuf]) -> Self {
        let mut keyed: Vec<(usize, String, usize)> = packages
            .iter()
            .enumerate()
            .map(|(i, p)| (order_of(&p.path, libraries), crate::deps::path_key(&p.path), i))
            .collect();
        keyed.sort();
        let mut index = Self {
            packages: Vec::new(),
            exact: HashMap::new(),
            by_base: HashMap::new(),
            by_path: HashMap::new(),
        };
        for (_, path_key, pkg_idx) in keyed {
            let p = &packages[pkg_idx];
            let meta_idx = index.packages.len();
            index.packages.push(InstalledPkg {
                dependencies: p.dependencies.clone(),
            });
            if !path_key.is_empty() {
                index.by_path.entry(path_key).or_insert(meta_idx);
            }
            for base in crate::deps::identity_bases(p) {
                let exact_key = format!("{base}.{}", p.version.to_lowercase());
                index.exact.entry(exact_key).or_insert(meta_idx);
                let list = index.by_base.entry(base).or_default();
                if !list.iter().any(|c| c.idx == meta_idx) {
                    list.push(Candidate {
                        idx: meta_idx,
                        version: p.version.clone(),
                    });
                }
            }
        }
        for list in index.by_base.values_mut() {
            list.sort_by(|a, b| version_cmp(&b.version, &a.version));
        }
        index
    }

    fn resolve(&self, dep: &str) -> Option<usize> {
        let key = dep.trim().to_lowercase();
        if key.is_empty() {
            return None;
        }
        if let Some(base) = key.strip_suffix(".latest") {
            return self.by_base.get(base).and_then(|list| list.first()).map(|c| c.idx);
        }
        if let Some((base, min)) = key.rsplit_once(".min.") {
            let list = self.by_base.get(base)?;
            return list
                .iter()
                .find(|c| version_cmp(&c.version, min) != std::cmp::Ordering::Less)
                .map(|c| c.idx);
        }
        self.exact.get(&key).copied()
    }

    fn latest_version(&self, base: &str) -> Option<String> {
        self.by_base
            .get(base)
            .and_then(|list| list.first())
            .map(|c| c.version.clone())
    }

    fn collect_installed(
        &self,
        start: usize,
        visited: &mut HashSet<usize>,
        missing: &mut Vec<String>,
        latest: &mut Vec<String>,
    ) {
        let mut queue = VecDeque::from([start]);
        while let Some(idx) = queue.pop_front() {
            if !visited.insert(idx) {
                continue;
            }
            for dep in &self.packages[idx].dependencies {
                if let Some(hit) = self.resolve(dep) {
                    if is_latest(dep) {
                        latest.push(dep.clone());
                    }
                    queue.push_back(hit);
                } else {
                    missing.push(dep.clone());
                }
            }
        }
    }
}

pub struct ScanSeed {
    pub index: Arc<InstalledIndex>,
    pub initial_missing: Vec<String>,
    pub check_latest: Vec<String>,
    pub visited_installed: HashSet<usize>,
}

pub fn build_seed(
    selected: &HashSet<PathBuf>,
    preset_deps: &[String],
    packages: &[VarPackage],
    libraries: &[PathBuf],
) -> ScanSeed {
    let index = Arc::new(InstalledIndex::from_packages(packages, libraries));
    let mut visited = HashSet::new();
    let mut missing = Vec::new();
    let mut check_latest = Vec::new();
    let mut queue = VecDeque::new();
    for path in selected {
        if let Some(&idx) = index.by_path.get(&crate::deps::path_key(path)) {
            queue.push_back(idx);
        }
    }
    for dep in preset_deps {
        if let Some(idx) = index.resolve(dep) {
            if is_latest(dep) {
                check_latest.push(dep.clone());
            }
            queue.push_back(idx);
        } else {
            missing.push(dep.clone());
        }
    }
    while let Some(idx) = queue.pop_front() {
        if !visited.insert(idx) {
            continue;
        }
        for dep in &index.packages[idx].dependencies {
            if let Some(hit) = index.resolve(dep) {
                if is_latest(dep) {
                    check_latest.push(dep.clone());
                }
                queue.push_back(hit);
            } else {
                missing.push(dep.clone());
            }
        }
    }
    let mut seen_latest = HashSet::new();
    check_latest.retain(|dep| seen_latest.insert(dep.trim().to_lowercase()));
    ScanSeed {
        index,
        initial_missing: missing,
        check_latest,
        visited_installed: visited,
    }
}

pub enum ScanEvent {
    Progress { done: u32 },
    Done(Vec<MissingDep>),
    Failed(String),
}

fn is_latest(dep: &str) -> bool {
    dep.trim().to_lowercase().ends_with(".latest")
}

fn req_rank(req: &VersionReq) -> u8 {
    match req {
        VersionReq::Latest => 0,
        VersionReq::Min(_) => 1,
        VersionReq::Exact(_) => 2,
    }
}

fn requirement_key(req: &VersionReq) -> String {
    match req {
        VersionReq::Latest => "latest".into(),
        VersionReq::Min(min) => format!("min.{min}"),
        VersionReq::Exact(version) => version.clone(),
    }
}

fn entry_key(key: &DepKey) -> String {
    format!("{}|{}", key.base(), requirement_key(&key.req))
}

fn add_missing(
    raw: &str,
    entries: &mut Vec<MissingDep>,
    by_key: &mut HashMap<String, usize>,
    pending: &mut Vec<usize>,
) {
    let Some(key) = DepKey::parse(raw) else {
        return;
    };
    let key_id = entry_key(&key);
    if by_key.contains_key(&key_id) {
        return;
    }
    let idx = entries.len();
    by_key.insert(key_id, idx);
    entries.push(MissingDep::new(&key));
    pending.push(idx);
}

fn hub_request_name(dep: &DepKey) -> String {
    match &dep.req {
        VersionReq::Latest | VersionReq::Min(_) => {
            format!("{}.{}.latest", dep.creator, dep.package)
        }
        VersionReq::Exact(version) => {
            format!("{}.{}.{}", dep.creator, dep.package, version)
        }
    }
}

struct LatestCheck {
    raw: String,
    local_version: String,
}

fn queue_latest(
    raw: &str,
    index: &InstalledIndex,
    pending: &mut HashMap<String, LatestCheck>,
    checked: &HashSet<String>,
) {
    if !is_latest(raw) {
        return;
    }
    let Some(key) = DepKey::parse(raw) else {
        return;
    };
    let base = key.base();
    if checked.contains(&base) || pending.contains_key(&base) {
        return;
    }
    let Some(local_version) = index.latest_version(&base) else {
        return;
    };
    pending.insert(
        base,
        LatestCheck {
            raw: raw.trim().to_string(),
            local_version,
        },
    );
}

struct DownloadPlan {
    idx: usize,
    info: HubInfo,
}

enum QueryTarget {
    Entry(usize),
    Latest { base: String, check: LatestCheck },
}

struct QueryGroup {
    request: String,
    targets: Vec<QueryTarget>,
}

type PlanMetaResult = Result<(u64, Vec<String>), String>;

fn fetch_plan_dependencies(
    client: &HubClient,
    plans: &[DownloadPlan],
    cancel: &Arc<AtomicBool>,
    max_workers: usize,
) -> Vec<(usize, PlanMetaResult)> {
    if plans.is_empty() {
        return Vec::new();
    }
    let max_workers = max_workers.clamp(1, 8);
    let next = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(plans.len().min(max_workers));
        for _ in 0..plans.len().clamp(1, max_workers) {
            let client = client.clone();
            let cancel = Arc::clone(cancel);
            let next = &next;
            handles.push(scope.spawn(move || {
                let mut out = Vec::new();
                loop {
                    if cancel.load(Ordering::Acquire) {
                        break;
                    }
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    if i >= plans.len() {
                        break;
                    }
                    let plan = &plans[i];
                    let mut result = client.fetch_dependencies(&plan.info, &cancel);
                    if result.is_err() && !cancel.load(Ordering::Acquire) {
                        result = client.fetch_dependencies(&plan.info, &cancel);
                    }
                    out.push((plan.idx, result));
                }
                out
            }));
        }
        let mut out = Vec::new();
        for handle in handles {
            if let Ok(mut part) = handle.join() {
                out.append(&mut part);
            }
        }
        out
    })
}

pub fn scan(
    seed: ScanSeed,
    proxy: ProxyMode,
    cancel: Arc<AtomicBool>,
    tx: Sender<ScanEvent>,
) {
    let mut entries: Vec<MissingDep> = Vec::new();
    let mut by_key: HashMap<String, usize> = HashMap::new();
    let mut pending_entries: Vec<usize> = Vec::new();
    for dep in &seed.initial_missing {
        add_missing(dep, &mut entries, &mut by_key, &mut pending_entries);
    }
    let mut pending_latest: HashMap<String, LatestCheck> = HashMap::new();
    let mut checked_latest: HashSet<String> = HashSet::new();
    for dep in &seed.check_latest {
        queue_latest(dep, &seed.index, &mut pending_latest, &checked_latest);
    }
    if pending_entries.is_empty() && pending_latest.is_empty() {
        let _ = tx.send(ScanEvent::Done(entries));
        return;
    }
    let proxied = !matches!(&proxy, ProxyMode::None);
    let client = match HubClient::new(&proxy) {
        Ok(client) => client,
        Err(err) => {
            let _ = tx.send(ScanEvent::Failed(err));
            return;
        }
    };
    let mut processed = 0u32;
    let mut installed_visited = seed.visited_installed.clone();
    let mut package_index: Option<HashMap<String, String>> = None;
    let mut package_index_failed = false;
    loop {
        if cancel.load(Ordering::Acquire) {
            return;
        }
        if pending_entries.is_empty() && pending_latest.is_empty() {
            break;
        }
        let mut entry_list = std::mem::take(&mut pending_entries);
        entry_list.sort_unstable();
        entry_list.dedup();
        let latest_list = std::mem::take(&mut pending_latest);
        for base in latest_list.keys() {
            checked_latest.insert(base.clone());
        }
        let latest_list = if latest_list.len() >= PACKAGE_INDEX_THRESHOLD && !package_index_failed {
            if package_index.is_none() {
                match client.fetch_package_index(&cancel) {
                    Ok(index) => package_index = Some(index),
                    Err(_) => package_index_failed = true,
                }
            }
            if let Some(index) = package_index.as_ref() {
                latest_list
                    .into_iter()
                    .filter(|(base, check)| {
                        index.get(base).is_some_and(|hub| {
                            version_cmp(hub, &check.local_version)
                                == std::cmp::Ordering::Greater
                        })
                    })
                    .collect()
            } else {
                latest_list
            }
        } else {
            latest_list
        };
        let mut queries: HashMap<String, QueryGroup> = HashMap::new();
        for idx in entry_list {
            let Some(dep) = entries[idx].dep_key() else {
                entries[idx].status = STATUS_UNAVAILABLE;
                processed += 1;
                continue;
            };
            let request = hub_request_name(&dep);
            let lower = request.to_lowercase();
            queries
                .entry(lower)
                .or_insert_with(|| QueryGroup {
                    request,
                    targets: Vec::new(),
                })
                .targets
                .push(QueryTarget::Entry(idx));
        }
        for (base, check) in latest_list {
            let Some(dep) = DepKey::parse(&check.raw) else {
                processed += 1;
                continue;
            };
            let request = hub_request_name(&dep);
            let lower = request.to_lowercase();
            queries
                .entry(lower)
                .or_insert_with(|| QueryGroup {
                    request,
                    targets: Vec::new(),
                })
                .targets
                .push(QueryTarget::Latest { base, check });
        }
        if queries.is_empty() {
            continue;
        }
        let names: Vec<String> = queries.values().map(|group| group.request.clone()).collect();
        let found = match client.find_packages(&names, &cancel) {
            Ok(found) => found,
            Err(err) => {
                let _ = tx.send(ScanEvent::Failed(err));
                return;
            }
        };
        let mut plans: Vec<DownloadPlan> = Vec::new();
        for (lower, group) in queries {
            let info = found.get(&lower).cloned().flatten();
            for target in group.targets {
                match target {
                    QueryTarget::Entry(idx) => {
                        let valid = entries[idx].dep_key().and_then(|dep| {
                            let info = info.as_ref()?;
                            (info.base == dep.base() && dep.req.matches(&info.version))
                                .then(|| info.clone())
                        });
                        if let Some(info) = valid {
                            entries[idx].status = STATUS_DOWNLOADABLE;
                            entries[idx].error.clear();
                            entries[idx].size = info.size;
                            entries[idx].download_url = info.download_url.clone();
                            entries[idx].filename = info.filename.clone();
                            plans.push(DownloadPlan { idx, info });
                        } else {
                            entries[idx].status = STATUS_UNAVAILABLE;
                            if info.is_some() {
                                entries[idx].error = "Hub 返回的版本不匹配".into();
                            }
                        }
                        processed += 1;
                    }
                    QueryTarget::Latest { base, check } => {
                        processed += 1;
                        let Some(info) = info.as_ref() else {
                            continue;
                        };
                        if info.base != base
                            || version_cmp(&info.version, &check.local_version)
                                != std::cmp::Ordering::Greater
                        {
                            continue;
                        }
                        let Some(dep) = DepKey::parse(&check.raw) else {
                            continue;
                        };
                        let key_id = entry_key(&dep);
                        if by_key.contains_key(&key_id) {
                            continue;
                        }
                        let idx = entries.len();
                        let mut entry = MissingDep::new(&dep);
                        entry.status = STATUS_DOWNLOADABLE;
                        entry.size = info.size;
                        entry.download_url = info.download_url.clone();
                        entry.filename = info.filename.clone();
                        entries.push(entry);
                        by_key.insert(key_id, idx);
                        plans.push(DownloadPlan {
                            idx,
                            info: info.clone(),
                        });
                    }
                }
            }
        }
        let _ = tx.send(ScanEvent::Progress { done: processed });
        let results =
            fetch_plan_dependencies(&client, &plans, &cancel, if proxied { 4 } else { 8 });
        if cancel.load(Ordering::Acquire) {
            return;
        }
        let mut discovered_missing: Vec<String> = Vec::new();
        let mut discovered_latest: Vec<String> = Vec::new();
        for (idx, result) in results {
            match result {
                Ok((size, deps)) => {
                    if let Some(entry) = entries.get_mut(idx)
                        && size > 0
                    {
                        entry.size = size;
                    }
                    for dep in deps {
                        if let Some(hit) = seed.index.resolve(&dep) {
                            if is_latest(&dep) {
                                discovered_latest.push(dep.clone());
                            }
                            seed.index.collect_installed(
                                hit,
                                &mut installed_visited,
                                &mut discovered_missing,
                                &mut discovered_latest,
                            );
                        } else {
                            discovered_missing.push(dep);
                        }
                    }
                }
                Err(err) => {
                    if let Some(entry) = entries.get_mut(idx) {
                        entry.error = err;
                    }
                }
            }
        }
        for dep in discovered_missing {
            add_missing(&dep, &mut entries, &mut by_key, &mut pending_entries);
        }
        for dep in discovered_latest {
            queue_latest(
                &dep,
                &seed.index,
                &mut pending_latest,
                &checked_latest,
            );
        }
    }
    entries.sort_by(|a, b| {
        let a_ok = a.status == STATUS_DOWNLOADABLE;
        let b_ok = b.status == STATUS_DOWNLOADABLE;
        b_ok.cmp(&a_ok)
            .then_with(|| a.base.cmp(&b.base))
            .then_with(|| {
                req_rank(&VersionReq::parse(&b.required))
                    .cmp(&req_rank(&VersionReq::parse(&a.required)))
            })
    });
    let mut seen_files = HashSet::new();
    entries.retain(|entry| {
        if entry.status == STATUS_DOWNLOADABLE && !entry.filename.is_empty() {
            seen_files.insert(entry.filename.to_lowercase())
        } else {
            true
        }
    });
    let _ = tx.send(ScanEvent::Done(entries));
}

fn order_of(path: &Path, libraries: &[PathBuf]) -> usize {
    libraries
        .iter()
        .position(|root| is_under(path, root))
        .unwrap_or(usize::MAX)
}

fn is_under(path: &Path, root: &Path) -> bool {
    let key = crate::deps::path_key(path);
    let root = crate::deps::path_key(root);
    let root = root.trim_end_matches('\\');
    key == root || key.starts_with(&(root.to_string() + "\\"))
}

pub struct DownloadItem {
    pub index: usize,
    pub download_url: String,
    pub filename: String,
    pub size: u64,
}

pub enum DownloadEvent {
    TempDir { path: String },
    Started { index: usize },
    Progress {
        done: u64,
        total: u64,
        files_done: u32,
        files_total: u32,
    },
    ItemProgress { index: usize, progress: f32 },
    Finished { index: usize, error: Option<String> },
    Done { ok: u32 },
}

pub fn download_all(
    items: Vec<DownloadItem>,
    dir: PathBuf,
    proxy: ProxyMode,
    cancel: Arc<AtomicBool>,
    tx: Sender<DownloadEvent>,
) {
    let client = match HubClient::new(&proxy) {
        Ok(client) => client,
        Err(err) => {
            for item in items {
                let _ = tx.send(DownloadEvent::Finished {
                    index: item.index,
                    error: Some(err.clone()),
                });
            }
            let _ = tx.send(DownloadEvent::Done { ok: 0 });
            return;
        }
    };
    let temp_dir = crate::tmp_store::target_temp_root(&dir)
        .unwrap_or_else(|_| dir.join(".vvr-temp"));
    let _ = tx.send(DownloadEvent::TempDir {
        path: temp_dir.to_string_lossy().to_string(),
    });
    let total_bytes: u64 = items.iter().map(|item| item.size).sum();
    let total_files = items.len() as u32;
    let done_bytes = AtomicU64::new(0);
    let done_files = AtomicU32::new(0);
    let ok_count = AtomicU32::new(0);
    let next = AtomicUsize::new(0);
    let proxied = !matches!(&proxy, ProxyMode::None);
    let worker_count = items.len().clamp(1, if proxied { 2 } else { 4 });
    std::thread::scope(|scope| {
        for _ in 0..worker_count {
            let client = client.clone();
            let cancel = cancel.clone();
            let tx = tx.clone();
            let items = &items;
            let dir = &dir;
            let next = &next;
            let done_bytes = &done_bytes;
            let done_files = &done_files;
            let ok_count = &ok_count;
            scope.spawn(move || {
                loop {
                    if cancel.load(Ordering::Acquire) {
                        break;
                    }
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    let Some(item) = items.get(i) else {
                        break;
                    };
                    let _ = tx.send(DownloadEvent::Started { index: item.index });
                    let last = Cell::new(0u64);
                    let last_progress = Cell::new(0.0f32);
                    let result = client.download(
                        &item.download_url,
                        &item.filename,
                        item.size,
                        dir,
                        &cancel,
                        &|done, total| {
                            let denom = if total > 0 { total } else { item.size };
                            if denom > 0 {
                                let progress =
                                    ((done as f64 / denom as f64).clamp(0.0, 1.0)) as f32;
                                if (progress - last_progress.get()).abs() > 0.0005 {
                                    last_progress.set(progress);
                                    let _ = tx.send(DownloadEvent::ItemProgress {
                                        index: item.index,
                                        progress,
                                    });
                                }
                            }
                            let prev = last.get();
                            if done == prev {
                                return;
                            }
                            last.set(done);
                            let total_done = if done > prev {
                                let delta = done - prev;
                                done_bytes.fetch_add(delta, Ordering::Relaxed) + delta
                            } else {
                                let back = prev - done;
                                let _ = done_bytes.try_update(
                                    Ordering::Relaxed,
                                    Ordering::Relaxed,
                                    |cur| Some(cur.saturating_sub(back)),
                                );
                                done_bytes.load(Ordering::Relaxed)
                            };
                            let _ = tx.send(DownloadEvent::Progress {
                                done: total_done,
                                total: total_bytes,
                                files_done: done_files.load(Ordering::Relaxed),
                                files_total: total_files,
                            });
                        },
                    );
                    match &result {
                        Ok(_) => {
                            if last.get() == 0 && item.size > 0 {
                                let total_done =
                                    done_bytes.fetch_add(item.size, Ordering::Relaxed) + item.size;
                                let _ = tx.send(DownloadEvent::Progress {
                                    done: total_done,
                                    total: total_bytes,
                                    files_done: done_files.load(Ordering::Relaxed),
                                    files_total: total_files,
                                });
                            }
                            ok_count.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(_) => {
                            let contribution = last.get();
                            if contribution > 0 {
                                let _ = done_bytes.try_update(
                                    Ordering::Relaxed,
                                    Ordering::Relaxed,
                                    |cur| Some(cur.saturating_sub(contribution)),
                                );
                            }
                        }
                    }
                    done_files.fetch_add(1, Ordering::Relaxed);
                    let _ = tx.send(DownloadEvent::Finished {
                        index: item.index,
                        error: result.err(),
                    });
                    let _ = tx.send(DownloadEvent::Progress {
                        done: done_bytes.load(Ordering::Relaxed),
                        total: total_bytes,
                        files_done: done_files.load(Ordering::Relaxed),
                        files_total: total_files,
                    });
                }
            });
        }
    });
    let _ = tx.send(DownloadEvent::Done {
        ok: ok_count.load(Ordering::Relaxed),
    });
}
