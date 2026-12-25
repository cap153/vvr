//! 后台缩略图解码：多线程池 + 结果通道。
//!
//! 主线程只负责发任务和收结果，zip 解压与图片解码都在 worker 里做，
//! 避免打开目录时界面卡顿。

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

use crate::var_pkg::{self, Preview};

/// 缩略图最大边长（卡片约 250px 宽，2x DPI 也够）。
pub const THUMB_W: u32 = 480;
pub const THUMB_H: u32 = 360;

#[derive(Clone)]
pub struct Job {
    pub key: u64,
    pub var: PathBuf,
    pub preview: Preview,
}

pub struct Loaded {
    pub key: u64,
    pub rgba: Option<(u32, u32, Vec<u8>)>,
    pub error: Option<String>,
}

/// 缩略图任务所属视图；切换视图或翻页时只保留当前可见范围的任务。
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Scope {
    Cards = 0,
    Libraries = 1,
    Cover = 2,
    VarPicker = 3,
    Orphan = 4,
    Duplicate = 5,
}

impl Scope {
    fn idx(self) -> usize {
        self as usize
    }
}

struct Task {
    job: Job,
    cancel: AtomicBool,
}

struct SchedState {
    queue: VecDeque<Arc<Task>>,
    tasks: HashMap<u64, Arc<Task>>,
    desired: [HashSet<u64>; 6],
}

impl SchedState {
    fn wanted(&self, key: u64) -> bool {
        self.desired.iter().any(|set| set.contains(&key))
    }
}

pub struct Pool {
    sched: Arc<(Mutex<SchedState>, Condvar)>,
    pub rx: Receiver<Loaded>,
}

/// 磁盘缩略图缓存预算（MB）。
pub const MIN_CACHE_MB: u32 = 64;
pub const MAX_CACHE_MB: u32 = 4096;
pub const DEFAULT_CACHE_MB: u32 = 256;

const MB: u64 = 1024 * 1024;
const DEFAULT_BUDGET: u64 = DEFAULT_CACHE_MB as u64 * MB;

/// 超了按最后修改时间删到 80%。
static DISK_BUDGET: AtomicU64 = AtomicU64::new(DEFAULT_BUDGET);
/// 预算每改一次 +1：裁剪途中改了预算，旧线程结束后要按新值再裁一次。
static BUDGET_GEN: AtomicU64 = AtomicU64::new(0);
/// 读、写、清理、裁剪共用一把锁，避免清空时还有 worker 往缓存里写。
static DISK_LOCK: Mutex<()> = Mutex::new(());

pub fn set_budget_bytes(bytes: u64) {
    let min = MIN_CACHE_MB as u64 * MB;
    let max = MAX_CACHE_MB as u64 * MB;
    DISK_BUDGET.store(bytes.clamp(min, max), Ordering::SeqCst);
    BUDGET_GEN.fetch_add(1, Ordering::SeqCst);
}

pub fn budget_bytes() -> u64 {
    DISK_BUDGET.load(Ordering::SeqCst)
}

fn disk_lock() -> std::sync::MutexGuard<'static, ()> {
    DISK_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

fn cache_path(key: u64) -> PathBuf {
    let hash = format!("{key:016x}");
    crate::paths::data_dir()
        .join("thumbs")
        .join(&hash[0..2])
        .join(format!("{hash}.jpg"))
}

fn load_disk(key: u64) -> Option<(u32, u32, Vec<u8>)> {
    let path = cache_path(key);
    let data = {
        let _guard = disk_lock();
        std::fs::read(&path).ok()?
    };
    let mut reader =
        image::ImageReader::new(std::io::Cursor::new(data)).with_guessed_format().ok()?;
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(THUMB_W * 4);
    limits.max_image_height = Some(THUMB_H * 4);
    limits.max_alloc = Some(32 * MB);
    reader.limits(limits);
    let img = reader.decode().ok()?;
    let rgba = img.to_rgba8();
    let (w, h) = rgba.dimensions();
    Some((w, h, rgba.into_raw()))
}

fn store_disk(key: u64, w: u32, h: u32, rgba: &[u8]) {
    if rgba.len() != (w as usize).saturating_mul(h as usize).saturating_mul(4) {
        return;
    }
    let mut rgb = Vec::with_capacity((w as usize) * (h as usize) * 3);
    for px in rgba.as_chunks::<4>().0 {
        rgb.extend_from_slice(&px[..3]);
    }
    let mut out = Vec::new();
    let encoder = image::codecs::jpeg::JpegEncoder::new_with_quality(&mut out, 82);
    if image::ImageEncoder::write_image(
        encoder,
        &rgb,
        w,
        h,
        image::ExtendedColorType::Rgb8,
    )
    .is_err()
    {
        return;
    }
    let path = cache_path(key);
    {
        let _guard = disk_lock();
        if let Some(dir) = path.parent() {
            let _ = std::fs::create_dir_all(dir);
        }
        let _ = std::fs::write(&path, out);
    }

    static WRITES: AtomicUsize = AtomicUsize::new(0);
    if WRITES.fetch_add(1, Ordering::Relaxed) % 300 == 299 {
        init_disk_cache();
    }
}

/// 启动时清一次过大的缩略图缓存（后台线程，不耽误开窗）。
pub fn init_disk_cache() {
    static TRIMMING: AtomicBool = AtomicBool::new(false);
    if TRIMMING.swap(true, Ordering::SeqCst) {
        return;
    }
    thread::spawn(|| {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                TRIMMING.store(false, Ordering::SeqCst);
            }
        }
        let _reset = Reset;
        let generation = BUDGET_GEN.load(Ordering::SeqCst);
        let root = crate::paths::data_dir().join("thumbs");
        {
            let _guard = disk_lock();
            let mut files: Vec<(PathBuf, u64, std::time::SystemTime)> = Vec::new();
            if let Ok(dirs) = std::fs::read_dir(&root) {
                for dir in dirs.flatten() {
                    let Ok(entries) = std::fs::read_dir(dir.path()) else {
                        continue;
                    };
                    for entry in entries.flatten() {
                        let Ok(meta) = entry.metadata() else { continue };
                        if meta.is_file() {
                            files.push((
                                entry.path(),
                                meta.len(),
                                meta.modified().unwrap_or(std::time::UNIX_EPOCH),
                            ));
                        }
                    }
                }
            }
            let mut total: u64 = files.iter().map(|(_, size, _)| *size).sum();
            let budget = budget_bytes();
            if total > budget {
                files.sort_by_key(|(_, _, time)| *time);
                let target = (budget as f64 * 0.8) as u64;
                for (path, size, _) in files {
                    if total <= target {
                        break;
                    }
                    if std::fs::remove_file(&path).is_ok() {
                        total = total.saturating_sub(size);
                    }
                }
            }
        }
        drop(_reset);
        if generation != BUDGET_GEN.load(Ordering::SeqCst) {
            init_disk_cache();
        }
    });
}

fn usage_of(root: &std::path::Path) -> u64 {
    let Ok(dirs) = std::fs::read_dir(root) else {
        return 0;
    };
    let mut total = 0u64;
    for dir in dirs.flatten() {
        let Ok(entries) = std::fs::read_dir(dir.path()) else {
            continue;
        };
        for entry in entries.flatten() {
            if let Ok(meta) = entry.metadata()
                && meta.is_file()
            {
                total = total.saturating_add(meta.len());
            }
        }
    }
    total
}

/// 当前磁盘缩略图缓存占用了多少字节。
pub fn disk_cache_usage() -> u64 {
    let _guard = disk_lock();
    usage_of(&crate::paths::data_dir().join("thumbs"))
}

fn clear_dir(root: &std::path::Path) -> std::io::Result<()> {
    if root.exists() {
        std::fs::remove_dir_all(root)?;
    }
    std::fs::create_dir_all(root)
}

/// 手动清空磁盘缩略图缓存。内存里的图不动，界面不会突然变空；
/// 下次需要时再从 .var 重新生成。
pub fn clear_disk_cache() -> Result<(), String> {
    let _guard = disk_lock();
    clear_dir(&crate::paths::data_dir().join("thumbs"))
        .map_err(|e| format!("清空缩略图缓存失败: {e}"))
}

fn finish_task(sched: &Arc<(Mutex<SchedState>, Condvar)>, task: &Arc<Task>) {
    let (lock, _) = &**sched;
    let mut s = lock.lock().unwrap_or_else(|e| e.into_inner());
    if s.tasks
        .get(&task.job.key)
        .is_some_and(|cur| Arc::ptr_eq(cur, task))
    {
        s.tasks.remove(&task.job.key);
    }
}

fn next_task(sched: &Arc<(Mutex<SchedState>, Condvar)>) -> Arc<Task> {
    let (lock, cv) = &**sched;
    let mut s = lock.lock().unwrap_or_else(|e| e.into_inner());
    loop {
        while let Some(task) = s.queue.pop_front() {
            if task.cancel.load(Ordering::Relaxed) {
                continue;
            }
            if s.tasks
                .get(&task.job.key)
                .is_some_and(|cur| Arc::ptr_eq(cur, &task))
            {
                return task;
            }
        }
        s = cv.wait(s).unwrap_or_else(|e| e.into_inner());
    }
}

fn prune_canceled(s: &mut SchedState) {
    let mut queue = std::mem::take(&mut s.queue);
    queue.retain(|task| {
        if task.cancel.load(Ordering::Relaxed) {
            if s.tasks
                .get(&task.job.key)
                .is_some_and(|cur| Arc::ptr_eq(cur, task))
            {
                s.tasks.remove(&task.job.key);
            }
            false
        } else {
            true
        }
    });
    s.queue = queue;
}

enum SendOutcome {
    Sent,
    Canceled,
    Disconnected,
}

fn send_loaded(tx: &SyncSender<Loaded>, mut item: Loaded, cancel: &AtomicBool) -> SendOutcome {
    loop {
        if cancel.load(Ordering::Relaxed) {
            return SendOutcome::Canceled;
        }
        match tx.try_send(item) {
            Ok(()) => return SendOutcome::Sent,
            Err(TrySendError::Full(v)) => {
                item = v;
                thread::sleep(Duration::from_millis(5));
            }
            Err(TrySendError::Disconnected(_)) => return SendOutcome::Disconnected,
        }
    }
}

impl Pool {
    pub fn new() -> Self {
        let (out_tx, rx) = sync_channel::<Loaded>(8);
        let sched = Arc::new((
            Mutex::new(SchedState {
                queue: VecDeque::new(),
                tasks: HashMap::new(),
                desired: std::array::from_fn(|_| HashSet::new()),
            }),
            Condvar::new(),
        ));

        let threads = thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
            .clamp(2, 8);

        for _ in 0..threads {
            let sched = sched.clone();
            let out_tx = out_tx.clone();
            thread::spawn(move || {
                loop {
                    let task = next_task(&sched);
                    let canceled = || task.cancel.load(Ordering::Relaxed);
                    let job = &task.job;
                    let res = if canceled() {
                        Err("已取消".into())
                    } else {
                        match load_disk(job.key) {
                            Some(hit) => Ok(hit),
                            None => {
                                if canceled() {
                                    Err("已取消".into())
                                } else {
                                    let r = var_pkg::load_with_cancel(
                                        &job.var,
                                        &job.preview,
                                        THUMB_W,
                                        THUMB_H,
                                        canceled,
                                    );
                                    if let Ok((w, h, rgba)) = &r
                                        && !canceled()
                                    {
                                        store_disk(job.key, *w, *h, rgba);
                                    }
                                    r
                                }
                            }
                        }
                    };
                    if canceled() {
                        finish_task(&sched, &task);
                        continue;
                    }
                    let loaded = match res {
                        Ok(rgba) => Loaded {
                            key: job.key,
                            rgba: Some(rgba),
                            error: None,
                        },
                        Err(e) => Loaded {
                            key: job.key,
                            rgba: None,
                            error: Some(e),
                        },
                    };
                    let sent = send_loaded(&out_tx, loaded, &task.cancel);
                    finish_task(&sched, &task);
                    if matches!(sent, SendOutcome::Disconnected) {
                        return;
                    }
                }
            });
        }

        Self { sched, rx }
    }

    /// 只保留当前视图这一批任务；之前排队的旧任务直接丢弃，正在解码的旧任务会被取消。
    pub fn schedule(&self, scope: Scope, jobs: Vec<Job>) {
        let idx = scope.idx();
        let new_keys: HashSet<u64> = jobs.iter().map(|j| j.key).collect();
        let (lock, cv) = &*self.sched;
        let mut s = lock.lock().unwrap_or_else(|e| e.into_inner());
        s.desired[idx] = new_keys;

        for task in s.tasks.values() {
            if !s.wanted(task.job.key) {
                task.cancel.store(true, Ordering::Relaxed);
            }
        }
        prune_canceled(&mut s);

        for job in jobs {
            let key = job.key;
            let existing = s.tasks.get(&key).cloned();
            if let Some(existing) = existing {
                if !existing.cancel.load(Ordering::Relaxed) {
                    // 同一张图已经在排队/解码，其他视图或同一视图不用重复提交。
                    continue;
                }
                if s.tasks
                    .get(&key)
                    .is_some_and(|cur| Arc::ptr_eq(cur, &existing))
                {
                    s.tasks.remove(&key);
                }
                s.queue.retain(|task| !Arc::ptr_eq(task, &existing));
            }
            let task = Arc::new(Task {
                job,
                cancel: AtomicBool::new(false),
            });
            s.tasks.insert(key, task.clone());
            s.queue.push_back(task);
        }
        cv.notify_all();
    }

    pub fn cancel_scope(&self, scope: Scope) {
        let idx = scope.idx();
        let (lock, cv) = &*self.sched;
        let mut s = lock.lock().unwrap_or_else(|e| e.into_inner());
        s.desired[idx].clear();
        for task in s.tasks.values() {
            if !s.wanted(task.job.key) {
                task.cancel.store(true, Ordering::Relaxed);
            }
        }
        prune_canceled(&mut s);
        cv.notify_all();
    }

    pub fn cancel_all(&self) {
        let (lock, cv) = &*self.sched;
        let mut s = lock.lock().unwrap_or_else(|e| e.into_inner());
        for set in &mut s.desired {
            set.clear();
        }
        for task in s.tasks.values() {
            task.cancel.store(true, Ordering::Relaxed);
        }
        s.queue.clear();
        s.tasks.clear();
        cv.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_budget_is_clamped_to_limits() {
        let old = budget_bytes();
        set_budget_bytes(1);
        assert_eq!(budget_bytes(), MIN_CACHE_MB as u64 * MB);
        set_budget_bytes(u64::MAX);
        assert_eq!(budget_bytes(), MAX_CACHE_MB as u64 * MB);
        set_budget_bytes(old);
    }

    #[test]
    fn usage_and_clear_work_on_generated_files() {
        let root = std::env::temp_dir().join(format!(
            "vvr-thumbs-usage-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("aa")).unwrap();
        std::fs::create_dir_all(root.join("bb")).unwrap();
        std::fs::write(root.join("aa").join("x.jpg"), b"1234").unwrap();
        std::fs::write(root.join("bb").join("y.jpg"), b"123456").unwrap();
        assert_eq!(usage_of(&root), 10);
        clear_dir(&root).unwrap();
        assert_eq!(usage_of(&root), 0);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn clear_dir_removes_generated_files() {
        let root = std::env::temp_dir().join(format!(
            "vvr-thumbs-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("aa")).unwrap();
        std::fs::write(root.join("aa").join("x.jpg"), b"x").unwrap();
        std::fs::write(root.join("y.jpg"), b"y").unwrap();

        clear_dir(&root).unwrap();
        assert!(root.is_dir());
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0);
        let _ = std::fs::remove_dir_all(&root);
    }
}
