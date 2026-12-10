//! 后台缩略图解码：多线程池 + 结果通道。
//!
//! 主线程只负责发任务和收结果，zip 解压与图片解码都在 worker 里做，
//! 避免打开目录时界面卡顿。

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;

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

pub struct Pool {
    tx: Sender<Job>,
    pub rx: Receiver<Loaded>,
}

/// 磁盘缩略图缓存预算：超了按最后修改时间删到 80%。
const DISK_MAX_BYTES: u64 = 256 * 1024 * 1024;

fn cache_path(key: u64) -> PathBuf {
    let hash = format!("{key:016x}");
    crate::paths::data_dir()
        .join("thumbs")
        .join(&hash[0..2])
        .join(format!("{hash}.jpg"))
}

fn load_disk(key: u64) -> Option<(u32, u32, Vec<u8>)> {
    let path = cache_path(key);
    let data = std::fs::read(&path).ok()?;
    let img = image::load_from_memory(&data).ok()?;
    let rgba = img.to_rgba8();
    let (w, h) = rgba.dimensions();
    Some((w, h, rgba.into_raw()))
}

fn store_disk(key: u64, w: u32, h: u32, rgba: &[u8]) {
    let Some(img) = image::RgbaImage::from_raw(w, h, rgba.to_vec()) else {
        return;
    };
    let rgb = image::DynamicImage::ImageRgba8(img).to_rgb8();
    let mut out = Vec::new();
    let encoder = image::codecs::jpeg::JpegEncoder::new_with_quality(&mut out, 82);
    if image::ImageEncoder::write_image(
        encoder,
        rgb.as_raw(),
        w,
        h,
        image::ExtendedColorType::Rgb8,
    )
    .is_err()
    {
        return;
    }
    let path = cache_path(key);
    if let Some(dir) = path.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let _ = std::fs::write(&path, out);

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
        let root = crate::paths::data_dir().join("thumbs");
        let mut files: Vec<(PathBuf, u64, std::time::SystemTime)> = Vec::new();
        let Ok(dirs) = std::fs::read_dir(&root) else {
            return;
        };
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
        let mut total: u64 = files.iter().map(|(_, size, _)| *size).sum();
        if total <= DISK_MAX_BYTES {
            return;
        }
        files.sort_by_key(|(_, _, time)| *time);
        let target = (DISK_MAX_BYTES as f64 * 0.8) as u64;
        for (path, size, _) in files {
            if total <= target {
                break;
            }
            if std::fs::remove_file(&path).is_ok() {
                total = total.saturating_sub(size);
            }
        }
    });
}

impl Pool {
    pub fn new() -> Self {
        let (tx, job_rx) = channel::<Job>();
        let (out_tx, rx) = channel::<Loaded>();
        let job_rx = Arc::new(Mutex::new(job_rx));

        let threads = thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
            .clamp(2, 8);

        for _ in 0..threads {
            let job_rx = job_rx.clone();
            let out_tx = out_tx.clone();
            thread::spawn(move || {
                loop {
                    let job = {
                        let guard = match job_rx.lock() {
                            Ok(g) => g,
                            Err(_) => return,
                        };
                        match guard.recv() {
                            Ok(j) => j,
                            Err(_) => return,
                        }
                    };
                    let res = match load_disk(job.key) {
                        Some(hit) => Ok(hit),
                        None => {
                            let r = var_pkg::load(&job.var, &job.preview, THUMB_W, THUMB_H);
                            if let Ok((w, h, rgba)) = &r {
                                store_disk(job.key, *w, *h, rgba);
                            }
                            r
                        }
                    };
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
                    if out_tx.send(loaded).is_err() {
                        return;
                    }
                }
            });
        }

        Self { tx, rx }
    }

    pub fn submit(&self, job: Job) {
        let _ = self.tx.send(job);
    }
}
