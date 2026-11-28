//! 后台缩略图解码：多线程池 + 结果通道。
//!
//! 主线程只负责发任务和收结果，zip 解压与图片解码都在 worker 里做，
//! 避免打开目录时界面卡顿。

use std::path::PathBuf;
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
                    let res = var_pkg::load(&job.var, &job.preview, THUMB_W, THUMB_H);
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
