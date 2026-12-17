//! Windows 内存基准：采样指定 PID 或启动命令后的进程，并按预算检查。
//!
//! 用法：
//!   vvr-membench --pid <PID> [--duration-ms 3000]
//!   vvr-membench [--duration-ms 3000] -- <程序> [参数...]
//!
//! 预算默认 160 MB 工作集 / 120 MB 私有提交，可用 `--budget-mb 0` 关闭。

use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const DEFAULT_DURATION_MS: u64 = 3000;
const DEFAULT_INTERVAL_MS: u64 = 100;
const DEFAULT_BUDGET_MB: f64 = 160.0;
const DEFAULT_PRIVATE_BUDGET_MB: f64 = 120.0;

struct Options {
    pid: Option<u32>,
    duration_ms: u64,
    interval_ms: u64,
    budget_mb: f64,
    private_budget_mb: f64,
    json: bool,
    keep: bool,
    label: String,
    command: Vec<String>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            pid: None,
            duration_ms: DEFAULT_DURATION_MS,
            interval_ms: DEFAULT_INTERVAL_MS,
            budget_mb: DEFAULT_BUDGET_MB,
            private_budget_mb: DEFAULT_PRIVATE_BUDGET_MB,
            json: false,
            keep: false,
            label: String::new(),
            command: Vec::new(),
        }
    }
}

fn parse_budget(v: &str, name: &str) -> Result<f64, String> {
    let n: f64 = v.parse().map_err(|_| format!("无效 {name}: {v}"))?;
    if !n.is_finite() || n < 0.0 {
        return Err(format!("{name} 必须是非负有限数字: {v}"));
    }
    Ok(n)
}

fn usage() {
    println!(
        "\
Windows 内存基准与预算检查

用法:
  vvr-membench --pid <PID> [选项]
  vvr-membench [选项] -- <程序> [参数...]

选项:
  --pid <PID>              采样已有进程（不会结束它）
  --duration-ms <毫秒>      采样时长，默认 3000；0 表示等子进程退出
  --interval-ms <毫秒>      采样间隔，默认 100
  --budget-mb <MB>         工作集峰值预算，默认 160；0 关闭
  --private-budget-mb <MB> 私有提交峰值预算，默认 120；0 关闭
  --json                   输出单行 JSON
  --label <名称>           结果里的进程标签
  --keep                   启动命令模式到点后保留子进程（默认结束自己启动的子进程）
  -h, --help               显示帮助

退出码: 0 通过 / 1 超出预算或采样失败 / 2 参数错误"
    );
}

fn parse_args() -> Result<Options, String> {
    let mut opts = Options::default();
    let mut args = std::env::args().skip(1);
    let mut command = Vec::new();
    while let Some(arg) = args.next() {
        if arg == "--" {
            command.extend(args.by_ref());
            break;
        }
        match arg.as_str() {
            "-h" | "--help" => {
                usage();
                std::process::exit(0);
            }
            "--pid" => {
                let v = args.next().ok_or("--pid 缺少值")?;
                let pid: u32 = v.parse().map_err(|_| format!("无效 PID: {v}"))?;
                if pid == 0 {
                    return Err("PID 必须大于 0".into());
                }
                opts.pid = Some(pid);
            }
            "--duration-ms" => {
                let v = args.next().ok_or("--duration-ms 缺少值")?;
                opts.duration_ms = v
                    .parse()
                    .map_err(|_| format!("无效 duration-ms: {v}"))?;
            }
            "--interval-ms" => {
                let v = args.next().ok_or("--interval-ms 缺少值")?;
                let n: u64 = v
                    .parse()
                    .map_err(|_| format!("无效 interval-ms: {v}"))?;
                if n == 0 {
                    return Err("interval-ms 必须大于 0".into());
                }
                opts.interval_ms = n;
            }
            "--budget-mb" => {
                let v = args.next().ok_or("--budget-mb 缺少值")?;
                opts.budget_mb = parse_budget(&v, "budget-mb")?;
            }
            "--private-budget-mb" => {
                let v = args.next().ok_or("--private-budget-mb 缺少值")?;
                opts.private_budget_mb = parse_budget(&v, "private-budget-mb")?;
            }
            "--json" => opts.json = true,
            "--keep" => opts.keep = true,
            "--label" => {
                opts.label = args.next().ok_or("--label 缺少值")?;
            }
            _ if arg.starts_with("--") => return Err(format!("未知选项: {arg}")),
            _ => {
                command.push(arg);
                command.extend(args.by_ref());
                break;
            }
        }
    }
    opts.command = command;
    if opts.pid.is_none() && opts.command.is_empty() {
        return Err("需要 --pid <PID> 或 -- <程序> [参数...]".into());
    }
    if opts.pid.is_some() && !opts.command.is_empty() {
        return Err("--pid 和启动命令不能同时使用".into());
    }
    if opts.label.is_empty() {
        opts.label = if let Some(pid) = opts.pid {
            format!("pid-{pid}")
        } else {
            opts.command
                .first()
                .map(|s| {
                    std::path::Path::new(s)
                        .file_name()
                        .map(|n| n.to_string_lossy().into_owned())
                        .unwrap_or_else(|| s.clone())
                })
                .unwrap_or_default()
        };
    }
    Ok(opts)
}

#[derive(Clone, Copy, Default)]
struct MemorySample {
    working_set: u64,
    private_bytes: u64,
}

#[cfg(windows)]
fn sample_process(pid: u32) -> Result<MemorySample, String> {
    use std::mem::{size_of, zeroed};
    use windows_sys::Win32::Foundation::CloseHandle;
    use windows_sys::Win32::System::ProcessStatus::{
        GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS, PROCESS_MEMORY_COUNTERS_EX,
    };
    use windows_sys::Win32::System::Threading::{
        OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_VM_READ,
    };
    unsafe {
        let handle = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_VM_READ, 0, pid);
        if handle.is_null() {
            return Err(format!(
                "打开进程 {pid} 失败: {}",
                std::io::Error::last_os_error()
            ));
        }
        let mut counters: PROCESS_MEMORY_COUNTERS_EX = zeroed();
        counters.cb = size_of::<PROCESS_MEMORY_COUNTERS_EX>() as u32;
        let ok = GetProcessMemoryInfo(
            handle,
            &mut counters as *mut PROCESS_MEMORY_COUNTERS_EX as *mut PROCESS_MEMORY_COUNTERS,
            size_of::<PROCESS_MEMORY_COUNTERS_EX>() as u32,
        );
        let err = std::io::Error::last_os_error();
        CloseHandle(handle);
        if ok == 0 {
            return Err(format!("读取进程 {pid} 内存失败: {err}"));
        }
        Ok(MemorySample {
            working_set: counters.WorkingSetSize as u64,
            private_bytes: counters.PrivateUsage as u64,
        })
    }
}

#[cfg(not(windows))]
fn sample_process(_pid: u32) -> Result<MemorySample, String> {
    Err("内存基准工具仅支持 Windows".into())
}

fn mb(bytes: u64) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

struct Summary {
    samples: u32,
    last: MemorySample,
    max_working: u64,
    max_private: u64,
    sum_working: f64,
    sum_private: f64,
    duration: Duration,
}

impl Summary {
    fn new() -> Self {
        Self {
            samples: 0,
            last: MemorySample::default(),
            max_working: 0,
            max_private: 0,
            sum_working: 0.0,
            sum_private: 0.0,
            duration: Duration::ZERO,
        }
    }

    fn push(&mut self, sample: MemorySample) {
        self.samples += 1;
        self.last = sample;
        self.max_working = self.max_working.max(sample.working_set);
        self.max_private = self.max_private.max(sample.private_bytes);
        self.sum_working += mb(sample.working_set);
        self.sum_private += mb(sample.private_bytes);
    }

    fn avg_working(&self) -> f64 {
        if self.samples == 0 {
            0.0
        } else {
            self.sum_working / self.samples as f64
        }
    }

    fn avg_private(&self) -> f64 {
        if self.samples == 0 {
            0.0
        } else {
            self.sum_private / self.samples as f64
        }
    }
}

fn main() {
    let opts = match parse_args() {
        Ok(o) => o,
        Err(e) => {
            eprintln!("参数错误: {e}");
            usage();
            std::process::exit(2);
        }
    };

    let mut child = if opts.pid.is_some() {
        None
    } else {
        let program = &opts.command[0];
        let mut cmd = Command::new(program);
        cmd.args(&opts.command[1..])
            .stdin(Stdio::null())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());
        match cmd.spawn() {
            Ok(c) => Some(c),
            Err(e) => {
                eprintln!("启动 {program} 失败: {e}");
                std::process::exit(1);
            }
        }
    };
    let pid = match opts.pid {
        Some(pid) => pid,
        None => child.as_ref().map(|c| c.id()).unwrap_or(0),
    };

    let start = Instant::now();
    let duration = Duration::from_millis(opts.duration_ms);
    let interval = Duration::from_millis(opts.interval_ms);
    let mut summary = Summary::new();
    let mut sample_error: Option<String> = None;
    let mut child_exited = false;

    loop {
        match sample_process(pid) {
            Ok(sample) => summary.push(sample),
            Err(e) => {
                if summary.samples == 0 {
                    sample_error = Some(e);
                }
                child_exited = true;
            }
        }
        if let Some(c) = child.as_mut() {
            if let Ok(Some(_)) = c.try_wait() {
                child_exited = true;
            }
        }
        if child_exited {
            break;
        }
        if opts.duration_ms > 0 && start.elapsed() >= duration {
            break;
        }
        let elapsed = start.elapsed();
        let wait = if opts.duration_ms > 0 {
            interval.min(duration.saturating_sub(elapsed))
        } else {
            interval
        };
        if wait.is_zero() {
            break;
        }
        std::thread::sleep(wait);
    }

    if let Some(mut c) = child.take() {
        if !opts.keep && c.try_wait().ok().flatten().is_none() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }

    summary.duration = start.elapsed();

    if let Some(err) = sample_error {
        eprintln!("采样失败: {err}");
        std::process::exit(1);
    }
    if summary.samples == 0 {
        eprintln!("没有采到任何样本（进程可能已退出）");
        std::process::exit(1);
    }

    let working_budget = opts.budget_mb;
    let private_budget = opts.private_budget_mb;
    let working_over = working_budget > 0.0 && mb(summary.max_working) > working_budget;
    let private_over = private_budget > 0.0 && mb(summary.max_private) > private_budget;
    let ok = !working_over && !private_over;

    if opts.json {
        println!(
            "{{\"label\":\"{}\",\"pid\":{},\"samples\":{},\"duration_ms\":{},\"working_set_mb\":{:.1},\"peak_working_set_mb\":{:.1},\"avg_working_set_mb\":{:.1},\"private_mb\":{:.1},\"peak_private_mb\":{:.1},\"avg_private_mb\":{:.1},\"budget_mb\":{:.1},\"private_budget_mb\":{:.1},\"ok\":{}}}",
            json_escape(&opts.label),
            pid,
            summary.samples,
            summary.duration.as_millis(),
            mb(summary.last.working_set),
            mb(summary.max_working),
            summary.avg_working(),
            mb(summary.last.private_bytes),
            mb(summary.max_private),
            summary.avg_private(),
            working_budget,
            private_budget,
            if ok { "true" } else { "false" },
        );
    } else {
        println!(
            "{} (pid {}), {} 个样本, {:.1}s",
            opts.label,
            pid,
            summary.samples,
            summary.duration.as_secs_f64()
        );
        println!(
            "工作集: 当前 {:.1} MB / 峰值 {:.1} MB / 均值 {:.1} MB / 预算 {}",
            mb(summary.last.working_set),
            mb(summary.max_working),
            summary.avg_working(),
            budget_text(working_budget)
        );
        println!(
            "私有提交: 当前 {:.1} MB / 峰值 {:.1} MB / 均值 {:.1} MB / 预算 {}",
            mb(summary.last.private_bytes),
            mb(summary.max_private),
            summary.avg_private(),
            budget_text(private_budget)
        );
        if ok {
            println!("结果: PASS");
        } else {
            println!("结果: FAIL");
        }
    }
    std::process::exit(if ok { 0 } else { 1 });
}

fn budget_text(mb: f64) -> String {
    if mb > 0.0 {
        format!("{mb:.1} MB")
    } else {
        "关闭".into()
    }
}

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}
