//! 检查 GitHub 上有没有新版本，并下载对应的 exe。
//!
//! **只认被标成 Latest 的那一份**（`GET /repos/{owner}/{repo}/releases/latest`）：
//! 发布工作流是「先编译、编译完再上传 exe」，编译期间那个 Release 已经存在但
//! 一个资产都没有 —— 按「谁版本号大谁算新」去查，那几分钟里就会查到一份下不了
//! 的新版本。Latest 是人工（或者发布脚本）等资产齐了才指过去的，用它当「发布
//! 完成」的信号，顺带也过滤掉草稿和预览版。
//!
//! 这里只管「查」和「下」：替换由调用方在下完之后做（可能是自动、也可能是用户
//! 点了「立即重启」）。调用方负责放到后台线程里跑（这里的函数是阻塞的），
//! 失败由调用方决定要不要重试。
//!
//! 下载**只校验长度**（GitHub 报的字节数要和新文件一致），不做签名验证：发布
//! 物没有签名链可验，而 TLS 已经挡住了传输途中的篡改。这一条写在这里是免得
//! 以后有人以为漏了 —— 真要挡住「发布资产被人换掉」，需要先给自己买代码签名
//! 证书（届时用 `WinVerifyTrust` 校验指纹即可）。
//!
//! 网络走 ureq，支持不使用代理、使用系统代理，以及用户自定义的
//! HTTP / HTTPS / SOCKS5 代理；请求：
//! `GET https://api.github.com/repos/{OWNER_REPO}/releases/latest`。
//!
//! 仓库固定指向 `cap153/vvr`，发布资产为 `vvr.exe`。

use std::io::Read;
use std::time::Duration;

use crate::settings::ProxyMode;
use ureq::Agent;
use ureq::config::Config;
use ureq::tls::{RootCerts, TlsConfig, TlsProvider};

/// 检查代理地址是否合法（支持 http / https / socks5 等 ureq 支持的协议）。
pub fn validate_proxy(raw: &str) -> Result<(), String> {
    ureq::Proxy::new(raw.trim())
        .map(|_| ())
        .map_err(|err| format!("代理地址无效：{err}"))
}

/// 解析 Windows 注册表里的 ProxyServer（可能是 `host:port` 或
/// `http=host:port;https=host:port` 这样的按协议列表）。
fn windows_proxy_url(raw: &str) -> Option<String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    if !raw.contains('=') {
        return Some(if raw.contains("://") {
            raw.to_string()
        } else {
            format!("http://{raw}")
        });
    }
    let mut http = None;
    let mut https = None;
    let mut socks = None;
    for part in raw.split(';') {
        let Some((scheme, addr)) = part.split_once('=') else {
            continue;
        };
        let addr = addr.trim();
        if addr.is_empty() {
            continue;
        }
        let scheme = scheme.trim().to_ascii_lowercase();
        let url = if addr.contains("://") {
            addr.to_string()
        } else {
            match scheme.as_str() {
                "http" | "https" => format!("http://{addr}"),
                "socks" | "socks5" | "socks5h" => format!("socks5://{addr}"),
                _ => continue,
            }
        };
        match scheme.as_str() {
            "https" => https = Some(url),
            "http" => http = Some(url),
            "socks" | "socks5" | "socks5h" => socks = Some(url),
            _ => {}
        }
    }
    https.or(http).or(socks)
}

/// 读取 Windows 系统代理；未开启或读取失败时退回环境变量。
#[cfg(windows)]
fn system_proxy() -> Option<ureq::Proxy> {
    use winreg::RegKey;
    use winreg::enums::HKEY_CURRENT_USER;
    const KEY: &str = r"Software\Microsoft\Windows\CurrentVersion\Internet Settings";
    let registry = (|| -> Option<ureq::Proxy> {
        let key = RegKey::predef(HKEY_CURRENT_USER).open_subkey(KEY).ok()?;
        let enabled: u32 = key.get_value("ProxyEnable").ok()?;
        if enabled == 0 {
            return None;
        }
        let server: String = key.get_value("ProxyServer").ok()?;
        let url = windows_proxy_url(&server)?;
        ureq::Proxy::new(&url).ok()
    })();
    registry.or_else(ureq::Proxy::try_from_env)
}

#[cfg(not(windows))]
fn system_proxy() -> Option<ureq::Proxy> {
    ureq::Proxy::try_from_env()
}

/// 为一次请求创建代理和 TLS 都已配置好的客户端。
pub(crate) fn build_agent(proxy: &ProxyMode, read_timeout: Duration) -> Result<Agent, String> {
    build_agent_with_redirects(proxy, read_timeout, 10)
}

/// 同上，但可指定最大重定向次数；0 表示由调用方自己处理 3xx。
pub(crate) fn build_agent_with_redirects(
    proxy: &ProxyMode,
    read_timeout: Duration,
    max_redirects: u32,
) -> Result<Agent, String> {
    let proxy_cfg = match proxy {
        ProxyMode::None => None,
        ProxyMode::System => system_proxy(),
        ProxyMode::Custom(url) => Some(
            ureq::Proxy::new(url.trim()).map_err(|err| format!("代理地址无效：{err}"))?,
        ),
    };
    let tls = TlsConfig::builder()
        .provider(TlsProvider::NativeTls)
        .root_certs(RootCerts::PlatformVerifier)
        .build();
    let config = Config::builder()
        .proxy(proxy_cfg)
        .http_status_as_error(false)
        .max_redirects(max_redirects)
        .https_only(true)
        .user_agent(format!("VVR/{}", crate::about::VERSION))
        .tls_config(tls)
        .timeout_resolve(Some(TIMEOUT))
        .timeout_connect(Some(TIMEOUT))
        .timeout_send_request(Some(TIMEOUT))
        .timeout_recv_response(Some(TIMEOUT))
        .timeout_per_read(Some(read_timeout))
        .build();
    Ok(config.new_agent())
}

/// 仓库坐标（改仓库名时只动这里）。
const OWNER_REPO: &str = "cap153/vvr";
/// 超时：连上/发/收都用 5 秒，失败就算了 —— 后台静默，不值得等待。
const TIMEOUT: Duration = Duration::from_millis(5_000);

/// 新版本信息。
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Release {
    /// 这份缓存来自哪个仓库；旧缓存（空）会直接判废，避免把测试仓库的资产当成新版。
    #[serde(default)]
    pub repo: String,
    /// 去掉 `v` 前缀的版本号，例如 `0.1.6`。
    pub version: String,
    /// Release 网页地址（点「打开发布页」用）。
    pub url: String,
    /// Release 正文解析出来的条目（关于页直接画在「新版本更新内容」下面）。
    pub items: Vec<crate::about::Item>,
    /// 这个构建该下的那个 exe 的地址（`assets[].browser_download_url`）。
    ///
    /// 老缓存里没有这个字段（`default`），当作「只能去发布页手动下」处理。
    #[serde(default)]
    pub asset_url: String,
    /// 那个文件的字节数（下载完成后核对长度用；0 = 不知道）。
    #[serde(default)]
    pub asset_size: u64,
}

/// 该下哪个资产。
fn asset_name() -> &'static str {
    "vvr.exe"
}

/// Release 正文最多展示多少条：GitHub 上那份正文可能夹着安装说明，画太长没意义。
const MAX_ITEMS: usize = 40;

/// 缓存文件：数据目录里的 `update.json`。落盘是为了让重启/托盘交接后
/// 还能恢复「发现新版本」的状态。
fn cache_path() -> std::path::PathBuf {
    crate::paths::data_dir().join("update.json")
}

/// 把查到的新版本写进缓存（失败只记日志：提示丢了不影响主流程）。
pub fn save_cached(release: &Release) {
    let path = cache_path();
    if let Some(dir) = path.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    match serde_json::to_string_pretty(release) {
        Ok(text) => {
            if let Err(err) = std::fs::write(&path, text) {
                eprintln!("[update] 写缓存失败：{err}");
            }
        }
        Err(err) => eprintln!("[update] 序列化缓存失败：{err}"),
    }
}

/// 读回缓存；文件不存在 / 坏了都当没有。
pub fn load_cached() -> Option<Release> {
    let text = std::fs::read_to_string(cache_path()).ok()?;
    let release: Release = serde_json::from_str(&text).ok()?;
    if release.repo != OWNER_REPO || !asset_url_matches(&release.asset_url) {
        return None;
    }
    Some(release)
}

/// 删掉缓存（已是最新、或者缓存的版本已经不新了）。
pub fn clear_cached() {
    let _ = std::fs::remove_file(cache_path());
}

/// `version` 比 `current` 新吗（缓存的版本还值不值得提示）。
pub fn is_newer(version: &str, current: &str) -> bool {
    compare_versions(version, current) == std::cmp::Ordering::Greater
}

/// 查一次。`Ok(None)` = 已是最新（或没有标记 Latest 的发布）；`Err` = 网络/解析失败。
pub fn check(proxy: &ProxyMode) -> Result<Option<Release>, String> {
    let (status, body) = get(&format!("/repos/{OWNER_REPO}/releases/latest"), proxy)?;
    // 仓库一个正式发布都没有时，这个地址返回 404。
    if status == 404 {
        return Ok(None);
    }
    if status != 200 {
        return Err(format!("GitHub 返回 HTTP {status}"));
    }
    latest_than(&body, crate::about::VERSION)
}

/// 解析 `/releases/latest` 的响应，判断它值不值得提示 + 有没有可下的文件。
fn latest_than(json: &str, current: &str) -> Result<Option<Release>, String> {
    let item: serde_json::Value =
        serde_json::from_str(json).map_err(|err| format!("解析 Release 失败：{err}"))?;
    Ok(release_of(&item, current))
}

/// 这一份发布值不值得提示：比当前新、是正式发布、而且**资产已经上传**。
fn release_of(item: &serde_json::Value, current: &str) -> Option<Release> {
    // 草稿和预览版一律跳过（用户只要正式版）。
    if item["draft"].as_bool().unwrap_or(false) || item["prerelease"].as_bool().unwrap_or(false) {
        return None;
    }
    let tag = item["tag_name"].as_str()?;
    let version = tag.trim().trim_start_matches(['v', 'V']).to_string();
    if !is_version(&version) {
        return None;
    }
    // 只有比当前版本新才考虑。
    if compare_versions(&version, current) != std::cmp::Ordering::Greater {
        return None;
    }
    // 没有本构建对应的那个文件就当没发：发布脚本是先上传资产再指 Latest，
    // 万一顺序反了，这里也不至于提示一个下不了的版本。
    let (asset_url, asset_size) = matching_asset(item)?;
    // 正文和 `docs/releases/<版本>.md` 是同一种极简 markdown，直接用
    // 同一套解析（`[修复]` 之类的标签也照样出徽章）。
    let mut items = crate::about::parse(item["body"].as_str().unwrap_or_default());
    items.truncate(MAX_ITEMS);
    Some(Release {
        repo: OWNER_REPO.to_string(),
        version,
        url: item["html_url"].as_str().unwrap_or_default().to_string(),
        items,
        asset_url,
        asset_size,
    })
}

/// 找出本构建该下的那个资产。
fn matching_asset(item: &serde_json::Value) -> Option<(String, u64)> {
    let want = asset_name();
    let list = item["assets"].as_array()?;
    let asset = list.iter().find(|a| a["name"].as_str() == Some(want))?;
    let url = asset["browser_download_url"].as_str()?.to_string();
    if !asset_url_matches(&url) {
        return None;
    }
    Some((url, asset["size"].as_u64().unwrap_or(0)))
}

/// 只接受当前仓库 Releases 下的资产地址，防止旧缓存或异常响应指向别的项目。
fn asset_url_matches(url: &str) -> bool {
    url.starts_with(&format!(
        "https://github.com/{OWNER_REPO}/releases/download/"
    ))
}

/// 版本号 `X.Y.Z` 或 `X.Y.Z-预发布`（与 `build.rs` 的规则保持一致）。
fn is_version(text: &str) -> bool {
    let (core, pre) = match text.split_once('-') {
        Some((core, pre)) => (core, Some(pre)),
        None => (text, None),
    };
    let parts: Vec<&str> = core.split('.').collect();
    let core_ok = parts.len() == 3
        && parts
            .iter()
            .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()));
    let pre_ok = pre.is_none_or(|p| {
        !p.is_empty() && p.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-')
    });
    core_ok && pre_ok
}

/// 版本比较：先比 `X.Y.Z`，正式版大于同号预览版，`rc.2` 大于 `rc.1`。
fn compare_versions(a: &str, b: &str) -> std::cmp::Ordering {
    fn core(v: &str) -> Vec<u32> {
        v.split('-')
            .next()
            .unwrap_or(v)
            .split('.')
            .map(|p| p.parse().unwrap_or(0))
            .collect()
    }
    fn pre(v: &str) -> Option<String> {
        v.split_once('-').map(|(_, pre)| pre.to_string())
    }
    match core(a).cmp(&core(b)) {
        std::cmp::Ordering::Equal => {}
        other => return other,
    }
    match (pre(a), pre(b)) {
        (None, None) => std::cmp::Ordering::Equal,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (Some(_), None) => std::cmp::Ordering::Less,
        (Some(a), Some(b)) => {
            let segments = |v: &str| -> Vec<String> { v.split('.').map(str::to_string).collect() };
            let (a, b) = (segments(&a), segments(&b));
            for (x, y) in a.iter().zip(b.iter()) {
                let ord = match (x.parse::<u32>(), y.parse::<u32>()) {
                    (Ok(x), Ok(y)) => x.cmp(&y),
                    _ => x.cmp(y),
                };
                if ord != std::cmp::Ordering::Equal {
                    return ord;
                }
            }
            a.len().cmp(&b.len())
        }
    }
}

/// 一次 HTTPS GET，返回状态码和响应体。
///
/// 状态码交给调用方判断：`/releases/latest` 在「一个正式发布都没有」时是 404，
/// 那是正常情况而不是错误；限流则是 403/429。
fn get(path: &str, proxy: &ProxyMode) -> Result<(u16, String), String> {
    let agent = build_agent(proxy, TIMEOUT)?;
    let url = format!("https://api.github.com{path}");
    let mut response = agent
        .get(&url)
        .header("Accept", "application/vnd.github+json")
        .header("X-GitHub-Api-Version", "2022-11-28")
        .call()
        .map_err(|err| format!("请求失败：{err}"))?;
    let status = response.status().as_u16();
    let body = response
        .body_mut()
        .with_config()
        .limit(4 * 1024 * 1024)
        .read_to_string()
        .map_err(|err| format!("读取响应失败：{err}"))?;
    Ok((status, body))
}

/// 下载上限：exe 一百多 MB 顶天了，再多必是出了问题。
const MAX_DOWNLOAD: u64 = 512 * 1024 * 1024;
/// 下载时读数据的超时：比查询宽松，几十 MB 走慢网络也要给足时间。
const READ_TIMEOUT: Duration = Duration::from_millis(60_000);

/// 把 `url` 下载到 `dest`，`on_progress(已写字节, 总字节)` 每读一块调一次
/// （总字节 `0` = 服务端没报长度）。
///
/// 先写 `<dest>.part`，字节数对上才改名 —— 半截文件永远不会被当成下载完成。
/// 重定向交给 ureq（默认跟随，且只接受 https）。
pub fn download(
    url: &str,
    dest: &std::path::Path,
    proxy: &ProxyMode,
    on_progress: &dyn Fn(u64, u64),
) -> Result<(), String> {
    let agent = build_agent(proxy, READ_TIMEOUT)?;
    let response = agent
        .get(url)
        .call()
        .map_err(|err| format!("下载失败：{err}"))?;
    let status = response.status().as_u16();
    if status != 200 {
        return Err(format!("下载返回 HTTP {status}"));
    }
    let total = response.body().content_length().unwrap_or(0);
    let mut reader = response.into_body().into_reader();
    let part = dest.with_extension("part");
    if let Some(dir) = dest.parent() {
        std::fs::create_dir_all(dir).map_err(|err| format!("建下载目录失败：{err}"))?;
    }

    let result = (|| -> Result<(), String> {
        use std::io::Write;
        let file = std::fs::File::create(&part)
            .map_err(|err| format!("建下载文件失败：{err}"))?;
        let mut file = std::io::BufWriter::new(file);
        let mut chunk = vec![0u8; 64 * 1024];
        let mut done: u64 = 0;
        loop {
            let read = reader
                .read(&mut chunk)
                .map_err(|err| format!("读取下载内容失败：{err}"))?;
            if read == 0 {
                break;
            }
            file.write_all(&chunk[..read])
                .map_err(|err| format!("写下载文件失败：{err}"))?;
            done += read as u64;
            if done > MAX_DOWNLOAD {
                return Err("下载内容过大".into());
            }
            on_progress(done, total);
        }
        // 必须先关文件再改名：Windows 上打开着的文件不能改名。
        file.flush()
            .map_err(|err| format!("写下载文件失败：{err}"))?;
        if total > 0 && done != total {
            return Err(format!("下载不完整（{done}/{total} 字节）"));
        }
        Ok(())
    })();
    if let Err(err) = result {
        let _ = std::fs::remove_file(&part);
        return Err(err);
    }
    std::fs::rename(&part, dest).map_err(|err| format!("保存下载文件失败：{err}"))?;
    Ok(())
}
