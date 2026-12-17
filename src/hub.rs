//! VaM Hub 免费资源检索与下载。
//!
//! 检索使用 Hub 的批量接口 `POST /citizenx/api.php`（`findPackages`），
//! 一次可查询多个“作者.包名.版本”；下载沿用资源下载地址，由 Hub 303 到 CDN。
//! 首次访问的年龄确认通过页面的 `vamhubconsent=yes` Cookie 完成。

use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde_json::Value;
use ureq::Agent;

use crate::settings::ProxyMode;

const HUB_BASE: &str = "https://hub.virtamate.com";
const API_URL: &str = "https://hub.virtamate.com/citizenx/api.php";
const PACKAGE_INDEX_URL: &str = "https://s3cdn.virtamate.com/data/packages.json";
const COOKIE: &str = "vamhubconsent=yes";
const MAX_META: u64 = 1024 * 1024;
const MAX_API: u64 = 8 * 1024 * 1024;
const MAX_PACKAGE_INDEX: u64 = 32 * 1024 * 1024;
const API_BATCH: usize = 300;
const RANGE_CHUNK: u64 = 256 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VersionReq {
    Latest,
    Min(String),
    Exact(String),
}

impl VersionReq {
    pub fn parse(raw: &str) -> Self {
        let text = raw.trim();
        let lower = text.to_ascii_lowercase();
        if lower == "latest" {
            Self::Latest
        } else if let Some(min) = lower.strip_prefix("min.") {
            Self::Min(min.to_string())
        } else {
            Self::Exact(lower.trim_start_matches('v').to_string())
        }
    }

    pub fn matches(&self, version: &str) -> bool {
        let version = version.trim().trim_start_matches(['v', 'V']);
        match self {
            Self::Latest => !version.is_empty(),
            Self::Min(min) => crate::deps::version_cmp(version, min) != std::cmp::Ordering::Less,
            Self::Exact(exact) => crate::deps::version_cmp(version, exact) == std::cmp::Ordering::Equal,
        }
    }
}

#[derive(Clone, Debug)]
pub struct DepKey {
    pub creator: String,
    pub package: String,
    pub raw_version: String,
    pub req: VersionReq,
}

impl DepKey {
    pub fn parse(raw: &str) -> Option<Self> {
        let raw = raw.trim();
        let lower = raw.to_ascii_lowercase();
        let (head, version) = if lower.ends_with(".latest") {
            let at = raw.len() - ".latest".len();
            (&raw[..at], &raw[at + 1..])
        } else if let Some(at) = lower.rfind(".min.") {
            (&raw[..at], &raw[at + 1..])
        } else {
            raw.rsplit_once('.')?
        };
        let (creator, package) = head.split_once('.')?;
        let creator = creator.trim();
        let package = package.trim();
        let version = version.trim();
        if creator.is_empty() || package.is_empty() || version.is_empty() {
            return None;
        }
        Some(Self {
            creator: creator.to_string(),
            package: package.to_string(),
            raw_version: version.to_string(),
            req: VersionReq::parse(version),
        })
    }

    pub fn base(&self) -> String {
        format!("{}.{}", self.creator, self.package).to_lowercase()
    }
}

#[derive(Clone, Debug)]
pub struct HubInfo {
    pub filename: String,
    pub version: String,
    pub base: String,
    pub size: u64,
    pub download_url: String,
    pub resource_id: String,
}

#[derive(Clone)]
pub struct HubClient {
    agent: Agent,
}

impl HubClient {
    pub fn new(proxy: &ProxyMode) -> Result<Self, String> {
        Ok(Self {
            agent: crate::update::build_agent_with_redirects(
                proxy,
                Duration::from_secs(30),
                0,
            )?,
        })
    }

    fn post_api(&self, body: &str, cancel: &AtomicBool) -> Result<String, String> {
        let mut attempt = 0;
        loop {
            if cancel.load(Ordering::Acquire) {
                return Err("已取消".into());
            }
            let mut response = self
                .agent
                .post(API_URL)
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .header("Cookie", COOKIE)
                .send(body.as_bytes())
                .map_err(|err| format!("请求 Hub 失败：{err}"))?;
            let status = response.status().as_u16();
            if matches!(status, 429 | 500..=599) && attempt < 2 {
                attempt += 1;
                std::thread::sleep(Duration::from_millis(700 * attempt));
                continue;
            }
            if status != 200 {
                return Err(format!("Hub 批量查询返回 HTTP {status}"));
            }
            return response
                .body_mut()
                .with_config()
                .limit(MAX_API)
                .read_to_string()
                .map_err(|err| format!("读取 Hub 响应失败：{err}"));
        }
    }

    pub fn find_packages(
        &self,
        names: &[String],
        cancel: &AtomicBool,
    ) -> Result<HashMap<String, Option<HubInfo>>, String> {
        let mut out = HashMap::new();
        for chunk in names.chunks(API_BATCH) {
            if cancel.load(Ordering::Acquire) {
                return Err("已取消".into());
            }
            let body = serde_json::json!({
                "source": "VaM",
                "action": "findPackages",
                "packages": chunk.join(","),
            })
            .to_string();
            let text = self.post_api(&body, cancel)?;
            let value: Value =
                serde_json::from_str(&text).map_err(|err| format!("解析 Hub 响应失败：{err}"))?;
            if let Some(packages) = value.get("packages").and_then(Value::as_object) {
                for (key, value) in packages {
                    out.insert(key.trim().to_lowercase(), parse_api_info(value));
                }
            }
        }
        Ok(out)
    }

    fn resolve_chunk(
        &self,
        download_url: &str,
        cancel: &AtomicBool,
    ) -> Result<(String, u64, Vec<u8>), String> {
        let mut current = download_url.to_string();
        for _ in 0..8 {
            if cancel.load(Ordering::Acquire) {
                return Err("已取消".into());
            }
            let response = self
                .agent
                .get(&current)
                .header("Cookie", COOKIE)
                .header("Range", &format!("bytes=0-{}", RANGE_CHUNK - 1))
                .header("Accept-Language", "en-US,en;q=0.9")
                .call()
                .map_err(|err| format!("探测下载地址失败：{err}"))?;
            let status = response.status().as_u16();
            if matches!(status, 301 | 302 | 303 | 307 | 308)
                && let Some(next) = redirect_location(&current, &response)
            {
                current = next;
                continue;
            }
            if status != 206 && status != 200 {
                return Err(format!("下载地址返回 HTTP {status}"));
            }
            let total = if status == 206 {
                response
                    .headers()
                    .get("content-range")
                    .and_then(|v| v.to_str().ok())
                    .and_then(parse_content_range_total)
                    .or_else(|| response.body().content_length())
                    .unwrap_or(0)
            } else {
                response.body().content_length().unwrap_or(0)
            };
            let mut body = Vec::new();
            response
                .into_body()
                .into_reader()
                .take(RANGE_CHUNK)
                .read_to_end(&mut body)
                .map_err(|err| format!("读取远程包失败：{err}"))?;
            return Ok((current, total, body));
        }
        Err("下载地址重定向次数过多".into())
    }

    pub fn fetch_package_index(&self, cancel: &AtomicBool) -> Result<HashMap<String, String>, String> {
        if cancel.load(Ordering::Acquire) {
            return Err("已取消".into());
        }
        let mut response = self
            .agent
            .get(PACKAGE_INDEX_URL)
            .header("Cookie", COOKIE)
            .header("Accept", "application/json")
            .header("Accept-Language", "en-US,en;q=0.9")
            .call()
            .map_err(|err| format!("请求 Hub 包索引失败：{err}"))?;
        let status = response.status().as_u16();
        if status != 200 {
            return Err(format!("Hub 包索引返回 HTTP {status}"));
        }
        let text = response
            .body_mut()
            .with_config()
            .limit(MAX_PACKAGE_INDEX)
            .read_to_string()
            .map_err(|err| format!("读取 Hub 包索引失败：{err}"))?;
        let value: Value =
            serde_json::from_str(&text).map_err(|err| format!("解析 Hub 包索引失败：{err}"))?;
        let Some(files) = value.as_object() else {
            return Err("Hub 包索引格式无效".into());
        };
        let mut latest: HashMap<String, String> = HashMap::new();
        for filename in files.keys() {
            let Some((base, version)) = parse_var_filename(filename) else {
                continue;
            };
            let base = base.to_lowercase();
            let replace = latest
                .get(&base)
                .is_none_or(|cur| crate::deps::version_cmp(&version, cur) == std::cmp::Ordering::Greater);
            if replace {
                latest.insert(base, version);
            }
        }
        Ok(latest)
    }

    fn fetch_detail_dependencies(
        &self,
        info: &HubInfo,
        cancel: &AtomicBool,
    ) -> Result<Vec<String>, String> {
        if info.resource_id.is_empty() {
            return Err("缺少资源编号".into());
        }
        let body = serde_json::json!({
            "source": "VaM",
            "action": "getResourceDetail",
            "latest_image": "Y",
            "resource_id": info.resource_id,
        })
        .to_string();
        let text = self.post_api(&body, cancel)?;
        let value: Value = serde_json::from_str(&text)
            .map_err(|err| format!("解析 Hub 资源详情失败：{err}"))?;
        let mut dependencies = Vec::new();
        if let Some(map) = value.get("dependencies").and_then(Value::as_object) {
            for entries in map.values() {
                let Some(array) = entries.as_array() else {
                    continue;
                };
                for dep in array {
                    if let Some(name) = dep.get("filename").and_then(Value::as_str) {
                        let name = name.trim();
                        if !name.is_empty() && !name.eq_ignore_ascii_case("null") {
                            dependencies.push(name.to_string());
                        }
                    }
                }
            }
        }
        dependencies.sort();
        dependencies.dedup();
        Ok(dependencies)
    }

    pub fn fetch_dependencies(
        &self,
        info: &HubInfo,
        cancel: &AtomicBool,
    ) -> Result<(u64, Vec<String>), String> {
        let result = (|| -> Result<(u64, Vec<String>), String> {
            let (cdn_url, probed_size, cache) = self.resolve_chunk(&info.download_url, cancel)?;
            let size = if probed_size > 0 { probed_size } else { info.size };
            if size == 0 {
                return Err("下载响应缺少大小".into());
            }
            let reader = RemoteZipReader {
                agent: &self.agent,
                url: cdn_url,
                len: size,
                pos: 0,
                cache_start: 0,
                cache,
                cancel,
            };
            let dependencies = read_meta(reader)?;
            Ok((size, dependencies))
        })();
        match result {
            Ok(value) => Ok(value),
            Err(err) => {
                if cancel.load(Ordering::Acquire) {
                    return Err(err);
                }
                let dependencies = self.fetch_detail_dependencies(info, cancel)?;
                Ok((info.size, dependencies))
            }
        }
    }

    pub fn download(
        &self,
        download_url: &str,
        filename: &str,
        expected_size: u64,
        dir: &Path,
        cancel: &AtomicBool,
        on_progress: &dyn Fn(u64, u64),
    ) -> Result<PathBuf, String> {
        let safe_name = Path::new(filename)
            .file_name()
            .map(|s| s.to_string_lossy().to_string())
            .filter(|name| !name.is_empty() && name.to_ascii_lowercase().ends_with(".var"))
            .ok_or_else(|| "下载文件名无效".to_string())?;
        if !dir.is_dir() {
            std::fs::create_dir_all(dir).map_err(|err| format!("创建下载目录失败：{err}"))?;
        }
        let dest = dir.join(&safe_name);
        if dest.is_file() {
            return Ok(dest);
        }
        if cancel.load(Ordering::Acquire) {
            return Err("已取消".into());
        }
        let mut current = download_url.to_string();
        let mut redirects = 0u32;
        let response = loop {
            if cancel.load(Ordering::Acquire) {
                return Err("已取消".into());
            }
            let response = self
                .agent
                .get(&current)
                .header("Cookie", COOKIE)
                .header("Accept-Language", "en-US,en;q=0.9")
                .call()
                .map_err(|err| format!("下载失败：{err}"))?;
            let status = response.status().as_u16();
            if matches!(status, 301 | 302 | 303 | 307 | 308)
                && let Some(next) = redirect_location(&current, &response)
            {
                if redirects >= 8 {
                    return Err("下载地址重定向次数过多".into());
                }
                redirects += 1;
                current = next;
                continue;
            }
            if status != 200 {
                return Err(format!("下载返回 HTTP {status}"));
            }
            break response;
        };
        let declared_len = response.body().content_length();
        let total = declared_len.unwrap_or(expected_size);
        let mut reader = response.into_body().into_reader();
        let part = dest.with_extension("part");
        let result = (|| -> Result<(), String> {
            let file = std::fs::File::create(&part)
                .map_err(|err| format!("创建下载文件失败：{err}"))?;
            let mut file = std::io::BufWriter::new(file);
            let mut chunk = vec![0u8; 64 * 1024];
            let mut done = 0u64;
            let mut last = Instant::now();
            loop {
                if cancel.load(Ordering::Acquire) {
                    return Err("已取消".into());
                }
                let read = reader
                    .read(&mut chunk)
                    .map_err(|err| format!("读取下载内容失败：{err}"))?;
                if read == 0 {
                    break;
                }
                file.write_all(&chunk[..read])
                    .map_err(|err| format!("写入下载文件失败：{err}"))?;
                done += read as u64;
                if last.elapsed() >= Duration::from_millis(120) {
                    on_progress(done, total);
                    last = Instant::now();
                }
            }
            file.flush()
                .map_err(|err| format!("写入下载文件失败：{err}"))?;
            if let Some(total) = declared_len
                && total > 0
                && done != total
            {
                return Err(format!("下载不完整（{done}/{total} 字节）"));
            }
            on_progress(done, total);
            Ok(())
        })();
        if let Err(err) = result {
            let _ = std::fs::remove_file(&part);
            return Err(err);
        }
        if dest.is_file() {
            let _ = std::fs::remove_file(&part);
            return Ok(dest);
        }
        std::fs::rename(&part, &dest).map_err(|err| {
            let _ = std::fs::remove_file(&part);
            format!("保存下载文件失败：{err}")
        })?;
        Ok(dest)
    }
}

struct RemoteZipReader<'a> {
    agent: &'a Agent,
    url: String,
    len: u64,
    pos: u64,
    cache_start: u64,
    cache: Vec<u8>,
    cancel: &'a AtomicBool,
}

impl<'a> RemoteZipReader<'a> {
    fn fetch_at(&mut self, pos: u64) -> std::io::Result<()> {
        if pos >= self.len {
            return Ok(());
        }
        if self.cancel.load(Ordering::Acquire) {
            return Err(std::io::Error::new(std::io::ErrorKind::Interrupted, "已取消"));
        }
        let start = pos;
        let end = (start + RANGE_CHUNK - 1).min(self.len - 1);
        let range = format!("bytes={}-{}", start, end);
        let response = self
            .agent
            .get(&self.url)
            .header("Range", &range)
            .call()
            .map_err(|err| std::io::Error::other(err.to_string()))?;
        let status = response.status().as_u16();
        if status != 206 && status != 200 {
            return Err(std::io::Error::other(format!("远程读取返回 HTTP {status}")));
        }
        let mut body = Vec::with_capacity((end - start + 1) as usize);
        response
            .into_body()
            .into_reader()
            .take(end - start + 1)
            .read_to_end(&mut body)?;
        if body.is_empty() {
            return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "远程内容为空"));
        }
        self.cache_start = if status == 206 { start } else { 0 };
        self.cache = body;
        Ok(())
    }

    fn covers(&self, pos: u64) -> bool {
        let end = self.cache_start + self.cache.len() as u64;
        pos >= self.cache_start && pos < end
    }
}

impl Read for RemoteZipReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let mut written = 0usize;
        while written < buf.len() && self.pos < self.len {
            if !self.covers(self.pos) {
                self.fetch_at(self.pos)?;
            }
            if !self.covers(self.pos) {
                break;
            }
            let offset = (self.pos - self.cache_start) as usize;
            let available = self.cache.len().saturating_sub(offset);
            if available == 0 {
                break;
            }
            let take = available.min(buf.len() - written).min((self.len - self.pos) as usize);
            buf[written..written + take].copy_from_slice(&self.cache[offset..offset + take]);
            written += take;
            self.pos += take as u64;
        }
        Ok(written)
    }
}

impl Seek for RemoteZipReader<'_> {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        let next = match pos {
            SeekFrom::Start(offset) => offset as i128,
            SeekFrom::Current(offset) => self.pos as i128 + offset as i128,
            SeekFrom::End(offset) => self.len as i128 + offset as i128,
        };
        let next = next.clamp(0, self.len as i128) as u64;
        self.pos = next;
        Ok(next)
    }
}

fn redirect_location(base: &str, response: &ureq::http::Response<ureq::Body>) -> Option<String> {
    let loc = response.headers().get("location")?.to_str().ok()?.trim();
    if loc.is_empty() {
        return None;
    }
    let cleaned = loc.replace(' ', "%20");
    if cleaned.starts_with("http://") || cleaned.starts_with("https://") {
        return Some(cleaned);
    }
    if let Some(rest) = cleaned.strip_prefix("//") {
        let scheme = base.split_once("://").map(|(s, _)| s).unwrap_or("https");
        return Some(format!("{scheme}://{rest}"));
    }
    let origin = base
        .split_once("://")
        .and_then(|(scheme, rest)| rest.split_once('/').map(|(host, _)| format!("{scheme}://{host}")))
        .unwrap_or_else(|| HUB_BASE.to_string());
    if cleaned.starts_with('/') {
        return Some(format!("{origin}{cleaned}"));
    }
    let dir = base.rsplit_once('/').map(|(dir, _)| dir).unwrap_or(base);
    Some(format!("{dir}/{cleaned}"))
}

fn parse_content_range_total(header: &str) -> Option<u64> {
    let (_, total) = header.rsplit_once('/')?;
    total.trim().parse().ok()
}

fn parse_var_filename(filename: &str) -> Option<(String, String)> {
    let lower = filename.to_ascii_lowercase();
    let stem_len = lower.strip_suffix(".var")?.len();
    let stem = &filename[..stem_len];
    let (base, version) = stem.rsplit_once('.')?;
    if base.is_empty() || version.is_empty() {
        return None;
    }
    Some((base.to_string(), version.to_string()))
}

fn parse_api_info(value: &Value) -> Option<HubInfo> {
    let filename = value.get("filename")?.as_str()?.trim();
    if filename.is_empty() || filename.eq_ignore_ascii_case("null") {
        return None;
    }
    let download_url = value.get("downloadUrl")?.as_str()?.trim();
    if download_url.is_empty()
        || download_url.eq_ignore_ascii_case("null")
        || !download_url.starts_with("http")
    {
        return None;
    }
    let (base, version) = parse_var_filename(filename)?;
    let size = value
        .get("file_size")
        .and_then(|size| {
            size.as_str()
                .and_then(|text| text.trim().parse::<u64>().ok())
                .or_else(|| size.as_u64())
        })
        .unwrap_or(0);
    let resource_id = match value.get("resource_id") {
        Some(Value::String(id)) if !id.trim().is_empty() && !id.eq_ignore_ascii_case("null") => {
            id.trim().to_string()
        }
        Some(Value::Number(id)) => id.to_string(),
        _ => String::new(),
    };
    Some(HubInfo {
        filename: filename.to_string(),
        version,
        base: base.to_lowercase(),
        size,
        download_url: download_url.to_string(),
        resource_id,
    })
}

fn read_meta(reader: RemoteZipReader<'_>) -> Result<Vec<String>, String> {
    let mut archive =
        zip::ZipArchive::new(reader).map_err(|err| format!("读取远程包失败：{err}"))?;
    let meta_name = archive
        .file_names()
        .find(|name| name.eq_ignore_ascii_case("meta.json"))
        .map(str::to_string)
        .ok_or_else(|| "包内缺少 meta.json".to_string())?;
    let mut file = archive
        .by_name(&meta_name)
        .map_err(|err| format!("读取 meta.json 失败：{err}"))?;
    let mut buf = Vec::new();
    file.by_ref()
        .take(MAX_META)
        .read_to_end(&mut buf)
        .map_err(|err| format!("读取 meta.json 内容失败：{err}"))?;
    parse_meta(&buf)
}

fn parse_meta(buf: &[u8]) -> Result<Vec<String>, String> {
    let text = std::str::from_utf8(buf).map_err(|err| format!("meta.json 不是 UTF-8：{err}"))?;
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let value: Value =
        serde_json::from_str(text).map_err(|err| format!("解析 meta.json 失败：{err}"))?;
    let mut dependencies: Vec<String> = value
        .get("dependencies")
        .and_then(Value::as_object)
        .map(|map| map.keys().cloned().collect())
        .unwrap_or_default();
    dependencies.sort();
    Ok(dependencies)
}
