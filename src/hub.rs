//! VaM Hub 免费资源检索与下载。
//!
//! 检索使用 Hub 的批量接口 `POST /citizenx/api.php`（`findPackages`），
//! 一次可查询多个“作者.包名.版本”；下载沿用资源下载地址，由 Hub 303 到 CDN。
//! 首次访问的年龄确认通过页面的 `vamhubconsent=yes` Cookie 完成。

use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use serde_json::Value;
use ureq::Agent;

use crate::settings::ProxyMode;
use crate::tmp_store::{self, TempSlot, TempState};

const HUB_BASE: &str = "https://hub.virtamate.com";
const API_URL: &str = "https://hub.virtamate.com/citizenx/api.php";
const PACKAGE_INDEX_URL: &str = "https://s3cdn.virtamate.com/data/packages.json";
const COOKIE: &str = "vamhubconsent=yes";
const MAX_META: u64 = 1024 * 1024;
const MAX_API: u64 = 8 * 1024 * 1024;
const MAX_PACKAGE_INDEX: u64 = 32 * 1024 * 1024;
const API_BATCH: usize = 300;
const API_FALLBACK_BATCH: usize = 50;
const RANGE_CHUNK: u64 = 256 * 1024;
const DOWNLOAD_CONNECTIONS: usize = 4;
const DOWNLOAD_CHUNK: u64 = tmp_store::CHUNK_SIZE;
const PROXY_RETRY_DELAY: Duration = Duration::from_millis(250);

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
    direct_agent: Option<Agent>,
    prefer_direct: Arc<AtomicBool>,
}

impl HubClient {
    pub fn new(proxy: &ProxyMode) -> Result<Self, String> {
        let direct_agent = match proxy {
            ProxyMode::None => None,
            _ => Some(crate::update::build_agent_with_redirects(
                &ProxyMode::None,
                Duration::from_secs(30),
                0,
            )?),
        };
        Ok(Self {
            agent: crate::update::build_agent_with_redirects(
                proxy,
                Duration::from_secs(30),
                0,
            )?,
            direct_agent,
            prefer_direct: Arc::new(AtomicBool::new(false)),
        })
    }

    fn with_fallback<T>(
        &self,
        cancel: &AtomicBool,
        stage: &str,
        request: impl Fn(&Agent) -> Result<T, String>,
    ) -> Result<T, String> {
        if self.prefer_direct.load(Ordering::Acquire)
            && let Some(direct) = self.direct_agent.as_ref()
        {
            return request(direct);
        }
        match request(&self.agent) {
            Ok(value) => Ok(value),
            Err(err) => {
                if cancel.load(Ordering::Acquire) {
                    return Err(err);
                }
                let Some(direct) = self.direct_agent.as_ref() else {
                    return Err(err);
                };
                let mut err = err;
                if is_transport_error(&err) {
                    eprintln!("[hub] {stage} 代理连接异常，稍后重试：{err}");
                    std::thread::sleep(PROXY_RETRY_DELAY);
                    if cancel.load(Ordering::Acquire) {
                        return Err(err);
                    }
                    match request(&self.agent) {
                        Ok(value) => return Ok(value),
                        Err(retry_err) => err = retry_err,
                    }
                }
                if cancel.load(Ordering::Acquire) {
                    return Err(err);
                }
                eprintln!("[hub] {stage} 代理请求失败，自动改用直连：{err}");
                match request(direct) {
                    Ok(value) => {
                        self.prefer_direct.store(true, Ordering::Release);
                        Ok(value)
                    }
                    Err(direct_err) => {
                        Err(format!("{err}（不使用代理重试失败：{direct_err}）"))
                    }
                }
            }
        }
    }

    fn enable_direct(&self, stage: &str, reason: &str) -> bool {
        if self.direct_agent.is_some()
            && !self.prefer_direct.swap(true, Ordering::AcqRel)
        {
            eprintln!("[hub] {stage} 代理连接中断，自动改用直连：{reason}");
            true
        } else {
            false
        }
    }

    fn request_range(
        &self,
        stage: &str,
        url: &str,
        range: &str,
        cancel: &AtomicBool,
    ) -> Result<(String, ureq::http::Response<ureq::Body>), String> {
        self.with_fallback(cancel, stage, |agent| {
            request_range_with(agent, url, range, cancel)
        })
    }

    fn request_plain(
        &self,
        stage: &str,
        url: &str,
        cancel: &AtomicBool,
    ) -> Result<(String, ureq::http::Response<ureq::Body>), String> {
        self.with_fallback(cancel, stage, |agent| {
            request_plain_with(agent, url, cancel)
        })
    }

    fn post_api(
        &self,
        stage: &str,
        body: &str,
        cancel: &AtomicBool,
    ) -> Result<String, String> {
        self.with_fallback(cancel, stage, |agent| post_api_with(agent, body, cancel))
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
            match self.query_packages_batch("Hub 批量查询", chunk, cancel) {
                Ok(found) => out.extend(found),
                Err(err) => {
                    if cancel.load(Ordering::Acquire) {
                        return Err(err);
                    }
                    eprintln!("[hub] Hub 批量查询失败，拆成小批次重试：{err}");
                    for small in chunk.chunks(API_FALLBACK_BATCH) {
                        if cancel.load(Ordering::Acquire) {
                            return Err("已取消".into());
                        }
                        match self.query_packages_batch("Hub 小批查询", small, cancel) {
                            Ok(found) => out.extend(found),
                            Err(small_err) => {
                                if cancel.load(Ordering::Acquire) {
                                    return Err(small_err);
                                }
                                if is_transport_error(&small_err)
                                    || is_server_unavailable(&small_err)
                                {
                                    return Err(small_err);
                                }
                                eprintln!(
                                    "[hub] Hub 小批查询失败，逐包重试：{small_err}"
                                );
                                for name in small {
                                    if cancel.load(Ordering::Acquire) {
                                        return Err("已取消".into());
                                    }
                                    match self.query_packages_batch(
                                        "Hub 单包查询",
                                        std::slice::from_ref(name),
                                        cancel,
                                    ) {
                                        Ok(found) => out.extend(found),
                                        Err(single_err) => {
                                            if cancel.load(Ordering::Acquire) {
                                                return Err(single_err);
                                            }
                                            if is_transport_error(&single_err)
                                                || is_server_unavailable(&single_err)
                                            {
                                                return Err(single_err);
                                            }
                                            eprintln!(
                                                "[hub] 查询包失败：{name}：{single_err}"
                                            );
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(out)
    }

    fn query_packages_batch(
        &self,
        stage: &str,
        names: &[String],
        cancel: &AtomicBool,
    ) -> Result<HashMap<String, Option<HubInfo>>, String> {
        if names.is_empty() {
            return Ok(HashMap::new());
        }
        let body = serde_json::json!({
            "source": "VaM",
            "action": "findPackages",
            "packages": names.join(","),
        })
        .to_string();
        let text = self.post_api(stage, &body, cancel)?;
        let value: Value =
            serde_json::from_str(&text).map_err(|err| format!("解析 Hub 响应失败：{err}"))?;
        let mut out = HashMap::new();
        if let Some(packages) = value.get("packages").and_then(Value::as_object) {
            for (key, value) in packages {
                out.insert(key.trim().to_lowercase(), parse_api_info(value));
            }
        }
        Ok(out)
    }

    fn resolve_chunk_with(
        &self,
        agent: &Agent,
        download_url: &str,
        cancel: &AtomicBool,
    ) -> Result<(String, u64, Vec<u8>), String> {
        let mut current = download_url.to_string();
        for _ in 0..8 {
            if cancel.load(Ordering::Acquire) {
                return Err("已取消".into());
            }
            let response = agent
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
        let text = self.with_fallback(cancel, "Hub 包索引", |agent| {
            let mut response = agent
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
            response
                .body_mut()
                .with_config()
                .limit(MAX_PACKAGE_INDEX)
                .read_to_string()
                .map_err(|err| format!("读取 Hub 包索引失败：{err}"))
        })?;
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
        let text = self.post_api("Hub 资源详情", &body, cancel)?;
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
        let result = self.with_fallback(cancel, "读取包依赖", |agent| {
            let (cdn_url, probed_size, cache) =
                self.resolve_chunk_with(agent, &info.download_url, cancel)?;
            let size = if probed_size > 0 { probed_size } else { info.size };
            if size == 0 {
                return Err("下载响应缺少大小".into());
            }
            let reader = RemoteZipReader {
                agent,
                url: cdn_url,
                len: size,
                pos: 0,
                cache_start: 0,
                cache,
                cancel,
            };
            let dependencies = read_meta(reader)?;
            Ok((size, dependencies))
        });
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
            return match tmp_store::verify_var_file(&dest, expected_size) {
                Ok(()) => {
                    tmp_store::cleanup_existing_target(dir, &safe_name, expected_size);
                    Ok(dest)
                }
                Err(err) => Err(format!("目标文件已存在但校验失败：{err}")),
            };
        }
        if cancel.load(Ordering::Acquire) {
            return Err("已取消".into());
        }

        let source_key = tmp_store::source_key(download_url);
        let (target_slot, roots) =
            tmp_store::prepare_target(dir, &safe_name, expected_size)?;
        let mut candidates =
            tmp_store::find_candidates(&roots, &safe_name, expected_size, &source_key);
        candidates.sort_by(|left, right| {
            right
                .state
                .all_done()
                .cmp(&left.state.all_done())
                .then_with(|| {
                    right
                        .state
                        .completed_bytes()
                        .cmp(&left.state.completed_bytes())
                })
        });

        for candidate in &candidates {
            if !candidate.state.all_done() {
                continue;
            }
            let check_size = if expected_size > 0 {
                expected_size
            } else {
                candidate.state.total
            };
            if tmp_store::verify_var_file(&candidate.slot.part, check_size).is_err() {
                tmp_store::clear_slot(&candidate.slot);
                continue;
            }
            tmp_store::install_complete(&candidate.slot.part, &dest, &target_slot)?;
            tmp_store::cleanup_after_success(&roots, &safe_name, expected_size);
            return Ok(dest);
        }

        let (final_url, response) =
            self.request_range("下载探测", download_url, "bytes=0-0", cancel)?;
        let status = response.status().as_u16();
        let etag = header_value(&response, "etag");
        let last_modified = header_value(&response, "last-modified");
        match status {
            206 => {
                let parsed = response
                    .headers()
                    .get("content-range")
                    .and_then(|v| v.to_str().ok())
                    .and_then(parse_content_range);
                drop(response);
                let Some((start, _end, total)) = parsed else {
                    return Err("下载服务器返回的分块范围无效".into());
                };
                if start != 0 || total == 0 {
                    return Err("下载服务器返回的分块大小无效".into());
                }
                if expected_size > 0 && total != expected_size {
                    return Err(format!(
                        "下载文件大小与预期不一致（服务器 {total} 字节，期望 {expected_size} 字节）"
                    ));
                }
                let chunk_count = total.div_ceil(DOWNLOAD_CHUNK) as usize;
                let mut state = match candidates
                    .iter()
                    .filter(|candidate| {
                        let existing = &candidate.state;
                        !existing.all_done()
                            && existing.total == total
                            && existing.chunk_size == DOWNLOAD_CHUNK
                            && existing.completed.len() == chunk_count
                            && existing.completed_bytes() > 0
                            && (existing.etag.is_empty()
                                || etag.is_empty()
                                || existing.etag.eq_ignore_ascii_case(&etag))
                            && (existing.last_modified.is_empty()
                                || last_modified.is_empty()
                                || existing.last_modified == last_modified)
                    })
                    .max_by_key(|candidate| candidate.state.completed_bytes())
                    .and_then(|best| {
                        if tmp_store::adopt_partial(best, &target_slot).is_err() {
                            return None;
                        }
                        let mut existing = best.state.clone();
                        if existing.etag.is_empty() {
                            existing.etag = etag.clone();
                        }
                        if existing.last_modified.is_empty() {
                            existing.last_modified = last_modified.clone();
                        }
                        Some(existing)
                    })
                {
                    Some(existing) => {
                        let part_ok = std::fs::metadata(&target_slot.part)
                            .map(|meta| meta.len() == total)
                            .unwrap_or(false);
                        if part_ok {
                            tmp_store::save_state(&target_slot, &existing)?;
                            existing
                        } else {
                            tmp_store::clear_slot(&target_slot);
                            fresh_state(
                                &safe_name,
                                expected_size,
                                total,
                                chunk_count,
                                &source_key,
                                &etag,
                                &last_modified,
                            )
                        }
                    }
                    None => {
                        tmp_store::clear_slot(&target_slot);
                        fresh_state(
                            &safe_name,
                            expected_size,
                            total,
                            chunk_count,
                            &source_key,
                            &etag,
                            &last_modified,
                        )
                    }
                };

                if state.all_done() {
                    state.complete = true;
                    tmp_store::save_state(&target_slot, &state)?;
                } else {
                    self.download_chunks(
                        &final_url,
                        &target_slot,
                        &mut state,
                        cancel,
                        on_progress,
                    )?;
                }
                let check_size = if expected_size > 0 { expected_size } else { total };
                if let Err(err) = tmp_store::verify_var_file(&target_slot.part, check_size) {
                    tmp_store::clear_slot(&target_slot);
                    return Err(format!("下载文件校验失败：{err}"));
                }
                tmp_store::install_complete(&target_slot.part, &dest, &target_slot)?;
                tmp_store::cleanup_after_success(&roots, &safe_name, expected_size);
                Ok(dest)
            }
            200 => {
                tmp_store::clear_slot(&target_slot);
                let mut response = response;
                let total = loop {
                    match write_sequential(
                        response,
                        expected_size,
                        &target_slot,
                        cancel,
                        on_progress,
                    ) {
                        Ok(total) => break total,
                        Err(err) => {
                            tmp_store::clear_slot(&target_slot);
                            if cancel.load(Ordering::Acquire)
                                || !self.enable_direct("顺序下载", &err)
                            {
                                return Err(err);
                            }
                            let (_, next) = self.request_plain("顺序下载", download_url, cancel)?;
                            if next.status().as_u16() != 200 {
                                return Err(format!("下载返回 HTTP {}", next.status().as_u16()));
                            }
                            response = next;
                        }
                    }
                };
                let check_size = if expected_size > 0 { expected_size } else { total };
                if let Err(err) = tmp_store::verify_var_file(&target_slot.part, check_size) {
                    tmp_store::clear_slot(&target_slot);
                    return Err(format!("下载文件校验失败：{err}"));
                }
                let chunk_count = total.div_ceil(DOWNLOAD_CHUNK) as usize;
                let mut state = fresh_state(
                    &safe_name,
                    expected_size,
                    total,
                    chunk_count,
                    &source_key,
                    &etag,
                    &last_modified,
                );
                state.completed = vec![true; chunk_count];
                state.complete = true;
                tmp_store::save_state(&target_slot, &state)?;
                tmp_store::install_complete(&target_slot.part, &dest, &target_slot)?;
                tmp_store::cleanup_after_success(&roots, &safe_name, expected_size);
                Ok(dest)
            }
            _ => Err(format!("下载返回 HTTP {status}")),
        }
    }

    fn download_chunks(
        &self,
        url: &str,
        slot: &TempSlot,
        state: &mut TempState,
        cancel: &AtomicBool,
        on_progress: &dyn Fn(u64, u64),
    ) -> Result<(), String> {
        let total = state.total;
        let file = tmp_store::prepare_part(slot, total)?;
        let chunk_count = state.completed.len();
        if state.completed.iter().all(|done| *done) {
            state.complete = true;
            tmp_store::save_state(slot, &*state)?;
            on_progress(total, total);
            return Ok(());
        }

        let skip = state.completed.clone();
        let missing = skip.iter().filter(|done| !**done).count();
        let worker_count = missing.clamp(1, DOWNLOAD_CONNECTIONS);
        let next = AtomicUsize::new(0);
        let stop = AtomicBool::new(false);
        let done = AtomicU64::new(state.completed_bytes());
        let (tx, rx) = std::sync::mpsc::channel::<ChunkMsg>();
        on_progress(done.load(Ordering::Relaxed).min(total), total);

        let result = std::thread::scope(|scope| {
            for _ in 0..worker_count {
                let tx = tx.clone();
                let client = self.clone();
                let next = &next;
                let stop = &stop;
                let done = &done;
                let file = &file;
                let skip = &skip;
                scope.spawn(move || {
                    let result = (|| -> Result<(), String> {
                        loop {
                            if cancel.load(Ordering::Acquire) {
                                return Err("已取消".into());
                            }
                            if stop.load(Ordering::Acquire) {
                                return Ok(());
                            }
                            let idx = next.fetch_add(1, Ordering::Relaxed);
                            if idx >= chunk_count {
                                return Ok(());
                            }
                            if skip[idx] {
                                continue;
                            }
                            let start = idx as u64 * DOWNLOAD_CHUNK;
                            let end = (start + DOWNLOAD_CHUNK - 1).min(total - 1);
                            let range = format!("bytes={}-{}", start, end);
                            let expected = end - start + 1;
                            let mut proxy_retried = false;
                            let mut direct_retried = false;
                            loop {
                                let (_, response) =
                                    client.request_range("分块下载", url, &range, cancel)?;
                                let status = response.status().as_u16();
                                if status == 200 {
                                    return Err("服务器不支持分块下载".into());
                                }
                                if status != 206 {
                                    return Err(format!("下载分块返回 HTTP {status}"));
                                }
                                let Some((got_start, got_end, got_total)) = response
                                    .headers()
                                    .get("content-range")
                                    .and_then(|v| v.to_str().ok())
                                    .and_then(parse_content_range)
                                else {
                                    return Err("下载分块响应缺少范围信息".into());
                                };
                                if got_start != start || got_end != end || got_total != total {
                                    return Err(format!(
                                        "下载分块范围不匹配（期望 {start}-{end}/{total}，实际 {got_start}-{got_end}/{got_total}）"
                                    ));
                                }
                                let mut reader =
                                    response.into_body().into_reader().take(expected);
                                let mut buf = vec![0u8; 64 * 1024];
                                let mut offset = 0u64;
                                let mut read_error = None;
                                loop {
                                    if cancel.load(Ordering::Acquire) {
                                        return Err("已取消".into());
                                    }
                                    if stop.load(Ordering::Acquire) {
                                        return Ok(());
                                    }
                                    let read = match reader.read(&mut buf) {
                                        Ok(read) => read,
                                        Err(err) => {
                                            read_error =
                                                Some(format!("读取下载内容失败：{err}"));
                                            break;
                                        }
                                    };
                                    if read == 0 {
                                        break;
                                    }
                                    tmp_store::write_at(file, start + offset, &buf[..read])
                                        .map_err(|err| format!("写入下载文件失败：{err}"))?;
                                    offset += read as u64;
                                    done.fetch_add(read as u64, Ordering::Relaxed);
                                }
                                if read_error.is_none() && offset == expected {
                                    let _ = tx.send(ChunkMsg::Done(idx));
                                    break;
                                }
                                if offset > 0 {
                                    done.fetch_sub(offset, Ordering::Relaxed);
                                }
                                let err = read_error.unwrap_or_else(|| {
                                    format!("分块下载不完整（{offset}/{expected} 字节）")
                                });
                                if cancel.load(Ordering::Acquire) {
                                    return Err("已取消".into());
                                }
                                if stop.load(Ordering::Acquire) {
                                    return Ok(());
                                }
                                if client.direct_agent.is_some()
                                    && !client.prefer_direct.load(Ordering::Acquire)
                                    && !proxy_retried
                                {
                                    proxy_retried = true;
                                    eprintln!("[hub] 分块下载代理连接中断，稍后重试：{err}");
                                    std::thread::sleep(PROXY_RETRY_DELAY);
                                    if cancel.load(Ordering::Acquire) {
                                        return Err("已取消".into());
                                    }
                                    if stop.load(Ordering::Acquire) {
                                        return Ok(());
                                    }
                                    continue;
                                }
                                if !direct_retried && client.direct_agent.is_some() {
                                    if !client.prefer_direct.swap(true, Ordering::AcqRel) {
                                        eprintln!("[hub] 分块下载代理连接中断，自动改用直连：{err}");
                                    }
                                    direct_retried = true;
                                    continue;
                                }
                                return Err(err);
                            }
                        }
                    })();
                    let _ = tx.send(ChunkMsg::Finished(result));
                });
            }
            drop(tx);

            let mut pending = worker_count;
            let mut first_error = None;
            let mut last_report = Instant::now();
            while pending > 0 {
                match rx.recv_timeout(Duration::from_millis(120)) {
                    Ok(ChunkMsg::Done(idx)) => {
                        if let Some(flag) = state.completed.get_mut(idx)
                            && !*flag
                        {
                            *flag = true;
                            let _ = tmp_store::save_state(slot, &*state);
                        }
                    }
                    Ok(ChunkMsg::Finished(result)) => {
                        pending -= 1;
                        if let Err(err) = result
                            && first_error.is_none()
                        {
                            first_error = Some(err);
                            stop.store(true, Ordering::Release);
                        }
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                        if first_error.is_none() {
                            first_error = Some("下载分块线程异常结束".into());
                        }
                        break;
                    }
                }
                if cancel.load(Ordering::Acquire) {
                    stop.store(true, Ordering::Release);
                }
                if last_report.elapsed() >= Duration::from_millis(120) {
                    on_progress(done.load(Ordering::Relaxed).min(total), total);
                    last_report = Instant::now();
                }
            }
            if let Some(err) = first_error {
                Err(err)
            } else if cancel.load(Ordering::Acquire) {
                Err("已取消".into())
            } else if state.completed.iter().any(|done| !*done) {
                Err("下载不完整".into())
            } else if done.load(Ordering::Relaxed) != total {
                Err(format!(
                    "下载不完整（{}/{} 字节）",
                    done.load(Ordering::Relaxed),
                    total
                ))
            } else {
                Ok(())
            }
        });
        match result {
            Ok(()) => {
                state.complete = true;
                tmp_store::save_state(slot, &*state)?;
                on_progress(total, total);
                Ok(())
            }
            Err(err) => {
                let _ = tmp_store::save_state(slot, &*state);
                Err(err)
            }
        }
    }
}

enum ChunkMsg {
    Done(usize),
    Finished(Result<(), String>),
}

fn fresh_state(
    filename: &str,
    expected_size: u64,
    total: u64,
    chunk_count: usize,
    source_key: &str,
    etag: &str,
    last_modified: &str,
) -> TempState {
    TempState {
        version: tmp_store::STATE_VERSION,
        filename: filename.to_string(),
        expected_size,
        total,
        chunk_size: DOWNLOAD_CHUNK,
        completed: vec![false; chunk_count],
        complete: false,
        source_key: source_key.to_string(),
        etag: etag.to_string(),
        last_modified: last_modified.to_string(),
    }
}

fn header_value(response: &ureq::http::Response<ureq::Body>, name: &str) -> String {
    response
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .trim()
        .to_string()
}

fn is_server_unavailable(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    let mut rest = lower.as_str();
    while let Some(at) = rest.find("http ") {
        let tail = &rest[at + 5..];
        let digits: String = tail.chars().take_while(|ch| ch.is_ascii_digit()).collect();
        if let Ok(code) = digits.parse::<u16>()
            && (code == 429 || (500..=599).contains(&code))
        {
            return true;
        }
        rest = tail;
    }
    false
}

fn is_transport_error(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    [
        "io:",
        "timeout",
        "timed out",
        "peer disconnected",
        "connection",
        "reset",
        "broken pipe",
        "eof",
        "tls",
        "dns",
        "socket",
        "network",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
}

fn post_api_with(
    agent: &Agent,
    body: &str,
    cancel: &AtomicBool,
) -> Result<String, String> {
    let mut attempt = 0;
    loop {
        if cancel.load(Ordering::Acquire) {
            return Err("已取消".into());
        }
        let mut response = agent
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

fn request_plain_with(
    agent: &Agent,
    url: &str,
    cancel: &AtomicBool,
) -> Result<(String, ureq::http::Response<ureq::Body>), String> {
    let mut current = url.to_string();
    let mut redirects = 0u32;
    loop {
        if cancel.load(Ordering::Acquire) {
            return Err("已取消".into());
        }
        let response = agent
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
        return Ok((current, response));
    }
}

fn request_range_with(
    agent: &Agent,
    url: &str,
    range: &str,
    cancel: &AtomicBool,
) -> Result<(String, ureq::http::Response<ureq::Body>), String> {
    let mut current = url.to_string();
    let mut redirects = 0u32;
    loop {
        if cancel.load(Ordering::Acquire) {
            return Err("已取消".into());
        }
        let response = agent
            .get(&current)
            .header("Cookie", COOKIE)
            .header("Accept-Language", "en-US,en;q=0.9")
            .header("Range", range)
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
        return Ok((current, response));
    }
}

fn write_sequential(
    response: ureq::http::Response<ureq::Body>,
    expected_size: u64,
    slot: &TempSlot,
    cancel: &AtomicBool,
    on_progress: &dyn Fn(u64, u64),
) -> Result<u64, String> {
    let declared_len = response.body().content_length();
    let mut total = declared_len.unwrap_or(expected_size);
    let mut reader = response.into_body().into_reader();
    std::fs::create_dir_all(&slot.dir).map_err(|err| format!("创建临时目录失败：{err}"))?;
    let file = std::fs::File::create(&slot.part)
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
    if let Some(declared) = declared_len
        && declared > 0
        && done != declared
    {
        return Err(format!("下载不完整（{done}/{declared} 字节）"));
    }
    if declared_len.is_none() && expected_size > 0 && done != expected_size {
        return Err(format!("下载不完整（{done}/{expected_size} 字节）"));
    }
    if total == 0 {
        total = done;
    }
    on_progress(done, total);
    Ok(done)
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

fn parse_content_range(header: &str) -> Option<(u64, u64, u64)> {
    let (start, end, total) = {
        let text = header.trim().strip_prefix("bytes ")?;
        let (range, total) = text.split_once('/')?;
        let (start, end) = range.split_once('-')?;
        (
            start.trim().parse::<u64>().ok()?,
            end.trim().parse::<u64>().ok()?,
            total.trim().parse::<u64>().ok()?,
        )
    };
    (total > 0 && start <= end && end < total).then_some((start, end, total))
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
