use crate::privatebin::{
    decrypt_privatebin_payload, extract_links_from_text, is_privatebin_url, parse_privatebin_url,
};
use crate::utils::{origin_referer, sanitize_filename, urlencoding_decode};
use anyhow::{anyhow, Result};
use futures_util::future::join_all;
use parking_lot::Mutex;
use regex::Regex;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::net::{Ipv4Addr, SocketAddr, ToSocketAddrs};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

static HX_POST_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"hx-post="([^"]+)""#).unwrap());
static FF_DL_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"https?://dl\.fuckingfast\.co/dl/[^\s'"<>]+"#).unwrap());
static DN_INPUT_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"(?i)<input[^>]*type=["']hidden["'][^>]*>"#).unwrap());
static DN_NAME_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"(?i)name=["']([^"']+)["']"#).unwrap());
static DN_VAL_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"(?i)value=["']([^"']*)["']"#).unwrap());
static DN_DIRECT_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"https?://[a-zA-Z0-9.\-]+/d/[a-zA-Z0-9_\-]+/[^\s'"<>]+"#).unwrap());
static FK_DATA_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"(?i)\bdata-(countdown|code|rand|referer|method|has-password|has-captcha)=["']([^"']*)["']"#).unwrap());
static FK_CDN_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"https?://[a-zA-Z0-9.\-]+/[fd]/[a-zA-Z0-9_\-]+[^\s'"<>]*"#).unwrap());
static MF_BTN_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"(?i)<a\b[^>]*\bhref=["'](https?://download\d*\.mediafire\.com/[^"']+)["'][^>]*>"#).unwrap());
use tokio::sync::Semaphore;
use url::Url;
use wreq::dns::{Addrs, Name, Resolve, Resolving};
use wreq::redirect::Policy;
use wreq::Client;
use wreq_util::{Emulation, Platform, Profile};

#[derive(Debug, Clone)]
pub struct ResolvedLink {
    pub direct_url: String,
    pub filename: String,
    pub file_size: u64,
}

#[derive(Debug, Clone)]
pub struct CfSessionOverride {
    pub cookie_header: String,
    pub user_agent: String,
    pub captured_at: Instant,
}

/// Caching round-robin DNS resolver that stripes multi-homed CDN edge IPs across connections,
/// avoids blocking DNS lookups on every connect (60s TTL), and respects IPv4-bound interfaces.
#[derive(Clone)]
struct CachedStripedDnsResolver {
    ipv4_only: bool,
    cache: Arc<Mutex<HashMap<String, (Instant, Vec<SocketAddr>, usize)>>>,
}

impl CachedStripedDnsResolver {
    const TTL: Duration = Duration::from_secs(60);

    fn new(ipv4_only: bool, cache: Arc<Mutex<HashMap<String, (Instant, Vec<SocketAddr>, usize)>>>) -> Self {
        Self { ipv4_only, cache }
    }

    fn rotate_addrs(addrs: &[SocketAddr], cursor: usize) -> Vec<SocketAddr> {
        if addrs.len() <= 1 {
            return addrs.to_vec();
        }
        let n = addrs.len();
        let shift = cursor % n;
        let mut rotated = Vec::with_capacity(n);
        rotated.extend_from_slice(&addrs[shift..]);
        rotated.extend_from_slice(&addrs[..shift]);
        rotated
    }

    fn order_addrs(raw: impl Iterator<Item = SocketAddr>, ipv4_only: bool) -> Vec<SocketAddr> {
        let mut v4 = Vec::new();
        let mut v6 = Vec::new();
        for addr in raw {
            if addr.is_ipv4() {
                v4.push(addr);
            } else if !ipv4_only {
                v6.push(addr);
            }
        }
        if ipv4_only {
            return v4;
        }
        v4.extend(v6);
        v4
    }
}

impl Resolve for CachedStripedDnsResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let ipv4_only = self.ipv4_only;
        let cache = Arc::clone(&self.cache);
        Box::pin(async move {
            let host = name.as_str().to_string();
            {
                let mut guard = cache.lock();
                if let Some((ts, addrs, cursor)) = guard.get_mut(&host) {
                    if ts.elapsed() < Self::TTL && !addrs.is_empty() {
                        let out = Self::rotate_addrs(addrs, *cursor);
                        *cursor = cursor.wrapping_add(1);
                        return Ok(Box::new(out.into_iter()) as Addrs);
                    }
                }
            }

            let host_lookup = host.clone();
            let addrs = tokio::task::spawn_blocking(move || -> std::io::Result<Vec<SocketAddr>> {
                let iter = (host_lookup.as_str(), 0).to_socket_addrs()?;
                Ok(Self::order_addrs(iter, ipv4_only))
            })
            .await
            .map_err(|e| anyhow!("DNS join error: {e}"))??;

            let out = if !addrs.is_empty() {
                let mut guard = cache.lock();
                guard.insert(host, (Instant::now(), addrs.clone(), 1));
                addrs
            } else {
                addrs
            };
            Ok(Box::new(out.into_iter()) as Addrs)
        })
    }
}

pub struct ClientPool {
    clients: Mutex<HashMap<(Option<String>, Profile, bool, bool), Client>>,
    dns_cache_v4: Arc<Mutex<HashMap<String, (Instant, Vec<SocketAddr>, usize)>>>,
    dns_cache_dual: Arc<Mutex<HashMap<String, (Instant, Vec<SocketAddr>, usize)>>>,
}

impl Default for ClientPool {
    fn default() -> Self {
        Self::new()
    }
}

impl ClientPool {
    pub fn new() -> Self {
        Self {
            clients: Mutex::new(HashMap::new()),
            dns_cache_v4: Arc::new(Mutex::new(HashMap::new())),
            dns_cache_dual: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn get_client(
        &self,
        interface_ip: Option<&str>,
        profile: Profile,
        follow_redirects: bool,
    ) -> Result<Client> {
        self.get_client_with_opts(interface_ip, profile, follow_redirects, false)
    }

    pub fn get_stream_client(
        &self,
        interface_ip: Option<&str>,
        profile: Profile,
        follow_redirects: bool,
    ) -> Result<Client> {
        self.get_client_with_opts(interface_ip, profile, follow_redirects, true)
    }

    fn get_client_with_opts(
        &self,
        interface_ip: Option<&str>,
        profile: Profile,
        follow_redirects: bool,
        force_http1: bool,
    ) -> Result<Client> {
        let key = (
            interface_ip.map(|s| s.to_string()),
            profile,
            follow_redirects,
            force_http1,
        );
        {
            let guard = self.clients.lock();
            if let Some(c) = guard.get(&key) {
                return Ok(c.clone());
            }
        }

        let platform = match profile {
            Profile::Safari17_0 => Platform::MacOS,
            _ => Platform::Windows,
        };
        let emu = Emulation::builder()
            .profile(profile)
            .platform(platform)
            .build();
        let mut builder = Client::builder()
            .emulation(emu)
            .cookie_store(true)
            .connect_timeout(Duration::from_secs(8))
            .read_timeout(Duration::from_secs(15))
            .tcp_nodelay(true)
            .tcp_keepalive(Duration::from_secs(30))
            .tcp_recv_buffer_size(2 * 1024 * 1024)
            .tcp_happy_eyeballs_timeout(Duration::from_millis(250))
            .pool_idle_timeout(Duration::from_secs(45))
            .pool_max_idle_per_host(24);

        if force_http1 {
            builder = builder.http1_only();
        }

        if !follow_redirects {
            builder = builder.redirect(Policy::none());
        }

        if let Some(ip_str) = interface_ip {
            if let Ok(v4) = ip_str.parse::<Ipv4Addr>() {
                builder = builder
                    .local_addresses(Some(v4), None)
                    .dns_resolver(CachedStripedDnsResolver::new(true, Arc::clone(&self.dns_cache_v4)));
            } else {
                builder = builder
                    .dns_resolver(CachedStripedDnsResolver::new(false, Arc::clone(&self.dns_cache_dual)));
            }
        } else {
            builder = builder
                .dns_resolver(CachedStripedDnsResolver::new(false, Arc::clone(&self.dns_cache_dual)));
        }

        let client = builder.build()?;
        self.clients.lock().insert(key, client.clone());
        Ok(client)
    }

    pub fn evict(&self, interface_ip: Option<&str>, profile: Profile) {
        let mut guard = self.clients.lock();
        let ip_opt = interface_ip.map(|s| s.to_string());
        for f in [true, false] {
            for h1 in [true, false] {
                guard.remove(&(ip_opt.clone(), profile, f, h1));
            }
        }
    }
}

pub struct LinkManager {
    pub pool: ClientPool,
    rd_token: Mutex<Option<String>>,
    cache: Mutex<HashMap<(String, Option<String>), (Instant, ResolvedLink)>>,
    pre_resolving: Mutex<HashSet<(String, Option<String>)>>,
    domain_sems: tokio::sync::Mutex<HashMap<(String, Option<String>), Arc<Semaphore>>>,
    domain_last_req: tokio::sync::Mutex<HashMap<(String, Option<String>), Instant>>,
    cf_sessions: Mutex<HashMap<String, CfSessionOverride>>,
    cf_challenge_url: Mutex<Option<(Instant, String)>>,
}

impl LinkManager {
    const CACHE_TTL: Duration = Duration::from_secs(900);
    const DOMAIN_PACE: Duration = Duration::from_millis(550);
    const CF_BANNER_TTL: Duration = Duration::from_secs(120);

    pub fn new(rd_token: Option<String>) -> Self {
        let clean = rd_token
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        Self {
            pool: ClientPool::new(),
            rd_token: Mutex::new(clean),
            cache: Mutex::new(HashMap::new()),
            pre_resolving: Mutex::new(HashSet::new()),
            domain_sems: tokio::sync::Mutex::new(HashMap::new()),
            domain_last_req: tokio::sync::Mutex::new(HashMap::new()),
            cf_sessions: Mutex::new(HashMap::new()),
            cf_challenge_url: Mutex::new(None),
        }
    }

    pub fn set_cf_session(&self, domain: &str, cookie_header: String, user_agent: String) {
        let host = domain.trim().to_ascii_lowercase();
        if host.is_empty() || cookie_header.trim().is_empty() {
            return;
        }
        self.cf_sessions.lock().insert(
            host,
            CfSessionOverride {
                cookie_header,
                user_agent,
                captured_at: Instant::now(),
            },
        );
        *self.cf_challenge_url.lock() = None;
    }

    pub fn get_cf_session(&self, url: &str) -> Option<CfSessionOverride> {
        let host = Url::parse(url).ok()?.host_str()?.to_ascii_lowercase();
        let guard = self.cf_sessions.lock();
        for (dom, sess) in guard.iter() {
            if (host == *dom || host.ends_with(&format!(".{dom}")))
                && sess.captured_at.elapsed() < Duration::from_secs(1800)
            {
                return Some(sess.clone());
            }
        }
        None
    }

    pub fn record_cf_challenge(&self, url: &str) {
        *self.cf_challenge_url.lock() = Some((Instant::now(), url.to_string()));
    }

    pub fn active_cf_challenge_url(&self) -> Option<String> {
        let mut guard = self.cf_challenge_url.lock();
        if let Some((ts, ref u)) = *guard {
            if ts.elapsed() < Self::CF_BANNER_TTL {
                return Some(u.clone());
            }
            *guard = None;
        }
        None
    }

    pub fn clear_cf_challenge(&self) {
        *self.cf_challenge_url.lock() = None;
    }

    pub fn set_rd_token(&self, token: &str) {
        let clean = token.trim().to_string();
        *self.rd_token.lock() = if clean.is_empty() { None } else { Some(clean) };
    }

    pub fn rd_configured(&self) -> bool {
        self.rd_token.lock().is_some()
    }

    pub fn invalidate_cache(&self, url: &str) {
        let mut guard = self.cache.lock();
        guard.retain(|(u, _), _| u != url);
    }

    fn get_cached(&self, url: &str, interface: Option<&str>) -> Option<ResolvedLink> {
        let mut guard = self.cache.lock();
        let key = (url.to_string(), interface.map(|s| s.to_string()));
        if let Some((ts, val)) = guard.get(&key) {
            if ts.elapsed() <= Self::CACHE_TTL {
                return Some(val.clone());
            }
            guard.remove(&key);
        }
        for ((u, _), (ts, val)) in guard.iter() {
            if u == url && ts.elapsed() <= Self::CACHE_TTL {
                return Some(val.clone());
            }
        }
        None
    }

    pub async fn ingest_input(&self, raw_input: &str) -> Vec<String> {
        let trimmed = raw_input.trim();
        if trimmed.is_empty() {
            return Vec::new();
        }
        let tokens = extract_links_from_text(trimmed);
        let mut pb_urls = Vec::new();
        let mut direct_urls = Vec::new();
        for t in tokens {
            if is_privatebin_url(&t) {
                pb_urls.push(t);
            } else {
                direct_urls.push(t);
            }
        }

        if pb_urls.is_empty() {
            return direct_urls;
        }

        let client = match self.pool.get_client(None, Profile::Chrome131, true) {
            Ok(c) => c,
            Err(_) => return direct_urls,
        };

        let futs = pb_urls
            .into_iter()
            .map(|u| Self::fetch_privatebin_links(client.clone(), u));
        let results = join_all(futs).await;

        let mut collected = direct_urls;
        for links in results {
            for l in links {
                if !collected.contains(&l) {
                    collected.push(l);
                }
            }
        }
        collected
    }

    async fn fetch_privatebin_links(client: Client, pb_url: String) -> Vec<String> {
        let Ok((base_url, paste_id, key)) = parse_privatebin_url(&pb_url) else {
            return Vec::new();
        };
        let endpoint = format!("{base_url}?{paste_id}");
        let Ok(resp) = client
            .get(&endpoint)
            .header("X-Requested-With", "JSONHttpRequest")
            .send()
            .await
        else {
            return Vec::new();
        };
        if !resp.status().is_success() {
            return Vec::new();
        }
        let Ok(payload) = resp.json::<Value>().await else {
            return Vec::new();
        };
        match decrypt_privatebin_payload(&payload, &key) {
            Ok(text) => extract_links_from_text(&text),
            Err(_) => Vec::new(),
        }
    }

    async fn domain_semaphore(&self, netloc: &str, interface: Option<&str>) -> std::sync::Arc<Semaphore> {
        let mut guard = self.domain_sems.lock().await;
        let key = (netloc.to_string(), interface.map(|s| s.to_string()));
        guard
            .entry(key)
            .or_insert_with(|| std::sync::Arc::new(Semaphore::new(3)))
            .clone()
    }

    async fn pace_domain(&self, netloc: &str, interface: Option<&str>) {
        let key = (netloc.to_string(), interface.map(|s| s.to_string()));
        let sleep_dur = {
            let mut guard = self.domain_last_req.lock().await;
            let now = Instant::now();
            let sleep_for = guard
                .get(&key)
                .and_then(|&last| Self::DOMAIN_PACE.checked_sub(now.saturating_duration_since(last)))
                .unwrap_or(Duration::ZERO);
            guard.insert(key, now + sleep_for);
            sleep_for
        };
        if !sleep_dur.is_zero() {
            tokio::time::sleep(sleep_dur).await;
        }
    }

    pub async fn pre_resolve_batch(
        self: &Arc<Self>,
        urls: Vec<String>,
        interface: Option<String>,
        max_ahead: usize,
    ) {
        if self.active_cf_challenge_url().is_some() {
            return;
        }
        let mut spawned = 0usize;
        for url in urls {
            if spawned >= max_ahead {
                break;
            }
            let iface_ref = interface.as_deref();
            if !self.try_mark_preresolving(&url, iface_ref) {
                continue;
            }
            spawned += 1;
            let mgr = Arc::clone(self);
            let iface_c = interface.clone();
            tokio::spawn(async move {
                let _ = tokio::time::timeout(
                    Duration::from_secs(18),
                    mgr.resolve_link(&url, iface_c.as_deref(), false),
                )
                .await;
                mgr.unmark_preresolving(&url, iface_c.as_deref());
            });
        }
    }

    pub async fn resolve_link(
        &self,
        url: &str,
        interface: Option<&str>,
        use_cache: bool,
    ) -> Result<ResolvedLink> {
        if use_cache {
            if let Some(cached) = self.get_cached(url, interface) {
                return Ok(cached);
            }
        }

        let parsed = Url::parse(url)?;
        let netloc = parsed.host_str().unwrap_or("").to_ascii_lowercase();
        let sem = self.domain_semaphore(&netloc, interface).await;
        let _permit = sem.acquire().await?;
        self.pace_domain(&netloc, interface).await;

        let res = if self.rd_configured()
            && (netloc.contains("1fichier.com") || netloc.contains("rapidgator.net"))
        {
            match self.resolve_real_debrid(url, interface).await {
                Ok(r) => r,
                Err(_) => self.resolve_generic(url, interface).await?,
            }
        } else if netloc.contains("fuckingfast.co") {
            self.resolve_fuckingfast(url, interface).await?
        } else if netloc.contains("datanodes.to") {
            self.resolve_datanodes(url, interface).await?
        } else if netloc.contains("filekeeper.net") {
            self.resolve_filekeeper(url, interface).await?
        } else {
            self.resolve_generic(url, interface).await?
        };

        self.cache.lock().insert(
            (url.to_string(), interface.map(|s| s.to_string())),
            (Instant::now(), res.clone()),
        );
        Ok(res)
    }

    pub fn try_mark_preresolving(&self, url: &str, interface: Option<&str>) -> bool {
        if self.get_cached(url, interface).is_some() {
            return false;
        }
        let mut guard = self.pre_resolving.lock();
        guard.insert((url.to_string(), interface.map(|s| s.to_string())))
    }

    pub fn unmark_preresolving(&self, url: &str, interface: Option<&str>) {
        self.pre_resolving
            .lock()
            .remove(&(url.to_string(), interface.map(|s| s.to_string())));
    }

    async fn resolve_real_debrid(&self, link: &str, interface: Option<&str>) -> Result<ResolvedLink> {
        let token = self
            .rd_token
            .lock()
            .clone()
            .ok_or_else(|| anyhow!("Real-Debrid token not configured"))?;
        let client = self.pool.get_client(interface, Profile::Chrome131, true)?;

        for attempt in 0..3 {
            let resp = client
                .post("https://api.real-debrid.com/rest/1.0/unrestrict/link")
                .header("Authorization", format!("Bearer {token}"))
                .header("User-Agent", "PartHarvester/2.0")
                .form(&[("link", link)])
                .send()
                .await?;

            let code = resp.status().as_u16();
            if code == 401 {
                return Err(anyhow!("Real-Debrid: Invalid API Token."));
            }
            if code == 403 {
                return Err(anyhow!("Real-Debrid: Account expired or quota exceeded."));
            }
            if matches!(code, 429 | 502 | 503 | 504) && attempt < 2 {
                tokio::time::sleep(Duration::from_secs(attempt + 1)).await;
                continue;
            }
            if code != 200 {
                let txt = resp.text().await.unwrap_or_default();
                return Err(anyhow!("Real-Debrid error ({code}): {}", &txt[..txt.len().min(200)]));
            }

            let payload: Value = resp.json().await?;
            let download_url = payload
                .get("download")
                .and_then(|v| v.as_str())
                .ok_or_else(|| anyhow!("Real-Debrid returned no download URL"))?
                .to_string();
            let filename = payload
                .get("filename")
                .and_then(|v| v.as_str())
                .map(sanitize_filename)
                .unwrap_or_else(|| "download.bin".to_string());
            let file_size = payload
                .get("filesize")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            return Ok(ResolvedLink {
                direct_url: download_url,
                filename,
                file_size,
            });
        }
        Err(anyhow!("Real-Debrid rate limit exceeded"))
    }

    fn is_cloudflare_challenge(code: u16, cf_mitigated: Option<&str>, body: &str) -> bool {
        if cf_mitigated
            .map(|v| v.eq_ignore_ascii_case("challenge"))
            .unwrap_or(false)
        {
            return true;
        }
        let head = body.get(..2500).unwrap_or(body);
        (code == 403 || code == 503)
            && (head.contains("cf-browser-verification")
                || head.contains("challenge-platform")
                || head.contains("<title>Just a moment...</title>"))
    }

    async fn resolve_fuckingfast(&self, url: &str, interface: Option<&str>) -> Result<ResolvedLink> {
        let parsed = Url::parse(url)?;
        let expected_filename = parsed
            .fragment()
            .filter(|f| !f.trim().is_empty())
            .map(|f| sanitize_filename(&urlencoding_decode(f)));
        let clean_url = format!(
            "{}://{}{}",
            parsed.scheme(),
            parsed.host_str().unwrap_or(""),
            parsed.path()
        );
        let segs: Vec<&str> = parsed.path().split('/').filter(|s| !s.is_empty()).collect();
        if segs.is_empty() {
            return Err(anyhow!("Invalid FuckingFast URL: {url}"));
        }
        let file_id = if segs[0] == "f" && segs.len() > 1 {
            segs[1]
        } else {
            segs[0]
        };

        let cf_sess = self.get_cf_session(&clean_url);
        let profiles = if cf_sess.is_some() {
            [Profile::Chrome131, Profile::Chrome124, Profile::Safari17_0]
        } else {
            [Profile::Safari17_0, Profile::Chrome131, Profile::Chrome124]
        };
        let mut last_err: Option<anyhow::Error> = None;
        let mut saw_cf_challenge = false;

        for (attempt, &profile) in profiles.iter().enumerate() {
            let client = self.pool.get_client(interface, profile, false)?;
            let mut get_req = client
                .get(&clean_url)
                .timeout(Duration::from_secs(10))
                .header("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
                .header("Referer", "https://paste.fitgirl-repacks.site/");
            if let Some(ref cf) = cf_sess {
                get_req = get_req.header("Cookie", &cf.cookie_header);
                if !cf.user_agent.is_empty() {
                    get_req = get_req.header("User-Agent", &cf.user_agent);
                }
            }

            match tokio::time::timeout(Duration::from_secs(10), get_req.send()).await {
                Ok(Ok(resp)) => {
                    let code = resp.status().as_u16();
                    let cf_mitigated = resp
                        .headers()
                        .get("cf-mitigated")
                        .and_then(|v| v.to_str().ok())
                        .map(|s| s.to_string());
                    if code == 404 {
                        return Err(anyhow!("Dead link (HTTP 404 Not Found on FuckingFast)."));
                    }
                    if cf_mitigated
                        .as_deref()
                        .map(|v| v.eq_ignore_ascii_case("challenge"))
                        .unwrap_or(false)
                    {
                        drop(resp);
                        self.pool.evict(interface, profile);
                        saw_cf_challenge = true;
                        last_err = Some(anyhow!("Cloudflare challenge on {profile:?} (HTTP {code})"));
                        tokio::time::sleep(Duration::from_millis(350 * (attempt as u64 + 1))).await;
                        continue;
                    }
                    if matches!(code, 403 | 429) {
                        drop(resp);
                        self.pool.evict(interface, profile);
                        if code == 403 {
                            saw_cf_challenge = true;
                        }
                        last_err = Some(anyhow!("HTTP {code} on {profile:?}"));
                        tokio::time::sleep(Duration::from_millis(450 * (attempt as u64 + 1))).await;
                        continue;
                    }
                    let text = tokio::time::timeout(Duration::from_secs(8), resp.text())
                        .await
                        .ok()
                        .and_then(|r| r.ok())
                        .unwrap_or_default();
                    if text.get(..500).unwrap_or(&text).contains("Not Found") {
                        return Err(anyhow!("Dead link (HTTP 404 Not Found on FuckingFast)."));
                    }
                    if Self::is_cloudflare_challenge(code, cf_mitigated.as_deref(), &text) {
                        self.pool.evict(interface, profile);
                        saw_cf_challenge = true;
                        last_err = Some(anyhow!("Cloudflare challenge on {profile:?}"));
                        tokio::time::sleep(Duration::from_millis(350 * (attempt as u64 + 1))).await;
                        continue;
                    }
                    if code != 200 {
                        self.pool.evict(interface, profile);
                        last_err = Some(anyhow!("HTTP {code}"));
                        tokio::time::sleep(Duration::from_millis(350 * (attempt as u64 + 1))).await;
                        continue;
                    }

                    let hx_path = HX_POST_RE
                        .captures(&text)
                        .and_then(|c| c.get(1))
                        .map(|m| m.as_str().to_string())
                        .unwrap_or_else(|| format!("/f/{file_id}/go"));
                    let go_url = Url::parse(&clean_url)?.join(&hx_path)?.to_string();

                    let mut post_req = client
                        .post(&go_url)
                        .timeout(Duration::from_secs(10))
                        .header("HX-Request", "true")
                        .header("HX-Current-URL", &clean_url)
                        .header("Referer", &clean_url)
                        .header("Origin", "https://fuckingfast.co");
                    if let Some(ref cf) = cf_sess {
                        post_req = post_req.header("Cookie", &cf.cookie_header);
                        if !cf.user_agent.is_empty() {
                            post_req = post_req.header("User-Agent", &cf.user_agent);
                        }
                    }

                    let post_resp = match tokio::time::timeout(Duration::from_secs(10), post_req.send()).await {
                        Ok(Ok(r)) => r,
                        Ok(Err(e)) => {
                            self.pool.evict(interface, profile);
                            last_err = Some(e.into());
                            continue;
                        }
                        Err(_) => {
                            self.pool.evict(interface, profile);
                            last_err = Some(anyhow!("POST /go timed out on {profile:?}"));
                            continue;
                        }
                    };

                    let pcode = post_resp.status().as_u16();
                    if matches!(pcode, 403 | 429) {
                        self.pool.evict(interface, profile);
                        if pcode == 403 {
                            saw_cf_challenge = true;
                        }
                        last_err = Some(anyhow!("POST /go HTTP {pcode} on {profile:?}"));
                        continue;
                    }

                    let hx_redirect = post_resp
                        .headers()
                        .get("hx-redirect")
                        .and_then(|v| v.to_str().ok())
                        .map(|s| s.to_string());
                    let post_text = tokio::time::timeout(Duration::from_secs(8), post_resp.text())
                        .await
                        .ok()
                        .and_then(|r| r.ok())
                        .unwrap_or_default();

                    let direct_url = hx_redirect.or_else(|| {
                        FF_DL_RE.find(&post_text).map(|m| m.as_str().to_string())
                    });

                    let Some(direct_url) = direct_url else {
                        last_err = Some(anyhow!("Could not extract dl.fuckingfast.co link"));
                        continue;
                    };

                    self.clear_cf_challenge();

                    if let Some(fname) = expected_filename {
                        return Ok(ResolvedLink {
                            direct_url,
                            filename: fname,
                            file_size: 0,
                        });
                    }

                    let mut probed_name = sanitize_filename(&format!("{file_id}.rar"));
                    let mut probed_size = 0u64;
                    if let Ok(stream_client) = self.pool.get_stream_client(interface, Profile::Chrome131, true) {
                        let ref_hdr = origin_referer(&clean_url).unwrap_or_default();
                        let mut probe_req = stream_client
                            .get(&direct_url)
                            .timeout(Duration::from_secs(10))
                            .header("Range", "bytes=0-0");
                        if !ref_hdr.is_empty() {
                            probe_req = probe_req.header("Referer", &ref_hdr);
                        }
                        if let Ok(Ok(probe)) = tokio::time::timeout(Duration::from_secs(10), probe_req.send()).await {
                            if let Some(cr) = probe.headers().get("content-range").and_then(|v| v.to_str().ok()) {
                                if let Some(sz) = cr.split('/').next_back().and_then(|s| s.parse::<u64>().ok()) {
                                    probed_size = sz;
                                }
                            }
                            if let Some(cd) = probe.headers().get("content-disposition").and_then(|v| v.to_str().ok()) {
                                if let Some(parsed_cd) = Self::parse_content_disposition_filename(cd) {
                                    probed_name = sanitize_filename(&parsed_cd);
                                }
                            }
                        }
                    }

                    return Ok(ResolvedLink {
                        direct_url,
                        filename: probed_name,
                        file_size: probed_size,
                    });
                }
                Ok(Err(e)) => {
                    self.pool.evict(interface, profile);
                    last_err = Some(e.into());
                    tokio::time::sleep(Duration::from_millis(350)).await;
                }
                Err(_) => {
                    self.pool.evict(interface, profile);
                    last_err = Some(anyhow!("Timed out on {profile:?}"));
                }
            }
        }
        if saw_cf_challenge {
            self.record_cf_challenge(&clean_url);
            return Err(anyhow!(
                "Cloudflare challenge on FuckingFast (use Verify Cloudflare in UI or wait for cooldown)"
            ));
        }
        Err(last_err.unwrap_or_else(|| anyhow!("FuckingFast resolution failed")))
    }

    pub fn parse_content_disposition_filename(cd: &str) -> Option<String> {
        if let Some(idx) = cd.to_ascii_lowercase().find("filename*=") {
            let raw = cd[idx + 10..].split(';').next()?.trim().trim_matches('"').trim_matches('\'');
            let val = raw.rsplit("''").next().unwrap_or(raw);
            let decoded = urlencoding_decode(val);
            if !decoded.is_empty() {
                return Some(decoded);
            }
        }
        if let Some(idx) = cd.to_ascii_lowercase().find("filename=") {
            let raw = cd[idx + 9..].split(';').next()?.trim().trim_matches('"').trim_matches('\'');
            let decoded = urlencoding_decode(raw);
            if !decoded.is_empty() {
                return Some(decoded);
            }
        }
        None
    }

    fn is_datanodes_intermediate_redirect(location_url: &str) -> bool {
        let Ok(u) = Url::parse(location_url) else {
            return false;
        };
        let host = u.host_str().unwrap_or("").to_ascii_lowercase();
        let path = u.path().to_ascii_lowercase();
        (host.contains("datanodes.") || host.contains("filekeeper."))
            && !path.starts_with("/d/")
            && (path == "/download" || path.ends_with("/download") || path == "/")
    }

    pub fn has_captcha_gate(html: &str) -> bool {
        let lower = html.to_ascii_lowercase();
        lower.contains("cf-turnstile")
            || lower.contains("challenges.cloudflare.com/turnstile")
            || lower.contains(":has-captcha=\"true\"")
            || lower.contains("has-captcha=\"true\"")
            || lower.contains("g-recaptcha")
            || lower.contains("h-captcha")
    }

    fn extract_datanodes_inputs(html: &str) -> HashMap<String, String> {
        let mut form: HashMap<String, String> = HashMap::new();
        for tag in DN_INPUT_RE.find_iter(html) {
            if let Some(nm) = DN_NAME_RE.captures(tag.as_str()).and_then(|c| c.get(1)) {
                let val = DN_VAL_RE
                    .captures(tag.as_str())
                    .and_then(|c| c.get(1))
                    .map(|m| m.as_str())
                    .unwrap_or("");
                form.insert(nm.as_str().to_string(), val.to_string());
            }
        }
        form
    }

    pub fn parse_filekeeper_attrs(html: &str) -> HashMap<String, String> {
        let mut map = HashMap::new();
        for cap in FK_DATA_RE.captures_iter(html) {
            if let (Some(k), Some(v)) = (cap.get(1), cap.get(2)) {
                map.insert(k.as_str().to_ascii_lowercase(), v.as_str().to_string());
            }
        }
        map
    }

    async fn fetch_following_intermediate_redirects(
        client: &Client,
        start_url: &str,
        initial_referer: &str,
        timeout_secs: u64,
    ) -> Result<(String, u16, String)> {
        let mut curr_url = start_url.to_string();
        let mut referer = initial_referer.to_string();

        for _ in 0..4 {
            let resp = tokio::time::timeout(
                Duration::from_secs(timeout_secs),
                client
                    .get(&curr_url)
                    .timeout(Duration::from_secs(timeout_secs))
                    .header("Referer", &referer)
                    .header(
                        "Accept",
                        "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                    )
                    .send(),
            )
            .await
            .map_err(|_| anyhow!("GET timed out on {curr_url}"))??;

            let code = resp.status().as_u16();
            if matches!(code, 301 | 302 | 303 | 307 | 308) {
                if let Some(loc) = resp.headers().get("location").and_then(|v| v.to_str().ok()) {
                    let next = Url::parse(&curr_url)?.join(loc.trim())?.to_string();
                    referer = curr_url;
                    curr_url = next;
                    continue;
                }
            }

            let html = tokio::time::timeout(Duration::from_secs(8), resp.text())
                .await
                .ok()
                .and_then(|r| r.ok())
                .unwrap_or_default();
            return Ok((curr_url, code, html));
        }
        Err(anyhow!("Too many redirects on {start_url}"))
    }

    async fn resolve_filekeeper(&self, url: &str, interface: Option<&str>) -> Result<ResolvedLink> {
        if self.rd_configured() {
            if let Ok(r) = self.resolve_real_debrid(url, interface).await {
                return Ok(r);
            }
        }

        let parsed = Url::parse(url)?;
        let parts: Vec<&str> = parsed.path().split('/').filter(|s| !s.is_empty()).collect();
        let file_id = parts.first().copied().unwrap_or("");
        let expected_filename = parts
            .get(1)
            .map(|s| sanitize_filename(&urlencoding_decode(s)))
            .unwrap_or_default();
        let origin = origin_referer(url).unwrap_or_else(|| "https://filekeeper.net".to_string());
        let origin_no_slash = origin.trim_end_matches('/').to_string();

        let profiles = [Profile::Safari17_0, Profile::Chrome124, Profile::Chrome131];
        let mut last_err: Option<anyhow::Error> = None;

        for profile in profiles {
            let client = self.pool.get_client(interface, profile, false)?;
            let (page_url, code, html) = match Self::fetch_following_intermediate_redirects(
                &client,
                url,
                "https://paste.fitgirl-repacks.site/",
                12,
            )
            .await
            {
                Ok(v) => v,
                Err(e) => {
                    self.pool.evict(interface, profile);
                    last_err = Some(e);
                    continue;
                }
            };

            if code == 404 {
                return Err(anyhow!("Dead link (HTTP 404): File removed from FileKeeper."));
            }
            if matches!(code, 403 | 429) {
                self.pool.evict(interface, profile);
                last_err = Some(anyhow!("FileKeeper returned HTTP {code} on {profile:?}"));
                continue;
            }
            if code != 200 {
                last_err = Some(anyhow!("FileKeeper returned HTTP {code}"));
                continue;
            }
            if html.contains("File Not Found") || html.to_lowercase().contains("file was deleted") {
                return Err(anyhow!("Dead link: File deleted on FileKeeper."));
            }

            let attrs = Self::parse_filekeeper_attrs(&html);
            if attrs.get("has-captcha").map(|v| v == "true").unwrap_or(false)
                || Self::has_captcha_gate(&html)
            {
                return Err(anyhow!(
                    "CAPTCHA required on FileKeeper. Complete verification or use another mirror."
                ));
            }
            if attrs.get("has-password").map(|v| v == "true").unwrap_or(false) {
                return Err(anyhow!("FileKeeper link is password-protected."));
            }

            let code_val = attrs
                .get("code")
                .filter(|s| !s.is_empty())
                .map(|s| s.as_str())
                .unwrap_or(file_id);
            let countdown_secs = attrs
                .get("countdown")
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(5)
                .min(15);

            let mut form = Self::extract_datanodes_inputs(&html);
            form.insert("op".to_string(), "download2".to_string());
            if !code_val.is_empty() {
                form.insert("id".to_string(), code_val.to_string());
            }
            form.insert(
                "rand".to_string(),
                attrs.get("rand").cloned().unwrap_or_default(),
            );
            form.insert(
                "referer".to_string(),
                attrs
                    .get("referer")
                    .cloned()
                    .unwrap_or_else(|| url.to_string()),
            );
            let method = attrs
                .get("method")
                .filter(|s| !s.is_empty())
                .cloned()
                .unwrap_or_else(|| "Free download".to_string());
            form.insert("method_free".to_string(), method);
            form.insert("down_direct".to_string(), "1".to_string());

            for post_attempt in 0..2 {
                if post_attempt == 1 {
                    tokio::time::sleep(Duration::from_secs(countdown_secs.max(1) + 1)).await;
                }
                let post_resp = match tokio::time::timeout(
                    Duration::from_secs(12),
                    client
                        .post(&page_url)
                        .timeout(Duration::from_secs(12))
                        .header("Referer", &page_url)
                        .header("Origin", &origin_no_slash)
                        .form(&form)
                        .send(),
                )
                .await
                {
                    Ok(Ok(r)) => r,
                    Ok(Err(e)) => {
                        last_err = Some(e.into());
                        continue;
                    }
                    Err(_) => {
                        last_err = Some(anyhow!("FileKeeper POST timed out on {profile:?}"));
                        continue;
                    }
                };

                let pcode = post_resp.status().as_u16();
                if matches!(pcode, 301 | 302 | 303 | 307 | 308) {
                    if let Some(loc) = post_resp.headers().get("location").and_then(|v| v.to_str().ok()) {
                        let resolved_loc = Url::parse(&page_url)?.join(loc.trim())?.to_string();
                        if !Self::is_datanodes_intermediate_redirect(&resolved_loc) {
                            let fname = if !expected_filename.is_empty() {
                                expected_filename
                            } else {
                                Url::parse(&resolved_loc)
                                    .ok()
                                    .and_then(|u| u.path_segments()?.next_back().map(sanitize_filename))
                                    .unwrap_or_else(|| "part.rar".to_string())
                            };
                            return Ok(ResolvedLink {
                                direct_url: resolved_loc,
                                filename: fname,
                                file_size: 0,
                            });
                        }
                    }
                }

                let post_html = post_resp.text().await.unwrap_or_default();
                if Self::has_captcha_gate(&post_html) {
                    return Err(anyhow!("CAPTCHA required on FileKeeper."));
                }
                if let Some(m) = FK_CDN_RE.find(&post_html) {
                    let direct_url = m.as_str().to_string();
                    let fname = if !expected_filename.is_empty() {
                        expected_filename
                    } else {
                        sanitize_filename(direct_url.split('/').next_back().unwrap_or("part.rar"))
                    };
                    return Ok(ResolvedLink {
                        direct_url,
                        filename: fname,
                        file_size: 0,
                    });
                }
                last_err = Some(anyhow!("FileKeeper POST HTTP {pcode} did not return a CDN link"));
            }
        }

        Err(last_err.unwrap_or_else(|| anyhow!("FileKeeper resolution failed.")))
    }

    async fn resolve_datanodes(&self, url: &str, interface: Option<&str>) -> Result<ResolvedLink> {
        if self.rd_configured() {
            return self.resolve_real_debrid(url, interface).await;
        }
        let parsed = Url::parse(url)?;
        let parts: Vec<&str> = parsed.path().split('/').filter(|s| !s.is_empty()).collect();
        let file_id = parts.first().copied().unwrap_or("");
        let expected_filename = parts
            .get(1)
            .map(|s| sanitize_filename(&urlencoding_decode(s)))
            .unwrap_or_default();

        let profiles = [Profile::Safari17_0, Profile::Chrome124, Profile::Chrome131];
        let mut last_err: Option<anyhow::Error> = None;

        for profile in profiles {
            let client = self.pool.get_client(interface, profile, false)?;
            let (mut step_url, code, mut step_html) = match Self::fetch_following_intermediate_redirects(
                &client,
                url,
                "https://paste.fitgirl-repacks.site/",
                12,
            )
            .await
            {
                Ok(v) => v,
                Err(e) => {
                    self.pool.evict(interface, profile);
                    last_err = Some(e);
                    continue;
                }
            };

            if code == 404 {
                return Err(anyhow!("Dead link (HTTP 404): File removed from DataNodes."));
            }
            if matches!(code, 403 | 429) {
                self.pool.evict(interface, profile);
                last_err = Some(anyhow!("DataNodes returned HTTP {code} on {profile:?}"));
                continue;
            }
            if code != 200 {
                last_err = Some(anyhow!("DataNodes returned HTTP {code}"));
                continue;
            }
            if step_html.contains("File Not Found") || step_html.to_lowercase().contains("file was deleted") {
                return Err(anyhow!("Dead link: File deleted on DataNodes."));
            }
            if Self::has_captcha_gate(&step_html) {
                return Err(anyhow!(
                    "CAPTCHA required on DataNodes (Turnstile). Use FileKeeper / FuckingFast mirrors or add a Real-Debrid token in Settings."
                ));
            }

            for step in 0..2 {
                if let Some(m) = DN_DIRECT_RE.find(&step_html) {
                    let direct_url = m.as_str().to_string();
                    let fname = if !expected_filename.is_empty() {
                        expected_filename
                    } else {
                        sanitize_filename(direct_url.split('/').next_back().unwrap_or("part.rar"))
                    };
                    return Ok(ResolvedLink {
                        direct_url,
                        filename: fname,
                        file_size: 0,
                    });
                }

                let mut form = Self::extract_datanodes_inputs(&step_html);
                form.entry("op".to_string())
                    .or_insert_with(|| if step == 0 { "download1" } else { "download2" }.to_string());
                if !file_id.is_empty() {
                    form.entry("id".to_string()).or_insert_with(|| file_id.to_string());
                }
                form.entry("method_free".to_string())
                    .or_insert_with(|| "Free Download >>".to_string());

                let post_resp = tokio::time::timeout(
                    Duration::from_secs(12),
                    client
                        .post(&step_url)
                        .timeout(Duration::from_secs(12))
                        .header("Referer", &step_url)
                        .form(&form)
                        .send(),
                )
                .await
                .map_err(|_| anyhow!("DataNodes POST timed out"))??;

                let pcode = post_resp.status().as_u16();
                if matches!(pcode, 301 | 302 | 303 | 307 | 308) {
                    if let Some(loc) = post_resp.headers().get("location").and_then(|v| v.to_str().ok()) {
                        let resolved_loc = Url::parse(&step_url)?.join(loc.trim())?.to_string();
                        if Self::is_datanodes_intermediate_redirect(&resolved_loc) {
                            let next_get = tokio::time::timeout(
                                Duration::from_secs(12),
                                client
                                    .get(&resolved_loc)
                                    .timeout(Duration::from_secs(12))
                                    .header("Referer", &step_url)
                                    .send(),
                            )
                            .await
                            .map_err(|_| anyhow!("DataNodes /download GET timed out"))??;
                            step_url = resolved_loc;
                            step_html = next_get.text().await.unwrap_or_default();
                            if Self::has_captcha_gate(&step_html) {
                                return Err(anyhow!(
                                    "CAPTCHA required on DataNodes (Turnstile). Use FileKeeper / FuckingFast mirrors or add a Real-Debrid token in Settings."
                                ));
                            }
                            continue;
                        }

                        let fname = if !expected_filename.is_empty() {
                            expected_filename
                        } else {
                            Url::parse(&resolved_loc)
                                .ok()
                                .and_then(|u| u.path_segments()?.next_back().map(sanitize_filename))
                                .unwrap_or_else(|| "part.rar".to_string())
                        };
                        return Ok(ResolvedLink {
                            direct_url: resolved_loc,
                            filename: fname,
                            file_size: 0,
                        });
                    }
                }

                let post_html = post_resp.text().await.unwrap_or_default();
                if Self::has_captcha_gate(&post_html) {
                    return Err(anyhow!(
                        "CAPTCHA required on DataNodes (Turnstile). Use FileKeeper / FuckingFast mirrors or add a Real-Debrid token in Settings."
                    ));
                }
                if let Some(m) = DN_DIRECT_RE.find(&post_html) {
                    let direct_url = m.as_str().to_string();
                    let fname = if !expected_filename.is_empty() {
                        expected_filename
                    } else {
                        sanitize_filename(direct_url.split('/').next_back().unwrap_or("part.rar"))
                    };
                    return Ok(ResolvedLink {
                        direct_url,
                        filename: fname,
                        file_size: 0,
                    });
                }
                step_html = post_html;
            }

            return Err(anyhow!("DataNodes direct link not found (no redirect or CDN URL returned)."));
        }

        Err(last_err.unwrap_or_else(|| anyhow!("DataNodes resolution failed.")))
    }

    async fn resolve_generic(&self, url: &str, interface: Option<&str>) -> Result<ResolvedLink> {
        let parsed = Url::parse(url)?;
        let netloc = parsed.host_str().unwrap_or("").to_ascii_lowercase();

        if netloc.contains("pixeldrain.com") {
            let parts: Vec<&str> = parsed.path().split('/').filter(|s| !s.is_empty()).collect();
            if let Some(&file_id) = parts.last() {
                if file_id != "file" {
                    let direct_url = format!("https://pixeldrain.com/api/file/{file_id}");
                    let mut filename = format!("pixeldrain_{file_id}");
                    let mut file_size = 0u64;
                    if let Ok(client) = self.pool.get_client(interface, Profile::Chrome131, true) {
                        if let Ok(resp) = client
                            .get(format!("https://pixeldrain.com/api/file/{file_id}/info"))
                            .send()
                            .await
                        {
                            if resp.status().as_u16() == 404 {
                                return Err(anyhow!("Dead link (HTTP 404): PixelDrain file not found."));
                            }
                            if resp.status().is_success() {
                                if let Ok(info) = resp.json::<Value>().await {
                                    if let Some(n) = info.get("name").and_then(|v| v.as_str()) {
                                        filename = sanitize_filename(n);
                                    }
                                    if let Some(sz) = info.get("size").and_then(|v| v.as_u64()) {
                                        file_size = sz;
                                    }
                                }
                            }
                        }
                    }
                    return Ok(ResolvedLink {
                        direct_url,
                        filename,
                        file_size,
                    });
                }
            }
        }

        if netloc.contains("mediafire.com") {
            let client = self.pool.get_client(interface, Profile::Chrome131, false)?;
            let resp = client.get(url).send().await?;
            let code = resp.status().as_u16();
            if matches!(code, 301 | 302 | 303 | 307 | 308) {
                if let Some(loc) = resp.headers().get("location").and_then(|v| v.to_str().ok()) {
                    if loc.contains("download") && loc.contains("mediafire.com") {
                        let fname = Url::parse(loc)
                            .ok()
                            .and_then(|u| u.path_segments()?.next_back().map(sanitize_filename))
                            .unwrap_or_else(|| "mediafire.bin".to_string());
                        return Ok(ResolvedLink {
                            direct_url: loc.to_string(),
                            filename: fname,
                            file_size: 0,
                        });
                    }
                }
            }
            if code == 404 {
                return Err(anyhow!("Dead link (HTTP 404): MediaFire file removed."));
            }
            let html = resp.text().await.unwrap_or_default();
            if let Some(cap) = MF_BTN_RE.captures(&html) {
                let direct_url = cap[1].to_string();
                let fname = Url::parse(&direct_url)
                    .ok()
                    .and_then(|u| u.path_segments()?.next_back().map(sanitize_filename))
                    .unwrap_or_else(|| "mediafire.bin".to_string());
                return Ok(ResolvedLink {
                    direct_url,
                    filename: fname,
                    file_size: 0,
                });
            }
        }

        let fname = parsed
            .fragment()
            .filter(|f| !f.is_empty())
            .map(|f| sanitize_filename(&urlencoding_decode(f)))
            .or_else(|| {
                parsed
                    .path_segments()?
                    .rfind(|s| !s.is_empty())
                    .map(|s| sanitize_filename(&urlencoding_decode(s)))
            })
            .unwrap_or_else(|| "download.bin".to_string());

        Ok(ResolvedLink {
            direct_url: url.to_string(),
            filename: fname,
            file_size: 0,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cloudflare_challenge_detection() {
        assert!(LinkManager::is_cloudflare_challenge(
            403,
            Some("challenge"),
            ""
        ));
        assert!(LinkManager::is_cloudflare_challenge(
            403,
            None,
            "<html><head><title>Just a moment...</title></head></html>"
        ));
        assert!(!LinkManager::is_cloudflare_challenge(
            200,
            None,
            "<html><title>Download</title></html>"
        ));
    }

    #[test]
    fn test_content_disposition_parser() {
        assert_eq!(
            LinkManager::parse_content_disposition_filename(
                "attachment; filename=\"Death_Stranding.part01.rar\""
            ),
            Some("Death_Stranding.part01.rar".to_string())
        );
        assert_eq!(
            LinkManager::parse_content_disposition_filename(
                "attachment; filename*=UTF-8''Game%20Part%2001.rar"
            ),
            Some("Game Part 01.rar".to_string())
        );
    }

    #[test]
    fn test_cf_session_domain_matching() {
        let mgr = LinkManager::new(None);
        mgr.set_cf_session(
            "fuckingfast.co",
            "cf_clearance=abc123".to_string(),
            "Mozilla/5.0".to_string(),
        );
        assert!(mgr.get_cf_session("https://fuckingfast.co/xyz").is_some());
        assert!(mgr.get_cf_session("https://dl.fuckingfast.co/dl/abc").is_some());
        assert!(mgr.get_cf_session("https://datanodes.to/abc").is_none());
    }

    #[test]
    fn test_datanodes_redirect_and_captcha_detection() {
        assert!(LinkManager::is_datanodes_intermediate_redirect("https://datanodes.to/download"));
        assert!(LinkManager::is_datanodes_intermediate_redirect("https://filekeeper.net/download"));
        assert!(!LinkManager::is_datanodes_intermediate_redirect(
            "https://edge01.fetchio.cc/f/abc123?sig=xyz"
        ));
        assert!(LinkManager::has_captcha_gate(
            r#"<download-countdown :has-captcha="true" captcha-html="cf-turnstile"></download-countdown>"#
        ));
        assert!(!LinkManager::has_captcha_gate("<html><title>Download Ready</title></html>"));
    }

    #[test]
    fn test_filekeeper_countdown_attrs_parser() {
        let html = r#"
            <div id="download-countdown"
                 data-countdown="5"
                 data-code="5yvbriimv85d"
                 data-referer="https://paste.fitgirl-repacks.site/"
                 data-rand=""
                 data-method="Free download"
                 data-has-password="false"
                 data-has-captcha="false">
        "#;
        let attrs = LinkManager::parse_filekeeper_attrs(html);
        assert_eq!(attrs.get("countdown").map(String::as_str), Some("5"));
        assert_eq!(attrs.get("code").map(String::as_str), Some("5yvbriimv85d"));
        assert_eq!(attrs.get("method").map(String::as_str), Some("Free download"));
        assert_eq!(attrs.get("has-captcha").map(String::as_str), Some("false"));
    }

    #[test]
    fn test_cached_striped_dns_rotation_and_ipv4_filtering() {
        let a1: SocketAddr = "172.67.71.54:0".parse().unwrap();
        let a2: SocketAddr = "104.26.0.54:0".parse().unwrap();
        let a6: SocketAddr = "[2606:4700::1]:0".parse().unwrap();

        let only_v4 = CachedStripedDnsResolver::order_addrs([a6, a1, a2].into_iter(), true);
        assert_eq!(only_v4, vec![a1, a2]);

        let dual = CachedStripedDnsResolver::order_addrs([a6, a1, a2].into_iter(), false);
        assert_eq!(dual, vec![a1, a2, a6]);

        let r0 = CachedStripedDnsResolver::rotate_addrs(&[a1, a2], 0);
        let r1 = CachedStripedDnsResolver::rotate_addrs(&[a1, a2], 1);
        assert_eq!(r0, vec![a1, a2]);
        assert_eq!(r1, vec![a2, a1]);
    }
}
