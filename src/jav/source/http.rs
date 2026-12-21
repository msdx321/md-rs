//! HTTP plumbing: a single `wreq` client configured to emulate Chrome, plus
//! helpers that attach the Cloudflare credentials.
//!
//! `wreq` reproduces Chrome's TLS/JA3 fingerprint, which is what makes a
//! `cf_clearance` cookie usable from a non-browser client. A plain
//! `reqwest`/`curl` request is rejected even with a valid cookie because the
//! fingerprint does not match.
//!
//! The cookie itself lives in a [`CookieStore`], not in the client, so a value
//! minted mid-flight by the headless browser is picked up by the next request
//! without rebuilding anything.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use futures_util::StreamExt;
use wreq_util::{Emulation, Platform, Profile};

use crate::jav::source::cf::{CookieCredentials, CookieStore, is_cloudflare_challenge};
use crate::jav::source::stream::m3u8::byte_range_end;

/// Chrome emulation profile supplying the TLS/HTTP2 base for every request.
///
/// Chrome 132-149 share the same wire profile. The minting browser supplies
/// the real User-Agent and Client Hints after clearing the challenge.
pub const EMULATION: Profile = Profile::Chrome149;

#[cfg(target_os = "linux")]
pub const EMULATION_PLATFORM: Platform = Platform::Linux;
#[cfg(target_os = "macos")]
pub const EMULATION_PLATFORM: Platform = Platform::MacOS;
#[cfg(target_os = "windows")]
pub const EMULATION_PLATFORM: Platform = Platform::Windows;
#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
pub const EMULATION_PLATFORM: Platform = Platform::Linux;

fn emulation() -> Emulation {
    Emulation::builder()
        .profile(EMULATION)
        .platform(EMULATION_PLATFORM)
        .build()
}

/// Build the shared client. Chrome emulation is mandatory, not cosmetic.
pub fn build_client() -> anyhow::Result<wreq::Client> {
    wreq::Client::builder()
        .emulation(emulation())
        .redirect(wreq::redirect::Policy::limited(10))
        .connect_timeout(std::time::Duration::from_secs(60))
        .build()
        .context("failed to build HTTP client")
}

/// Normalise whatever the user pasted into a bare `cf_clearance` value.
/// Accepts a raw value, `cf_clearance=value`, or a full `Cookie:` header.
pub fn normalize_cf_clearance(raw: &str) -> String {
    let raw = raw.trim();
    if raw.is_empty() {
        return String::new();
    }
    let value = if let Some(idx) = raw.find("cf_clearance=") {
        let after = &raw[idx + "cf_clearance=".len()..];
        after
            .split([';', ',', '\n', '\r'])
            .next()
            .unwrap_or(after)
            .trim()
    } else {
        raw
    };
    value.trim().trim_matches('"').to_string()
}

/// The `Origin`-ish referer a browser would send for `url`.
pub fn referer_for(url: &str) -> Option<String> {
    let parsed = url::Url::parse(url).ok()?;
    parsed.host_str()?;
    Some(format!("{}/", parsed.origin().ascii_serialization()))
}

fn same_origin(a: &str, b: &str) -> bool {
    let (Ok(a), Ok(b)) = (url::Url::parse(a), url::Url::parse(b)) else {
        return false;
    };
    a.origin() == b.origin()
}

/// Attach the CF cookie only when `target` lives on the same site as the page
/// that issued it — leaking the cookie to a CDN host is both useless and rude.
pub fn apply_cf_headers_scoped(
    req: wreq::RequestBuilder,
    target: &str,
    origin: &str,
    credentials: &CookieCredentials,
) -> wreq::RequestBuilder {
    let mut req = req;
    let ua = credentials.user_agent.trim();
    if !ua.is_empty() {
        req = req.header("user-agent", ua);
    }
    let sec_ch_ua = credentials.sec_ch_ua.trim();
    if !sec_ch_ua.is_empty() {
        req = req.header("sec-ch-ua", sec_ch_ua);
    }
    let sec_ch_ua_platform = credentials.sec_ch_ua_platform.trim();
    if !sec_ch_ua_platform.is_empty() {
        req = req.header("sec-ch-ua-platform", sec_ch_ua_platform);
    }
    if !same_site(target, origin) {
        return req;
    }
    let cf = normalize_cf_clearance(&credentials.cookie);
    if cf.is_empty() {
        return req;
    }
    req.header("cookie", format!("cf_clearance={cf}"))
}

/// Loose same-site test: equal hosts, or one is a subdomain of the other.
fn same_site(a: &str, b: &str) -> bool {
    let (Ok(a), Ok(b)) = (url::Url::parse(a), url::Url::parse(b)) else {
        return false;
    };
    let (Some(a), Some(b)) = (a.host_str(), b.host_str()) else {
        return false;
    };
    let a = a.trim_start_matches("www.").to_lowercase();
    let b = b.trim_start_matches("www.").to_lowercase();
    a == b || a.ends_with(&format!(".{b}")) || b.ends_with(&format!(".{a}"))
}

/// Keep signed query parameters and fragments out of diagnostics.
pub fn log_url(url: &str) -> &str {
    url.split(['?', '#']).next().unwrap_or_default()
}

fn is_surrit(uri: &wreq::Uri) -> bool {
    uri.scheme_str() == Some("https")
        && uri.authority().is_some_and(|a| {
            let host = a.as_str().strip_suffix(":443").unwrap_or(a.as_str());
            ["surrit.com", "c.surrit.com", "surrit.mrstcdn.store"]
                .iter()
                .any(|allowed| host.eq_ignore_ascii_case(allowed))
        })
}

fn is_xml(resp: &wreq::Response) -> bool {
    resp.headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .is_some_and(|v| {
            v.trim().eq_ignore_ascii_case("application/xml")
                || v.trim().eq_ignore_ascii_case("text/xml")
        })
}

/// OSS error documents are small. Incomplete or malformed responses prove nothing.
async fn oss_user_disabled(resp: wreq::Response) -> bool {
    if resp.status() != wreq::StatusCode::FORBIDDEN || !is_xml(&resp) || !is_surrit(resp.uri()) {
        return false;
    }
    let read = async {
        let mut body = Vec::new();
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.ok()?;
            if chunk.len() > 16 * 1024 - body.len() {
                return None;
            }
            body.extend_from_slice(&chunk);
        }
        let doc = roxmltree::Document::parse(std::str::from_utf8(&body).ok()?).ok()?;
        let root = doc.root_element();
        let mut codes = root.children().filter(|n| n.has_tag_name("Code"));
        let code = codes.next()?;
        Some(
            root.has_tag_name("Error")
                && codes.next().is_none()
                && code.children().count() == 1
                && code.text() == Some("UserDisable"),
        )
    };
    matches!(
        tokio::time::timeout(Duration::from_secs(5), read).await,
        Ok(Some(true))
    )
}

/// A request factory bundling the client with the site credentials.
///
/// Cheap to clone (the underlying `wreq::Client` is an `Arc` internally), so
/// it can be handed to every download task. The cookie is read from the shared
/// [`CookieStore`] per request rather than captured, so a refresh propagates to
/// tasks that are already running.
#[derive(Clone)]
pub struct Fetcher {
    pub client: wreq::Client,
    pub cookies: Arc<CookieStore>,
    /// Shared by the playlists, keys and segment workers for one download.
    media_cookies: Arc<wreq::cookie::Jar>,
    site_base: String,
}

impl Fetcher {
    pub fn new(client: wreq::Client, cookies: Arc<CookieStore>, site_base: String) -> Self {
        Self {
            client,
            cookies,
            media_cookies: Arc::new(wreq::cookie::Jar::default()),
            site_base,
        }
    }

    /// Ask the store for a fresh cookie. `force` skips the cooldown.
    pub async fn refresh_cookie(&self, reason: &str, force: bool) -> Result<(), String> {
        self.cookies.refresh(reason, force).await
    }

    /// A GET request with the browser-ish headers the site expects.
    fn request(
        &self,
        url: &str,
        referer: Option<&str>,
        credentials: &CookieCredentials,
    ) -> wreq::RequestBuilder {
        let mut req = self
            .client
            .get(url)
            .timeout(std::time::Duration::from_secs(60));
        if let Some(referer) = referer {
            let site = if same_origin(url, referer) {
                "same-origin"
            } else {
                "cross-site"
            };
            req = req
                .header("referer", referer)
                .header("sec-fetch-site", site);
        } else {
            req = req.header("sec-fetch-site", "none");
        }
        apply_cf_headers_scoped(req, url, &self.site_base, credentials)
    }

    /// GET media, using the page origin as referer and scoping credentials
    /// to the configured site that issued them.
    fn media_request(
        &self,
        url: &str,
        origin: &str,
        range: Option<(u64, u64)>,
    ) -> anyhow::Result<wreq::RequestBuilder> {
        let mut req = self
            .client
            .get(url)
            .cookie_provider(self.media_cookies.clone());
        let referer = referer_for(origin);
        let site = match referer.as_deref() {
            Some(referer) if same_origin(url, referer) => "same-origin",
            Some(_) => "cross-site",
            None => "none",
        };
        if let Some(referer) = referer {
            req = req.header("referer", referer);
        }
        req = req
            .header("sec-fetch-site", site)
            .header("sec-fetch-mode", "cors")
            .header("sec-fetch-dest", "empty");
        let credentials = self.cookies.credentials();
        req = apply_cf_headers_scoped(req, url, &self.site_base, &credentials);
        if let Some((start, len)) = range {
            let end = byte_range_end(start, len).map_err(anyhow::Error::msg)? - 1;
            req = req.header("range", format!("bytes={start}-{end}"));
        }
        Ok(req)
    }

    /// Reject access-denied and HTML responses before they become media files.
    /// The site's clearance cannot authorize a separate CDN such as Surrit.
    pub async fn media_response(
        &self,
        url: &str,
        origin: &str,
        range: Option<(u64, u64)>,
    ) -> anyhow::Result<wreq::Response> {
        self.media_response_inner(url, origin, range, false).await
    }

    /// Payload streams have per-read deadlines in the downloader. Their total
    /// duration may legitimately be long when bandwidth is limited.
    pub async fn download_response(
        &self,
        url: &str,
        origin: &str,
        range: Option<(u64, u64)>,
    ) -> anyhow::Result<wreq::Response> {
        self.media_response_inner(url, origin, range, true).await
    }

    async fn media_response_inner(
        &self,
        url: &str,
        origin: &str,
        range: Option<(u64, u64)>,
        download: bool,
    ) -> anyhow::Result<wreq::Response> {
        let timeout = std::time::Duration::from_secs(60);
        let request = self.media_request(url, origin, range)?;
        let request = if download {
            request
        } else {
            request.timeout(timeout)
        };
        let resp = tokio::time::timeout(timeout, request.send())
            .await
            .context("media response timed out")?
            .map_err(wreq::Error::without_uri)?;
        let status = resp.status();
        let headers = resp.headers();
        let challenge = headers
            .get("cf-mitigated")
            .is_some_and(|v| v == "challenge");
        let html = headers
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.to_ascii_lowercase().contains("text/html"));
        let denied = status.is_client_error()
            && status != wreq::StatusCode::REQUEST_TIMEOUT
            && status != wreq::StatusCode::TOO_MANY_REQUESTS;
        if challenge || html && status.is_success() || denied {
            let ray = headers.get("cf-ray").and_then(|v| v.to_str().ok());
            let reason = if challenge {
                "Cloudflare challenge"
            } else if status == wreq::StatusCode::FORBIDDEN {
                "access denied"
            } else if html && status.is_success() {
                "HTML instead of media"
            } else {
                "access failed"
            };
            let ray = ray.map(|id| format!(", cf-ray: {id}")).unwrap_or_default();
            let rejection = MediaRejected::Access(format!(
                "media request for {}: {reason} (HTTP {status}{ray})",
                log_url(&resp.uri().to_string())
            ));
            if (challenge || status == wreq::StatusCode::FORBIDDEN || html && status.is_success())
                && self.surrit_user_disabled(resp, url, origin).await
            {
                return Err(MediaRejected::UserDisable.into());
            }
            return Err(rejection.into());
        }
        if !status.is_success() {
            anyhow::bail!(
                "media request for {}: HTTP {status}",
                log_url(&resp.uri().to_string())
            );
        }
        if let Some((start, length)) = range {
            let end = byte_range_end(start, length).map_err(anyhow::Error::msg)? - 1;
            let expected = format!("bytes {start}-{end}/");
            anyhow::ensure!(
                status == wreq::StatusCode::PARTIAL_CONTENT
                    && headers
                        .get("content-range")
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|v| v.starts_with(&expected)),
                "server did not honor HLS byte range for {}",
                log_url(&resp.uri().to_string())
            );
        }
        Ok(resp)
    }

    async fn surrit_user_disabled(&self, resp: wreq::Response, url: &str, page_url: &str) -> bool {
        if !is_surrit(resp.uri())
            || !url.parse().is_ok_and(|uri| is_surrit(&uri))
            || crate::jav::source::scraper::video_id_from_url(page_url, &self.site_base).is_none()
        {
            return false;
        }
        if resp.status() == wreq::StatusCode::FORBIDDEN && is_xml(&resp) {
            return oss_user_disabled(resp).await;
        }

        // A CDN challenge can mask OSS. Check the same resource as a cross-origin
        // player would, without the page credentials or the download's cookie jar.
        drop(resp);
        let referer = referer_for(page_url).expect("validated MissAV URL");
        let probe = self
            .client
            .get(url)
            .header("origin", referer.trim_end_matches('/'))
            .header("referer", referer)
            .redirect(wreq::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
            .send()
            .await;
        match probe {
            Ok(resp) => oss_user_disabled(resp).await,
            Err(_) => false,
        }
    }

    /// GET a URL and decode the body as text.
    ///
    /// If Cloudflare answers with a challenge (or a `403`), one fresh cookie is
    /// minted and the request is retried once. The retry is what makes an
    /// expired cookie self-healing instead of a hard failure.
    pub async fn text(&self, url: &str, referer: Option<&str>) -> anyhow::Result<String> {
        let attempted_credentials = self.cookies.credentials();
        match self.text_once(url, referer, &attempted_credentials).await {
            Err(e) => {
                let Some(signal) = ChallengeSignal::from_error(&e) else {
                    return Err(e);
                };
                if !same_site(url, &self.site_base) {
                    return Err(e.context("the configured site cookie cannot clear another host"));
                }
                if let Err(mint_err) = self
                    .cookies
                    .refresh_rejected(&signal.reason, attempted_credentials)
                    .await
                {
                    return Err(e.context(format!("automatic cookie refresh failed: {mint_err}")));
                }
                let fresh_credentials = self.cookies.credentials();
                match self.text_once(url, referer, &fresh_credentials).await {
                    Ok(body) => Ok(body),
                    Err(retry_err) => {
                        if let Some(retry_signal) = ChallengeSignal::from_error(&retry_err) {
                            let rejection = format!(
                                "freshly minted cf_clearance cookie was rejected immediately ({})",
                                retry_signal.detail()
                            );
                            self.cookies
                                .mark_rejected(&fresh_credentials, rejection.clone())
                                .await;
                            Err(retry_err.context(rejection))
                        } else {
                            Err(retry_err)
                        }
                    }
                }
            }
            ok => ok,
        }
    }

    /// One attempt. [`ChallengeSignal`] marks the "retry with a fresh cookie"
    /// cases so [`Fetcher::text`] can tell them apart from real failures.
    async fn text_once(
        &self,
        url: &str,
        referer: Option<&str>,
        credentials: &CookieCredentials,
    ) -> anyhow::Result<String> {
        let resp = self
            .request(url, referer, credentials)
            .send()
            .await
            .map_err(wreq::Error::without_uri)?;
        let url = log_url(url);
        let status = resp.status();
        let cf_ray = resp
            .headers()
            .get("cf-ray")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let mitigated = resp
            .headers()
            .get("cf-mitigated")
            .is_some_and(|value| value == "challenge");
        let body = resp.text().await.map_err(wreq::Error::without_uri)?;

        if mitigated || is_cloudflare_challenge(&body) {
            return Err(anyhow::Error::new(ChallengeSignal::body(
                url, status, cf_ray,
            )));
        }
        if status == wreq::StatusCode::FORBIDDEN {
            return Err(anyhow::Error::new(ChallengeSignal::status(
                url, status, cf_ray,
            )));
        }
        if !status.is_success() {
            anyhow::bail!("HTTP {status} for {url}");
        }
        Ok(body)
    }
}

/// A permanent media rejection: retrying every segment cannot repair it.
#[derive(Debug)]
pub enum MediaRejected {
    Access(String),
    UserDisable,
}

impl MediaRejected {
    pub fn is_user_disabled(error: &anyhow::Error) -> bool {
        matches!(error.downcast_ref::<Self>(), Some(Self::UserDisable))
    }
}

impl std::fmt::Display for MediaRejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Access(reason) => f.write_str(reason),
            Self::UserDisable => f.write_str("Surrit media unavailable (OSS UserDisable)"),
        }
    }
}

impl std::error::Error for MediaRejected {}

/// Some block pages arrive with HTTP 200 and an incorrect content type.
pub fn validate_media_body(url: &str, data: &[u8]) -> anyhow::Result<()> {
    let prefix = String::from_utf8_lossy(&data[..data.len().min(8192)]);
    let lower = prefix.trim_start().to_ascii_lowercase();
    if data.is_empty()
        || is_cloudflare_challenge(&prefix)
        || lower.starts_with("<!doctype html")
        || lower.starts_with("<html")
        || lower.contains("<title>attention required")
    {
        return Err(MediaRejected::Access(format!(
            "media request for {}: empty, HTML or Cloudflare response instead of media",
            log_url(url)
        ))
        .into());
    }
    Ok(())
}

/// Marker error used to distinguish "needs a fresh cookie" from a real failure.
#[derive(Debug)]
struct ChallengeSignal {
    reason: String,
    status: wreq::StatusCode,
    cf_ray: Option<String>,
}

impl ChallengeSignal {
    fn body(url: &str, status: wreq::StatusCode, cf_ray: Option<String>) -> Self {
        Self {
            reason: format!("challenge page for {url}"),
            status,
            cf_ray,
        }
    }

    fn status(url: &str, status: wreq::StatusCode, cf_ray: Option<String>) -> Self {
        Self {
            reason: format!("forbidden response for {url}"),
            status,
            cf_ray,
        }
    }

    fn detail(&self) -> String {
        let ray = self
            .cf_ray
            .as_deref()
            .map(|ray| format!(", cf-ray: {ray}"))
            .unwrap_or_default();
        format!("HTTP {}{ray}", self.status.as_u16())
    }

    fn from_error(err: &anyhow::Error) -> Option<Self> {
        err.downcast_ref::<ChallengeSignal>().map(|s| Self {
            reason: s.reason.clone(),
            status: s.status,
            cf_ray: s.cf_ray.clone(),
        })
    }
}

impl std::fmt::Display for ChallengeSignal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Cloudflare {} ({})", self.reason, self.detail())
    }
}

impl std::error::Error for ChallengeSignal {}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn media_ranges_reject_before_io_and_keep_valid_wire_encoding() {
        use crate::test_support::http::{Server, response};
        let mut server = Server::new().await;
        let fetch = Fetcher::new(
            wreq::Client::builder().no_proxy().build().unwrap(),
            Arc::new(CookieStore::new("", "", None)),
            server.url.clone(),
        );
        for range in [
            (0, 0),
            (1, 0),
            (u64::MAX, 1),
            (u64::MAX - 1, 2),
            (1, u64::MAX),
        ] {
            // Invalid requests must finish without needing a server response.
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                fetch.download_response(&server.url, &server.url, Some(range)),
            )
            .await
            .unwrap();
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("invalid HLS byte range")
            );
        }
        for (range, wire) in [
            ((4, 3), "4-6"),
            (
                (u64::MAX - 1, 1),
                "18446744073709551614-18446744073709551614",
            ),
        ] {
            let fetch = fetch.clone();
            let url = server.url.clone();
            let run =
                tokio::spawn(async move { fetch.download_response(&url, &url, Some(range)).await });
            let request = server.next().await;
            assert!(
                request
                    .head
                    .to_ascii_lowercase()
                    .contains(&format!("range: bytes={wire}\r\n"))
            );
            drop(request.respond(response(
                "206 Partial Content",
                &format!("Content-Range: bytes {wire}/18446744073709551615\r\n"),
                b"x",
            )));
            assert!(run.await.unwrap().is_ok());
        }
    }

    #[test]
    fn normalizes_raw_value() {
        assert_eq!(normalize_cf_clearance("  abc123  "), "abc123");
    }

    #[test]
    fn normalizes_full_cookie_string() {
        assert_eq!(
            normalize_cf_clearance("cf_clearance=abc123; other=1"),
            "abc123"
        );
        assert_eq!(
            normalize_cf_clearance("_cfuvid=x; cf_clearance=abc.def-1; z=2"),
            "abc.def-1"
        );
    }

    #[test]
    fn strips_quotes() {
        assert_eq!(normalize_cf_clearance("\"abc==\""), "abc==");
    }

    #[test]
    fn same_site_matches_subdomains_only() {
        assert!(same_site("https://missav.ai/a", "https://missav.ai/b"));
        assert!(same_site("https://img.missav.ai/a", "https://missav.ai/b"));
        assert!(!same_site("https://evil.com/a", "https://missav.ai/b"));
    }

    #[test]
    fn referer_uses_origin() {
        assert_eq!(
            referer_for("https://supjav.com/457980.html").as_deref(),
            Some("https://supjav.com/")
        );
    }

    #[test]
    fn detects_challenge_page() {
        assert!(is_cloudflare_challenge("<title>Just a moment...</title>"));
        assert!(is_cloudflare_challenge(
            "<title>Attention Required! | Cloudflare</title>"
        ));
        assert!(!is_cloudflare_challenge("<title>Popular</title>"));
    }

    #[test]
    fn challenge_signal_survives_the_error_chain() {
        let sig = ChallengeSignal::status(
            "https://supjav.com/popular",
            wreq::StatusCode::FORBIDDEN,
            Some("ray-id".into()),
        );
        let err = anyhow::Error::new(sig).context("wrapped");
        let found = ChallengeSignal::from_error(&err).expect("signal should be found");
        let detail = found.detail();
        assert!(detail.contains("403"));
        assert!(detail.contains("cf-ray: ray-id"));
    }

    #[test]
    fn plain_errors_are_not_challenge_signals() {
        let err = anyhow::anyhow!("connection reset by peer");
        assert!(ChallengeSignal::from_error(&err).is_none());
    }

    #[test]
    fn wreq_emulation_matches_profile_and_host_platform() {
        use wreq::IntoEmulation;

        let emulation = emulation().into_emulation();
        let user_agent = emulation
            .headers
            .get("user-agent")
            .and_then(|value| value.to_str().ok())
            .expect("emulation user agent");
        let major = match EMULATION {
            Profile::Chrome149 => 149,
            other => panic!("update this assertion for the new profile {other:?}"),
        };
        assert!(user_agent.contains(&format!("Chrome/{major}.")));
        let platform = match EMULATION_PLATFORM {
            Platform::Linux => "\"Linux\"",
            Platform::MacOS => "\"macOS\"",
            Platform::Windows => "\"Windows\"",
            other => panic!("unexpected platform {other:?}"),
        };
        assert_eq!(
            emulation
                .headers
                .get("sec-ch-ua-platform")
                .and_then(|value| value.to_str().ok()),
            Some(platform)
        );
        assert_eq!(
            crate::jav::source::cf::sec_ch_ua_for_major(149),
            emulation
                .headers
                .get("sec-ch-ua")
                .and_then(|value| value.to_str().ok())
                .expect("emulation sec-ch-ua")
        );
        assert!(
            emulation
                .headers
                .get("accept-encoding")
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value.contains("zstd"))
        );
    }

    #[test]
    fn challenge_cookie_is_only_sent_to_the_issuing_site() {
        let credentials = CookieCredentials {
            cookie: "cookie-value".into(),
            user_agent: "ua".into(),
            sec_ch_ua: String::new(),
            sec_ch_ua_platform: String::new(),
        };
        let scoped = apply_cf_headers_scoped(
            wreq::Client::new().get("https://cdn.example/x"),
            "https://cdn.example/x",
            "https://supjav.com/p",
            &credentials,
        )
        .build()
        .expect("request builds");
        assert!(
            scoped.headers().get("cookie").is_none(),
            "the clearance cookie must not leak to a third-party CDN"
        );
    }
}
