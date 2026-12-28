//! Shared Cloudflare clearance-cookie plumbing.
//!
//! Both JAV and 91Porn use the same headless-browser minting flow to obtain a
//! `cf_clearance` cookie. This module holds the browser minter, the live cookie
//! store, and the request helpers shared by those providers.

pub(crate) mod browser;
pub(crate) mod cf;

use wreq_util::Platform;

use crate::cloudflare::cf::CookieCredentials;

#[cfg(target_os = "linux")]
pub const EMULATION_PLATFORM: Platform = Platform::Linux;
#[cfg(target_os = "macos")]
pub const EMULATION_PLATFORM: Platform = Platform::MacOS;
#[cfg(target_os = "windows")]
pub const EMULATION_PLATFORM: Platform = Platform::Windows;
#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
pub const EMULATION_PLATFORM: Platform = Platform::Linux;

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

/// Keep signed query parameters and fragments out of diagnostics.
pub fn log_url(url: &str) -> &str {
    url.split(['?', '#']).next().unwrap_or_default()
}

/// Loose same-site test: equal hosts, or one is a subdomain of the other.
pub fn same_site(a: &str, b: &str) -> bool {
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

/// Attach the browser user agent and Client Hints that earned a clearance
/// cookie. Empty fields are left to the HTTP client's emulation defaults.
pub fn apply_browser_identity(
    mut req: wreq::RequestBuilder,
    credentials: &CookieCredentials,
) -> wreq::RequestBuilder {
    let user_agent = credentials.user_agent.trim();
    if !user_agent.is_empty() {
        req = req.header("user-agent", user_agent);
    }
    let sec_ch_ua = credentials.sec_ch_ua.trim();
    if !sec_ch_ua.is_empty() {
        req = req.header("sec-ch-ua", sec_ch_ua);
    }
    let sec_ch_ua_platform = credentials.sec_ch_ua_platform.trim();
    if !sec_ch_ua_platform.is_empty() {
        req = req.header("sec-ch-ua-platform", sec_ch_ua_platform);
    }
    req
}

/// Attach the CF cookie only when `target` lives on the same site as the page
/// that issued it — leaking the cookie to a CDN host is both useless and rude.
pub fn apply_cf_headers_scoped(
    req: wreq::RequestBuilder,
    target: &str,
    origin: &str,
    credentials: &CookieCredentials,
) -> wreq::RequestBuilder {
    let req = apply_browser_identity(req, credentials);
    if !same_site(target, origin) {
        return req;
    }
    let cf = normalize_cf_clearance(&credentials.cookie);
    if cf.is_empty() {
        return req;
    }
    req.header("cookie", format!("cf_clearance={cf}"))
}

/// Marker error used to distinguish "needs a fresh clearance cookie" from a
/// real failure.
#[derive(Debug)]
pub struct ChallengeSignal {
    pub reason: String,
    pub status: wreq::StatusCode,
    pub cf_ray: Option<String>,
}

impl ChallengeSignal {
    pub fn body(url: &str, status: wreq::StatusCode, cf_ray: Option<String>) -> Self {
        Self {
            reason: format!("challenge page for {url}"),
            status,
            cf_ray,
        }
    }

    pub fn status(url: &str, status: wreq::StatusCode, cf_ray: Option<String>) -> Self {
        Self {
            reason: format!("forbidden response for {url}"),
            status,
            cf_ray,
        }
    }

    pub fn detail(&self) -> String {
        let ray = self
            .cf_ray
            .as_deref()
            .map(|ray| format!(", cf-ray: {ray}"))
            .unwrap_or_default();
        format!("HTTP {}{ray}", self.status.as_u16())
    }

    pub fn from_error(err: &anyhow::Error) -> Option<Self> {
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
