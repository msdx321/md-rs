//! On-disk identity for resumable progressive video downloads.
use std::path::{Path, PathBuf};

pub(crate) fn part_path(final_path: &Path) -> PathBuf {
    let mut name = final_path.as_os_str().to_owned();
    name.push(".part");
    PathBuf::from(name)
}

pub(crate) fn source_path(final_path: &Path) -> PathBuf {
    let mut name = part_path(final_path).into_os_string();
    name.push(".source");
    PathBuf::from(name)
}

#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Quality {
    Hd(bool),
    Height(Option<u64>),
}

/// Only resume when the effective URL (including its query), quality, total
/// length and strong entity tag identify the same representation.
#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct PartialSource {
    // Preserve the original P91 "hd" field.
    #[serde(flatten)]
    pub quality: Quality,
    pub url_sha256: String,
    pub total: u64,
    pub etag: String,
}

impl PartialSource {
    /// The identity a reply proves, or `None` when it cannot prove one.
    pub(crate) fn of(
        response: &wreq::Response,
        quality: Quality,
        total: Option<u64>,
    ) -> Option<Self> {
        let etag = response
            .headers()
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .filter(|tag| is_strong_etag(tag))?;
        Some(Self {
            quality,
            url_sha256: url_sha256(&response.uri().to_string())?,
            total: total?,
            etag: etag.to_owned(),
        })
    }

    /// True unless a ranged reply fails to prove it continues this file.
    pub(crate) fn continues(&self, response: &wreq::Response, offset: u64) -> bool {
        let total = match response.status() {
            wreq::StatusCode::PARTIAL_CONTENT => response
                .headers()
                .get("content-range")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("bytes "))
                .and_then(|v| v.split_once('/'))
                .and_then(|(_, total)| total.parse::<u64>().ok()),
            wreq::StatusCode::RANGE_NOT_SATISFIABLE if offset != self.total => return false,
            wreq::StatusCode::RANGE_NOT_SATISFIABLE => response
                .headers()
                .get("content-range")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("bytes */"))
                .and_then(|v| v.parse::<u64>().ok()),
            // A full reply restarts the partial instead of appending to it.
            _ => return true,
        };
        Self::of(response, self.quality, total).as_ref() == Some(self)
    }
}

/// Both providers request the entire suffix. Checking its last byte here
/// makes the full-file size check at EOF validate the body length too.
pub(crate) fn validate_range(response: &wreq::Response, offset: u64) -> anyhow::Result<()> {
    let headers = response.headers();
    anyhow::ensure!(
        headers
            .get("content-encoding")
            .is_none_or(|value| value.as_bytes().eq_ignore_ascii_case(b"identity")),
        "unexpected media content encoding"
    );
    if response.status() == wreq::StatusCode::PARTIAL_CONTENT {
        let range = headers
            .get("content-range")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("bytes "))
            .and_then(|v| {
                let (bounds, total) = v.split_once('/')?;
                let (start, end) = bounds.split_once('-')?;
                Some((
                    start.parse::<u64>().ok()?,
                    end.parse::<u64>().ok()?,
                    total.parse::<u64>().ok()?,
                ))
            });
        anyhow::ensure!(
            matches!(range, Some((start, end, total)) if start == offset && start <= end && end.checked_add(1) == Some(total)),
            "server returned an unexpected byte range for offset {offset}"
        );
    }
    Ok(())
}

/// Hex SHA-256 of a normalized URL, query included.
pub(crate) fn url_sha256(url: &str) -> Option<String> {
    use sha2::Digest;
    let url = url::Url::parse(url).ok()?;
    Some(
        sha2::Sha256::digest(url.as_str().as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect(),
    )
}

/// RFC 9110 `opaque-tag`: quoted `etagc` characters. Weak tags (`W/"…"`)
/// promise only equivalent content, not equal bytes, so they cannot prove a
/// byte range continues.
fn is_strong_etag(tag: &str) -> bool {
    tag.len() >= 2
        && tag.starts_with('"')
        && tag.ends_with('"')
        && tag[1..tag.len() - 1]
            .bytes()
            .all(|byte| byte == 0x21 || (0x23..=0x7e).contains(&byte) || byte >= 0x80)
}

/// The partial's length and recorded source, if it may be resumed. Partials
/// without a source predate the check and are ambiguous, so they restart.
pub(crate) async fn reusable_partial(
    final_path: &Path,
    quality: Quality,
) -> anyhow::Result<Option<(u64, PartialSource)>> {
    let offset = match tokio::fs::metadata(part_path(final_path)).await {
        Ok(metadata) => metadata.len(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if offset == 0 {
        return Ok(None);
    }
    Ok(tokio::fs::read(source_path(final_path))
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice::<PartialSource>(&bytes).ok())
        .filter(|source| source.quality == quality && offset <= source.total)
        .map(|source| (offset, source)))
}

/// Empty the partial before recording its new source, so a crash can never
/// pair the new identity with old bytes. Without a provable source the new
/// partial is not resumable.
pub(crate) async fn restart_partial(
    final_path: &Path,
    source: Option<PartialSource>,
) -> anyhow::Result<()> {
    let recorded = source_path(final_path);
    if let Err(error) = tokio::fs::remove_file(&recorded).await
        && error.kind() != std::io::ErrorKind::NotFound
    {
        return Err(error.into());
    }
    tokio::fs::File::create(part_path(final_path))
        .await?
        .sync_all()
        .await?;
    if let Some(source) = source {
        tokio::fs::write(recorded, serde_json::to_vec(&source)?).await?;
    }
    Ok(())
}
