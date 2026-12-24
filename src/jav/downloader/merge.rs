//! Merge only complete tracks, and publish an MP4 only after validating it.

use std::io::{Seek, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use anyhow::Context;

use super::mpegts::Joiner;
use crate::jav::source::stream::m3u8::M3u8Info;

#[derive(Debug)]
pub(super) struct CorruptInput {
    message: String,
    segments: String,
}

impl std::fmt::Display for CorruptInput {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "ffmpeg reported corrupt input packets ({}): {}",
            self.segments, self.message
        )
    }
}

impl std::error::Error for CorruptInput {}

pub(super) fn require_tools() -> anyhow::Result<()> {
    for tool in ["ffmpeg", "ffprobe"] {
        let output = Command::new(tool)
            .arg("-version")
            .output()
            .with_context(|| format!("{tool} is required for verified video downloads"))?;
        anyhow::ensure!(output.status.success(), "cannot run {tool}");
    }
    Ok(())
}

fn probe(path: &Path, probe_size: u64, analyze_duration: u64) -> anyhow::Result<serde_json::Value> {
    let output = Command::new("ffprobe")
        .arg("-probesize")
        .arg(probe_size.to_string())
        .arg("-analyzeduration")
        .arg(analyze_duration.to_string())
        .args([
            "-v",
            "error",
            "-show_entries",
            "stream=codec_type,codec_name,profile,duration,nb_frames",
            "-of",
            "json",
        ])
        .arg(path)
        .output()
        .context("cannot run ffprobe to inspect audio and video")?;
    anyhow::ensure!(
        output.status.success(),
        "media file is unreadable: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    );
    Ok(serde_json::from_slice(&output.stdout)?)
}

pub(super) fn validate_output(path: &Path, duration: Option<f64>) -> anyhow::Result<()> {
    let probe = probe(path, 50_000_000, 30_000_000)?;
    let streams = probe["streams"]
        .as_array()
        .context("no media streams found")?;
    for kind in ["video", "audio"] {
        let stream = streams
            .iter()
            .find(|s| s["codec_type"] == kind)
            .with_context(|| {
                format!("no {kind} stream found; refusing to mark the download complete")
            })?;
        if let Some(frames) = stream["nb_frames"]
            .as_str()
            .and_then(|v| v.parse::<u64>().ok())
        {
            anyhow::ensure!(frames > 0, "merged {kind} stream is empty");
        }
        if let Some(expected) = duration {
            let actual = stream["duration"]
                .as_str()
                .and_then(|v| v.parse::<f64>().ok())
                .with_context(|| format!("merged {kind} stream has no duration"))?;
            let tolerance = 2.0f64.max(expected * 0.01);
            anyhow::ensure!(
                actual.is_finite() && actual > 0.0 && actual + tolerance >= expected,
                "merged {kind} is too short ({actual:.1}s, expected {expected:.1}s)"
            );
        }
    }
    Ok(())
}

/// One continuous track, and what was found while joining its segments.
#[derive(Debug)]
pub(super) struct Track {
    file: tempfile::NamedTempFile,
    joiner: Joiner,
}

impl Track {
    pub(super) fn path(&self) -> &Path {
        self.file.path()
    }
}

/// Assemble a continuous input so probing is not limited to the first TS segment.
pub(super) fn assemble_track(
    dir: &Path,
    info: &M3u8Info,
    running: impl Fn() -> bool,
) -> anyhow::Result<Track> {
    anyhow::ensure!(!info.segments.is_empty(), "playlist contained no segments");
    let mut raw = tempfile::NamedTempFile::new_in(dir)?;
    let mut writer = std::io::BufWriter::new(raw.as_file_mut());
    let mut joiner = Joiner::new();
    let open = |path: &Path| {
        std::fs::File::open(path)
            .with_context(|| format!("missing media segment {}", path.display()))
    };
    // An init segment means fragmented MP4, which has no packet counters.
    let fragmented = info.init_segment.is_some();
    if fragmented {
        anyhow::ensure!(running(), "merge interrupted");
        let path = dir.join("init.mp4");
        anyhow::ensure!(
            copy_while(&open(&path)?, &mut writer, &running)? > 0,
            "empty media segment {}",
            path.display()
        );
    }
    for index in 0..info.segments.len() {
        anyhow::ensure!(running(), "merge interrupted");
        let path = dir.join(format!("{index}.ts"));
        let file = open(&path)?;
        let copied = if fragmented {
            copy_while(&file, &mut writer, &running)?
        } else {
            joiner.append(index, &file, &mut writer, &running)?
        };
        anyhow::ensure!(copied > 0, "empty media segment {}", path.display());
    }
    writer.flush()?;
    drop(writer);
    Ok(Track { file: raw, joiner })
}

pub(super) fn merge_segments(
    temp_dir: &Path,
    info: &M3u8Info,
    final_path: &Path,
    running: impl Fn() -> bool,
    commit: impl Fn() -> bool,
) -> anyhow::Result<PathBuf> {
    let video = assemble_track(temp_dir, info, &running)?;
    let audio = info
        .audio
        .as_deref()
        .map(|audio| assemble_track(&temp_dir.join("audio"), audio, &running))
        .transpose()?;
    let segments = match &audio {
        Some(audio) => format!("video: {}; audio: {}", video.joiner, audio.joiner),
        None => video.joiner.to_string(),
    };
    log::debug!("merging {}: {segments}", final_path.display());
    // Inspect the continuous track, not just its first segment: audio can start
    // later in a muxed HLS stream. AAC-LC already works in MP4 and Emby.
    let audio_input = audio.as_ref().unwrap_or(&video).path();
    let mut probe_size = 50_000_000;
    let mut analyze_duration = 30_000_000;
    let mut input = probe(audio_input, probe_size, analyze_duration)?;
    if !input["streams"]
        .as_array()
        .is_some_and(|streams| streams.iter().any(|stream| stream["codec_type"] == "audio"))
    {
        anyhow::ensure!(running(), "merge interrupted");
        // A bounded initial probe can miss audio that starts late. Expand both
        // limits for this input, and use the same limits when ffmpeg opens it.
        probe_size = std::fs::metadata(audio_input)?.len().max(probe_size);
        analyze_duration = ((info.total_duration + 30.0) * 1_000_000.0)
            .clamp(30_000_000.0, i64::MAX as f64) as u64;
        log::info!(
            "merging {}: no audio in initial probe; scanning up to {probe_size} bytes and {analyze_duration} microseconds",
            final_path.display()
        );
        input = probe(audio_input, probe_size, analyze_duration)?;
    }
    let audio_stream = input["streams"]
        .as_array()
        .and_then(|streams| {
            streams
                .iter()
                .find(|stream| stream["codec_type"] == "audio")
        })
        .context("no audio stream found after extended probing; the selected HLS tracks may be video-only or damaged; refusing to produce a silent video")?;
    let copy_audio = audio_stream["codec_name"] == "aac" && audio_stream["profile"] == "LC";
    anyhow::ensure!(running(), "merge interrupted");
    // Publish from a staging file beside the destination: temp and downloads
    // may be different mounts. Mux locally when they differ, including any
    // faststart fallback, then copy the finished result across exactly once.
    let parent = final_path
        .parent()
        .context("output has no parent directory")?;
    let local = !same_filesystem(temp_dir, parent);
    let mut staging = tempfile::Builder::new();
    staging.prefix(".jav-merge-").suffix(".mp4.part");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // NamedTempFile otherwise forces 0600, which survives ffmpeg and rename
        // and prevents media servers running as another user from reading it.
        // Apply normal output-file permissions, respecting umask and default ACLs.
        staging.permissions(std::fs::Permissions::from_mode(0o666));
    }
    let staged = staging.tempfile_in(if local { temp_dir } else { parent })?;
    let mut repair_audio_timestamps = false;
    // Reserve a bounded header region to put metadata before media in one pass.
    // This estimate is only an optimization: unusual streams fall back to the
    // existing faststart rewrite if their metadata does not fit.
    let moov_size = (info.total_duration * 2048.0).clamp(1_048_576.0, 33_554_432.0) as u64;
    let mut reserve_moov = true;
    loop {
        anyhow::ensure!(running(), "merge interrupted");
        let mut command = Command::new("ffmpeg");
        command.args([
            "-nostdin",
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-xerror",
            "-abort_on",
            "empty_output+empty_output_stream",
        ]);
        for input in std::iter::once(&video).chain(audio.iter()) {
            command
                .arg("-probesize")
                .arg(probe_size.to_string())
                .arg("-analyzeduration")
                .arg(analyze_duration.to_string())
                .arg("-i")
                .arg(input.path());
        }
        // Audio is mandatory. Optional maps would quietly produce a silent video.
        command.args([
            "-map",
            "0:v:0",
            "-map",
            if audio.is_some() { "1:a:0" } else { "0:a:0" },
        ]);
        command.args(["-c:v", "copy", "-c:a"]);
        if copy_audio && !repair_audio_timestamps {
            command.arg("copy");
        } else {
            command.args(["aac", "-profile:a", "aac_low", "-b:a", "192k"]);
        }
        if repair_audio_timestamps {
            // Reconcile audio samples with their timestamps without shifting the
            // track's start relative to video (which may contain delayed audio).
            command.args(["-af", "aresample=async=1"]);
        }
        if reserve_moov {
            command.arg("-moov_size").arg(moov_size.to_string());
        } else {
            command.args(["-movflags", "+faststart"]);
        }
        command
            .args(["-avoid_negative_ts", "make_zero", "-f", "mp4"])
            .arg(staged.path());
        // Use a file instead of a pipe so stderr cannot block a long merge.
        let mut errors = tempfile::tempfile()?;
        let mut child = command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(errors.try_clone()?)
            .spawn()
            .context("cannot start ffmpeg")?;
        let status = loop {
            if !running() {
                let _ = child.kill();
                let _ = child.wait();
                anyhow::bail!("merge interrupted");
            }
            if let Some(status) = child.try_wait()? {
                break status;
            }
            std::thread::sleep(Duration::from_millis(200));
        };
        if status.success() {
            break;
        }
        use std::io::Read;
        errors.rewind()?;
        let mut message = String::new();
        errors.read_to_string(&mut message)?;
        if message.contains("corrupt input packet in stream") {
            return Err(CorruptInput {
                message: message.trim().to_string(),
                segments,
            }
            .into());
        }
        if reserve_moov && message.contains("reserved_moov_size") && message.contains("too small") {
            log::info!(
                "merging {}: MP4 metadata exceeded reserved space ({moov_size} bytes); retrying with faststart",
                final_path.display()
            );
            reserve_moov = false;
            continue;
        }
        // Keep strict error handling: only retry non-monotonic output audio DTS,
        // never video timestamp failures or unrelated decoding/muxing errors.
        let audio_dts_error = message.lines().any(|line| {
            (line.contains("Non-monotonous DTS") || line.contains("Non-monotonic DTS"))
                && (line.contains("output stream 0:1;") || line.contains("[aost#0:1/"))
        });
        if !repair_audio_timestamps && audio_dts_error {
            log::info!(
                "retrying merge for {} with audio timestamp repair: {}",
                final_path.display(),
                message.trim()
            );
            repair_audio_timestamps = true;
            continue;
        }
        anyhow::bail!("ffmpeg merge failed: {}", message.trim());
    }
    // ffmpeg is done with the assembled inputs. Release them before staging or
    // copying the result, so peak disk use does not carry both at once.
    drop(video);
    drop(audio);
    validate_output(staged.path(), Some(info.total_duration))?;
    anyhow::ensure!(running(), "merge interrupted");
    let staged = if local {
        let mut published = staging.tempfile_in(parent)?;
        staged.as_file().rewind()?;
        copy_while(staged.as_file(), published.as_file_mut(), &running)?;
        published
    } else {
        staged
    };
    staged.as_file().sync_all()?;
    anyhow::ensure!(commit(), "merge interrupted before publication");
    staged
        .persist(final_path)
        .context("cannot publish merged MP4")?;
    if !reserve_moov || repair_audio_timestamps {
        log::info!(
            "merge recovered and output validated for {} (faststart={}, audio timestamp repair={repair_audio_timestamps})",
            final_path.display(),
            !reserve_moov
        );
    }
    // Syncing the file only makes its contents durable; the rename that
    // published it lives in the parent directory and needs its own flush.
    #[cfg(unix)]
    if let Err(error) = std::fs::File::open(parent).and_then(|dir| dir.sync_all()) {
        log::warn!(
            "published {} but could not flush its directory: {error}",
            final_path.display()
        );
    }
    Ok(final_path.to_path_buf())
}

/// True unless both paths are known to be on different filesystems.
fn same_filesystem(a: &Path, b: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if let (Ok(a), Ok(b)) = (std::fs::metadata(a), std::fs::metadata(b)) {
            return a.dev() == b.dev();
        }
    }
    true
}

/// Callers check before opening the file. Recheck between large blocks so
/// a pause or cancel is observed during long copies.
/// `io::copy` still uses kernel copy offloading where available.
pub(super) fn copy_while(
    source: &std::fs::File,
    destination: &mut impl Write,
    running: impl Fn() -> bool,
) -> anyhow::Result<u64> {
    use std::io::Read;
    const BLOCK: u64 = 64 * 1024 * 1024;
    let mut total = 0;
    loop {
        let copied = std::io::copy(&mut source.take(BLOCK), destination)?;
        total += copied;
        if copied < BLOCK {
            return Ok(total);
        }
        anyhow::ensure!(running(), "merge interrupted");
    }
}
