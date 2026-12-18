//! Self-host music folder scanning, metadata extraction, and safe path
//! resolution. Files are indexed into PostgreSQL and streamed back by
//! `LibraryService` without ever leaving the configured root directory.

use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use lofty::file::{AudioFile, TaggedFileExt};
use lofty::tag::{Accessor, ItemKey};
use thiserror::Error;
use tokio::sync::Mutex;

use crate::config::SelfHostConfig;
use crate::db::{Database, LibraryScanSummary, ScannedLibraryTrack};

const SUPPORTED_EXTENSIONS: &[&str] = &[
    "flac", "mp3", "m4a", "mp4", "ogg", "opus", "wav", "aac", "aiff", "wma",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum TrackPathError {
    #[error("relative path is empty")]
    Empty,
    #[error("path must be relative")]
    NotRelative,
    #[error("path contains an invalid component")]
    InvalidComponent,
    #[error("path resolves outside the library root")]
    EscapesRoot,
    #[error("track file not found")]
    NotFound,
}

/// Shared state for the optional self-host library mode.
pub struct SelfHostLibrary {
    root: Option<PathBuf>,
    scan_lock: Mutex<()>,
    last_scanned_at_ms: AtomicI64,
}

impl SelfHostLibrary {
    pub fn from_config(config: &SelfHostConfig) -> Result<Self> {
        let root = match &config.music_dir {
            Some(path) => {
                let canonical = path.canonicalize().with_context(|| {
                    format!(
                        "SELF_HOST_MUSIC_DIR does not exist or is not readable: {}",
                        path.display()
                    )
                })?;
                if !canonical.is_dir() {
                    bail!(
                        "SELF_HOST_MUSIC_DIR is not a directory: {}",
                        canonical.display()
                    );
                }
                Some(canonical)
            }
            None => None,
        };
        Ok(Self {
            root,
            scan_lock: Mutex::new(()),
            last_scanned_at_ms: AtomicI64::new(0),
        })
    }

    pub fn is_configured(&self) -> bool {
        self.root.is_some()
    }

    pub fn root(&self) -> Option<&Path> {
        self.root.as_deref()
    }

    pub fn root_display(&self) -> String {
        self.root
            .as_ref()
            .map(|path| path.to_string_lossy().into_owned())
            .unwrap_or_default()
    }

    pub fn last_scanned_at_ms(&self) -> i64 {
        self.last_scanned_at_ms.load(Ordering::Relaxed)
    }

    /// Walk the configured folder and atomically replace the indexed rows.
    /// Concurrent scans are serialized so two rescans cannot interleave.
    /// Like `rescan`, but returns `None` instead of queueing behind a scan that
    /// is already running, so callers cannot stack up full rescans.
    pub async fn try_rescan(&self, db: &Database) -> Option<Result<LibraryScanSummary>> {
        let guard = self.scan_lock.try_lock().ok()?;
        Some(self.rescan_locked(db, guard).await)
    }

    pub async fn rescan(&self, db: &Database) -> Result<LibraryScanSummary> {
        let _guard = self.scan_lock.lock().await;
        self.rescan_locked(db, _guard).await
    }

    async fn rescan_locked(
        &self,
        db: &Database,
        _guard: tokio::sync::MutexGuard<'_, ()>,
    ) -> Result<LibraryScanSummary> {
        let Some(root) = self.root.clone() else {
            bail!("self-host mode is not configured (SELF_HOST_MUSIC_DIR is unset)");
        };
        let tracks = tokio::task::spawn_blocking(move || scan_library_root(&root))
            .await
            .context("library scan worker panicked")??;
        let summary = db
            .apply_library_scan(&tracks)
            .await
            .context("failed to persist library scan")?;
        self.last_scanned_at_ms
            .store(now_unix_ms(), Ordering::Relaxed);
        Ok(summary)
    }
}

fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

/// Map an audio file extension (with or without a leading dot) to a MIME type.
/// Returns `None` for files that are not part of the indexed audio formats.
pub fn content_type_for_extension(extension: &str) -> Option<&'static str> {
    let normalized = extension.trim_start_matches('.').to_ascii_lowercase();
    match normalized.as_str() {
        "flac" => Some("audio/flac"),
        "mp3" => Some("audio/mpeg"),
        "m4a" | "mp4" => Some("audio/mp4"),
        "ogg" => Some("audio/ogg"),
        "opus" => Some("audio/opus"),
        "wav" => Some("audio/wav"),
        "aac" => Some("audio/aac"),
        "aiff" => Some("audio/aiff"),
        "wma" => Some("audio/x-ms-wma"),
        _ => None,
    }
}

pub fn content_type_for_path(path: &Path) -> Option<&'static str> {
    let extension = path.extension()?.to_str()?;
    content_type_for_extension(extension)
}

fn is_supported_extension(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .map(|ext| {
            let lower = ext.to_ascii_lowercase();
            SUPPORTED_EXTENSIONS.contains(&lower.as_str())
        })
        .unwrap_or(false)
}

/// Validate that a stored relative path stays strictly below the library root
/// and contains only normal path components.
pub fn validate_relative_path(relative_path: &str) -> Result<PathBuf, TrackPathError> {
    if relative_path.trim().is_empty() {
        return Err(TrackPathError::Empty);
    }
    if relative_path.contains('\0') {
        return Err(TrackPathError::InvalidComponent);
    }
    let path = Path::new(relative_path);
    let mut clean = PathBuf::new();
    let mut has_normal = false;
    for component in path.components() {
        match component {
            Component::Normal(part) => {
                has_normal = true;
                clean.push(part);
            }
            Component::CurDir => {}
            Component::ParentDir => return Err(TrackPathError::EscapesRoot),
            Component::RootDir | Component::Prefix(_) => return Err(TrackPathError::NotRelative),
        }
    }
    if !has_normal {
        return Err(TrackPathError::InvalidComponent);
    }
    Ok(clean)
}

/// Resolve a stored relative path under `root`, canonicalize it, and confirm
/// the final file still lives inside the canonical root.
pub fn resolve_track_file(root: &Path, relative_path: &str) -> Result<PathBuf, TrackPathError> {
    let relative = validate_relative_path(relative_path)?;
    let canonical_root = root.canonicalize().map_err(|_| TrackPathError::NotFound)?;
    let candidate = canonical_root.join(relative);
    let canonical = candidate
        .canonicalize()
        .map_err(|_| TrackPathError::NotFound)?;
    if !canonical.starts_with(&canonical_root) {
        return Err(TrackPathError::EscapesRoot);
    }
    if !canonical.is_file() {
        return Err(TrackPathError::NotFound);
    }
    Ok(canonical)
}

fn relative_path_string(path: &Path) -> String {
    path.components()
        .map(|component| component.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

/// Walk `root` and return every supported audio file under it. Fails when the
/// root itself cannot be resolved or listed: an unmounted or unreadable folder
/// must not look like an empty library, or applying the scan would mark every
/// track as removed.
fn scan_library_root(root: &Path) -> Result<Vec<ScannedLibraryTrack>> {
    let canonical_root = root
        .canonicalize()
        .with_context(|| format!("library root is not reachable: {}", root.display()))?;
    std::fs::read_dir(&canonical_root)
        .with_context(|| format!("library root is not readable: {}", canonical_root.display()))?;
    let mut stack = vec![canonical_root.clone()];
    let mut tracks = Vec::new();

    while let Some(dir) = stack.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(error) => {
                tracing::warn!(%error, path = %dir.display(), "failed to read library directory");
                continue;
            }
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            if name.to_string_lossy().starts_with('.') {
                continue;
            }
            let file_type = match entry.file_type() {
                Ok(file_type) => file_type,
                Err(_) => continue,
            };
            // Symlinks are skipped entirely so a link cannot create a cycle or
            // point outside the configured folder.
            if file_type.is_symlink() {
                continue;
            }
            let path = entry.path();
            if file_type.is_dir() {
                stack.push(path);
                continue;
            }
            if !file_type.is_file() || !is_supported_extension(&path) {
                continue;
            }
            let Ok(canonical) = path.canonicalize() else {
                continue;
            };
            if !canonical.starts_with(&canonical_root) {
                continue;
            }
            let Ok(relative) = canonical.strip_prefix(&canonical_root) else {
                continue;
            };
            let relative_path = relative_path_string(relative);
            if relative_path.is_empty() {
                continue;
            }
            let Ok(meta) = std::fs::metadata(&canonical) else {
                continue;
            };
            let Some(content_type) = content_type_for_extension(
                canonical
                    .extension()
                    .and_then(|ext| ext.to_str())
                    .unwrap_or_default(),
            ) else {
                continue;
            };
            let size_bytes = i64::try_from(meta.len()).unwrap_or(i64::MAX);
            let mtime_unix_ms = meta
                .modified()
                .ok()
                .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
                .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
                .unwrap_or(0);
            let metadata = extract_track_metadata(&canonical, &relative_path);
            tracks.push(ScannedLibraryTrack {
                relative_path,
                title: metadata.title,
                artist: metadata.artist,
                album: metadata.album,
                track_number: metadata.track_number,
                duration_ms: metadata.duration_ms,
                size_bytes,
                content_type: content_type.to_string(),
                explicit: metadata.explicit,
                mtime_unix_ms,
            });
        }
    }

    tracks.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
    Ok(tracks)
}

struct ExtractedMetadata {
    title: String,
    artist: String,
    album: String,
    track_number: i32,
    duration_ms: i64,
    explicit: bool,
}

fn fallback_fields(relative_path: &str) -> (String, String, String) {
    let path = Path::new(relative_path);
    let title = path
        .file_stem()
        .map(|stem| stem.to_string_lossy().trim().to_string())
        .filter(|stem| !stem.is_empty())
        .unwrap_or_else(|| relative_path.to_string());
    let dirs: Vec<String> = path
        .parent()
        .map(|parent| {
            parent
                .components()
                .filter_map(|component| match component {
                    Component::Normal(part) => {
                        let value = part.to_string_lossy().trim().to_string();
                        (!value.is_empty()).then_some(value)
                    }
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default();
    let (artist, album) = match dirs.len() {
        0 => (String::new(), String::new()),
        1 => (dirs[0].clone(), String::new()),
        _ => (dirs[dirs.len() - 2].clone(), dirs[dirs.len() - 1].clone()),
    };
    (title, artist, album)
}

fn non_empty_tag_value(value: Option<std::borrow::Cow<'_, str>>) -> Option<String> {
    value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn parse_explicit_flag(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "explicit" | "explicitly"
    )
}

fn extract_track_metadata(path: &Path, relative_path: &str) -> ExtractedMetadata {
    let (fallback_title, fallback_artist, fallback_album) = fallback_fields(relative_path);
    let mut metadata = ExtractedMetadata {
        title: fallback_title,
        artist: fallback_artist,
        album: fallback_album,
        track_number: 0,
        duration_ms: 0,
        explicit: false,
    };

    match lofty::read_from_path(path) {
        Ok(tagged) => {
            if let Some(tag) = tagged.primary_tag().or_else(|| tagged.first_tag()) {
                if let Some(title) = non_empty_tag_value(tag.title()) {
                    metadata.title = title;
                }
                if let Some(artist) = non_empty_tag_value(tag.artist()) {
                    metadata.artist = artist;
                }
                if let Some(album) = non_empty_tag_value(tag.album()) {
                    metadata.album = album;
                }
                if let Some(track) = tag.track() {
                    metadata.track_number = i32::try_from(track).unwrap_or(i32::MAX);
                }
                if let Some(advisory) = tag.get_string(ItemKey::ParentalAdvisory) {
                    metadata.explicit = parse_explicit_flag(advisory);
                }
            }
            metadata.duration_ms =
                i64::try_from(tagged.properties().duration().as_millis()).unwrap_or(i64::MAX);
        }
        Err(error) => {
            tracing::debug!(
                %error,
                path = %path.display(),
                "could not parse audio tags; using filename fallback metadata"
            );
        }
    }

    metadata
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::normalize_self_host_rescan_interval;
    use std::fs;

    fn temp_dir(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("kopuzer-self-host-{name}-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn infers_content_types_from_extensions() {
        assert_eq!(content_type_for_extension("flac"), Some("audio/flac"));
        assert_eq!(content_type_for_extension(".MP3"), Some("audio/mpeg"));
        assert_eq!(content_type_for_extension("m4a"), Some("audio/mp4"));
        assert_eq!(content_type_for_extension("mp4"), Some("audio/mp4"));
        assert_eq!(content_type_for_extension("ogg"), Some("audio/ogg"));
        assert_eq!(content_type_for_extension("opus"), Some("audio/opus"));
        assert_eq!(content_type_for_extension("wav"), Some("audio/wav"));
        assert_eq!(content_type_for_extension("aac"), Some("audio/aac"));
        assert_eq!(content_type_for_extension("aiff"), Some("audio/aiff"));
        assert_eq!(content_type_for_extension("wma"), Some("audio/x-ms-wma"));
        assert_eq!(content_type_for_extension("txt"), None);
        assert_eq!(content_type_for_extension(""), None);
        assert_eq!(content_type_for_extension("jpg"), None);
    }

    #[test]
    fn validates_relative_paths() {
        assert_eq!(
            validate_relative_path("Artist/Album/song.flac").unwrap(),
            PathBuf::from("Artist/Album/song.flac")
        );
        assert_eq!(
            validate_relative_path("./Artist/song.mp3").unwrap(),
            PathBuf::from("Artist/song.mp3")
        );
        assert_eq!(validate_relative_path(""), Err(TrackPathError::Empty));
        assert_eq!(
            validate_relative_path("../outside.mp3"),
            Err(TrackPathError::EscapesRoot)
        );
        assert_eq!(
            validate_relative_path("Artist/../../outside.mp3"),
            Err(TrackPathError::EscapesRoot)
        );
        assert_eq!(
            validate_relative_path("/etc/passwd"),
            Err(TrackPathError::NotRelative)
        );
        assert_eq!(
            validate_relative_path("."),
            Err(TrackPathError::InvalidComponent)
        );
        assert_eq!(
            validate_relative_path("a\0b"),
            Err(TrackPathError::InvalidComponent)
        );
    }

    #[test]
    fn resolves_files_inside_root_and_rejects_escapes() {
        let root = temp_dir("resolve");
        let inside_dir = root.join("Artist");
        fs::create_dir_all(&inside_dir).unwrap();
        let inside = inside_dir.join("song.mp3");
        fs::write(&inside, b"dummy").unwrap();
        let outside = root
            .parent()
            .unwrap()
            .join(format!("kopuzer-outside-{}.mp3", uuid::Uuid::new_v4()));
        fs::write(&outside, b"outside").unwrap();

        assert_eq!(
            resolve_track_file(&root, "Artist/song.mp3").unwrap(),
            inside.canonicalize().unwrap()
        );
        assert_eq!(
            resolve_track_file(&root, "../placeholder.mp3"),
            Err(TrackPathError::EscapesRoot)
        );
        assert_eq!(
            resolve_track_file(&root, "/etc/passwd"),
            Err(TrackPathError::NotRelative)
        );
        assert_eq!(
            resolve_track_file(&root, "Artist/missing.mp3"),
            Err(TrackPathError::NotFound)
        );

        #[cfg(unix)]
        {
            let link = root.join("escape.mp3");
            std::os::unix::fs::symlink(&outside, &link).unwrap();
            assert_eq!(
                resolve_track_file(&root, "escape.mp3"),
                Err(TrackPathError::EscapesRoot)
            );
        }

        fs::remove_dir_all(&root).unwrap();
        let _ = fs::remove_file(&outside);
    }

    #[test]
    fn falls_back_to_filename_and_directories_for_missing_tags() {
        let root = temp_dir("metadata");
        let album_dir = root.join("Artist").join("Album");
        fs::create_dir_all(&album_dir).unwrap();
        let file = album_dir.join("track one.mp3");
        fs::write(&file, b"not really an mp3").unwrap();

        let metadata = extract_track_metadata(&file, "Artist/Album/track one.mp3");
        assert_eq!(metadata.title, "track one");
        assert_eq!(metadata.artist, "Artist");
        assert_eq!(metadata.album, "Album");
        assert_eq!(metadata.track_number, 0);
        assert_eq!(metadata.duration_ms, 0);
        assert!(!metadata.explicit);

        let single = extract_track_metadata(&file, "OnlyDir/song.flac");
        assert_eq!(single.title, "song");
        assert_eq!(single.artist, "OnlyDir");
        assert_eq!(single.album, "");

        let plain = extract_track_metadata(&file, "loose.wav");
        assert_eq!(plain.title, "loose");
        assert_eq!(plain.artist, "");
        assert_eq!(plain.album, "");

        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn reads_duration_from_a_valid_wav_file() {
        let root = temp_dir("wav");
        let file = root.join("tone.wav");
        let sample_rate = 8_000u32;
        let samples = sample_rate; // one second of 16-bit mono silence
        let data_len = samples * 2;
        let mut bytes = Vec::with_capacity(44 + data_len as usize);
        bytes.extend_from_slice(b"RIFF");
        bytes.extend_from_slice(&(36 + data_len).to_le_bytes());
        bytes.extend_from_slice(b"WAVE");
        bytes.extend_from_slice(b"fmt ");
        bytes.extend_from_slice(&16u32.to_le_bytes());
        bytes.extend_from_slice(&1u16.to_le_bytes());
        bytes.extend_from_slice(&1u16.to_le_bytes());
        bytes.extend_from_slice(&sample_rate.to_le_bytes());
        bytes.extend_from_slice(&(sample_rate * 2).to_le_bytes());
        bytes.extend_from_slice(&2u16.to_le_bytes());
        bytes.extend_from_slice(&16u16.to_le_bytes());
        bytes.extend_from_slice(b"data");
        bytes.extend_from_slice(&data_len.to_le_bytes());
        bytes.resize(44 + data_len as usize, 0);
        fs::write(&file, &bytes).unwrap();

        let metadata = extract_track_metadata(&file, "Artist/Album/tone.wav");
        assert!(
            (900..=1100).contains(&metadata.duration_ms),
            "unexpected duration {}",
            metadata.duration_ms
        );
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn parses_explicit_flags() {
        assert!(parse_explicit_flag("1"));
        assert!(parse_explicit_flag("true"));
        assert!(parse_explicit_flag(" Explicit "));
        assert!(!parse_explicit_flag("2"));
        assert!(!parse_explicit_flag("0"));
        assert!(!parse_explicit_flag("clean"));
    }

    #[test]
    fn clamps_rescan_interval_to_minimum() {
        assert_eq!(normalize_self_host_rescan_interval(0), 0);
        assert_eq!(normalize_self_host_rescan_interval(1), 60);
        assert_eq!(normalize_self_host_rescan_interval(120), 120);
    }
}
