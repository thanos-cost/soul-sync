//! Library walk: walks one library root and returns every audio file with its size, mtime,
//! inode and cached or probed metadata, plus every folder it passes, including empty ones.
//! Dot entries and the share root's excluded dest folder are never entered.

use std::fs::Metadata;
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};
use lofty::aac::AacFile;
use lofty::config::ParseOptions;
use lofty::file::{AudioFile, FileType, TaggedFile, TaggedFileExt};
use lofty::flac::FlacFile;
use lofty::id3::v2::{FrameId, Id3v2Tag};
use lofty::iff::aiff::AiffFile;
use lofty::iff::wav::WavFile;
use lofty::mp4::{AtomData, AtomIdent, Ilst, Mp4File};
use lofty::mpeg::MpegFile;
use lofty::ogg::tag::VorbisComments;
use lofty::ogg::{OpusFile, VorbisFile};
use lofty::probe::Probe;
use lofty::tag::Accessor;
use unicode_normalization::UnicodeNormalization;
use walkdir::WalkDir;

use super::meta_cache::{
    load_root_meta_cache, save_root_meta_cache_batch, CachedTrackMeta, MetaCacheKey,
};
use super::{sniff_safe_image_mime, RootSpec};

/// One audio file found by the library walk.
#[derive(Debug, Clone)]
pub(super) struct WalkedFile {
    /// Path on disk, with the file system's own Unicode form.
    pub(super) abs_path: PathBuf,
    /// NFC POSIX path relative to the library root.
    pub(super) rel_path: String,
    pub(super) size_bytes: u64,
    pub(super) mtime_ns: i64,
    /// The mtime as an ISO 8601 UTC string, or `None` when the file system gave no mtime.
    pub(super) added_at: Option<String>,
    pub(super) inode: u64,
    pub(super) meta: CachedTrackMeta,
    /// The file ID from the app database, set by reconcile after the walk.
    pub(super) file_id: Option<i64>,
}

/// One folder passed by the library walk, including the library root itself (`rel_path` "").
#[derive(Debug, Clone)]
pub(super) struct WalkedFolder {
    pub(super) abs_path: PathBuf,
    /// NFC POSIX path relative to the library root.
    pub(super) rel_path: String,
}

/// The walk result for one library root. An unavailable root has no files or folders.
#[derive(Debug, Clone)]
pub(super) struct RootWalk {
    pub(super) spec: RootSpec,
    pub(super) available: bool,
    pub(super) files: Vec<WalkedFile>,
    pub(super) folders: Vec<WalkedFolder>,
}

/// Map an audio file extension (lowercase, without leading dot) to `(format, mime_type, lossless)`.
/// Explicit audio MIME types only — never `application/octet-stream`.
pub fn audio_format_for_ext(ext: &str) -> Option<(&'static str, &'static str, bool)> {
    match ext.to_ascii_lowercase().as_str() {
        "flac" => Some(("FLAC", "audio/flac", true)),
        "mp3" => Some(("MP3", "audio/mpeg", false)),
        "aiff" | "aif" => Some(("AIFF", "audio/aiff", true)),
        "wav" => Some(("WAV", "audio/wav", true)),
        "m4a" => Some(("M4A", "audio/mp4", false)),
        "alac" => Some(("ALAC", "audio/mp4", true)),
        "aac" => Some(("AAC", "audio/aac", false)),
        "ogg" => Some(("OGG", "audio/ogg", false)),
        "opus" => Some(("OPUS", "audio/opus", false)),
        _ => None,
    }
}

/// Skip hidden dotfiles (including `.DS_Store`, macOS AppleDouble `._*`,
/// `.soulsync.tmp.*`, and `.soulsync-dest`).
pub fn should_skip_entry_name(name: &str) -> bool {
    name.starts_with('.')
}

pub(super) fn parse_filename_fallback(stem: &str) -> (String, String, Option<u32>) {
    let cleaned = stem.trim();
    if cleaned.is_empty() {
        return ("Unknown Artist".to_string(), "Untitled".to_string(), None);
    }

    // Check optional leading track number like "01. Artist - Title" or "01 - Title"
    let mut track_no: Option<u32> = None;
    let mut remainder = cleaned;

    if let Some((prefix, rest)) = cleaned.split_once(". ") {
        if !prefix.is_empty() && prefix.chars().all(|c| c.is_ascii_digit()) {
            track_no = prefix.parse::<u32>().ok();
            remainder = rest.trim();
        }
    }

    if let Some((left, right)) = remainder.split_once(" - ") {
        let left_t = left.trim();
        let right_t = right.trim();
        // If left looks purely like a track number ("01", "02", "1-03"), use as track_no
        if !left_t.is_empty() && left_t.chars().all(|c| c.is_ascii_digit()) {
            if track_no.is_none() {
                track_no = left_t.parse::<u32>().ok();
            }
            if let Some((artist2, title2)) = right_t.split_once(" - ") {
                if !artist2.trim().is_empty() && !title2.trim().is_empty() {
                    return (
                        artist2.trim().to_string(),
                        title2.trim().to_string(),
                        track_no,
                    );
                }
            }
            return ("Unknown Artist".to_string(), right_t.to_string(), track_no);
        }

        if !left_t.is_empty() && !right_t.is_empty() {
            return (left_t.to_string(), right_t.to_string(), track_no);
        }
    }

    (
        "Unknown Artist".to_string(),
        remainder.to_string(),
        track_no,
    )
}

pub(super) fn system_time_to_mtime_ns(st: SystemTime) -> i64 {
    match st.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_nanos().min(i64::MAX as u128) as i64,
        Err(_) => 0,
    }
}

pub(super) fn system_time_to_iso(st: SystemTime) -> Option<String> {
    let dt: DateTime<Utc> = st.into();
    Some(dt.format("%Y-%m-%dT%H:%M:%SZ").to_string())
}

fn rel_path_to_posix_nfc(rel: &Path) -> String {
    let parts: Vec<String> = rel
        .components()
        .filter_map(|c| match c {
            Component::Normal(os) => Some(os.to_string_lossy().nfc().collect::<String>()),
            _ => None,
        })
        .collect();
    parts.join("/")
}

#[cfg(unix)]
pub(super) fn file_inode(meta: &Metadata) -> u64 {
    use std::os::unix::fs::MetadataExt;
    meta.ino()
}

#[cfg(not(unix))]
pub(super) fn file_inode(_meta: &Metadata) -> u64 {
    0
}

/// Raw text of a file's key tags and BPM tags, read by their format's own field names.
#[derive(Debug, Default)]
struct RawHarmonicTags {
    /// Non-empty key tag values in priority order.
    key: Vec<String>,
    /// The first BPM tag value that is not an empty field.
    bpm: Option<String>,
}

impl RawHarmonicTags {
    fn push_key(&mut self, value: &str) {
        if !value.trim().is_empty() {
            self.key.push(value.to_string());
        }
    }

    /// A blank BPM tag, or one that holds 0, is an empty field.
    fn offer_bpm(&mut self, value: &str) {
        let text = value.trim();
        let is_zero = text.parse::<f32>().is_ok_and(|bpm| bpm == 0.0);
        if self.bpm.is_none() && !text.is_empty() && !is_zero {
            self.bpm = Some(value.to_string());
        }
    }

    /// ID3v2 `TKEY` and `TBPM`. A version 2.4 text frame may hold several values split by NUL.
    fn from_id3v2(tag: Option<&Id3v2Tag>) -> Self {
        let mut raw = Self::default();
        let Some(tag) = tag else {
            return raw;
        };
        let text = |id: &'static str| tag.get_text(&FrameId::Valid(id.into())).unwrap_or("");
        text("TKEY").split('\0').for_each(|v| raw.push_key(v));
        text("TBPM").split('\0').for_each(|v| raw.offer_bpm(v));
        raw
    }

    /// Vorbis `INITIALKEY`, then `KEY`, which holds Mixed In Key's base64 JSON, and `BPM`.
    fn from_vorbis(tag: Option<&VorbisComments>) -> Self {
        let mut raw = Self::default();
        let Some(tag) = tag else {
            return raw;
        };
        tag.get_all("INITIALKEY").for_each(|v| raw.push_key(v));
        tag.get_all("KEY").for_each(|v| raw.push_key(v));
        tag.get_all("BPM").for_each(|v| raw.offer_bpm(v));
        raw
    }

    /// MP4 `----:com.apple.iTunes:initialkey`, then `tmpo` and `----:com.apple.iTunes:BPM`.
    fn from_ilst(tag: Option<&Ilst>) -> Self {
        let mut raw = Self::default();
        let Some(tag) = tag else {
            return raw;
        };
        let itunes_values = |field: &str| {
            tag.into_iter()
                .filter(move |atom| match atom.ident() {
                    AtomIdent::Freeform { mean, name } => {
                        mean == "com.apple.iTunes" && name.eq_ignore_ascii_case(field)
                    }
                    AtomIdent::Fourcc(_) => false,
                })
                .flat_map(|atom| atom.data())
                .filter_map(atom_text)
                .collect::<Vec<String>>()
        };
        itunes_values("initialkey")
            .iter()
            .for_each(|v| raw.push_key(v));
        if let Some(tempo) = tag.get(&AtomIdent::Fourcc(*b"tmpo")) {
            tempo
                .data()
                .filter_map(atom_text)
                .for_each(|v| raw.offer_bpm(&v));
        }
        itunes_values("BPM").iter().for_each(|v| raw.offer_bpm(v));
        raw
    }
}

fn atom_text(data: &AtomData) -> Option<String> {
    match data {
        AtomData::UTF8(text) | AtomData::UTF16(text) => Some(text.clone()),
        AtomData::SignedInteger(n) => Some(n.to_string()),
        AtomData::UnsignedInteger(n) => Some(n.to_string()),
        _ => None,
    }
}

/// Read a file's tags and audio properties in one pass, along with the raw text of its key
/// tags and BPM tags. Returns `None` for formats the library does not list and for files
/// lofty cannot read.
fn read_tagged_file(abs_path: &Path) -> Option<(TaggedFile, RawHarmonicTags)> {
    let probe = Probe::open(abs_path).ok()?.guess_file_type().ok()?;
    let file_type = probe.file_type()?;
    let mut reader = probe.into_inner();
    let options = ParseOptions::new();
    let read = match file_type {
        FileType::Mpeg => MpegFile::read_from(&mut reader, options)
            .map(|f| (RawHarmonicTags::from_id3v2(f.id3v2()), f.into())),
        FileType::Aiff => AiffFile::read_from(&mut reader, options)
            .map(|f| (RawHarmonicTags::from_id3v2(f.id3v2()), f.into())),
        FileType::Wav => WavFile::read_from(&mut reader, options)
            .map(|f| (RawHarmonicTags::from_id3v2(f.id3v2()), f.into())),
        FileType::Aac => AacFile::read_from(&mut reader, options)
            .map(|f| (RawHarmonicTags::from_id3v2(f.id3v2()), f.into())),
        FileType::Flac => FlacFile::read_from(&mut reader, options)
            .map(|f| (RawHarmonicTags::from_vorbis(f.vorbis_comments()), f.into())),
        FileType::Opus => OpusFile::read_from(&mut reader, options).map(|f| {
            (
                RawHarmonicTags::from_vorbis(Some(f.vorbis_comments())),
                f.into(),
            )
        }),
        FileType::Vorbis => VorbisFile::read_from(&mut reader, options).map(|f| {
            (
                RawHarmonicTags::from_vorbis(Some(f.vorbis_comments())),
                f.into(),
            )
        }),
        FileType::Mp4 => Mp4File::read_from(&mut reader, options)
            .map(|f| (RawHarmonicTags::from_ilst(f.ilst()), f.into())),
        _ => return None,
    };
    read.ok().map(|(raw, tagged)| (tagged, raw))
}

fn probe_track_metadata(
    abs_path: &Path,
    stem: &str,
    default_format: &'static str,
    default_mime: &'static str,
    default_lossless: bool,
) -> CachedTrackMeta {
    let (fb_artist, fb_title, fb_track_no) = parse_filename_fallback(stem);

    let tagged = read_tagged_file(abs_path).or_else(|| {
        lofty::read_from_path(abs_path)
            .ok()
            .map(|t| (t, RawHarmonicTags::default()))
    });

    let Some((tagged_file, raw_harmonic)) = tagged else {
        return CachedTrackMeta {
            title: fb_title,
            artist: fb_artist,
            album: String::new(),
            track_number: fb_track_no,
            duration_secs: 0.0,
            format: default_format.to_string(),
            mime_type: default_mime.to_string(),
            bitrate: None,
            sample_rate: None,
            bit_depth: None,
            has_artwork: false,
            lossless: default_lossless,
            tag_key_raw: Vec::new(),
            tag_bpm_raw: None,
        };
    };

    let tag = tagged_file
        .primary_tag()
        .or_else(|| tagged_file.first_tag());

    let title = tag
        .and_then(|t| t.title())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or(fb_title);

    let artist = tag
        .and_then(|t| t.artist())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or(fb_artist);

    let album = tag
        .and_then(|t| t.album())
        .map(|s| s.trim().to_string())
        .unwrap_or_default();

    let track_number = tag.and_then(|t| t.track()).or(fb_track_no);

    let has_artwork = tagged_file
        .tags()
        .iter()
        .flat_map(|t| t.pictures().iter())
        .any(|p| sniff_safe_image_mime(p.data()).is_some());

    let props = tagged_file.properties();
    let duration_secs = props.duration().as_secs_f64();
    let bitrate = props.audio_bitrate().or_else(|| props.overall_bitrate());
    let sample_rate = props.sample_rate();
    let bit_depth = props.bit_depth().map(|b| b as u32);

    // Upgrade M4A to ALAC lossless badge when lofty reports lossless bit depth on MP4 container
    let (format, lossless) = if default_format == "M4A" && bit_depth.is_some() {
        ("ALAC".to_string(), true)
    } else {
        (default_format.to_string(), default_lossless)
    };

    CachedTrackMeta {
        title,
        artist,
        album,
        track_number,
        duration_secs,
        format,
        mime_type: default_mime.to_string(),
        bitrate,
        sample_rate,
        bit_depth,
        has_artwork,
        lossless,
        tag_key_raw: raw_harmonic.key,
        tag_bpm_raw: raw_harmonic.bpm,
    }
}

/// Walk one available library root. Metadata comes from the cache when the file's path,
/// size and mtime match a cached row; otherwise lofty probes the file and the walk caches it.
pub(super) fn walk_root(spec: &RootSpec, cache_db_path: &Path) -> RootWalk {
    let cached_map = load_root_meta_cache(cache_db_path, &spec.key);
    let mut newly_probed: Vec<(MetaCacheKey, CachedTrackMeta)> = Vec::new();
    let mut files = Vec::new();
    let mut folders = Vec::new();

    let exclude_name = spec.exclude_dir_name_ci.clone();
    let exclude_abs = spec.exclude_abs_path.clone();

    let walker = WalkDir::new(&spec.path)
        .follow_links(false)
        .into_iter()
        .filter_entry(move |entry| {
            if entry.depth() == 0 {
                return true;
            }
            let name = entry.file_name().to_string_lossy();
            if should_skip_entry_name(&name) {
                return false;
            }
            if entry.file_type().is_dir() {
                if entry.depth() == 1 {
                    if let Some(ref ex_ci) = exclude_name {
                        if name.to_lowercase() == *ex_ci {
                            return false;
                        }
                    }
                }
                if let Some(ref ex_path) = exclude_abs {
                    if let Ok(canon) = entry.path().canonicalize() {
                        if &canon == ex_path {
                            return false;
                        }
                    }
                }
            }
            true
        });

    for entry in walker.flatten() {
        let abs_path = entry.path();
        let Ok(rel) = abs_path.strip_prefix(&spec.path) else {
            continue;
        };

        if entry.file_type().is_dir() {
            folders.push(WalkedFolder {
                abs_path: abs_path.to_path_buf(),
                rel_path: rel_path_to_posix_nfc(rel),
            });
            continue;
        }
        if !entry.file_type().is_file() {
            continue;
        }
        let Some(ext_os) = abs_path.extension().and_then(|e| e.to_str()) else {
            continue;
        };
        let Some((default_fmt, default_mime, default_lossless)) = audio_format_for_ext(ext_os)
        else {
            continue;
        };

        let rel_posix = rel_path_to_posix_nfc(rel);

        let Ok(file_meta) = entry.metadata() else {
            continue;
        };
        let size_bytes = file_meta.len();
        let modified = file_meta.modified().ok();
        let mtime_ns = modified.map(system_time_to_mtime_ns).unwrap_or(0);
        let added_at = modified.and_then(system_time_to_iso);

        let cache_key: MetaCacheKey = (rel_posix.clone(), size_bytes, mtime_ns);
        let meta = if let Some(hit) = cached_map.get(&cache_key) {
            hit.clone()
        } else {
            let stem = abs_path
                .file_stem()
                .or_else(|| abs_path.file_name())
                .map(|n| n.to_string_lossy().nfc().collect::<String>())
                .unwrap_or_default();
            let probed =
                probe_track_metadata(abs_path, &stem, default_fmt, default_mime, default_lossless);
            newly_probed.push((cache_key, probed.clone()));
            probed
        };

        files.push(WalkedFile {
            abs_path: abs_path.to_path_buf(),
            rel_path: rel_posix,
            size_bytes,
            mtime_ns,
            added_at,
            inode: file_inode(&file_meta),
            meta,
            file_id: None,
        });
    }

    save_root_meta_cache_batch(cache_db_path, &spec.key, &newly_probed);

    RootWalk {
        spec: spec.clone(),
        available: true,
        files,
        folders,
    }
}
