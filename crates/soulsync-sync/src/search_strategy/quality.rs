//! Audio format classification, Unicode text normalization, track matching, candidate ranking,
//! and best-candidate selection matching `shared/soulsync_core/quality.py` and
//! `automator/selector.py`.

use std::cmp::Reverse;
use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use unicase::UniCase;
use unicode_normalization::UnicodeNormalization;

use crate::slskd::{PeerUsername, RemotePath, SearchResponse};

/// Default minimum valid audio file size (`1 MB`, matching `shared/soulsync_core/quality.py`).
pub const MIN_SIZE_BYTES: u64 = 1_000_000;

/// Default maximum valid audio file size (`200 MB`, matching `shared/soulsync_core/quality.py`).
pub const MAX_SIZE_BYTES: u64 = 200_000_000;

/// Recognized lossless file extensions (with leading dot, lowercase).
pub const LOSSLESS_EXTENSIONS: &[&str] =
    &[".flac", ".wav", ".aiff", ".aif", ".alac", ".ape", ".wv"];

/// Recognized audio file extensions accepted for ranking and album folder filtering.
pub const AUDIO_EXTENSIONS: &[&str] = &[
    ".flac", ".wav", ".aiff", ".aif", ".alac", ".ape", ".wv", ".mp3", ".m4a", ".aac", ".ogg",
    ".opus", ".wma",
];

/// Quality ranking tier matching `shared/soulsync_core/quality.py`.
///
/// Lower numeric tier sorts first (`Flac < Lossless < Mp3High < Mp3Standard < OtherAudio`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum QualityTier {
    /// `.flac`
    Flac = 0,
    /// `.wav`, `.aiff`, `.aif`, `.alac`, `.ape`, `.wv`
    Lossless = 1,
    /// `.mp3` with bitrate `>= 320`
    Mp3High = 2,
    /// `.mp3` with bitrate `< 320` or unknown bitrate
    Mp3Standard = 3,
    /// `.m4a`, `.aac`, `.ogg`, `.opus`, `.wma`
    OtherAudio = 4,
}

impl QualityTier {
    /// Numeric rank matching `quality_vectors.json` (`0..=4`).
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    /// Display label matching `TIER_LABELS` in `shared/soulsync_core/quality.py`.
    pub const fn label(self) -> &'static str {
        match self {
            Self::Flac => "FLAC",
            Self::Lossless => "Lossless",
            Self::Mp3High => "MP3 320",
            Self::Mp3Standard => "MP3",
            Self::OtherAudio => "Other",
        }
    }

    /// Return `true` for lossless tiers (`Flac` or `Lossless`).
    pub const fn is_lossless(self) -> bool {
        matches!(self, Self::Flac | Self::Lossless)
    }
}

/// Filtering options passed to [`rank_candidates`] and [`rank_flat_candidates`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RankOptions {
    pub min_size_bytes: u64,
    pub max_size_bytes: u64,
    pub require_match: bool,
}

impl Default for RankOptions {
    fn default() -> Self {
        Self {
            min_size_bytes: MIN_SIZE_BYTES,
            max_size_bytes: MAX_SIZE_BYTES,
            require_match: true,
        }
    }
}

impl RankOptions {
    /// Ranking options for interactive manual search (does not discard non-matching filenames).
    pub const fn manual_search() -> Self {
        Self {
            min_size_bytes: MIN_SIZE_BYTES,
            max_size_bytes: MAX_SIZE_BYTES,
            require_match: false,
        }
    }
}

/// Flat candidate file input accepted by [`rank_flat_candidates`] (matches the
/// `rank_candidates_flat` section of `shared/fixtures/quality_vectors.json`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CandidateFileInput {
    pub username: PeerUsername,
    pub filename: RemotePath,
    pub size: u64,
    pub extension: String,
    pub bitrate: Option<u32>,
    pub upload_speed: u64,
    pub has_free_slot: bool,
}

/// Ranked candidate produced by [`rank_candidates`] and [`rank_flat_candidates`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RankedCandidate {
    pub username: PeerUsername,
    pub filename: RemotePath,
    pub size: u64,
    /// Dot-prefixed lowercase extension (for example `".flac"`).
    pub extension: String,
    /// Dotless lowercase format string (for example `"flac"`).
    pub format: String,
    pub bitrate: Option<u32>,
    pub tier: QualityTier,
    pub upload_speed: u64,
    pub has_free_slot: bool,
}

/// Winning track candidate returned by [`select_best`] (matches
/// `shared/fixtures/selector_vectors.json`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectedCandidate {
    pub username: PeerUsername,
    pub filename: RemotePath,
    pub size: u64,
    pub format: String,
    pub bitrate: Option<u32>,
}

/// Return the final filename segment from a Windows, POSIX, or mixed-separator remote path.
pub fn get_basename(filename: &str) -> &str {
    match filename.rfind(['/', '\\']) {
        Some(idx) => &filename[idx + 1..],
        None => filename,
    }
}

/// Normalize an explicit slskd extension or fall back to extracting the suffix from `filename`.
pub fn extract_extension(filename: &str, explicit_ext: &str) -> String {
    let trimmed_explicit = explicit_ext.trim();
    if !trimmed_explicit.is_empty() {
        let lower = trimmed_explicit.to_lowercase();
        let stripped = lower.trim_start_matches('.');
        return if stripped.is_empty() {
            String::new()
        } else {
            format!(".{stripped}")
        };
    }

    let base = get_basename(filename);
    let Some((stem, raw_suffix)) = base.rsplit_once('.') else {
        return String::new();
    };
    if stem.is_empty() {
        return String::new();
    }
    let suffix = raw_suffix.trim().to_lowercase();
    if suffix.is_empty() {
        String::new()
    } else {
        format!(".{suffix}")
    }
}

/// Map a file extension and optional bitrate to a [`QualityTier`], or `None` for non-audio files.
pub fn format_tier(ext: &str, bitrate: Option<u32>) -> Option<QualityTier> {
    let trimmed = ext.trim();
    if trimmed.is_empty() {
        return None;
    }
    let lower = trimmed.to_lowercase();
    let norm = if lower.starts_with('.') {
        lower
    } else {
        format!(".{lower}")
    };

    match norm.as_str() {
        ".flac" => Some(QualityTier::Flac),
        candidate if LOSSLESS_EXTENSIONS.contains(&candidate) => Some(QualityTier::Lossless),
        ".mp3" => {
            if matches!(bitrate, Some(br) if br >= 320) {
                Some(QualityTier::Mp3High)
            } else {
                Some(QualityTier::Mp3Standard)
            }
        }
        candidate if AUDIO_EXTENSIONS.contains(&candidate) => Some(QualityTier::OtherAudio),
        _ => None,
    }
}

const fn is_separator_char(ch: char) -> bool {
    matches!(
        ch,
        '_' | '-'
            | '.'
            | '/'
            | '\\'
            | '('
            | ')'
            | '['
            | ']'
            | '{'
            | '}'
            | ','
            | ';'
            | ':'
            | '+'
            | '&'
    )
}

/// Normalize text with NFKD decomposition, combining-mark stripping, Unicode full case folding,
/// separator replacement, and whitespace collapsing for fuzzy track and album matching.
pub fn normalize_text(text: &str) -> String {
    if text.is_empty() {
        return String::new();
    }

    let folded: String = text
        .nfkd()
        .filter(|&ch| !unicode_normalization::char::is_combining_mark(ch))
        .collect();
    let casefolded = UniCase::new(folded.as_str()).to_folded_case();

    let mut out = String::with_capacity(casefolded.len());
    let mut pending_space = false;
    for ch in casefolded.chars() {
        if is_separator_char(ch) || ch.is_whitespace() {
            if !out.is_empty() {
                pending_space = true;
            }
        } else if ch.is_alphanumeric() {
            if pending_space {
                out.push(' ');
                pending_space = false;
            }
            out.push(ch);
        }
    }
    out
}

/// Split normalized text into ordered word tokens for matching.
pub fn extract_words(text: &str) -> Vec<String> {
    let normalized = normalize_text(text);
    if normalized.is_empty() {
        Vec::new()
    } else {
        normalized.split_whitespace().map(str::to_string).collect()
    }
}

struct TrackWordFilter {
    artist_words: HashSet<String>,
    title_words: HashSet<String>,
}

impl TrackWordFilter {
    fn new(artist: &str, title: &str) -> Self {
        Self {
            artist_words: extract_words(artist).into_iter().collect(),
            title_words: extract_words(title).into_iter().collect(),
        }
    }

    fn is_empty(&self) -> bool {
        self.artist_words.is_empty() && self.title_words.is_empty()
    }

    fn matches(&self, filename: &str) -> bool {
        if self.is_empty() {
            return false;
        }
        let path_words: HashSet<String> = extract_words(filename).into_iter().collect();
        self.artist_words.is_subset(&path_words) && self.title_words.is_subset(&path_words)
    }
}

/// Return `true` when a remote filename matches every word of the expected artist and title.
pub fn matches_track(filename: &str, artist: &str, title: &str) -> bool {
    TrackWordFilter::new(artist, title).matches(filename)
}

struct RawCandidate<'a> {
    username: &'a PeerUsername,
    filename: &'a RemotePath,
    size: u64,
    explicit_ext: &'a str,
    bitrate: Option<u32>,
    upload_speed: u64,
    has_free_slot: bool,
}

fn build_ranked_candidate(
    raw: RawCandidate<'_>,
    options: RankOptions,
    filter: Option<&TrackWordFilter>,
) -> Option<RankedCandidate> {
    let extension = extract_extension(raw.filename.as_str(), raw.explicit_ext);
    let tier = format_tier(&extension, raw.bitrate)?;

    if raw.size < options.min_size_bytes || raw.size > options.max_size_bytes {
        return None;
    }

    if let Some(track_filter) = filter {
        if !track_filter.matches(raw.filename.as_str()) {
            return None;
        }
    }

    let format = extension.trim_start_matches('.').to_string();
    Some(RankedCandidate {
        username: raw.username.clone(),
        filename: raw.filename.clone(),
        size: raw.size,
        extension,
        format,
        bitrate: raw.bitrate,
        tier,
        upload_speed: raw.upload_speed,
        has_free_slot: raw.has_free_slot,
    })
}

fn sort_ranked_candidates(candidates: &mut [RankedCandidate]) {
    candidates.sort_by_key(|c| {
        (
            c.tier,
            !c.has_free_slot,
            Reverse(c.upload_speed),
            Reverse(c.size),
        )
    });
}

/// Rank candidate files from nested slskd [`SearchResponse`] entries by quality tier, free slot,
/// upload speed, and file size.
pub fn rank_candidates(
    responses: &[SearchResponse],
    artist: &str,
    title: &str,
    options: RankOptions,
) -> Vec<RankedCandidate> {
    let filter = options
        .require_match
        .then(|| TrackWordFilter::new(artist, title));
    if filter.as_ref().is_some_and(TrackWordFilter::is_empty) {
        return Vec::new();
    }

    let mut candidates = Vec::new();
    for response in responses {
        for file in &response.files {
            let raw = RawCandidate {
                username: &response.username,
                filename: &file.filename,
                size: file.size,
                explicit_ext: &file.extension,
                bitrate: file.bit_rate,
                upload_speed: response.upload_speed,
                has_free_slot: response.has_free_upload_slot,
            };
            if let Some(candidate) = build_ranked_candidate(raw, options, filter.as_ref()) {
                candidates.push(candidate);
            }
        }
    }

    sort_ranked_candidates(&mut candidates);
    candidates
}

/// Rank a flat slice of [`CandidateFileInput`] entries by quality tier, free slot, upload speed,
/// and file size.
pub fn rank_flat_candidates(
    files: &[CandidateFileInput],
    artist: &str,
    title: &str,
    options: RankOptions,
) -> Vec<RankedCandidate> {
    let filter = options
        .require_match
        .then(|| TrackWordFilter::new(artist, title));
    if filter.as_ref().is_some_and(TrackWordFilter::is_empty) {
        return Vec::new();
    }

    let mut candidates = Vec::new();
    for file in files {
        let raw = RawCandidate {
            username: &file.username,
            filename: &file.filename,
            size: file.size,
            explicit_ext: &file.extension,
            bitrate: file.bitrate,
            upload_speed: file.upload_speed,
            has_free_slot: file.has_free_slot,
        };
        if let Some(candidate) = build_ranked_candidate(raw, options, filter.as_ref()) {
            candidates.push(candidate);
        }
    }

    sort_ranked_candidates(&mut candidates);
    candidates
}

/// Select the highest-ranked matching candidate from slskd search responses within the given size
/// bounds.
pub fn select_best(
    responses: &[SearchResponse],
    artist: &str,
    title: &str,
    min_size_bytes: u64,
    max_size_bytes: u64,
) -> Option<SelectedCandidate> {
    let options = RankOptions {
        min_size_bytes,
        max_size_bytes,
        require_match: true,
    };
    let best = rank_candidates(responses, artist, title, options)
        .into_iter()
        .next()?;

    Some(SelectedCandidate {
        username: best.username,
        filename: best.filename,
        size: best.size,
        format: best.format,
        bitrate: best.bitrate,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quality_tier_ordering_and_labels_match_python_spec() {
        let tiers = [
            (QualityTier::Flac, 0, "FLAC", true),
            (QualityTier::Lossless, 1, "Lossless", true),
            (QualityTier::Mp3High, 2, "MP3 320", false),
            (QualityTier::Mp3Standard, 3, "MP3", false),
            (QualityTier::OtherAudio, 4, "Other", false),
        ];

        for (tier, rank, label, lossless) in tiers {
            assert_eq!(tier.as_u8(), rank);
            assert_eq!(tier.label(), label);
            assert_eq!(tier.is_lossless(), lossless);
        }

        assert!(QualityTier::Flac < QualityTier::Lossless);
        assert!(QualityTier::Lossless < QualityTier::Mp3High);
        assert!(QualityTier::Mp3High < QualityTier::Mp3Standard);
        assert!(QualityTier::Mp3Standard < QualityTier::OtherAudio);
    }
}
