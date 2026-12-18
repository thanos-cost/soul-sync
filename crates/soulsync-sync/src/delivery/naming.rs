//! APFS-safe names for delivered tracks, album folders, and source folders, ported from
//! `automator/delivery.py` and `shared/soulsync_core/track_id.py::sanitise_segment`.

use unicode_normalization::UnicodeNormalization;

use crate::sources::{sanitize_source_segment, source_folder_key, SOURCE_FOLDER_MAX_BYTES};

/// Prefix of every temporary file or folder delivery writes under the dest root. The sweep
/// deletes only names with this prefix.
pub(crate) const TMP_PREFIX: &str = ".soulsync.tmp.";

/// The longest file or folder name APFS stores, in UTF-8 bytes.
const MAX_NAME_BYTES: usize = 255;
/// Byte cap of the artist and album parts of names (`delivery.py` uses 120).
const MAX_PART_BYTES: usize = 120;

fn truncate_utf8(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

fn trim_dots_and_spaces(text: &str) -> &str {
    text.trim_matches(|ch| ch == '.' || ch == ' ')
}

/// Split `name` into `(stem, ".ext")` when it ends in a short alphanumeric extension.
fn split_extension(name: &str) -> Option<(&str, &str)> {
    let dot = name.rfind('.')?;
    let (stem, ext) = (&name[..dot], &name[dot + 1..]);
    let ext_chars = ext.chars().count();
    if stem.is_empty() || !(1..=10).contains(&ext_chars) || !ext.chars().all(char::is_alphanumeric)
    {
        return None;
    }
    Some((stem, &name[dot..]))
}

/// `sanitise_segment(name, max_bytes, preserve_extension, fallback)` from `track_id.py`.
pub(super) fn sanitize_name(
    name: &str,
    max_bytes: usize,
    preserve_extension: bool,
    fallback: &str,
) -> String {
    let fallback_name =
        || truncate_utf8(&fallback.nfc().collect::<String>(), max_bytes).to_string();
    let mut mapped = String::with_capacity(name.len());
    let mut prev: Option<char> = None;
    for ch in name.nfc() {
        let out = match ch {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '-',
            '\u{0000}'..='\u{001f}' | '\u{007f}' => ' ',
            c if c.is_whitespace() => ' ',
            c => c,
        };
        if (out == ' ' || out == '.') && prev == Some(out) {
            continue;
        }
        mapped.push(out);
        prev = Some(out);
    }
    let mut current = trim_dots_and_spaces(&mapped).to_string();
    if current.is_empty() {
        return fallback_name();
    }
    if current.len() > max_bytes {
        let mut truncated = String::new();
        if preserve_extension {
            if let Some((stem, ext)) = split_extension(&current) {
                if ext.len() < max_bytes {
                    let stem =
                        truncate_utf8(stem, max_bytes - ext.len()).trim_end_matches(['.', ' ']);
                    if !stem.is_empty() {
                        truncated = format!("{stem}{ext}");
                    }
                }
            }
        }
        if truncated.is_empty() {
            truncated = truncate_utf8(&current, max_bytes)
                .trim_end_matches(['.', ' '])
                .to_string();
        }
        current = truncated;
    }
    let trimmed = trim_dots_and_spaces(&current);
    if trimmed.is_empty() {
        fallback_name()
    } else {
        trimmed.to_string()
    }
}

/// The folder a source's deliveries go to, as `deliver_track_to_folder` sanitizes it.
pub(super) fn source_folder_segment(folder_name: &str) -> String {
    sanitize_source_segment(folder_name, SOURCE_FOLDER_MAX_BYTES)
}

/// `true` for the legacy top-level folders an upgrade never replaces a file in: `Unsorted` and
/// `YYYY-MM` (`delivery.py::_is_legacy_top_folder`).
pub(super) fn is_legacy_top_folder(name: &str) -> bool {
    let trimmed = name.trim();
    if source_folder_key(trimmed).as_str() == "unsorted" {
        return true;
    }
    let bytes = trimmed.as_bytes();
    bytes.len() == 7
        && bytes[4] == b'-'
        && bytes[..4].iter().all(u8::is_ascii_digit)
        && bytes[5..].iter().all(u8::is_ascii_digit)
}

/// `name (index).ext` within 255 bytes (`delivery.py::_make_suffixed_name`).
pub(super) fn suffixed_name(safe_name: &str, index: u32, preserve_extension: bool) -> String {
    let suffix = format!(" ({index})");
    let (stem, ext) = if preserve_extension {
        split_extension(safe_name).unwrap_or((safe_name, ""))
    } else {
        (safe_name, "")
    };
    let budget = MAX_NAME_BYTES
        .saturating_sub(suffix.len() + ext.len())
        .max(1);
    let mut trimmed = truncate_utf8(stem, budget)
        .trim_end_matches(['.', ' '])
        .to_string();
    if trimmed.is_empty() {
        trimmed = "file".to_string();
    }
    format!("{trimmed}{suffix}{ext}")
}

/// Artist segment of a Soulseek path `root/Artist/Album/track.flac`.
fn artist_from_remote_path(selected_filename: &str) -> String {
    let normalized = selected_filename.replace('\\', "/");
    let parts: Vec<&str> = normalized
        .split('/')
        .filter(|part| !part.is_empty())
        .collect();
    if parts.len() >= 4 {
        parts[parts.len() - 3].to_string()
    } else {
        String::new()
    }
}

/// The delivered track's file name, prefixed with the artist unless the name already starts
/// with it (`delivery.py::build_track_filename`).
pub(super) fn build_track_filename(
    original_filename: &str,
    artist: &str,
    selected_filename: &str,
) -> String {
    let mut effective_artist = artist.trim().to_string();
    if effective_artist.is_empty() && !selected_filename.is_empty() {
        effective_artist = artist_from_remote_path(selected_filename)
            .trim()
            .to_string();
    }
    if effective_artist.is_empty() {
        effective_artist = "Unknown Artist".to_string();
    }
    let original: String = original_filename.nfc().collect();
    let artist_nfc: String = effective_artist.nfc().collect();
    let safe_artist = sanitize_name(&artist_nfc, MAX_PART_BYTES, false, "Unknown Artist");
    let folded = |text: &str| source_folder_key(text).as_str().to_string();
    let original_folded = folded(&original);
    let raw_name = if original_folded.starts_with(&folded(&artist_nfc))
        || original_folded.starts_with(&folded(&safe_artist))
    {
        original
    } else {
        format!("{safe_artist} - {original}")
    };
    sanitize_name(&raw_name, MAX_NAME_BYTES, true, "track")
}

/// `(artist, album)` of an album song, preferring the artist column over splitting the title
/// (`delivery.py::_resolve_album_artist_and_name`).
pub(super) fn album_artist_and_name(artist: &str, title: &str) -> (String, String) {
    let artist = artist.trim();
    let title = title.trim();
    let (artist, album) = if !artist.is_empty() {
        let prefix = format!("{artist} - ");
        let album = if source_folder_key(title)
            .as_str()
            .starts_with(source_folder_key(&prefix).as_str())
            && title.len() >= prefix.len()
            && title.is_char_boundary(prefix.len())
        {
            title[prefix.len()..].trim().to_string()
        } else {
            title.to_string()
        };
        (artist.to_string(), album)
    } else if let Some((left, right)) = title.split_once(" - ") {
        (left.trim().to_string(), right.trim().to_string())
    } else {
        ("Unknown Artist".to_string(), title.to_string())
    };
    let artist = if artist.is_empty() {
        "Unknown Artist".to_string()
    } else {
        artist
    };
    let album = if album.is_empty() {
        "Unknown Album".to_string()
    } else {
        album
    };
    (artist, album)
}

/// The delivered album folder name `Artist - Album` (`delivery.py::deliver_album_to_folder`).
pub(super) fn album_folder_name(artist: &str, album: &str) -> String {
    let safe_artist = sanitize_name(artist, MAX_PART_BYTES, false, "Unknown Artist");
    let safe_album = sanitize_name(album, MAX_PART_BYTES, false, "Unknown Album");
    sanitize_name(
        &format!("{safe_artist} - {safe_album}"),
        MAX_NAME_BYTES,
        false,
        "Album",
    )
}

/// `true` for files the library scans as audio, so delivery registers them and records them in
/// `delivered_album_files`. Other files (`cover.jpg`, `.cue`, `.log`) get no file ID.
pub(super) fn is_audio_name(name: &str) -> bool {
    name.rsplit_once('.')
        .is_some_and(|(_, ext)| soulsync_core::library::audio_format_for_ext(ext).is_some())
}

/// Fan-out source preference: `.flac` first, then other lossless, then the rest.
pub(super) fn quality_rank(name: &str) -> u8 {
    let lower = name.to_ascii_lowercase();
    if lower.ends_with(".flac") {
        0
    } else if [".wav", ".aiff", ".aif", ".alac", ".ape", ".wv"]
        .iter()
        .any(|ext| lower.ends_with(ext))
    {
        1
    } else {
        2
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn track_filenames_match_delivery_py_rules() {
        assert_eq!(
            build_track_filename("Archangel.flac", "Burial", ""),
            "Burial - Archangel.flac"
        );
        assert_eq!(
            build_track_filename("burial - Archangel.flac", "Burial", ""),
            "burial - Archangel.flac"
        );
        assert_eq!(
            build_track_filename("Track.mp3", "", "@@user/Music/Four Tet/Rounds/Track.mp3"),
            "Four Tet - Track.mp3"
        );
        assert_eq!(
            build_track_filename("x.mp3", "", ""),
            "Unknown Artist - x.mp3"
        );
        assert_eq!(
            build_track_filename("a:b?.flac", "AC/DC", ""),
            "AC-DC - a-b-.flac"
        );

        let long = format!("{}.flac", "é".repeat(200));
        let name = build_track_filename(&long, "Artist", "");
        assert!(name.len() <= 255, "{} bytes", name.len());
        assert!(name.ends_with(".flac"));
        assert!(name.starts_with("Artist - "));
    }

    #[test]
    fn suffixes_legacy_folders_and_album_names() {
        assert_eq!(suffixed_name("A - B.flac", 2, true), "A - B (2).flac");
        assert_eq!(suffixed_name("A - B", 3, false), "A - B (3)");
        let long = format!("{}.flac", "x".repeat(250));
        let suffixed = suffixed_name(&long, 2, true);
        assert!(suffixed.len() <= 255 && suffixed.ends_with(" (2).flac"));

        assert!(is_legacy_top_folder("Unsorted"));
        assert!(is_legacy_top_folder("unsorted"));
        assert!(is_legacy_top_folder("2026-03"));
        assert!(!is_legacy_top_folder("2026-3"));
        assert!(!is_legacy_top_folder("Playlist A"));

        assert_eq!(
            album_artist_and_name("Burial", "Burial - Untrue"),
            ("Burial".to_string(), "Untrue".to_string())
        );
        assert_eq!(
            album_artist_and_name("", "Burial - Untrue"),
            ("Burial".to_string(), "Untrue".to_string())
        );
        assert_eq!(
            album_artist_and_name("", "Untrue"),
            ("Unknown Artist".to_string(), "Untrue".to_string())
        );
        assert_eq!(album_folder_name("Burial", "Untrue"), "Burial - Untrue");
        assert_eq!(source_folder_segment("  "), "Unsorted");
    }
}
