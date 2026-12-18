//! Source folder name sanitization, case-folded uniqueness keys, and collision-free allocation
//! (`shared/soulsync_core/db.py` and `track_id.py`).
//!
//! Deliberately separate from `soulsync_core::file_ops::{sanitize_segment, folder_key}` (which
//! applies a 255-byte library path limit): source folders cap at [`SOURCE_FOLDER_MAX_BYTES`]
//! (200 UTF-8 bytes) and fall back to [`SOURCE_FOLDER_FALLBACK`] (`"Unsorted"`), reserving
//! `"unsorted"`, `YYYY-MM` date folders, and every soft-deleted source's `folder_key`.

use rusqlite::{OptionalExtension, Transaction};
use unicase::UniCase;
use unicode_normalization::UnicodeNormalization;

use super::types::{FolderKey, FolderName, SourceError};

/// Maximum UTF-8 byte length of a sanitized source folder name (`200`).
pub const SOURCE_FOLDER_MAX_BYTES: usize = 200;

/// Fallback folder name used when a raw source name contains no usable characters.
pub const SOURCE_FOLDER_FALLBACK: &str = "Unsorted";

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

/// Sanitize a source name into a filesystem-safe folder name capped at `max_bytes` UTF-8 bytes,
/// falling back to [`SOURCE_FOLDER_FALLBACK`] when the sanitized string is empty.
///
/// Ports `shared/soulsync_core/track_id.py::sanitise_segment` with `preserve_extension=False` and
/// `fallback="Unsorted"`.
pub fn sanitize_source_segment(name: &str, max_bytes: usize) -> String {
    if max_bytes == 0 {
        return String::new();
    }

    let mut sanitized = String::with_capacity(name.len());
    let mut prev: Option<char> = None;
    for ch in name.nfc() {
        let mapped = match ch {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '-',
            '\u{0000}'..='\u{001f}' | '\u{007f}' => ' ',
            c if c.is_whitespace() => ' ',
            c => c,
        };
        if (mapped == ' ' || mapped == '.') && prev == Some(mapped) {
            continue;
        }
        sanitized.push(mapped);
        prev = Some(mapped);
    }

    let trimmed = trim_dots_and_spaces(&sanitized);
    if trimmed.is_empty() {
        return truncate_utf8(SOURCE_FOLDER_FALLBACK, max_bytes).to_string();
    }

    let truncated = if trimmed.len() > max_bytes {
        truncate_utf8(trimmed, max_bytes).trim_end_matches(['.', ' '])
    } else {
        trimmed
    };

    let final_segment = trim_dots_and_spaces(truncated);
    if final_segment.is_empty() {
        truncate_utf8(SOURCE_FOLDER_FALLBACK, max_bytes).to_string()
    } else {
        final_segment.to_string()
    }
}

/// Derive the canonical case-folded uniqueness key (`sources.folder_key`) for a folder name.
///
/// Ports `shared/soulsync_core/track_id.py::folder_key` (`unicodedata.normalize("NFC", name).casefold()`).
pub fn source_folder_key(name: &str) -> FolderKey {
    let nfc: String = name.nfc().collect();
    FolderKey::from_canonical(UniCase::new(nfc.as_str()).to_folded_case())
}

/// Return `true` when `key` collides with a reserved folder inside the dest root (`"unsorted"` or `YYYY-MM`).
pub fn is_reserved_source_folder_key(key: &FolderKey) -> bool {
    let raw = key.as_str();
    if raw == "unsorted" {
        return true;
    }
    let bytes = raw.as_bytes();
    bytes.len() == 7
        && bytes[4] == b'-'
        && bytes[0..4].iter().all(u8::is_ascii_digit)
        && bytes[5..7].iter().all(u8::is_ascii_digit)
}

/// Allocate a unique `(FolderName, FolderKey)` inside an open `AppDb` write transaction by
/// checking all rows in `sources` (including soft-deleted rows) and reserved keys, appending
/// `"-2"`, `"-3"`, ... until a free slot is found.
///
/// Kept `pub(crate)` so `rusqlite::Transaction` stays private to the crate.
pub(crate) fn allocate_unique_folder(
    tx: &Transaction<'_>,
    raw_name: &str,
) -> Result<(FolderName, FolderKey), SourceError> {
    let base = sanitize_source_segment(raw_name, SOURCE_FOLDER_MAX_BYTES);
    let mut candidate = base.clone();
    let mut key = source_folder_key(&candidate);
    let mut suffix: u64 = 2;

    loop {
        let taken = is_reserved_source_folder_key(&key)
            || tx
                .query_row(
                    "SELECT 1 FROM sources WHERE folder_key = ?1 LIMIT 1",
                    [key.as_str()],
                    |_| Ok(()),
                )
                .optional()?
                .is_some();

        if !taken {
            return Ok((FolderName::new(candidate)?, key));
        }

        let suffix_str = format!("-{suffix}");
        let budget = SOURCE_FOLDER_MAX_BYTES.saturating_sub(suffix_str.len());
        let trimmed_base = sanitize_source_segment(&base, budget);
        candidate = format!("{trimmed_base}{suffix_str}");
        key = source_folder_key(&candidate);
        suffix += 1;
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use serde::Deserialize;
    use soulsync_core::app_db::AppDb;
    use soulsync_core::core_migrations;

    use crate::migrations::sync_migrations;

    use super::*;

    #[derive(Debug, Deserialize)]
    struct Vector {
        name: String,
        input: String,
        expected: String,
    }

    #[derive(Debug, Deserialize)]
    struct Fixtures {
        sanitise_segment: Vec<Vector>,
        folder_key: Vec<Vector>,
    }

    #[test]
    fn sanitize_and_folder_key_match_shared_python_vectors() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../shared/fixtures/sanitise_vectors.json");
        let raw = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
        let fixtures: Fixtures = serde_json::from_str(&raw).expect("valid fixture JSON");
        assert!(fixtures.sanitise_segment.len() >= 20);
        assert!(fixtures.folder_key.len() >= 5);

        for v in &fixtures.sanitise_segment {
            let expected = if v.expected.is_empty() {
                SOURCE_FOLDER_FALLBACK
            } else {
                v.expected.as_str()
            };
            assert_eq!(
                sanitize_source_segment(&v.input, 255),
                expected,
                "sanitize vector '{}'",
                v.name
            );
        }

        for v in &fixtures.folder_key {
            assert_eq!(
                source_folder_key(&v.input).as_str(),
                v.expected,
                "folder_key vector '{}'",
                v.name
            );
        }
    }

    #[test]
    fn sanitize_enforces_200_byte_utf8_cut_and_unsorted_fallback() {
        assert_eq!(
            sanitize_source_segment(&"a".repeat(250), SOURCE_FOLDER_MAX_BYTES),
            "a".repeat(200)
        );
        // 2-byte UTF-8 char 'é': 100 chars = 200 bytes.
        assert_eq!(
            sanitize_source_segment(&"é".repeat(120), SOURCE_FOLDER_MAX_BYTES),
            "é".repeat(100)
        );
        // 4-byte emoji '🎶' preceded by 1-byte 'a': 1 + 49*4 = 197 bytes <= 200.
        let emoji_input = format!("a{}", "🎶".repeat(60));
        let emoji_out = sanitize_source_segment(&emoji_input, SOURCE_FOLDER_MAX_BYTES);
        assert_eq!(emoji_out, format!("a{}", "🎶".repeat(49)));
        assert!(emoji_out.len() <= SOURCE_FOLDER_MAX_BYTES);

        // Trailing dot and space exposed by the 200-byte cut are stripped.
        let cut_before_dot = format!("{}. b", "a".repeat(198));
        assert_eq!(
            sanitize_source_segment(&cut_before_dot, SOURCE_FOLDER_MAX_BYTES),
            "a".repeat(198)
        );

        // Empty or punctuation-only inputs fall back to "Unsorted" (truncated if max_bytes < 8).
        for empty in ["", "   ", "...", " . . ", "\u{0000}\u{0001}\t\n"] {
            assert_eq!(
                sanitize_source_segment(empty, SOURCE_FOLDER_MAX_BYTES),
                SOURCE_FOLDER_FALLBACK
            );
        }
        assert_eq!(sanitize_source_segment("...", 4), "Unso");
    }

    #[test]
    fn reserved_source_folder_keys_match_unsorted_and_legacy_yyyy_mm() {
        assert!(is_reserved_source_folder_key(&source_folder_key(
            "Unsorted"
        )));
        assert!(is_reserved_source_folder_key(&source_folder_key(
            "UNSORTED"
        )));
        assert!(is_reserved_source_folder_key(&source_folder_key("2026-02")));
        assert!(is_reserved_source_folder_key(&source_folder_key("1999-12")));

        assert!(!is_reserved_source_folder_key(&source_folder_key(
            "Unsorted-2"
        )));
        assert!(!is_reserved_source_folder_key(&source_folder_key(
            "2026-02-2"
        )));
        assert!(!is_reserved_source_folder_key(&source_folder_key(
            "2026-02 Mix"
        )));
        assert!(!is_reserved_source_folder_key(&source_folder_key("2026-2")));
        assert!(!is_reserved_source_folder_key(&source_folder_key(
            "abcd-ef"
        )));
    }

    #[test]
    fn allocate_unique_folder_reserves_special_keys_soft_deleted_rows_and_caps_200_bytes() {
        let db = AppDb::open_in_memory(&[core_migrations(), sync_migrations()])
            .expect("open in-memory app db");

        db.transaction(|tx| -> Result<(), SourceError> {
            // Reserved keys never claim "unsorted" or "YYYY-MM".
            let (f1, k1) = allocate_unique_folder(tx, "Unsorted")?;
            assert_eq!((f1.as_str(), k1.as_str()), ("Unsorted-2", "unsorted-2"));

            let (f2, k2) = allocate_unique_folder(tx, "UNSORTED")?;
            assert_eq!((f2.as_str(), k2.as_str()), ("UNSORTED-2", "unsorted-2"));

            let (f3, k3) = allocate_unique_folder(tx, "...")?;
            assert_eq!((f3.as_str(), k3.as_str()), ("Unsorted-2", "unsorted-2"));

            let (f4, k4) = allocate_unique_folder(tx, "2026-02")?;
            assert_eq!((f4.as_str(), k4.as_str()), ("2026-02-2", "2026-02-2"));

            let (f5, k5) = allocate_unique_folder(tx, "2026-02 Mix")?;
            assert_eq!((f5.as_str(), k5.as_str()), ("2026-02 Mix", "2026-02 mix"));

            // Insert an active row and a soft-deleted row; collisions increment deterministically.
            tx.execute(
                "INSERT INTO sources (type, name, folder_name, folder_key, config_json, enabled, date_added)
                 VALUES ('youtube', 'Pikes 20', 'Pikes 20', 'pikes 20', '{}', 1, '2026-12-07T00:00:00Z')",
                [],
            )?;
            tx.execute(
                "INSERT INTO sources (type, name, folder_name, folder_key, config_json, enabled, date_added, deleted_at)
                 VALUES ('youtube', 'pikes 20', 'pikes 20-2', 'pikes 20-2', '{}', 1, '2026-12-07T00:00:00Z', '2026-12-07T01:00:00Z')",
                [],
            )?;
            let (pikes_name, pikes_key) = allocate_unique_folder(tx, "PIKES 20")?;
            assert_eq!(pikes_name.as_str(), "PIKES 20-3");
            assert_eq!(pikes_key.as_str(), "pikes 20-3");

            // Unicode NFC / casefold collision: "Café" vs NFD "Cafe\u{0301}".
            tx.execute(
                "INSERT INTO sources (type, name, folder_name, folder_key, config_json, enabled, date_added)
                 VALUES ('textfile', 'Café', 'Café', 'café', '{}', 1, '2026-12-07T00:00:00Z')",
                [],
            )?;
            let (cafe_name, cafe_key) = allocate_unique_folder(tx, "CAFE\u{0301}")?;
            assert_eq!(cafe_name.as_str(), "CAFÉ-2");
            assert_eq!(cafe_key.as_str(), "café-2");

            // Collision on a 200-byte name trims base before appending "-2" so total <= 200 bytes.
            let long_name = "a".repeat(220);
            let long_200 = "a".repeat(200);
            tx.execute(
                "INSERT INTO sources (type, name, folder_name, folder_key, config_json, enabled, date_added)
                 VALUES ('textfile', ?1, ?2, ?3, '{}', 1, '2026-12-07T00:00:00Z')",
                rusqlite::params![long_name, long_200, long_200],
            )?;
            let (long_collided, long_collided_key) = allocate_unique_folder(tx, &long_name)?;
            assert_eq!(long_collided.as_str(), format!("{}-2", "a".repeat(198)));
            assert_eq!(long_collided.as_str().len(), SOURCE_FOLDER_MAX_BYTES);
            assert_eq!(long_collided_key.as_str(), format!("{}-2", "a".repeat(198)));

            Ok(())
        })
        .expect("folder allocation checks");
    }
}
