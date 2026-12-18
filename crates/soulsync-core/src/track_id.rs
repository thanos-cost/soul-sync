//! Cross-language deterministic track and playlist IDs.
//!
//! Matches `shared/soulsync_core/track_id.py` byte-for-byte, including Unicode NFC
//! normalization so macOS APFS/HFS+ NFD filenames hash identically to NFC paths.

use sha2::{Digest, Sha256};
use unicode_normalization::UnicodeNormalization;

/// Compute the 16-lowercase-hex-character deterministic track ID:
/// `sha256(f"{root_key}:{NFC(rel_posix_path)}")[:16]`
pub fn compute_track_id(root_key: &str, rel_posix_path: &str) -> String {
    let normalized: String = rel_posix_path.nfc().collect();
    let payload = format!("{root_key}:{normalized}");
    let digest = Sha256::digest(payload.as_bytes());
    hex::encode(&digest[..8])
}

/// Compute the 16-lowercase-hex-character deterministic playlist ID:
/// `sha256(f"pl:{root_key}:{NFC(folder_rel_path)}")[:16]`
pub fn compute_folder_id(root_key: &str, folder_rel_path: &str) -> String {
    let normalized: String = folder_rel_path.nfc().collect();
    let payload = format!("pl:{root_key}:{normalized}");
    let digest = Sha256::digest(payload.as_bytes());
    hex::encode(&digest[..8])
}

/// Validate that an ID is strictly 16 lowercase ASCII hexadecimal characters.
pub fn is_valid_hex_id(id: &str) -> bool {
    id.len() == 16
        && id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;
    use std::path::Path;

    #[derive(Debug, Deserialize)]
    struct TrackVector {
        name: String,
        root_key: String,
        rel_posix_path: String,
        expected: String,
    }

    #[derive(Debug, Deserialize)]
    struct PlaylistVector {
        name: String,
        root_key: String,
        folder_rel_path: String,
        expected: String,
    }

    #[derive(Debug, Deserialize)]
    struct Fixtures {
        track_ids: Vec<TrackVector>,
        playlist_ids: Vec<PlaylistVector>,
    }

    #[test]
    fn matches_shared_track_and_folder_id_vectors_exactly() {
        let fixture_path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../shared/fixtures/track_id_vectors.json");
        let raw = std::fs::read_to_string(&fixture_path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", fixture_path.display()));
        let fixtures: Fixtures = serde_json::from_str(&raw).expect("valid fixture JSON");

        assert!(
            !fixtures.track_ids.is_empty(),
            "track_ids fixture list must not be empty"
        );
        assert!(
            !fixtures.playlist_ids.is_empty(),
            "playlist_ids fixture list must not be empty"
        );

        for vec in &fixtures.track_ids {
            let actual = compute_track_id(&vec.root_key, &vec.rel_posix_path);
            assert_eq!(
                actual, vec.expected,
                "track_id mismatch for vector '{}'",
                vec.name
            );
            assert_eq!(actual.len(), 16);
        }

        for vec in &fixtures.playlist_ids {
            let actual = compute_folder_id(&vec.root_key, &vec.folder_rel_path);
            assert_eq!(
                actual, vec.expected,
                "playlist_id mismatch for vector '{}'",
                vec.name
            );
            assert_eq!(actual.len(), 16);
        }

        // Explicitly confirm NFD == NFC equality for both tracks and playlists.
        let nfc_track = compute_track_id(
            "dest",
            "Caf\u{00e9} del Mar/Bj\u{00f6}rk - J\u{00f3}ga.flac",
        );
        let nfd_track = compute_track_id(
            "dest",
            "Cafe\u{0301} del Mar/Bjo\u{0308}rk - Jo\u{0301}ga.flac",
        );
        assert_eq!(nfc_track, nfd_track);

        let nfc_pl = compute_folder_id("dest", "Caf\u{00e9} del Mar");
        let nfd_pl = compute_folder_id("dest", "Cafe\u{0301} del Mar");
        assert_eq!(nfc_pl, nfd_pl);

        assert!(is_valid_hex_id(&nfc_track));
        assert!(is_valid_hex_id(&nfc_pl));
        assert!(!is_valid_hex_id(""));
        assert!(!is_valid_hex_id("0123456789abcde")); // 15 chars
        assert!(!is_valid_hex_id("0123456789abcdef0")); // 17 chars
        assert!(!is_valid_hex_id("0123456789ABCDEF")); // uppercase
        assert!(!is_valid_hex_id("../etc/passwd123")); // non-hex
    }
}
