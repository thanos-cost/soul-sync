//! Golden vector parity tests for `search_strategy`.
//!
//! Reads `shared/fixtures/quality_vectors.json`, `shared/fixtures/selector_vectors.json`, and
//! `shared/fixtures/query_rounds_vectors.json` directly from disk and verifies that Rust
//! reproduces every recorded Python output with zero skipped cases.

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::slskd::{PeerUsername, RemotePath, SearchFile, SearchResponse};

use super::*;

fn fixtures_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures")
}

fn read_fixture_file(name: &str) -> String {
    let path = fixtures_dir().join(name);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("failed to read fixture {}: {e}", path.display()))
}

/// Count every vector case present in a fixture JSON file independently of the typed structs.
fn count_raw_fixture_cases(raw: &str, fixture_name: &str) -> usize {
    let root: BTreeMap<String, serde_json::Value> =
        serde_json::from_str(raw).unwrap_or_else(|e| panic!("invalid JSON in {fixture_name}: {e}"));
    let mut total = 0usize;
    for (key, value) in &root {
        if key == "_comment" {
            continue;
        }
        let items = value
            .as_array()
            .unwrap_or_else(|| panic!("expected array for section '{key}' in {fixture_name}"));
        total += items.len();
    }
    total
}

fn assert_unique_names(names: &[&str], section: &str) {
    let mut seen = HashSet::with_capacity(names.len());
    for &name in names {
        assert!(
            seen.insert(name),
            "duplicate vector name '{name}' in section '{section}'"
        );
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct BasenameVector {
    name: String,
    filename: String,
    expected: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExtractExtensionVector {
    name: String,
    filename: String,
    explicit_ext: String,
    expected: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FormatTierVector {
    name: String,
    ext: String,
    bitrate: Option<u32>,
    expected: Option<u8>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct NormalizeTextVector {
    name: String,
    text: String,
    expected: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExtractWordsVector {
    name: String,
    text: String,
    expected: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MatchesTrackVector {
    name: String,
    filename: String,
    artist: String,
    title: String,
    expected: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSlskdFile {
    filename: String,
    size: u64,
    extension: String,
    #[serde(rename = "bitRate")]
    bit_rate: Option<u32>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPeerResponse {
    username: String,
    #[serde(rename = "uploadSpeed")]
    upload_speed: u64,
    #[serde(rename = "hasFreeUploadSlot")]
    has_free_upload_slot: bool,
    files: Vec<RawSlskdFile>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFlatFile {
    username: String,
    filename: String,
    size: u64,
    extension: String,
    bitrate: Option<u32>,
    upload_speed: u64,
    has_free_slot: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExpectedRankedCandidate {
    username: String,
    filename: String,
    size: u64,
    extension: String,
    format: String,
    bitrate: Option<u32>,
    tier: u8,
    tier_label: String,
    upload_speed: u64,
    has_free_slot: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RankNestedVector {
    name: String,
    responses: Vec<RawPeerResponse>,
    artist: String,
    title: String,
    min_size_bytes: u64,
    max_size_bytes: u64,
    require_match: bool,
    expected: Vec<ExpectedRankedCandidate>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RankFlatVector {
    name: String,
    files: Vec<RawFlatFile>,
    artist: String,
    title: String,
    min_size_bytes: u64,
    max_size_bytes: u64,
    require_match: bool,
    expected: Vec<ExpectedRankedCandidate>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct QualityFixtures {
    #[serde(rename = "_comment")]
    _comment: String,
    get_basename: Vec<BasenameVector>,
    extract_extension: Vec<ExtractExtensionVector>,
    format_tier: Vec<FormatTierVector>,
    normalize_text: Vec<NormalizeTextVector>,
    extract_words: Vec<ExtractWordsVector>,
    matches_track: Vec<MatchesTrackVector>,
    rank_candidates_nested: Vec<RankNestedVector>,
    rank_candidates_flat: Vec<RankFlatVector>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExpectedSelectedCandidate {
    username: String,
    filename: String,
    size: u64,
    format: String,
    bitrate: Option<u32>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SelectBestVector {
    name: String,
    responses: Vec<RawPeerResponse>,
    artist: String,
    title: String,
    min_size_bytes: u64,
    max_size_bytes: u64,
    expected: Option<ExpectedSelectedCandidate>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SelectorFixtures {
    #[serde(rename = "_comment")]
    _comment: String,
    select_best: Vec<SelectBestVector>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct QueryRoundsVector {
    name: String,
    artist: String,
    title: String,
    expected: Vec<QueryRound>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct QueryRoundsFixtures {
    #[serde(rename = "_comment")]
    _comment: String,
    build_query_rounds: Vec<QueryRoundsVector>,
}

fn to_search_responses(raw: &[RawPeerResponse]) -> Vec<SearchResponse> {
    raw.iter()
        .map(|resp| SearchResponse {
            username: PeerUsername::new(&resp.username).expect("valid fixture username"),
            token: 0,
            has_free_upload_slot: resp.has_free_upload_slot,
            upload_speed: resp.upload_speed,
            queue_length: 0,
            files: resp
                .files
                .iter()
                .map(|file| SearchFile {
                    filename: RemotePath::new(&file.filename).expect("valid fixture filename"),
                    size: file.size,
                    extension: file.extension.clone(),
                    bit_rate: file.bit_rate,
                    bit_depth: None,
                    sample_rate: None,
                    length: None,
                    is_variable_bit_rate: None,
                    code: 1,
                })
                .collect(),
            locked_file_count: 0,
        })
        .collect()
}

fn assert_ranked_matches(
    actual: &[RankedCandidate],
    expected: &[ExpectedRankedCandidate],
    vector_name: &str,
) {
    assert_eq!(
        actual.len(),
        expected.len(),
        "ranked candidate count mismatch on '{vector_name}'"
    );
    for (idx, (act, exp)) in actual.iter().zip(expected.iter()).enumerate() {
        assert_eq!(
            act.username.as_str(),
            exp.username,
            "username mismatch on '{vector_name}'[{idx}]"
        );
        assert_eq!(
            act.filename.as_str(),
            exp.filename,
            "filename mismatch on '{vector_name}'[{idx}]"
        );
        assert_eq!(
            act.size, exp.size,
            "size mismatch on '{vector_name}'[{idx}]"
        );
        assert_eq!(
            act.extension, exp.extension,
            "extension mismatch on '{vector_name}'[{idx}]"
        );
        assert_eq!(
            act.format, exp.format,
            "format mismatch on '{vector_name}'[{idx}]"
        );
        assert_eq!(
            act.bitrate, exp.bitrate,
            "bitrate mismatch on '{vector_name}'[{idx}]"
        );
        assert_eq!(
            act.tier.as_u8(),
            exp.tier,
            "tier mismatch on '{vector_name}'[{idx}]"
        );
        assert_eq!(
            act.tier.label(),
            exp.tier_label,
            "tier_label mismatch on '{vector_name}'[{idx}]"
        );
        assert_eq!(
            act.upload_speed, exp.upload_speed,
            "upload_speed mismatch on '{vector_name}'[{idx}]"
        );
        assert_eq!(
            act.has_free_slot, exp.has_free_slot,
            "has_free_slot mismatch on '{vector_name}'[{idx}]"
        );
    }
}

fn verify_quality_vectors() -> (usize, usize) {
    let raw = read_fixture_file("quality_vectors.json");
    let raw_cases_read = count_raw_fixture_cases(&raw, "quality_vectors.json");
    let fixtures: QualityFixtures = serde_json::from_str(&raw).expect("valid quality_vectors.json");

    let cases_read = fixtures.get_basename.len()
        + fixtures.extract_extension.len()
        + fixtures.format_tier.len()
        + fixtures.normalize_text.len()
        + fixtures.extract_words.len()
        + fixtures.matches_track.len()
        + fixtures.rank_candidates_nested.len()
        + fixtures.rank_candidates_flat.len();

    assert_eq!(
        cases_read, raw_cases_read,
        "typed quality_vectors.json count must match raw JSON case count"
    );
    assert!(cases_read > 0, "quality_vectors.json must not be empty");

    let mut cases_asserted = 0usize;

    let names: Vec<&str> = fixtures
        .get_basename
        .iter()
        .map(|v| v.name.as_str())
        .collect();
    assert_unique_names(&names, "get_basename");
    for vec in &fixtures.get_basename {
        assert_eq!(
            get_basename(&vec.filename),
            vec.expected,
            "get_basename mismatch on '{}'",
            vec.name
        );
        cases_asserted += 1;
    }

    let names: Vec<&str> = fixtures
        .extract_extension
        .iter()
        .map(|v| v.name.as_str())
        .collect();
    assert_unique_names(&names, "extract_extension");
    for vec in &fixtures.extract_extension {
        assert_eq!(
            extract_extension(&vec.filename, &vec.explicit_ext),
            vec.expected,
            "extract_extension mismatch on '{}'",
            vec.name
        );
        cases_asserted += 1;
    }

    let names: Vec<&str> = fixtures
        .format_tier
        .iter()
        .map(|v| v.name.as_str())
        .collect();
    assert_unique_names(&names, "format_tier");
    for vec in &fixtures.format_tier {
        assert_eq!(
            format_tier(&vec.ext, vec.bitrate).map(QualityTier::as_u8),
            vec.expected,
            "format_tier mismatch on '{}'",
            vec.name
        );
        cases_asserted += 1;
    }

    let names: Vec<&str> = fixtures
        .normalize_text
        .iter()
        .map(|v| v.name.as_str())
        .collect();
    assert_unique_names(&names, "normalize_text");
    for vec in &fixtures.normalize_text {
        assert_eq!(
            normalize_text(&vec.text),
            vec.expected,
            "normalize_text mismatch on '{}'",
            vec.name
        );
        cases_asserted += 1;
    }

    let names: Vec<&str> = fixtures
        .extract_words
        .iter()
        .map(|v| v.name.as_str())
        .collect();
    assert_unique_names(&names, "extract_words");
    for vec in &fixtures.extract_words {
        assert_eq!(
            extract_words(&vec.text),
            vec.expected,
            "extract_words mismatch on '{}'",
            vec.name
        );
        cases_asserted += 1;
    }

    let names: Vec<&str> = fixtures
        .matches_track
        .iter()
        .map(|v| v.name.as_str())
        .collect();
    assert_unique_names(&names, "matches_track");
    for vec in &fixtures.matches_track {
        assert_eq!(
            matches_track(&vec.filename, &vec.artist, &vec.title),
            vec.expected,
            "matches_track mismatch on '{}'",
            vec.name
        );
        cases_asserted += 1;
    }

    let names: Vec<&str> = fixtures
        .rank_candidates_nested
        .iter()
        .map(|v| v.name.as_str())
        .collect();
    assert_unique_names(&names, "rank_candidates_nested");
    for vec in &fixtures.rank_candidates_nested {
        let responses = to_search_responses(&vec.responses);
        let options = RankOptions {
            min_size_bytes: vec.min_size_bytes,
            max_size_bytes: vec.max_size_bytes,
            require_match: vec.require_match,
        };
        let actual = rank_candidates(&responses, &vec.artist, &vec.title, options);
        assert_ranked_matches(&actual, &vec.expected, &vec.name);
        cases_asserted += 1;
    }

    let names: Vec<&str> = fixtures
        .rank_candidates_flat
        .iter()
        .map(|v| v.name.as_str())
        .collect();
    assert_unique_names(&names, "rank_candidates_flat");
    for vec in &fixtures.rank_candidates_flat {
        let files: Vec<CandidateFileInput> = vec
            .files
            .iter()
            .map(|f| CandidateFileInput {
                username: PeerUsername::new(&f.username).expect("valid fixture username"),
                filename: RemotePath::new(&f.filename).expect("valid fixture filename"),
                size: f.size,
                extension: f.extension.clone(),
                bitrate: f.bitrate,
                upload_speed: f.upload_speed,
                has_free_slot: f.has_free_slot,
            })
            .collect();
        let options = RankOptions {
            min_size_bytes: vec.min_size_bytes,
            max_size_bytes: vec.max_size_bytes,
            require_match: vec.require_match,
        };
        let actual = rank_flat_candidates(&files, &vec.artist, &vec.title, options);
        assert_ranked_matches(&actual, &vec.expected, &vec.name);
        cases_asserted += 1;
    }

    assert_eq!(
        cases_asserted, cases_read,
        "every case in quality_vectors.json must be exercised"
    );
    (cases_read, cases_asserted)
}

fn verify_selector_vectors() -> (usize, usize) {
    let raw = read_fixture_file("selector_vectors.json");
    let raw_cases_read = count_raw_fixture_cases(&raw, "selector_vectors.json");
    let fixtures: SelectorFixtures =
        serde_json::from_str(&raw).expect("valid selector_vectors.json");

    let cases_read = fixtures.select_best.len();
    assert_eq!(
        cases_read, raw_cases_read,
        "typed selector_vectors.json count must match raw JSON case count"
    );
    assert!(cases_read > 0, "selector_vectors.json must not be empty");

    let names: Vec<&str> = fixtures
        .select_best
        .iter()
        .map(|v| v.name.as_str())
        .collect();
    assert_unique_names(&names, "select_best");

    let mut cases_asserted = 0usize;
    for vec in &fixtures.select_best {
        let responses = to_search_responses(&vec.responses);
        let actual = select_best(
            &responses,
            &vec.artist,
            &vec.title,
            vec.min_size_bytes,
            vec.max_size_bytes,
        );
        match (&actual, &vec.expected) {
            (Some(act), Some(exp)) => {
                assert_eq!(
                    act.username.as_str(),
                    exp.username,
                    "select_best username mismatch on '{}'",
                    vec.name
                );
                assert_eq!(
                    act.filename.as_str(),
                    exp.filename,
                    "select_best filename mismatch on '{}'",
                    vec.name
                );
                assert_eq!(
                    act.size, exp.size,
                    "select_best size mismatch on '{}'",
                    vec.name
                );
                assert_eq!(
                    act.format, exp.format,
                    "select_best format mismatch on '{}'",
                    vec.name
                );
                assert_eq!(
                    act.bitrate, exp.bitrate,
                    "select_best bitrate mismatch on '{}'",
                    vec.name
                );
            }
            (None, None) => {}
            _ => panic!(
                "select_best mismatch on '{}': actual={actual:?}, expected={:?}",
                vec.name, vec.expected
            ),
        }
        cases_asserted += 1;
    }

    assert_eq!(
        cases_asserted, cases_read,
        "every case in selector_vectors.json must be exercised"
    );
    (cases_read, cases_asserted)
}

fn verify_query_rounds_vectors() -> (usize, usize) {
    let raw = read_fixture_file("query_rounds_vectors.json");
    let raw_cases_read = count_raw_fixture_cases(&raw, "query_rounds_vectors.json");
    let fixtures: QueryRoundsFixtures =
        serde_json::from_str(&raw).expect("valid query_rounds_vectors.json");

    let cases_read = fixtures.build_query_rounds.len();
    assert_eq!(
        cases_read, raw_cases_read,
        "typed query_rounds_vectors.json count must match raw JSON case count"
    );
    assert!(
        cases_read > 0,
        "query_rounds_vectors.json must not be empty"
    );

    let names: Vec<&str> = fixtures
        .build_query_rounds
        .iter()
        .map(|v| v.name.as_str())
        .collect();
    assert_unique_names(&names, "build_query_rounds");

    let mut cases_asserted = 0usize;
    for vec in &fixtures.build_query_rounds {
        let actual = build_query_rounds(&vec.artist, &vec.title);
        assert_eq!(
            actual, vec.expected,
            "build_query_rounds mismatch on '{}'",
            vec.name
        );
        cases_asserted += 1;
    }

    assert_eq!(
        cases_asserted, cases_read,
        "every case in query_rounds_vectors.json must be exercised"
    );
    (cases_read, cases_asserted)
}

#[test]
fn quality_golden_vectors_match_python_exactly() {
    let (read, asserted) = verify_quality_vectors();
    assert_eq!(asserted, read);
    assert_eq!(asserted, 113);
}

#[test]
fn selector_golden_vectors_match_python_exactly() {
    let (read, asserted) = verify_selector_vectors();
    assert_eq!(asserted, read);
    assert_eq!(asserted, 12);
}

#[test]
fn query_rounds_golden_vectors_match_python_exactly() {
    let (read, asserted) = verify_query_rounds_vectors();
    assert_eq!(asserted, read);
    assert_eq!(asserted, 20);
}

#[test]
fn all_145_golden_vector_cases_are_read_and_asserted() {
    let (q_read, q_asserted) = verify_quality_vectors();
    let (s_read, s_asserted) = verify_selector_vectors();
    let (r_read, r_asserted) = verify_query_rounds_vectors();

    let total_read = q_read + s_read + r_read;
    let total_asserted = q_asserted + s_asserted + r_asserted;
    assert_eq!(
        total_asserted, total_read,
        "every vector read across all three fixture files must be asserted"
    );
    assert_eq!(total_asserted, 145);
}
