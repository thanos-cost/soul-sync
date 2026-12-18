//! Golden vector tests for `title_parser` and `TextFileSource` parity.
//!
//! Reads `shared/fixtures/title_parser_vectors.json` directly from disk and verifies that Rust
//! reproduces every entry in both `textfile_parity` (generated from `automator/sources/textfile.py`)
//! and `heuristic_spec` (hand-curated from `automator/parser.py:45-50`,
//! `automator/sources/textfile.py:46-55`, and the unsplit-title fallback) with zero skipped cases.

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::songs::{SearchMode, SourceType};
use crate::sources::{make_raw_line_source_id, make_track_source_id, FetchContext, TextFileSource};

use super::{parse_heuristic, ParsedTitle, TitleParseInput};

fn fixtures_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../shared/fixtures")
}

fn read_fixture() -> String {
    let path = fixtures_dir().join("title_parser_vectors.json");
    std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("failed to read fixture {}: {e}", path.display()))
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
struct TitleParserFixtureFile {
    #[serde(rename = "_comment")]
    _comment: String,
    textfile_parity: TextfileParitySection,
    heuristic_spec: Vec<HeuristicSpecVector>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TextfileParitySection {
    track_source_ids: Vec<TrackSourceIdVector>,
    raw_line_source_ids: Vec<RawLineSourceIdVector>,
    fetch_cases: Vec<TextfileFetchCase>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TrackSourceIdVector {
    name: String,
    artist: String,
    title: String,
    expected: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawLineSourceIdVector {
    name: String,
    line: String,
    expected: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TextfileFetchCase {
    name: String,
    mode: String,
    lines: Vec<String>,
    expected: Vec<ExpectedTextfileEntry>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExpectedTextfileEntry {
    source_id: String,
    source_type: String,
    search_mode: String,
    raw_title: String,
    artist: String,
    title: String,
    version: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct HeuristicSpecVector {
    name: String,
    kind: String,
    input: String,
    expected: ParsedTitle,
}

#[test]
fn textfile_parity_vectors_match_rust_implementation() {
    let raw = read_fixture();
    let fixture: TitleParserFixtureFile =
        serde_json::from_str(&raw).expect("deserialize title_parser_vectors.json");
    let parity = &fixture.textfile_parity;

    assert!(
        parity.track_source_ids.len() >= 5,
        "expected at least 5 track_source_ids vectors"
    );
    let track_names: Vec<&str> = parity
        .track_source_ids
        .iter()
        .map(|v| v.name.as_str())
        .collect();
    assert_unique_names(&track_names, "textfile_parity.track_source_ids");

    for vec in &parity.track_source_ids {
        let actual = make_track_source_id(&vec.artist, &vec.title)
            .unwrap_or_else(|e| panic!("make_track_source_id failed on {}: {e}", vec.name));
        assert_eq!(
            actual.as_str(),
            vec.expected,
            "track_source_id mismatch on {}",
            vec.name
        );
    }

    assert!(
        parity.raw_line_source_ids.len() >= 3,
        "expected at least 3 raw_line_source_ids vectors"
    );
    let raw_names: Vec<&str> = parity
        .raw_line_source_ids
        .iter()
        .map(|v| v.name.as_str())
        .collect();
    assert_unique_names(&raw_names, "textfile_parity.raw_line_source_ids");

    for vec in &parity.raw_line_source_ids {
        let actual = make_raw_line_source_id(&vec.line)
            .unwrap_or_else(|e| panic!("make_raw_line_source_id failed on {}: {e}", vec.name));
        assert_eq!(
            actual.as_str(),
            vec.expected,
            "raw_line_source_id mismatch on {}",
            vec.name
        );
    }

    assert!(
        parity.fetch_cases.len() >= 3,
        "expected at least 3 fetch_cases vectors"
    );
    let case_names: Vec<&str> = parity.fetch_cases.iter().map(|v| v.name.as_str()).collect();
    assert_unique_names(&case_names, "textfile_parity.fetch_cases");

    let source = TextFileSource::new();
    for case in &parity.fetch_cases {
        let mode = match case.mode.as_str() {
            "track" => SearchMode::Track,
            "album" => SearchMode::Album,
            other => panic!("unexpected mode {other:?} in case {}", case.name),
        };
        let content = case.lines.join("\n");
        let actual = source
            .fetch(&content, mode, &FetchContext::default())
            .unwrap_or_else(|e| panic!("TextFileSource::fetch failed on {}: {e}", case.name));

        assert_eq!(
            actual.len(),
            case.expected.len(),
            "entry count mismatch on {}",
            case.name
        );
        for (idx, (got, want)) in actual.iter().zip(case.expected.iter()).enumerate() {
            assert_eq!(
                got.source_id.as_str(),
                want.source_id,
                "{}[{idx}].source_id mismatch",
                case.name
            );
            assert_eq!(
                got.source_type,
                SourceType::Textfile,
                "{}[{idx}].source_type mismatch",
                case.name
            );
            assert_eq!(want.source_type, "textfile");
            assert_eq!(
                got.search_mode, mode,
                "{}[{idx}].search_mode mismatch",
                case.name
            );
            assert_eq!(want.search_mode, case.mode);
            assert_eq!(
                got.raw_title, want.raw_title,
                "{}[{idx}].raw_title mismatch",
                case.name
            );
            assert_eq!(
                got.artist, want.artist,
                "{}[{idx}].artist mismatch",
                case.name
            );
            assert_eq!(got.title, want.title, "{}[{idx}].title mismatch", case.name);
            let want_version = if want.version.is_empty() {
                None
            } else {
                Some(want.version.as_str())
            };
            assert_eq!(
                got.version.as_deref(),
                want_version,
                "{}[{idx}].version mismatch",
                case.name
            );
        }
    }
}

#[test]
fn heuristic_spec_vectors_match_parse_heuristic() {
    let raw = read_fixture();

    // Independently verify total vector count from raw JSON so no section can silently be skipped.
    let raw_root: BTreeMap<String, serde_json::Value> =
        serde_json::from_str(&raw).expect("parse raw title_parser_vectors.json");
    let raw_heuristic_count = raw_root
        .get("heuristic_spec")
        .and_then(|v| v.as_array())
        .expect("heuristic_spec array")
        .len();

    let fixture: TitleParserFixtureFile =
        serde_json::from_str(&raw).expect("deserialize title_parser_vectors.json");
    assert_eq!(fixture.heuristic_spec.len(), raw_heuristic_count);
    assert!(
        fixture.heuristic_spec.len() >= 30,
        "expected comprehensive heuristic_spec coverage"
    );

    let names: Vec<&str> = fixture
        .heuristic_spec
        .iter()
        .map(|v| v.name.as_str())
        .collect();
    assert_unique_names(&names, "heuristic_spec");

    for vec in &fixture.heuristic_spec {
        let input = match vec.kind.as_str() {
            "youtube_title" => TitleParseInput::youtube_title(&vec.input),
            "textfile_line" => TitleParseInput::textfile_line(&vec.input),
            other => panic!("unexpected kind {other:?} in heuristic_spec {}", vec.name),
        };
        let actual = parse_heuristic(&input);
        assert_eq!(
            actual, vec.expected,
            "parse_heuristic mismatch on '{}' (input: {:?})",
            vec.name, vec.input
        );
    }
}
