//! Plain-text source parser (`automator/sources/textfile.py`, reading `sources.content`).
//!
//! Track mode splits `"Artist - Title"` lines directly with deterministic `"tf:<sha256[:12]>"`
//! IDs and stores lines without `" - "` as `artist = ""`, `title = raw_line` with
//! `"tf:<sha256(raw:...)[:12]>"` (reusing existing IDs from [`FetchContext`] for already-known
//! lines). Album mode requires `"Artist - Album"` with non-empty parts and emits
//! `source_id = "{artist} - {album}"`, `artist`, and `title = album`. Phase 4 adds optional
//! title parsing for lines without `" - "`.

use std::collections::HashMap;

use sha2::{Digest, Sha256};
use tracing::warn;

use crate::songs::{SearchMode, SongId, SourceType};
use crate::title_parser::{ParsedTitle, TitleParseInput, TitleParser};

use super::types::{FetchContext, SourceEntry, SourceError};

fn textfile_sha256_id(payload: &str) -> Result<SongId, SourceError> {
    let digest = Sha256::digest(payload.as_bytes());
    let hex_digest = hex::encode(digest);
    let prefix = &hex_digest[..12];
    SongId::new(format!("tf:{prefix}")).map_err(SourceError::from)
}

/// Deterministic SHA-256 [`SongId`] for a standard `"Artist - Title"` track line (`"tf:<12 hex>"`).
///
/// Matches `TextFileAdapter._make_source_id` in `automator/sources/textfile.py`.
pub fn make_track_source_id(artist: &str, title: &str) -> Result<SongId, SourceError> {
    let payload = format!(
        "{}:{}",
        artist.to_lowercase().trim(),
        title.to_lowercase().trim()
    );
    textfile_sha256_id(&payload)
}

/// Deterministic SHA-256 [`SongId`] for a malformed textfile line (`"tf:<12 hex>"` over
/// `"raw:<lowercased trimmed line>"`).
///
/// Matches `TextFileAdapter._make_line_source_id` in `automator/sources/textfile.py`.
pub fn make_raw_line_source_id(line: &str) -> Result<SongId, SourceError> {
    let payload = format!("raw:{}", line.to_lowercase().trim());
    textfile_sha256_id(&payload)
}

fn parse_album_line(
    line_num: usize,
    raw_title: String,
    normalized: &str,
) -> Result<Option<SourceEntry>, SourceError> {
    let Some((artist_part, album_part)) = normalized.split_once(" - ") else {
        warn!(
            line_num,
            line = %normalized,
            "skipping textfile album line without ' - ' separator"
        );
        return Ok(None);
    };
    let artist = artist_part.trim();
    let album = album_part.trim();
    if artist.is_empty() || album.is_empty() {
        warn!(
            line_num,
            line = %normalized,
            "skipping incomplete textfile album line"
        );
        return Ok(None);
    }
    let source_id = SongId::new(format!("{artist} - {album}"))?;
    Ok(Some(SourceEntry {
        source_id,
        source_type: SourceType::Textfile,
        search_mode: SearchMode::Album,
        raw_title,
        artist: artist.to_string(),
        title: album.to_string(),
        version: None,
    }))
}

fn parse_standard_track_line(
    line_num: usize,
    raw_title: String,
    artist_part: &str,
    remainder: &str,
) -> Result<Option<SourceEntry>, SourceError> {
    let artist = artist_part.trim();
    let title = remainder.trim();
    if title.is_empty() {
        warn!(
            line_num,
            raw_title = %raw_title,
            "skipping textfile track line with empty title"
        );
        return Ok(None);
    }
    let source_id = make_track_source_id(artist, title)?;
    Ok(Some(SourceEntry {
        source_id,
        source_type: SourceType::Textfile,
        search_mode: SearchMode::Track,
        raw_title,
        artist: artist.to_string(),
        title: title.to_string(),
        version: None,
    }))
}

fn known_track_stub(source_id: SongId, raw_title: String) -> SourceEntry {
    SourceEntry {
        source_id,
        source_type: SourceType::Textfile,
        search_mode: SearchMode::Track,
        raw_title,
        artist: String::new(),
        title: String::new(),
        version: None,
    }
}

/// Stateless parser for plain-text sources stored in `sources.content`.
#[derive(Debug, Clone, Copy, Default)]
pub struct TextFileSource;

impl TextFileSource {
    pub const fn new() -> Self {
        Self
    }

    /// Parse `content` (ignoring blank lines and `#` comments, normalizing Unicode en-dash
    /// (`U+2013`) separators to `" - "`) into [`SourceEntry`] values for `mode`, reusing existing
    /// IDs from `ctx` for already-known malformed lines.
    pub fn fetch(
        &self,
        content: &str,
        mode: SearchMode,
        ctx: &FetchContext,
    ) -> Result<Vec<SourceEntry>, SourceError> {
        let mut entries = Vec::new();

        for (idx, raw_line) in content.lines().enumerate() {
            let line_num = idx + 1;
            let trimmed = raw_line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }

            let raw_title = trimmed.to_string();
            let normalized = trimmed.replace(" \u{2013} ", " - ");

            match mode {
                SearchMode::Album => {
                    if let Some(entry) = parse_album_line(line_num, raw_title, &normalized)? {
                        entries.push(entry);
                    }
                }
                SearchMode::Track => {
                    if let Some((artist_part, remainder)) = normalized.split_once(" - ") {
                        if let Some(entry) =
                            parse_standard_track_line(line_num, raw_title, artist_part, remainder)?
                        {
                            entries.push(entry);
                        }
                    } else {
                        let source_id = match ctx.known_raw_titles.get(&raw_title) {
                            Some(existing) => existing.clone(),
                            None => make_raw_line_source_id(&normalized)?,
                        };
                        entries.push(SourceEntry {
                            source_id,
                            source_type: SourceType::Textfile,
                            search_mode: SearchMode::Track,
                            raw_title,
                            artist: String::new(),
                            title: normalized,
                            version: None,
                        });
                    }
                }
            }
        }

        Ok(entries)
    }

    /// Parse `content` like [`Self::fetch`], routing unknown track-mode lines lacking `" - "` or
    /// `" \u{2013} "` through [`TitleParser::parse`] (`TitleParseInput::TextfileLine`) while
    /// preserving `known_ids` / `known_raw_titles` skipping and stable `tf:` SHA-256 IDs.
    ///
    /// Already-known malformed lines emit R2-B2 stubs without invoking [`TitleParser`].
    /// [`TitleParser::parse`] automatically falls back to `parse_heuristic` when no Anthropic key
    /// is configured or on Anthropic provider/network errors, so saving a textfile never fails on
    /// network.
    pub async fn fetch_with_parser(
        &self,
        content: &str,
        mode: SearchMode,
        ctx: &FetchContext,
        title_parser: &TitleParser,
    ) -> Result<Vec<SourceEntry>, SourceError> {
        let mut entries = Vec::new();
        let mut parsed_in_batch: HashMap<SongId, ParsedTitle> = HashMap::new();
        let mut parse_session = title_parser.begin_sync();

        for (idx, raw_line) in content.lines().enumerate() {
            let line_num = idx + 1;
            let trimmed = raw_line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }

            let raw_title = trimmed.to_string();
            let normalized = trimmed.replace(" \u{2013} ", " - ");

            match mode {
                SearchMode::Album => {
                    if let Some(entry) = parse_album_line(line_num, raw_title, &normalized)? {
                        entries.push(entry);
                    }
                }
                SearchMode::Track => {
                    if let Some((artist_part, remainder)) = normalized.split_once(" - ") {
                        if let Some(entry) =
                            parse_standard_track_line(line_num, raw_title, artist_part, remainder)?
                        {
                            entries.push(entry);
                        }
                        continue;
                    }

                    // Malformed track line without " - " / " – ": check known_raw_titles and
                    // known_ids before calling TitleParser (R2-B2).
                    if let Some(existing_id) = ctx.known_raw_titles.get(&raw_title) {
                        entries.push(known_track_stub(existing_id.clone(), raw_title));
                        continue;
                    }

                    let line_sid = make_raw_line_source_id(&normalized)?;
                    if ctx.known_ids.contains(&line_sid) {
                        entries.push(known_track_stub(line_sid, raw_title));
                        continue;
                    }

                    if let Some(cached) = parsed_in_batch.get(&line_sid) {
                        entries.push(SourceEntry {
                            source_id: line_sid,
                            source_type: SourceType::Textfile,
                            search_mode: SearchMode::Track,
                            raw_title,
                            artist: cached.artist.clone(),
                            title: cached.title.clone(),
                            version: cached.version.clone(),
                        });
                        continue;
                    }

                    let parsed = parse_session
                        .parse(&TitleParseInput::textfile_line(&normalized))
                        .await?;
                    if parsed.title.trim().is_empty() {
                        warn!(
                            line_num,
                            raw_title = %raw_title,
                            "skipping textfile track line because TitleParser extracted no title"
                        );
                        continue;
                    }

                    parsed_in_batch.insert(line_sid.clone(), parsed.clone());
                    entries.push(SourceEntry {
                        source_id: line_sid,
                        source_type: SourceType::Textfile,
                        search_mode: SearchMode::Track,
                        raw_title,
                        artist: parsed.artist,
                        title: parsed.title,
                        version: parsed.version,
                    });
                }
            }
        }

        Ok(entries)
    }
}

#[cfg(test)]
mod tests {
    use crate::songs::SourceType;

    use super::*;

    #[test]
    fn source_ids_match_python_sha256_prefix() {
        assert_eq!(
            make_track_source_id("Four Tet", "Baby")
                .expect("track id")
                .as_str(),
            "tf:3ba619889fb5"
        );
        // Case and outer whitespace normalize before hashing.
        assert_eq!(
            make_track_source_id("  FOUR TET ", " baby  ")
                .expect("normalized track id")
                .as_str(),
            "tf:3ba619889fb5"
        );
        assert_eq!(
            make_track_source_id("Burial", "Archangel")
                .expect("burial id")
                .as_str(),
            "tf:1cdd97e0c7b5"
        );
        assert_eq!(
            make_track_source_id("Café", "Über")
                .expect("unicode id")
                .as_str(),
            "tf:ce5daedbceae"
        );
        assert_eq!(
            make_raw_line_source_id("  UNTITLED TRACK ")
                .expect("raw line id")
                .as_str(),
            "tf:1dd7dbe864e7"
        );
    }

    #[test]
    fn fetch_track_mode_parses_standard_en_dash_comments_duplicates_and_raw_lines() {
        let content = "\n# Comment line\n   # Indented comment\n\n\
            Four Tet - Baby\n\
            Burial \u{2013} Archangel\n\
            Four Tet - Baby\n\
            Artist - Title - VIP Mix\n\
            Untitled Track\n\
            Previously Parsed Raw Line\n";

        let mut ctx = FetchContext::default();
        let preserved_id = SongId::new("tf:abcdef012345").expect("valid song id");
        ctx.known_raw_titles.insert(
            "Previously Parsed Raw Line".to_string(),
            preserved_id.clone(),
        );

        let entries = TextFileSource::new()
            .fetch(content, SearchMode::Track, &ctx)
            .expect("fetch track entries");

        assert_eq!(entries.len(), 6);

        assert_eq!(entries[0].source_id.as_str(), "tf:3ba619889fb5");
        assert_eq!(entries[0].source_type, SourceType::Textfile);
        assert_eq!(entries[0].search_mode, SearchMode::Track);
        assert_eq!(entries[0].raw_title, "Four Tet - Baby");
        assert_eq!(entries[0].artist, "Four Tet");
        assert_eq!(entries[0].title, "Baby");
        assert_eq!(entries[0].version, None);

        // En-dash normalized to " - " while keeping original raw_title.
        assert_eq!(entries[1].source_id.as_str(), "tf:1cdd97e0c7b5");
        assert_eq!(entries[1].raw_title, "Burial \u{2013} Archangel");
        assert_eq!(entries[1].artist, "Burial");
        assert_eq!(entries[1].title, "Archangel");

        // Duplicate line emits the same deterministic source_id.
        assert_eq!(entries[2].source_id, entries[0].source_id);

        // Splits on the first " - " only.
        assert_eq!(entries[3].artist, "Artist");
        assert_eq!(entries[3].title, "Title - VIP Mix");

        // Malformed line without " - " stores empty artist, full line as title, and raw tf: hash.
        assert_eq!(entries[4].source_id.as_str(), "tf:1dd7dbe864e7");
        assert_eq!(entries[4].artist, "");
        assert_eq!(entries[4].title, "Untitled Track");
        assert_eq!(entries[4].raw_title, "Untitled Track");

        // Known raw_title reuses its existing SongId from FetchContext.
        assert_eq!(entries[5].source_id, preserved_id);
        assert_eq!(entries[5].raw_title, "Previously Parsed Raw Line");
    }

    #[test]
    fn fetch_album_mode_requires_artist_and_album_and_skips_incomplete_lines() {
        let content = "# Albums\n\
            Boards of Canada - Geogaddi\n\
            Daft Punk \u{2013} Discovery\n\
            Malformed Album Without Separator\n\
             \n";

        let entries = TextFileSource::new()
            .fetch(content, SearchMode::Album, &FetchContext::default())
            .expect("fetch album entries");

        assert_eq!(entries.len(), 2);

        assert_eq!(entries[0].source_id.as_str(), "Boards of Canada - Geogaddi");
        assert_eq!(entries[0].source_type, SourceType::Textfile);
        assert_eq!(entries[0].search_mode, SearchMode::Album);
        assert_eq!(entries[0].artist, "Boards of Canada");
        assert_eq!(entries[0].title, "Geogaddi");
        assert_eq!(entries[0].raw_title, "Boards of Canada - Geogaddi");

        assert_eq!(entries[1].source_id.as_str(), "Daft Punk - Discovery");
        assert_eq!(entries[1].artist, "Daft Punk");
        assert_eq!(entries[1].title, "Discovery");
        assert_eq!(entries[1].raw_title, "Daft Punk \u{2013} Discovery");
    }

    #[tokio::test]
    async fn fetch_with_parser_routes_only_unknown_malformed_track_lines_through_title_parser() {
        use std::collections::HashSet;
        use std::sync::Arc;

        use soulsync_core::app_db::AppDb;
        use soulsync_core::core_migrations;
        use soulsync_core::secrets::InMemorySecretStore;
        use soulsync_core::settings::SettingsStore;

        use crate::title_parser::{
            FakeAnthropicClient, ParsedTitle, TitleParseInput, TitleParserError,
        };
        use crate::EngineSettings;

        let db = Arc::new(AppDb::open_in_memory(&[core_migrations()]).expect("open db"));
        let settings =
            EngineSettings::new(SettingsStore::new(db), Arc::new(InMemorySecretStore::new()));
        settings
            .set_anthropic_api_key(Some("TEST_ANTHROPIC_TEXTFILE_95"))
            .expect("store key");

        let anthropic = Arc::new(FakeAnthropicClient::new());
        anthropic
            .set_response(
                TitleParseInput::textfile_line("01. Aphex Twin Xtal (Live)"),
                ParsedTitle::normalized("Aphex Twin", "Xtal", Some("Live".to_string())),
            )
            .expect("set malformed response");
        anthropic
            .set_input_error(
                TitleParseInput::textfile_line("Say It by Flume (Illenium Remix)"),
                TitleParserError::Transport("offline".to_string()),
            )
            .expect("set fallback error");

        let parser = TitleParser::new(settings, anthropic.clone());

        let known_by_id_line = "Already Known By Hash";
        let known_by_id = make_raw_line_source_id(known_by_id_line).expect("known id");
        let known_by_raw_id = SongId::new("tf:0123456789ab").expect("raw id");

        let mut ctx = FetchContext {
            known_ids: HashSet::from([known_by_id.clone()]),
            ..FetchContext::default()
        };
        ctx.known_raw_titles
            .insert("Already Known By Raw".to_string(), known_by_raw_id.clone());

        let content = "# tracks\n\
            Four Tet - Baby\n\
            Burial \u{2013} Archangel\n\
            Already Known By Raw\n\
            Already Known By Hash\n\
            01. Aphex Twin Xtal (Live)\n\
            01. Aphex Twin Xtal (Live)\n\
            Say It by Flume (Illenium Remix)\n";

        let entries = TextFileSource::new()
            .fetch_with_parser(content, SearchMode::Track, &ctx, &parser)
            .await
            .expect("fetch_with_parser succeeds even when Anthropic fails on one line");

        assert_eq!(entries.len(), 7);

        // Standard " - " and en-dash lines never invoke TitleParser.
        assert_eq!(entries[0].source_id.as_str(), "tf:3ba619889fb5");
        assert_eq!(entries[0].artist, "Four Tet");
        assert_eq!(entries[0].title, "Baby");
        assert_eq!(entries[1].source_id.as_str(), "tf:1cdd97e0c7b5");
        assert_eq!(entries[1].artist, "Burial");
        assert_eq!(entries[1].title, "Archangel");

        // Known raw title and known hash emit R2-B2 stubs with zero TitleParser calls.
        assert_eq!(entries[2].source_id, known_by_raw_id);
        assert_eq!(entries[2].artist, "");
        assert_eq!(entries[2].title, "");
        assert_eq!(entries[2].raw_title, "Already Known By Raw");

        assert_eq!(entries[3].source_id, known_by_id);
        assert_eq!(entries[3].artist, "");
        assert_eq!(entries[3].title, "");
        assert_eq!(entries[3].raw_title, known_by_id_line);

        // Unknown malformed line keeps stable raw-line tf: ID and uses TitleParser output.
        let expected_xtal_id =
            make_raw_line_source_id("01. Aphex Twin Xtal (Live)").expect("xtal id");
        assert_eq!(entries[4].source_id, expected_xtal_id);
        assert_eq!(entries[4].artist, "Aphex Twin");
        assert_eq!(entries[4].title, "Xtal");
        assert_eq!(entries[4].version.as_deref(), Some("Live"));
        assert_eq!(entries[4].raw_title, "01. Aphex Twin Xtal (Live)");

        // Duplicate malformed line in same textfile reuses parsed result with no second Anthropic call.
        assert_eq!(entries[5], entries[4]);

        // Anthropic transport error falls back to parse_heuristic so saving never fails on network.
        let expected_flume_id =
            make_raw_line_source_id("Say It by Flume (Illenium Remix)").expect("flume id");
        assert_eq!(entries[6].source_id, expected_flume_id);
        assert_eq!(entries[6].artist, "Flume");
        assert_eq!(entries[6].title, "Say It");
        assert_eq!(entries[6].version.as_deref(), Some("Illenium Remix"));

        // Exactly 2 Anthropic calls: one for Xtal, one for Say It (which fell back to heuristic).
        assert_eq!(anthropic.call_count().expect("anthropic calls"), 2);

        // Album mode ignores malformed lines and makes zero additional TitleParser calls.
        let albums = TextFileSource::new()
            .fetch_with_parser(
                "Boards of Canada - Geogaddi\nMalformed Album Line\n",
                SearchMode::Album,
                &FetchContext::default(),
                &parser,
            )
            .await
            .expect("album fetch_with_parser");
        assert_eq!(albums.len(), 1);
        assert_eq!(albums[0].source_id.as_str(), "Boards of Canada - Geogaddi");
        assert_eq!(anthropic.call_count().expect("anthropic calls"), 2);
    }

    #[tokio::test]
    async fn fetch_with_parser_trips_per_sync_breaker_across_failure_modes_and_resets_next_sync() {
        use std::sync::Arc;

        use soulsync_core::app_db::AppDb;
        use soulsync_core::core_migrations;
        use soulsync_core::secrets::InMemorySecretStore;
        use soulsync_core::settings::SettingsStore;
        use soulsync_test_support::capture_tracing_async;

        use crate::title_parser::{
            FakeAnthropicClient, ParsedTitle, TitleParseInput, TitleParserError,
        };
        use crate::EngineSettings;

        fn settings_with_key() -> EngineSettings {
            let db = Arc::new(AppDb::open_in_memory(&[core_migrations()]).expect("open db"));
            let settings =
                EngineSettings::new(SettingsStore::new(db), Arc::new(InMemorySecretStore::new()));
            settings
                .set_anthropic_api_key(Some("TEST_ANTHROPIC_M1_KEY"))
                .expect("store key");
            settings
        }

        let ten_lines: String = (1..=10)
            .map(|i| format!("Song {i} by Artist {i}"))
            .collect::<Vec<_>>()
            .join("\n");

        // 1. All calls fail with sync-wide errors -> exactly 1 Anthropic call per sync, 1 warning.
        let sync_wide_errors = vec![
            TitleParserError::Transport("connection refused".to_string()),
            TitleParserError::Unauthorized {
                request_id: Some("req_401".to_string()),
                message: "invalid x-api-key".to_string(),
            },
            TitleParserError::BillingOrSpendLimit {
                status: 429,
                error_code: Some("enforced_spend_limit_reached".to_string()),
                request_id: Some("req_spend".to_string()),
                message: "spend limit reached".to_string(),
            },
            TitleParserError::RateLimited {
                retry_after_secs: Some(60),
                request_id: Some("req_429".to_string()),
                message: "rate limited".to_string(),
            },
            TitleParserError::Overloaded {
                request_id: Some("req_529".to_string()),
                message: "overloaded".to_string(),
            },
            TitleParserError::ApiError {
                status: 500,
                error_type: Some("api_error".to_string()),
                request_id: Some("req_500".to_string()),
                message: "internal error".to_string(),
            },
        ];

        for (idx, err) in sync_wide_errors.into_iter().enumerate() {
            let anthropic = Arc::new(FakeAnthropicClient::new());
            anthropic.set_error(Some(err)).expect("set error");
            let parser = TitleParser::new(settings_with_key(), anthropic.clone());

            let (entries, events) = capture_tracing_async(async {
                TextFileSource::new()
                    .fetch_with_parser(
                        &ten_lines,
                        SearchMode::Track,
                        &FetchContext::default(),
                        &parser,
                    )
                    .await
                    .expect("sync falls back to heuristic")
            })
            .await;

            assert_eq!(entries.len(), 10, "all lines preserved on error case {idx}");
            assert_eq!(
                anthropic.call_count().expect("call count"),
                1,
                "sync-wide error case {idx} must stop after first failed call"
            );
            let warn_lines: Vec<&String> = events
                .iter()
                .filter(|line| line.starts_with("WARN "))
                .collect();
            assert_eq!(
                warn_lines.len(),
                1,
                "expected exactly 1 warning for tripped sync (case {idx}), got: {warn_lines:?}"
            );
            for line in &events {
                assert!(
                    !line.contains("TEST_ANTHROPIC_M1_KEY"),
                    "log leaked API key: {line}"
                );
            }
        }

        // 2. First 3 succeed, then failures start -> exactly 4 calls total; next sync tries again.
        let anthropic = Arc::new(FakeAnthropicClient::new());
        for i in 1..=3 {
            anthropic
                .set_response(
                    TitleParseInput::textfile_line(format!("Song {i} by Artist {i}")),
                    ParsedTitle::normalized(
                        format!("API Artist {i}"),
                        format!("API Song {i}"),
                        None,
                    ),
                )
                .expect("set ok response");
        }
        for i in 4..=10 {
            anthropic
                .set_input_error(
                    TitleParseInput::textfile_line(format!("Song {i} by Artist {i}")),
                    TitleParserError::Transport("network dropped mid-sync".to_string()),
                )
                .expect("set mid-sync failure");
        }
        let parser = TitleParser::new(settings_with_key(), anthropic.clone());
        let first_sync = TextFileSource::new()
            .fetch_with_parser(
                &ten_lines,
                SearchMode::Track,
                &FetchContext::default(),
                &parser,
            )
            .await
            .expect("first sync falls back after 4th line");
        assert_eq!(first_sync.len(), 10);
        assert_eq!(first_sync[0].artist, "API Artist 1");
        assert_eq!(first_sync[2].artist, "API Artist 3");
        assert_eq!(first_sync[3].artist, "Artist 4");
        assert_eq!(first_sync[9].artist, "Artist 10");
        assert_eq!(
            anthropic.call_count().expect("calls after first sync"),
            4,
            "first 3 succeed + 1 failure trips breaker = 4 calls"
        );

        // Next sync on the same TitleParser must try Anthropic again (state is per-sync, not global).
        anthropic
            .set_default_response(Some(ParsedTitle::normalized(
                "Recovered Artist",
                "Recovered Song",
                None,
            )))
            .expect("set recovered default");
        for i in 4..=10 {
            anthropic
                .set_response(
                    TitleParseInput::textfile_line(format!("Song {i} by Artist {i}")),
                    ParsedTitle::normalized(format!("Recovered {i}"), format!("Song {i}"), None),
                )
                .expect("set recovered response");
        }
        let next_sync = TextFileSource::new()
            .fetch_with_parser(
                "Song 4 by Artist 4\nSong 5 by Artist 5\n",
                SearchMode::Track,
                &FetchContext::default(),
                &parser,
            )
            .await
            .expect("next sync retries Anthropic");
        assert_eq!(next_sync[0].artist, "Recovered 4");
        assert_eq!(next_sync[1].artist, "Recovered 5");
        assert_eq!(anthropic.call_count().expect("calls after next sync"), 6);

        // 3. One bad title (refusal / malformed JSON) among good ones falls back alone without
        // tripping the breaker.
        let single_bad_client = Arc::new(FakeAnthropicClient::new());
        single_bad_client
            .set_default_response(Some(ParsedTitle::normalized(
                "Good Artist",
                "Good Song",
                None,
            )))
            .expect("set good default");
        single_bad_client
            .set_input_error(
                TitleParseInput::textfile_line("Song 2 by Artist 2"),
                TitleParserError::UnexpectedStopReason {
                    stop_reason: "refusal".to_string(),
                    request_id: Some("req_refusal".to_string()),
                },
            )
            .expect("set refusal");
        single_bad_client
            .set_input_error(
                TitleParseInput::textfile_line("Song 4 by Artist 4"),
                TitleParserError::InvalidResponse {
                    detail: "malformed JSON".to_string(),
                },
            )
            .expect("set malformed");
        let single_bad_parser = TitleParser::new(settings_with_key(), single_bad_client.clone());
        let five_lines: String = (1..=5)
            .map(|i| format!("Song {i} by Artist {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let mixed = TextFileSource::new()
            .fetch_with_parser(
                &five_lines,
                SearchMode::Track,
                &FetchContext::default(),
                &single_bad_parser,
            )
            .await
            .expect("single bad titles fall back alone");
        assert_eq!(mixed.len(), 5);
        assert_eq!(mixed[0].artist, "Good Artist");
        assert_eq!(mixed[1].artist, "Artist 2");
        assert_eq!(mixed[2].artist, "Good Artist");
        assert_eq!(mixed[3].artist, "Artist 4");
        assert_eq!(mixed[4].artist, "Good Artist");
        assert_eq!(
            single_bad_client.call_count().expect("all 5 titles called"),
            5
        );
    }

    /// Run one text file sync of 50 unformatted lines against a `FakeAnthropicClient` whose every
    /// call takes `delay` of Tokio's paused clock and then returns `outcome`. Returns the entries,
    /// the Anthropic call count, the elapsed virtual time and the number of WARN lines.
    async fn sync_fifty_lines_against_slow_fake(
        delay: std::time::Duration,
        outcome: Result<crate::title_parser::ParsedTitle, crate::title_parser::TitleParserError>,
    ) -> (Vec<SourceEntry>, usize, std::time::Duration, usize) {
        use std::sync::Arc;

        use soulsync_core::app_db::AppDb;
        use soulsync_core::core_migrations;
        use soulsync_core::secrets::InMemorySecretStore;
        use soulsync_core::settings::SettingsStore;
        use soulsync_test_support::capture_tracing_async;

        use crate::title_parser::FakeAnthropicClient;
        use crate::EngineSettings;

        let db = Arc::new(AppDb::open_in_memory(&[core_migrations()]).expect("open db"));
        let settings =
            EngineSettings::new(SettingsStore::new(db), Arc::new(InMemorySecretStore::new()));
        settings
            .set_anthropic_api_key(Some("TEST_ANTHROPIC_BUDGET_KEY"))
            .expect("store key");

        let client = Arc::new(FakeAnthropicClient::new());
        match outcome {
            Ok(parsed) => client.set_default_response(Some(parsed)),
            Err(err) => client.set_error(Some(err)),
        }
        .expect("program fake");
        client.set_call_delay(delay).expect("set delay");
        let parser = TitleParser::new(settings, client.clone());

        let fifty_lines: String = (1..=50)
            .map(|i| format!("Song {i} by Artist {i}"))
            .collect::<Vec<_>>()
            .join("\n");

        let started = tokio::time::Instant::now();
        let (entries, events) = capture_tracing_async(async {
            TextFileSource::new()
                .fetch_with_parser(
                    &fifty_lines,
                    SearchMode::Track,
                    &FetchContext::default(),
                    &parser,
                )
                .await
                .expect("sync falls back to heuristic")
        })
        .await;
        let elapsed = started.elapsed();
        for line in &events {
            assert!(
                !line.contains("TEST_ANTHROPIC_BUDGET_KEY"),
                "log leaked key: {line}"
            );
        }
        let warns = events.iter().filter(|l| l.starts_with("WARN ")).count();
        (
            entries,
            client.call_count().expect("call count"),
            elapsed,
            warns,
        )
    }

    #[tokio::test(start_paused = true)]
    async fn fast_anthropic_answers_are_not_charged_so_every_title_uses_anthropic() {
        use std::time::Duration;

        use crate::title_parser::ParsedTitle;

        let (entries, calls, elapsed, warns) = sync_fifty_lines_against_slow_fake(
            Duration::from_secs(4),
            Ok(ParsedTitle::normalized("API Artist", "API Song", None)),
        )
        .await;

        assert_eq!(entries.len(), 50);
        assert!(entries.iter().all(|e| e.artist == "API Artist"));
        assert_eq!(calls, 50);
        assert_eq!(elapsed, Duration::from_secs(200));
        assert_eq!(warns, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_anthropic_answers_use_up_the_wait_budget_and_cut_the_last_call() {
        use std::time::Duration;

        use crate::title_parser::ParsedTitle;

        // Each 8 s answer is charged 3 s. Three answers charge 9 s, and the fourth call is cut off
        // after the 6 s left: the sync waits 3 x 8 s + 6 s = 30 s = 15 s budget + 3 x 5 s allowance.
        let (entries, calls, elapsed, warns) = sync_fifty_lines_against_slow_fake(
            Duration::from_secs(8),
            Ok(ParsedTitle::normalized("API Artist", "API Song", None)),
        )
        .await;

        assert_eq!(entries.len(), 50);
        assert_eq!(calls, 4);
        assert_eq!(elapsed, Duration::from_secs(30));
        assert!(entries[..3].iter().all(|e| e.artist == "API Artist"));
        assert_eq!(entries[3].artist, "Artist 4");
        assert_eq!(entries[49].artist, "Artist 50");
        assert_eq!(warns, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn hanging_anthropic_is_cut_off_at_the_wait_budget_after_one_call() {
        use std::time::Duration;

        use crate::title_parser::ParsedTitle;

        let (entries, calls, elapsed, warns) = sync_fifty_lines_against_slow_fake(
            Duration::from_secs(600),
            Ok(ParsedTitle::normalized("Never", "Reached", None)),
        )
        .await;

        assert_eq!(entries.len(), 50);
        assert_eq!(calls, 1);
        assert_eq!(elapsed, Duration::from_secs(15));
        assert_eq!(entries[0].artist, "Artist 1");
        assert_eq!(warns, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn repeated_per_title_failures_are_charged_until_the_wait_budget_is_used_up() {
        use std::time::Duration;

        use crate::title_parser::TitleParserError;

        // A malformed answer falls back for its own title only, but each one takes 2 s and is
        // charged in full: seven charge 14 s, and the eighth is cut off after the 1 s left.
        let (entries, calls, elapsed, warns) = sync_fifty_lines_against_slow_fake(
            Duration::from_secs(2),
            Err(TitleParserError::InvalidResponse {
                detail: "malformed JSON".to_string(),
            }),
        )
        .await;

        assert_eq!(entries.len(), 50);
        assert!(entries.iter().all(|e| e.artist.starts_with("Artist ")));
        assert_eq!(calls, 8);
        assert_eq!(elapsed, Duration::from_secs(15));
        // Seven per-title warnings plus one for the used-up budget.
        assert_eq!(warns, 8);
    }
}
