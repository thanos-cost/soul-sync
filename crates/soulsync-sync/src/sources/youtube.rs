//! YouTube playlist source fetcher (`automator/sources/youtube.py`, Branch B).
//!
//! # Branch B enrichment contract
//!
//! - Validate non-empty `playlist_url` and normalize `?list=<id>` URLs verbatim to
//!   `https://www.youtube.com/playlist?list=<id>` (`automator/youtube.py:21-28`), passing URLs
//!   without `list=` through unchanged.
//! - Fetch flat playlist entries via [`YtDlpRunner::fetch_flat_playlist`] and filter out
//!   `[Private video]`, `[Deleted video]` (case-insensitive), or blank ID/title.
//! - Skip already-known IDs before parsing or enrichment (R2-B2): emit stub [`SourceEntry`] rows
//!   (`source_id`, `SourceType::Youtube`, `SearchMode::Track`, `raw_title`, empty `artist` and
//!   `title`, `version: None`) so `SongStore::add_songs` records multi-playlist memberships
//!   without re-calling [`TitleParser`] or oEmbed.
//! - Parse unknown entries via [`TitleParser::parse`] (`TitleParseInput::YoutubeTitle`).
//! - Run two-pass `enrich_incomplete` for entries where `ParsedTitle::is_incomplete()` holds:
//!   query YouTube oEmbed (`OEmbedClient::fetch_oembed(OEmbedProvider::Youtube, watch_url)`) to
//!   obtain `author_name` and re-parse with `TitleParseInput::YoutubeTitleWithContext` (empty
//!   description per Branch B). Log a warning and degrade cleanly on any single-video oEmbed
//!   failure without aborting the playlist sync.

use std::collections::HashMap;
use std::sync::Arc;

use tracing::{info, warn};
use url::Url;

use crate::songs::{SearchMode, SongId, SourceType};
use crate::title_parser::{ParsedTitle, TitleParseInput, TitleParser};
use crate::yt_dlp::YtDlpRunner;

use super::probe::{OEmbedClient, OEmbedProvider};
use super::types::{FetchContext, SourceEntry, SourceError};

const UNAVAILABLE_VIDEO_TITLES: &[&str] = &["[private video]", "[deleted video]"];

fn extract_list_query_param(trimmed_url: &str) -> Option<String> {
    if let Ok(parsed) = Url::parse(trimmed_url) {
        return parsed
            .query_pairs()
            .find(|(k, v)| k == "list" && !v.is_empty())
            .map(|(_, v)| v.into_owned());
    }

    let (_, after_q) = trimmed_url.split_once('?')?;
    let query = after_q.split('#').next().unwrap_or(after_q);
    url::form_urlencoded::parse(query.as_bytes())
        .find(|(k, v)| k == "list" && !v.is_empty())
        .map(|(_, v)| v.into_owned())
}

fn build_youtube_playlist_url(list_id: &str) -> String {
    if let Ok(mut url) = Url::parse("https://www.youtube.com/playlist") {
        url.query_pairs_mut().append_pair("list", list_id);
        return url.to_string();
    }
    format!("https://www.youtube.com/playlist?list={list_id}")
}

fn build_youtube_watch_url(video_id: &str) -> String {
    if let Ok(mut url) = Url::parse("https://www.youtube.com/watch") {
        url.query_pairs_mut().append_pair("v", video_id);
        return url.to_string();
    }
    format!("https://www.youtube.com/watch?v={video_id}")
}

fn should_adopt_enriched(original: &ParsedTitle, enriched: &ParsedTitle) -> bool {
    if !enriched.is_incomplete() {
        return true;
    }
    (original.artist.is_empty() && !enriched.artist.is_empty())
        || (original.title.is_empty() && !enriched.title.is_empty())
}

enum PlaylistSlot {
    KnownStub {
        source_id: SongId,
        raw_title: String,
    },
    ParsedNew {
        unique_idx: usize,
        raw_title: String,
    },
}

struct PendingNewVideo {
    source_id: SongId,
    raw_title: String,
    parsed: ParsedTitle,
}

/// Source fetcher for YouTube playlists combining [`YtDlpRunner`], [`TitleParser`], and Branch B
/// YouTube oEmbed enrichment ([`OEmbedClient`]).
#[derive(Clone)]
pub struct YoutubeSource {
    yt_dlp: Arc<dyn YtDlpRunner>,
    title_parser: TitleParser,
    oembed: Arc<dyn OEmbedClient>,
}

impl YoutubeSource {
    /// Construct a [`YoutubeSource`] over [`YtDlpRunner`], [`TitleParser`], and [`OEmbedClient`].
    pub fn new(
        yt_dlp: Arc<dyn YtDlpRunner>,
        title_parser: TitleParser,
        oembed: Arc<dyn OEmbedClient>,
    ) -> Self {
        Self {
            yt_dlp,
            title_parser,
            oembed,
        }
    }

    /// Normalize any YouTube URL containing a `?list=<id>` query parameter to
    /// `https://www.youtube.com/playlist?list=<id>`, matching `automator/youtube.py:21-28`.
    ///
    /// URLs without a non-empty `list=` query parameter (including bare playlist IDs) are returned
    /// trimmed and unchanged.
    pub fn normalize_playlist_url(url: &str) -> String {
        let trimmed = url.trim();
        match extract_list_query_param(trimmed) {
            Some(list_id) => build_youtube_playlist_url(&list_id),
            None => trimmed.to_string(),
        }
    }

    /// Return `true` when `title` is absent, blank, `[Private video]`, or `[Deleted video]`
    /// (case-insensitive), matching `automator/youtube.py:11-18`.
    pub fn is_unavailable_video_title(title: Option<&str>) -> bool {
        let Some(raw) = title else {
            return true;
        };
        let normalized = raw.trim().to_lowercase();
        normalized.is_empty() || UNAVAILABLE_VIDEO_TITLES.contains(&normalized.as_str())
    }

    /// Fetch and parse entries for `playlist_url`, emitting R2-B2 stubs for `ctx.known_ids`.
    ///
    /// Holds no database lock across `yt-dlp`, `TitleParser`, or oEmbed I/O (`CODING_STANDARDS.md`
    /// rule 3).
    pub async fn fetch(
        &self,
        playlist_url: &str,
        ctx: &FetchContext,
    ) -> Result<Vec<SourceEntry>, SourceError> {
        let trimmed = playlist_url.trim();
        if trimmed.is_empty() {
            return Err(SourceError::Validation(vec![
                "Playlist URL is required for YouTube sources.".to_string(),
            ]));
        }

        let normalized_url = Self::normalize_playlist_url(trimmed);
        let raw_entries = self.yt_dlp.fetch_flat_playlist(&normalized_url).await?;
        if raw_entries.is_empty() {
            return Ok(Vec::new());
        }

        let mut slots = Vec::with_capacity(raw_entries.len());
        let mut unique_new: Vec<PendingNewVideo> = Vec::new();
        let mut new_index_by_id: HashMap<SongId, usize> = HashMap::new();
        let mut skipped_unavailable: usize = 0;
        let mut known_count: usize = 0;

        for raw in raw_entries {
            let trimmed_id = raw.id.trim();
            if trimmed_id.is_empty() || trimmed_id.contains('\0') {
                skipped_unavailable = skipped_unavailable.saturating_add(1);
                continue;
            }
            if Self::is_unavailable_video_title(raw.title.as_deref()) {
                skipped_unavailable = skipped_unavailable.saturating_add(1);
                continue;
            }
            let Ok(source_id) = SongId::new(trimmed_id) else {
                skipped_unavailable = skipped_unavailable.saturating_add(1);
                continue;
            };
            let raw_title = raw.title.as_deref().unwrap_or("").trim().to_string();

            if ctx.known_ids.contains(&source_id) {
                known_count = known_count.saturating_add(1);
                slots.push(PlaylistSlot::KnownStub {
                    source_id,
                    raw_title,
                });
                continue;
            }

            if let Some(&unique_idx) = new_index_by_id.get(&source_id) {
                slots.push(PlaylistSlot::ParsedNew {
                    unique_idx,
                    raw_title,
                });
                continue;
            }

            let unique_idx = unique_new.len();
            new_index_by_id.insert(source_id.clone(), unique_idx);
            unique_new.push(PendingNewVideo {
                source_id,
                raw_title: raw_title.clone(),
                parsed: ParsedTitle::default(),
            });
            slots.push(PlaylistSlot::ParsedNew {
                unique_idx,
                raw_title,
            });
        }

        if skipped_unavailable > 0 {
            info!(
                skipped_unavailable,
                "filtered unavailable, private, or deleted YouTube playlist entries"
            );
        }

        if slots.is_empty() {
            return Ok(Vec::new());
        }

        if known_count > 0 {
            info!(
                known_count,
                new_count = unique_new.len(),
                "reusing known YouTube songs without title parsing"
            );
        }

        let mut parse_session = self.title_parser.begin_sync();

        // Pass 1: parse each unique unknown video title.
        for item in &mut unique_new {
            let input = TitleParseInput::youtube_title(&item.raw_title);
            item.parsed = parse_session.parse(&input).await?;
        }

        // Pass 2 (Branch B): enrich entries still missing artist or title using YouTube oEmbed
        // author_name and an empty description, degrading cleanly on per-video failures.
        let mut enriched_count: usize = 0;
        for item in &mut unique_new {
            if !item.parsed.is_incomplete() {
                continue;
            }
            // Without an Anthropic call the context parse is the heuristic again, so an oEmbed
            // answer cannot change the result.
            if !parse_session.will_call_anthropic()? {
                break;
            }

            let watch_url = build_youtube_watch_url(item.source_id.as_str());
            let metadata = match self
                .oembed
                .fetch_oembed(OEmbedProvider::Youtube, &watch_url)
                .await
            {
                Ok(meta) => meta,
                Err(err) => {
                    warn!(
                        video_id = %item.source_id,
                        error = %err,
                        "YouTube oEmbed enrichment failed; keeping first-pass title parse"
                    );
                    continue;
                }
            };

            let Some(channel_name) = metadata
                .author_name
                .as_deref()
                .map(str::trim)
                .filter(|name| !name.is_empty())
            else {
                warn!(
                    video_id = %item.source_id,
                    "YouTube oEmbed returned no author_name; skipping context re-parse"
                );
                continue;
            };

            let ctx_input =
                TitleParseInput::youtube_title_with_context(&item.raw_title, channel_name, "");
            match parse_session.parse(&ctx_input).await {
                Ok(enriched) => {
                    if should_adopt_enriched(&item.parsed, &enriched) {
                        item.parsed = enriched;
                        enriched_count = enriched_count.saturating_add(1);
                    }
                }
                Err(err) => {
                    warn!(
                        video_id = %item.source_id,
                        error = %err,
                        "YouTube context title re-parse failed; keeping first-pass title parse"
                    );
                }
            }
        }

        if enriched_count > 0 {
            info!(
                enriched_count,
                "completed Branch B YouTube oEmbed enrichment"
            );
        }

        let mut entries = Vec::with_capacity(slots.len());
        for slot in slots {
            match slot {
                PlaylistSlot::KnownStub {
                    source_id,
                    raw_title,
                } => {
                    entries.push(SourceEntry {
                        source_id,
                        source_type: SourceType::Youtube,
                        search_mode: SearchMode::Track,
                        raw_title,
                        artist: String::new(),
                        title: String::new(),
                        version: None,
                    });
                }
                PlaylistSlot::ParsedNew {
                    unique_idx,
                    raw_title,
                } => {
                    if let Some(item) = unique_new.get(unique_idx) {
                        entries.push(SourceEntry {
                            source_id: item.source_id.clone(),
                            source_type: SourceType::Youtube,
                            search_mode: SearchMode::Track,
                            raw_title,
                            artist: item.parsed.artist.clone(),
                            title: item.parsed.title.clone(),
                            version: item.parsed.version.clone(),
                        });
                    }
                }
            }
        }

        Ok(entries)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::path::PathBuf;

    use soulsync_core::app_db::AppDb;
    use soulsync_core::core_migrations;
    use soulsync_core::secrets::InMemorySecretStore;
    use soulsync_core::settings::SettingsStore;

    use crate::songs::{SearchMode, SongId, SourceType};
    use crate::sources::probe::{FakeOEmbedClient, OEmbedMetadata, OEmbedProvider, ProbeError};
    use crate::title_parser::{
        FakeAnthropicClient, ParsedTitle, TitleParseInput, TitleParserError,
    };
    use crate::yt_dlp::{FakeYtDlpRunner, FlatPlaylistEntry, YtDlpError};
    use crate::EngineSettings;

    use super::*;

    fn test_settings(anthropic_key: Option<&str>) -> EngineSettings {
        let db = Arc::new(AppDb::open_in_memory(&[core_migrations()]).expect("open db"));
        let settings = SettingsStore::new(db);
        let secrets = Arc::new(InMemorySecretStore::new());
        let engine_settings = EngineSettings::new(settings, secrets);
        if let Some(key) = anthropic_key {
            engine_settings
                .set_anthropic_api_key(Some(key))
                .expect("store anthropic key");
        }
        engine_settings
    }

    #[test]
    fn normalize_playlist_url_matches_python_and_never_invents_bare_id_parsing() {
        let cases = [
            (
                "https://www.youtube.com/playlist?list=PLzH6n4zXuckpfMu_4Ff8E7Z1behQks5ba",
                "https://www.youtube.com/playlist?list=PLzH6n4zXuckpfMu_4Ff8E7Z1behQks5ba",
            ),
            (
                "https://www.youtube.com/watch?v=NxYEzbbpk-4&list=PLzH6n4zXuckpfMu_4Ff8E7Z1behQks5ba&index=3",
                "https://www.youtube.com/playlist?list=PLzH6n4zXuckpfMu_4Ff8E7Z1behQks5ba",
            ),
            (
                "  https://music.youtube.com/playlist?list=PLmusic_95&si=share  ",
                "https://www.youtube.com/playlist?list=PLmusic_95",
            ),
            (
                "https://m.youtube.com/watch?v=abc123&list=PLmobile95",
                "https://www.youtube.com/playlist?list=PLmobile95",
            ),
            (
                "https://youtu.be/abc123?list=PLshort95",
                "https://www.youtube.com/playlist?list=PLshort95",
            ),
            (
                "https://www.youtube.com/watch?v=abc&list=PLfirst&list=PLsecond",
                "https://www.youtube.com/playlist?list=PLfirst",
            ),
            // Pass-through cases: missing list=, empty list=, or bare playlist ID.
            (
                "https://www.youtube.com/@examplechannel/videos",
                "https://www.youtube.com/@examplechannel/videos",
            ),
            (
                "https://www.youtube.com/playlist?list=",
                "https://www.youtube.com/playlist?list=",
            ),
            ("PLbarePlaylistId95", "PLbarePlaylistId95"),
        ];

        for (input, expected) in cases {
            assert_eq!(
                YoutubeSource::normalize_playlist_url(input),
                expected,
                "normalize_playlist_url({input:?})"
            );
        }
    }

    #[test]
    fn is_unavailable_video_title_filters_private_deleted_and_blank() {
        for unavailable in [
            None,
            Some(""),
            Some("   "),
            Some("[Private video]"),
            Some("[private video]"),
            Some("  [PRIVATE VIDEO]  "),
            Some("[Deleted video]"),
            Some("[deleted video]"),
            Some("\t[DELETED VIDEO]\n"),
        ] {
            assert!(
                YoutubeSource::is_unavailable_video_title(unavailable),
                "expected unavailable for {unavailable:?}"
            );
        }

        for available in [
            Some("Move D - Silica"),
            Some("Back Around"),
            Some("[Private] Song Title"),
            Some("Deleted Scenes - Artist"),
        ] {
            assert!(
                !YoutubeSource::is_unavailable_video_title(available),
                "expected available for {available:?}"
            );
        }
    }

    #[tokio::test]
    async fn fetch_validates_url_and_propagates_yt_dlp_missing_as_typed_error() {
        let yt_dlp = Arc::new(FakeYtDlpRunner::new());
        let anthropic = Arc::new(FakeAnthropicClient::new());
        let oembed = Arc::new(FakeOEmbedClient::new());
        let parser = TitleParser::new(test_settings(None), anthropic.clone());
        let source = YoutubeSource::new(yt_dlp.clone(), parser, oembed.clone());

        assert!(matches!(
            source.fetch("   ", &FetchContext::default()).await,
            Err(SourceError::Validation(_))
        ));
        assert!(yt_dlp.recorded_urls().expect("urls").is_empty());

        let missing_path = PathBuf::from("/tmp/data/yt-dlp/active/yt-dlp_macos");
        yt_dlp
            .set_error(Some(YtDlpError::Missing {
                path: missing_path.clone(),
            }))
            .expect("set missing error");

        let err = source
            .fetch(
                "https://www.youtube.com/watch?v=x&list=PLmissing",
                &FetchContext::default(),
            )
            .await
            .expect_err("missing yt-dlp must error rather than return empty");
        assert!(matches!(
            err,
            SourceError::YtDlp(YtDlpError::Missing { path }) if path == missing_path
        ));
        assert_eq!(
            yt_dlp.recorded_urls().expect("urls"),
            vec!["https://www.youtube.com/playlist?list=PLmissing".to_string()]
        );
        assert_eq!(anthropic.call_count().expect("anthropic calls"), 0);
        assert!(oembed.recorded_calls().expect("oembed calls").is_empty());
    }

    #[tokio::test]
    async fn fetch_filters_unavailable_emits_known_stubs_and_never_reparse_known_or_duplicate_ids()
    {
        let yt_dlp = Arc::new(FakeYtDlpRunner::new());
        let anthropic = Arc::new(FakeAnthropicClient::new());
        let oembed = Arc::new(FakeOEmbedClient::new());
        let settings = test_settings(Some("TEST_ANTHROPIC_KEY_YT_95"));
        let parser = TitleParser::new(settings, anthropic.clone());

        let normalized = "https://www.youtube.com/playlist?list=PLfilter95";
        yt_dlp
            .set_playlist_entries(
                normalized,
                vec![
                    FlatPlaylistEntry::new("vid_known", Some("Move D - Silica".to_string())),
                    FlatPlaylistEntry::new("vid_priv", Some("[Private video]".to_string())),
                    FlatPlaylistEntry::new("vid_del", Some("[deleted video]".to_string())),
                    FlatPlaylistEntry::new("vid_no_title", None),
                    FlatPlaylistEntry::new("vid_blank_title", Some("   ".to_string())),
                    FlatPlaylistEntry::new("   ", Some("Blank Id - Track".to_string())),
                    FlatPlaylistEntry::new(
                        "vid_new",
                        Some("Flume - Say It (Illenium Remix) [Official Audio]".to_string()),
                    ),
                    // Duplicate of vid_new within the same playlist must not double-bill Anthropic.
                    FlatPlaylistEntry::new(
                        "vid_new",
                        Some("Flume - Say It (Illenium Remix) [Official Audio]".to_string()),
                    ),
                ],
            )
            .expect("register playlist");

        anthropic
            .set_response(
                TitleParseInput::youtube_title("Flume - Say It (Illenium Remix) [Official Audio]"),
                ParsedTitle::normalized("Flume", "Say It", Some("Illenium Remix".to_string())),
            )
            .expect("program anthropic");

        let source = YoutubeSource::new(yt_dlp.clone(), parser, oembed.clone());
        let ctx = FetchContext {
            known_ids: HashSet::from([SongId::new("vid_known").expect("song id")]),
            ..FetchContext::default()
        };

        let entries = source
            .fetch(
                "https://www.youtube.com/watch?v=vid_known&list=PLfilter95&index=1",
                &ctx,
            )
            .await
            .expect("youtube fetch succeeds");

        assert_eq!(yt_dlp.recorded_urls().expect("urls"), vec![normalized]);
        assert_eq!(entries.len(), 3);

        // Known video emits an R2-B2 stub with empty artist/title and zero parser/oEmbed calls.
        assert_eq!(entries[0].source_id.as_str(), "vid_known");
        assert_eq!(entries[0].source_type, SourceType::Youtube);
        assert_eq!(entries[0].search_mode, SearchMode::Track);
        assert_eq!(entries[0].raw_title, "Move D - Silica");
        assert_eq!(entries[0].artist, "");
        assert_eq!(entries[0].title, "");
        assert_eq!(entries[0].version, None);

        // New video parsed once via Anthropic.
        assert_eq!(entries[1].source_id.as_str(), "vid_new");
        assert_eq!(entries[1].source_type, SourceType::Youtube);
        assert_eq!(entries[1].search_mode, SearchMode::Track);
        assert_eq!(entries[1].artist, "Flume");
        assert_eq!(entries[1].title, "Say It");
        assert_eq!(entries[1].version.as_deref(), Some("Illenium Remix"));

        // Duplicate within the same playlist reuses the parsed result without a second call.
        assert_eq!(entries[2], entries[1]);

        assert_eq!(anthropic.call_count().expect("anthropic calls"), 1);
        assert!(oembed.recorded_calls().expect("oembed calls").is_empty());
    }

    #[tokio::test]
    async fn fetch_runs_branch_b_oembed_enrichment_and_degrades_gracefully_on_failures() {
        let yt_dlp = Arc::new(FakeYtDlpRunner::new());
        let anthropic = Arc::new(FakeAnthropicClient::new());
        let oembed = Arc::new(FakeOEmbedClient::new());
        let settings = test_settings(Some("TEST_ANTHROPIC_KEY_ENRICH_95"));
        let parser = TitleParser::new(settings, anthropic.clone());

        let playlist = "https://www.youtube.com/playlist?list=PLenrich95";
        yt_dlp
            .set_playlist_entries(
                playlist,
                vec![
                    FlatPlaylistEntry::new("vid_complete", Some("Burial - Archangel".to_string())),
                    FlatPlaylistEntry::new("vid_topic", Some("Back Around".to_string())),
                    FlatPlaylistEntry::new("vid_oembed_err", Some("Mystery Dub".to_string())),
                    FlatPlaylistEntry::new("vid_no_author", Some("No Author Cut".to_string())),
                    FlatPlaylistEntry::new(
                        "vid_pass2_fail",
                        Some("Night Session (Live)".to_string()),
                    ),
                ],
            )
            .expect("register playlist");

        // Pass 1 responses
        anthropic
            .set_response(
                TitleParseInput::youtube_title("Burial - Archangel"),
                ParsedTitle::normalized("Burial", "Archangel", None),
            )
            .expect("set complete");
        anthropic
            .set_response(
                TitleParseInput::youtube_title("Back Around"),
                ParsedTitle::normalized("", "Back Around", None),
            )
            .expect("set topic pass 1");
        anthropic
            .set_response(
                TitleParseInput::youtube_title("Mystery Dub"),
                ParsedTitle::normalized("", "Mystery Dub", None),
            )
            .expect("set oembed err pass 1");
        anthropic
            .set_response(
                TitleParseInput::youtube_title("No Author Cut"),
                ParsedTitle::normalized("", "No Author Cut", None),
            )
            .expect("set no author pass 1");
        anthropic
            .set_response(
                TitleParseInput::youtube_title("Night Session (Live)"),
                ParsedTitle::normalized("", "Night Session", Some("Live".to_string())),
            )
            .expect("set pass2 fail pass 1");

        // Branch B oEmbed responses
        oembed
            .set_response(
                OEmbedProvider::Youtube,
                "https://www.youtube.com/watch?v=vid_topic",
                Ok(OEmbedMetadata {
                    title: Some("Back Around".to_string()),
                    author_name: Some("half\u{00b7}alive - Topic".to_string()),
                }),
            )
            .expect("set topic oembed");
        oembed
            .set_response(
                OEmbedProvider::Youtube,
                "https://www.youtube.com/watch?v=vid_oembed_err",
                Err(ProbeError::UpstreamHttp {
                    status: 401,
                    detail: "unauthorized".to_string(),
                }),
            )
            .expect("set err oembed");
        oembed
            .set_response(
                OEmbedProvider::Youtube,
                "https://www.youtube.com/watch?v=vid_no_author",
                Ok(OEmbedMetadata {
                    title: Some("No Author Cut".to_string()),
                    author_name: Some("   ".to_string()),
                }),
            )
            .expect("set blank author oembed");
        oembed
            .set_response(
                OEmbedProvider::Youtube,
                "https://www.youtube.com/watch?v=vid_pass2_fail",
                Ok(OEmbedMetadata {
                    title: Some("Night Session (Live)".to_string()),
                    author_name: Some("Club Archive".to_string()),
                }),
            )
            .expect("set pass2 fail oembed");

        // Pass 2 context responses (Branch B always sends empty description "").
        anthropic
            .set_response(
                TitleParseInput::youtube_title_with_context(
                    "Back Around",
                    "half\u{00b7}alive - Topic",
                    "",
                ),
                ParsedTitle::normalized("half\u{00b7}alive", "Back Around", None),
            )
            .expect("set topic pass 2");
        // Simulate Anthropic transient failure on pass 2: TitleParser falls back to heuristic
        // which returns unsplit ("", "Night Session (Live)", None); YoutubeSource must keep
        // the richer pass 1 result ("", "Night Session", Some("Live")) instead of regressing it.
        anthropic
            .set_input_error(
                TitleParseInput::youtube_title_with_context(
                    "Night Session (Live)",
                    "Club Archive",
                    "",
                ),
                TitleParserError::Transport("timeout".to_string()),
            )
            .expect("set pass 2 error");

        let source = YoutubeSource::new(yt_dlp, parser, oembed.clone());
        let entries = source
            .fetch(playlist, &FetchContext::default())
            .await
            .expect("enrichment failures must not abort playlist");

        assert_eq!(entries.len(), 5);

        assert_eq!(entries[0].artist, "Burial");
        assert_eq!(entries[0].title, "Archangel");

        // Enriched from Topic channel via Branch B oEmbed.
        assert_eq!(entries[1].source_id.as_str(), "vid_topic");
        assert_eq!(entries[1].artist, "half\u{00b7}alive");
        assert_eq!(entries[1].title, "Back Around");

        // oEmbed 401 degraded cleanly, keeping pass 1 parse.
        assert_eq!(entries[2].source_id.as_str(), "vid_oembed_err");
        assert_eq!(entries[2].artist, "");
        assert_eq!(entries[2].title, "Mystery Dub");

        // Blank author_name skipped redundant pass 2 Anthropic call.
        assert_eq!(entries[3].source_id.as_str(), "vid_no_author");
        assert_eq!(entries[3].artist, "");
        assert_eq!(entries[3].title, "No Author Cut");

        // Failed pass 2 did not overwrite pass 1's version qualifier.
        assert_eq!(entries[4].source_id.as_str(), "vid_pass2_fail");
        assert_eq!(entries[4].artist, "");
        assert_eq!(entries[4].title, "Night Session");
        assert_eq!(entries[4].version.as_deref(), Some("Live"));

        // Exact billed Anthropic call count: 5 pass-1 calls + 2 pass-2 calls (vid_topic, vid_pass2_fail).
        // vid_complete did not enrich; vid_oembed_err and vid_no_author did not waste pass-2 calls.
        assert_eq!(anthropic.call_count().expect("anthropic calls"), 7);

        // oEmbed called only for the 4 incomplete videos, never for vid_complete.
        assert_eq!(
            oembed.recorded_calls().expect("oembed calls"),
            vec![
                (
                    OEmbedProvider::Youtube,
                    "https://www.youtube.com/watch?v=vid_topic".to_string()
                ),
                (
                    OEmbedProvider::Youtube,
                    "https://www.youtube.com/watch?v=vid_oembed_err".to_string()
                ),
                (
                    OEmbedProvider::Youtube,
                    "https://www.youtube.com/watch?v=vid_no_author".to_string()
                ),
                (
                    OEmbedProvider::Youtube,
                    "https://www.youtube.com/watch?v=vid_pass2_fail".to_string()
                ),
            ]
        );
    }

    #[tokio::test]
    async fn fetch_trips_per_sync_anthropic_breaker_across_pass1_and_pass2_and_resets_next_sync() {
        let yt_dlp = Arc::new(FakeYtDlpRunner::new());
        let anthropic = Arc::new(FakeAnthropicClient::new());
        let oembed = Arc::new(FakeOEmbedClient::new());
        let settings = test_settings(Some("TEST_ANTHROPIC_YT_M1"));
        let parser = TitleParser::new(settings, anthropic.clone());

        let playlist = "https://www.youtube.com/playlist?list=PLbreaker_m1";
        yt_dlp
            .set_playlist_entries(
                playlist,
                vec![
                    FlatPlaylistEntry::new("vid_1", Some("Incomplete Track One".to_string())),
                    FlatPlaylistEntry::new("vid_2", Some("Incomplete Track Two".to_string())),
                    FlatPlaylistEntry::new("vid_3", Some("Burial - Archangel".to_string())),
                ],
            )
            .expect("register playlist");

        // Sync 1: Anthropic returns 401 on the first Pass 1 title.
        // Remaining Pass 1 titles AND Pass 2 must make zero Anthropic calls and zero oEmbed calls.
        anthropic
            .set_error(Some(TitleParserError::Unauthorized {
                request_id: Some("req_401".to_string()),
                message: "invalid x-api-key".to_string(),
            }))
            .expect("set 401");

        let source = YoutubeSource::new(yt_dlp.clone(), parser.clone(), oembed.clone());
        let sync1 = source
            .fetch(playlist, &FetchContext::default())
            .await
            .expect("sync 1 falls back to heuristic");
        assert_eq!(sync1.len(), 3);
        assert_eq!(sync1[2].artist, "Burial");
        assert_eq!(sync1[2].title, "Archangel");
        assert_eq!(anthropic.call_count().expect("sync 1 calls"), 1);
        assert!(
            oembed.recorded_calls().expect("oembed calls").is_empty(),
            "pass 2 must skip oEmbed once Anthropic breaker tripped in pass 1"
        );

        // Sync 2: Pass 1 succeeds (leaving vid_1 and vid_2 incomplete), then Pass 2 fails with
        // Transport on vid_1 -> vid_2 must not call oEmbed or Anthropic.
        anthropic.set_error(None).expect("clear global error");
        anthropic
            .set_response(
                TitleParseInput::youtube_title("Incomplete Track One"),
                ParsedTitle::normalized("", "Incomplete Track One", None),
            )
            .expect("pass1 vid1");
        anthropic
            .set_response(
                TitleParseInput::youtube_title("Incomplete Track Two"),
                ParsedTitle::normalized("", "Incomplete Track Two", None),
            )
            .expect("pass1 vid2");
        anthropic
            .set_response(
                TitleParseInput::youtube_title("Burial - Archangel"),
                ParsedTitle::normalized("Burial", "Archangel", None),
            )
            .expect("pass1 vid3");
        oembed
            .set_response(
                OEmbedProvider::Youtube,
                "https://www.youtube.com/watch?v=vid_1",
                Ok(OEmbedMetadata {
                    title: Some("Incomplete Track One".to_string()),
                    author_name: Some("Channel One".to_string()),
                }),
            )
            .expect("oembed vid1");
        oembed
            .set_response(
                OEmbedProvider::Youtube,
                "https://www.youtube.com/watch?v=vid_2",
                Ok(OEmbedMetadata {
                    title: Some("Incomplete Track Two".to_string()),
                    author_name: Some("Channel Two".to_string()),
                }),
            )
            .expect("oembed vid2");
        anthropic
            .set_input_error(
                TitleParseInput::youtube_title_with_context(
                    "Incomplete Track One",
                    "Channel One",
                    "",
                ),
                TitleParserError::Transport("timeout in pass 2".to_string()),
            )
            .expect("pass2 vid1 fail");

        let sync2 = source
            .fetch(playlist, &FetchContext::default())
            .await
            .expect("sync 2 retries Anthropic after sync 1");
        assert_eq!(sync2.len(), 3);
        // Sync 1 made 1 call; Sync 2 made 3 pass-1 calls + 1 failed pass-2 call = 5 total.
        assert_eq!(anthropic.call_count().expect("sync 2 calls"), 5);
        assert_eq!(
            oembed.recorded_calls().expect("oembed calls after sync 2"),
            vec![(
                OEmbedProvider::Youtube,
                "https://www.youtube.com/watch?v=vid_1".to_string()
            )]
        );
    }

    #[tokio::test]
    async fn fetch_without_anthropic_key_makes_no_oembed_request_for_incomplete_titles() {
        let yt_dlp = Arc::new(FakeYtDlpRunner::new());
        let anthropic = Arc::new(FakeAnthropicClient::new());
        let oembed = Arc::new(FakeOEmbedClient::new());
        let parser = TitleParser::new(test_settings(None), anthropic.clone());

        let playlist = "https://www.youtube.com/playlist?list=PLnokey";
        yt_dlp
            .set_playlist_entries(
                playlist,
                vec![
                    FlatPlaylistEntry::new("vid_1", Some("Untidy Title One".to_string())),
                    FlatPlaylistEntry::new("vid_2", Some("Untidy Title Two".to_string())),
                    FlatPlaylistEntry::new("vid_3", Some("Burial - Archangel".to_string())),
                ],
            )
            .expect("register playlist");
        oembed
            .set_response(
                OEmbedProvider::Youtube,
                "https://www.youtube.com/watch?v=vid_1",
                Ok(OEmbedMetadata {
                    title: Some("Untidy Title One".to_string()),
                    author_name: Some("Channel One".to_string()),
                }),
            )
            .expect("oembed vid1");

        let source = YoutubeSource::new(yt_dlp, parser, oembed.clone());
        let entries = source
            .fetch(playlist, &FetchContext::default())
            .await
            .expect("heuristic sync");

        assert_eq!(entries.len(), 3);
        assert_eq!(entries[2].artist, "Burial");
        assert_eq!(anthropic.call_count().expect("anthropic calls"), 0);
        assert!(
            oembed.recorded_calls().expect("oembed calls").is_empty(),
            "an oEmbed answer cannot change a heuristic parse"
        );
    }
}
