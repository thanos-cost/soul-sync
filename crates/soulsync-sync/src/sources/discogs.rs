//! Discogs collection and wantlist source fetcher (`automator/sources/discogs.py`).
//!
//! Paginates collection folder 0 or wantlist via [`DiscogsClient`], ports `_is_item_unavailable`
//! and `_clean_discogs_artist`, returns [`SourceError::MissingCredentials`] when `discogs_token`
//! is unset, and emits `dc:<id>` album entries for every valid release so multi-source memberships
//! stay intact.

use std::collections::HashSet;
use std::sync::Arc;

use tracing::{info, warn};

use crate::discogs::{DiscogsClient, DiscogsError, DiscogsReleaseItem};
use crate::settings::EngineSettings;
use crate::songs::{SearchMode, SongId, SourceType};

use super::types::{DiscogsListType, FetchContext, SourceEntry, SourceError};

const UNAVAILABLE_STATUSES: &[&str] = &[
    "deleted",
    "draft",
    "rejected",
    "unavailable",
    "locked",
    "private",
    "removed",
];

const UNAVAILABLE_TITLES: &[&str] = &[
    "[deleted]",
    "[unavailable]",
    "[locked]",
    "[removed]",
    "[private]",
];

/// Hard safety ceiling on Discogs pages fetched in one sync so a misbehaving server claiming a
/// huge `pagination.pages` count cannot loop forever.
const MAX_DISCOGS_PAGES: u32 = 1_000;

/// Source fetcher for Discogs collections and wantlists.
#[derive(Clone)]
pub struct DiscogsSource {
    settings: EngineSettings,
    client: Arc<dyn DiscogsClient>,
}

impl DiscogsSource {
    /// Construct a [`DiscogsSource`] reading `discogs_token` from `settings` at fetch time.
    pub fn new(settings: EngineSettings, client: Arc<dyn DiscogsClient>) -> Self {
        Self { settings, client }
    }

    /// Strip Discogs numeric disambiguation suffixes such as `" (2)"` or `" (25)"` from an artist
    /// name, matching `automator/sources/discogs.py:25-27` (`re.sub(r"\s+\(\d+\)$", "", name)`).
    pub fn clean_discogs_artist(name: &str) -> String {
        let Some(before_close) = name.strip_suffix(')') else {
            return name.to_string();
        };
        let before_digits = before_close.trim_end_matches(|c: char| c.is_ascii_digit());
        if before_digits.len() == before_close.len() {
            return name.to_string();
        }
        let Some(before_open) = before_digits.strip_suffix('(') else {
            return name.to_string();
        };
        let cleaned = before_open.trim_end_matches(char::is_whitespace);
        if cleaned.len() == before_open.len() {
            return name.to_string();
        }
        cleaned.to_string()
    }

    /// Return `true` when `item` represents a deleted, locked, unavailable, draft, rejected,
    /// private, removed, or blank-titled Discogs release (`automator/sources/discogs.py:30-41`).
    pub fn is_item_unavailable(item: &DiscogsReleaseItem) -> bool {
        if item.unavailable == Some(true)
            || item.locked == Some(true)
            || is_status_unavailable(item.status.as_deref())
        {
            return true;
        }

        let Some(info) = item.basic_information.as_ref() else {
            return true;
        };

        if info.unavailable == Some(true)
            || info.locked == Some(true)
            || is_status_unavailable(info.status.as_deref())
        {
            return true;
        }

        let title = info.title.as_deref().unwrap_or("").trim().to_lowercase();
        title.is_empty() || UNAVAILABLE_TITLES.contains(&title.as_str())
    }

    /// Fetch all accessible releases for `(username, list_type)` across all pages.
    ///
    /// Always emits every valid release (even when already present in `_ctx.known_ids`) so
    /// multi-source `source_songs` memberships are recorded.
    pub async fn fetch(
        &self,
        username: &str,
        list_type: DiscogsListType,
        _ctx: &FetchContext,
    ) -> Result<Vec<SourceEntry>, SourceError> {
        let username = username.trim();
        if username.is_empty() {
            return Err(SourceError::Validation(vec![
                "Discogs username must not be empty".to_string(),
            ]));
        }

        let token =
            self.settings
                .discogs_token()?
                .ok_or_else(|| SourceError::MissingCredentials {
                    provider: "Discogs",
                    detail: "Discogs personal access token is not configured in Settings"
                        .to_string(),
                })?;

        let mut entries = Vec::new();
        let mut skipped: usize = 0;
        let mut seen_reported_pages: HashSet<u32> = HashSet::new();
        let mut seen_page_fingerprints: HashSet<Vec<PageItemFingerprint>> = HashSet::new();
        let mut requested_page: u32 = 1;

        loop {
            let page = match list_type {
                DiscogsListType::Collection => {
                    self.client
                        .get_collection_releases_page(&token, username, requested_page)
                        .await?
                }
                DiscogsListType::Wantlist => {
                    self.client
                        .get_wantlist_releases_page(&token, username, requested_page)
                        .await?
                }
            };

            let repeated_reported_page =
                page.pagination.page > 0 && !seen_reported_pages.insert(page.pagination.page);
            if (requested_page > 1 && page.pagination.page < requested_page)
                || repeated_reported_page
            {
                warn!(
                    username,
                    list_type = %list_type,
                    requested_page,
                    reported_page = page.pagination.page,
                    reported_pages = page.pagination.pages,
                    "stopping Discogs pagination because reported page number did not advance"
                );
                break;
            }

            if page.items.is_empty() && page.malformed_items == 0 {
                if requested_page < page.pagination.pages {
                    warn!(
                        username,
                        list_type = %list_type,
                        requested_page,
                        reported_pages = page.pagination.pages,
                        "stopping Discogs pagination after receiving an empty page before reported end"
                    );
                }
                break;
            }

            if !page.items.is_empty() {
                let fingerprint = page_fingerprint(&page.items);
                if !seen_page_fingerprints.insert(fingerprint) {
                    warn!(
                        username,
                        list_type = %list_type,
                        requested_page,
                        "stopping Discogs pagination because page items repeated a previous page"
                    );
                    break;
                }
            }

            skipped = skipped.saturating_add(page.malformed_items);

            for item in &page.items {
                if Self::is_item_unavailable(item) {
                    skipped = skipped.saturating_add(1);
                    continue;
                }
                let Some(info) = item.basic_information.as_ref() else {
                    skipped = skipped.saturating_add(1);
                    continue;
                };
                let Some(release_id) = info
                    .id
                    .filter(|&id| id > 0)
                    .or_else(|| item.id.filter(|&id| id > 0))
                else {
                    skipped = skipped.saturating_add(1);
                    continue;
                };
                let title = info.title.as_deref().unwrap_or("").trim().to_string();
                if title.is_empty() {
                    skipped = skipped.saturating_add(1);
                    continue;
                }
                let Ok(source_id) = SongId::new(format!("dc:{release_id}")) else {
                    skipped = skipped.saturating_add(1);
                    continue;
                };

                let artist = info
                    .artists
                    .iter()
                    .filter(|a| !a.name.trim().is_empty())
                    .map(|a| Self::clean_discogs_artist(&a.name))
                    .filter(|cleaned| !cleaned.trim().is_empty())
                    .collect::<Vec<_>>()
                    .join(", ");
                let raw_title = if artist.is_empty() {
                    title.clone()
                } else {
                    format!("{artist} - {title}")
                };

                entries.push(SourceEntry {
                    source_id,
                    source_type: SourceType::Discogs,
                    search_mode: SearchMode::Album,
                    raw_title,
                    artist,
                    title,
                    version: None,
                });
            }

            if requested_page >= page.pagination.pages
                || page.pagination.page >= page.pagination.pages
            {
                break;
            }
            if requested_page >= MAX_DISCOGS_PAGES {
                return Err(SourceError::Discogs(DiscogsError::InvalidResponse {
                    detail: format!(
                        "Discogs pagination exceeded maximum page limit ({MAX_DISCOGS_PAGES})"
                    ),
                }));
            }
            requested_page = requested_page.saturating_add(1);
        }

        if skipped > 0 {
            info!(
                username,
                list_type = %list_type,
                skipped,
                "skipped unavailable, locked, or malformed Discogs items"
            );
        }

        Ok(entries)
    }
}

fn is_status_unavailable(status: Option<&str>) -> bool {
    let Some(raw) = status else {
        return false;
    };
    let normalized = raw.trim().to_lowercase();
    !normalized.is_empty() && UNAVAILABLE_STATUSES.contains(&normalized.as_str())
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct PageItemFingerprint {
    outer_id: Option<u64>,
    info_id: Option<u64>,
    title: Option<String>,
}

fn page_fingerprint(items: &[DiscogsReleaseItem]) -> Vec<PageItemFingerprint> {
    items
        .iter()
        .map(|item| PageItemFingerprint {
            outer_id: item.id,
            info_id: item.basic_information.as_ref().and_then(|bi| bi.id),
            title: item
                .basic_information
                .as_ref()
                .and_then(|bi| bi.title.clone()),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use soulsync_core::app_db::AppDb;
    use soulsync_core::core_migrations;
    use soulsync_core::secrets::InMemorySecretStore;
    use soulsync_core::settings::SettingsStore;

    use super::*;
    use crate::discogs::{
        DiscogsArtist, DiscogsBasicInformation, DiscogsPagination, DiscogsReleasePage,
        FakeDiscogsClient,
    };
    use crate::songs::{SearchMode, SongId, SourceType};

    fn make_settings(token: Option<&str>) -> EngineSettings {
        let db = Arc::new(AppDb::open_in_memory(&[core_migrations()]).expect("open in-memory db"));
        let settings_store = SettingsStore::new(db);
        let secrets = Arc::new(InMemorySecretStore::new());
        let engine_settings = EngineSettings::new(settings_store, secrets);
        if let Some(raw) = token {
            engine_settings
                .set_discogs_token(Some(raw))
                .expect("store test discogs token");
        }
        engine_settings
    }

    fn valid_item(id: u64, title: &str, artists: &[&str]) -> DiscogsReleaseItem {
        DiscogsReleaseItem {
            id: Some(id),
            status: None,
            unavailable: None,
            locked: None,
            basic_information: Some(DiscogsBasicInformation {
                id: Some(id),
                title: Some(title.to_string()),
                artists: artists
                    .iter()
                    .map(|name| DiscogsArtist {
                        name: (*name).to_string(),
                    })
                    .collect(),
                status: Some("Accepted".to_string()),
                unavailable: None,
                locked: None,
            }),
        }
    }

    #[test]
    fn clean_discogs_artist_matches_python_rules() {
        let cases = [
            ("Aphex Twin (2)", "Aphex Twin"),
            ("Example Producer (25)", "Example Producer"),
            ("Dr. Know   (104)", "Dr. Know"),
            (" (2)", ""),
            ("Aphex Twin (2) (3)", "Aphex Twin (2)"),
            // automator/sources/discogs.py:25-27 only strips `\s+\(\d+\)$` and preserves `*`.
            ("Boards of Canada*", "Boards of Canada*"),
            ("Artist (2)*", "Artist (2)*"),
            ("Artist(2)", "Artist(2)"),
            ("Artist (Live)", "Artist (Live)"),
            ("Artist ()", "Artist ()"),
            ("Daft Punk", "Daft Punk"),
            ("", ""),
        ];

        for (input, expected) in cases {
            assert_eq!(
                DiscogsSource::clean_discogs_artist(input),
                expected,
                "clean_discogs_artist({input:?})"
            );
        }
    }

    #[test]
    fn is_item_unavailable_covers_all_python_filter_cases() {
        let base = valid_item(101, "Selected Ambient Works 85-92", &["Aphex Twin (2)"]);
        assert!(!DiscogsSource::is_item_unavailable(&base));

        // Explicit false on unconfirmed keys stays available.
        let mut explicit_false = base.clone();
        explicit_false.unavailable = Some(false);
        explicit_false.locked = Some(false);
        if let Some(ref mut info) = explicit_false.basic_information {
            info.unavailable = Some(false);
            info.locked = Some(false);
        }
        assert!(!DiscogsSource::is_item_unavailable(&explicit_false));

        // Outer boolean flags.
        let mut outer_unavail = base.clone();
        outer_unavail.unavailable = Some(true);
        assert!(DiscogsSource::is_item_unavailable(&outer_unavail));

        let mut outer_locked = base.clone();
        outer_locked.locked = Some(true);
        assert!(DiscogsSource::is_item_unavailable(&outer_locked));

        // Inner basic_information boolean flags.
        let mut inner_unavail = base.clone();
        inner_unavail
            .basic_information
            .as_mut()
            .expect("info")
            .unavailable = Some(true);
        assert!(DiscogsSource::is_item_unavailable(&inner_unavail));

        let mut inner_locked = base.clone();
        inner_locked
            .basic_information
            .as_mut()
            .expect("info")
            .locked = Some(true);
        assert!(DiscogsSource::is_item_unavailable(&inner_locked));

        // All 7 disallowed statuses on both outer item and basic_information (trimmed, case-folded).
        for status in [
            "Deleted",
            "  draft ",
            "REJECTED",
            "unavailable",
            "Locked",
            "PRIVATE",
            "removed",
        ] {
            let mut outer_status = base.clone();
            outer_status.status = Some(status.to_string());
            assert!(
                DiscogsSource::is_item_unavailable(&outer_status),
                "outer status {status:?} must be unavailable"
            );

            let mut inner_status = base.clone();
            inner_status
                .basic_information
                .as_mut()
                .expect("info")
                .status = Some(status.to_string());
            assert!(
                DiscogsSource::is_item_unavailable(&inner_status),
                "inner status {status:?} must be unavailable"
            );
        }

        // Missing basic_information or blank/placeholder titles.
        let missing_info = DiscogsReleaseItem {
            id: Some(105),
            basic_information: None,
            ..Default::default()
        };
        assert!(DiscogsSource::is_item_unavailable(&missing_info));

        for bad_title in [
            None,
            Some(""),
            Some("   "),
            Some("[Deleted]"),
            Some(" [UNAVAILABLE] "),
            Some("[locked]"),
            Some("[Removed]"),
            Some("[PRIVATE]"),
        ] {
            let mut item = base.clone();
            item.basic_information.as_mut().expect("info").title = bad_title.map(ToOwned::to_owned);
            assert!(
                DiscogsSource::is_item_unavailable(&item),
                "title {bad_title:?} must be unavailable"
            );
        }
    }

    #[tokio::test]
    async fn fetch_requires_username_and_discogs_token() {
        let fake = Arc::new(FakeDiscogsClient::new());
        let no_token_source = DiscogsSource::new(make_settings(None), fake.clone());

        assert!(matches!(
            no_token_source
                .fetch("   ", DiscogsListType::Collection, &FetchContext::default())
                .await,
            Err(SourceError::Validation(_))
        ));
        assert!(matches!(
            no_token_source
                .fetch(
                    "crate_digger",
                    DiscogsListType::Collection,
                    &FetchContext::default()
                )
                .await,
            Err(SourceError::MissingCredentials {
                provider: "Discogs",
                ..
            })
        ));
        assert_eq!(fake.page_call_count().expect("page calls"), 0);
    }

    #[tokio::test]
    async fn fetch_paginates_filters_cleans_artists_and_emits_known_ids() {
        let fake = Arc::new(FakeDiscogsClient::new());
        let settings = make_settings(Some("TEST_DISCOGS_TOKEN_93"));

        // Page 1: valid multi-artist release (already in known_ids), deleted release, locked release.
        let mut deleted = valid_item(102, "Ghost Release", &["Someone"]);
        deleted.status = Some("Deleted".to_string());
        let mut locked = valid_item(103, "Locked Release", &["Locked"]);
        locked.locked = Some(true);
        let placeholder = valid_item(104, "[Deleted]", &["Unknown"]);

        fake.set_collection_page(
            "crate_digger",
            1,
            DiscogsReleasePage {
                pagination: DiscogsPagination {
                    page: 1,
                    pages: 2,
                    per_page: 100,
                    items: 6,
                },
                items: vec![
                    valid_item(
                        101,
                        "Selected Ambient Works 85-92",
                        &["Aphex Twin (2)", "Collaborator (14)"],
                    ),
                    deleted,
                    locked,
                    placeholder,
                ],
                malformed_items: 1,
            },
        )
        .expect("set page 1");

        // Page 2: release with empty artists (raw_title == title) and fallback to outer item.id,
        // plus release missing both IDs (skipped).
        let mut fallback_id_no_artist = valid_item(201, "White Label EP", &[]);
        fallback_id_no_artist
            .basic_information
            .as_mut()
            .expect("info")
            .id = None;
        let mut no_id = valid_item(202, "Missing ID Release", &["Someone"]);
        no_id.id = None;
        no_id.basic_information.as_mut().expect("info").id = None;

        fake.set_collection_page(
            "crate_digger",
            2,
            DiscogsReleasePage {
                pagination: DiscogsPagination {
                    page: 2,
                    pages: 2,
                    per_page: 100,
                    items: 6,
                },
                items: vec![fallback_id_no_artist, no_id],
                malformed_items: 0,
            },
        )
        .expect("set page 2");

        let source = DiscogsSource::new(settings, fake.clone());
        let ctx = FetchContext {
            known_ids: HashSet::from([SongId::new("dc:101").expect("song id")]),
            known_raw_titles: Default::default(),
        };

        let entries = source
            .fetch(" crate_digger ", DiscogsListType::Collection, &ctx)
            .await
            .expect("fetch collection");

        assert_eq!(fake.page_call_count().expect("page calls"), 2);
        assert_eq!(entries.len(), 2);

        assert_eq!(entries[0].source_id.as_str(), "dc:101");
        assert_eq!(entries[0].source_type, SourceType::Discogs);
        assert_eq!(entries[0].search_mode, SearchMode::Album);
        assert_eq!(entries[0].artist, "Aphex Twin, Collaborator");
        assert_eq!(entries[0].title, "Selected Ambient Works 85-92");
        assert_eq!(
            entries[0].raw_title,
            "Aphex Twin, Collaborator - Selected Ambient Works 85-92"
        );
        assert_eq!(entries[0].version, None);

        assert_eq!(entries[1].source_id.as_str(), "dc:201");
        assert_eq!(entries[1].artist, "");
        assert_eq!(entries[1].title, "White Label EP");
        assert_eq!(entries[1].raw_title, "White Label EP");
        assert_eq!(entries[1].version, None);
    }

    #[tokio::test]
    async fn fetch_wantlist_and_pagination_guards_always_terminate() {
        // Case 1: pages == 0 terminates after page 1.
        let fake_empty = Arc::new(FakeDiscogsClient::new());
        fake_empty
            .set_wantlist_page(
                "empty_user",
                1,
                DiscogsReleasePage {
                    pagination: DiscogsPagination {
                        page: 1,
                        pages: 0,
                        per_page: 100,
                        items: 0,
                    },
                    items: vec![],
                    malformed_items: 0,
                },
            )
            .expect("set empty page");
        let source = DiscogsSource::new(make_settings(Some("tok")), fake_empty.clone());
        let entries = source
            .fetch(
                "empty_user",
                DiscogsListType::Wantlist,
                &FetchContext::default(),
            )
            .await
            .expect("empty wantlist");
        assert!(entries.is_empty());
        assert_eq!(fake_empty.page_call_count().expect("calls"), 1);

        // Case 2: wrong `pages` count where page 2 returns empty items terminates cleanly.
        let fake_overcounted = Arc::new(FakeDiscogsClient::new());
        fake_overcounted
            .set_wantlist_page(
                "over_user",
                1,
                DiscogsReleasePage {
                    pagination: DiscogsPagination {
                        page: 1,
                        pages: 50,
                        per_page: 100,
                        items: 1,
                    },
                    items: vec![valid_item(301, "Wantlist Album", &["Sample Duo (3)"])],
                    malformed_items: 0,
                },
            )
            .expect("set page 1");
        fake_overcounted
            .set_wantlist_page(
                "over_user",
                2,
                DiscogsReleasePage {
                    pagination: DiscogsPagination {
                        page: 2,
                        pages: 50,
                        per_page: 100,
                        items: 1,
                    },
                    items: vec![],
                    malformed_items: 0,
                },
            )
            .expect("set page 2");
        let source = DiscogsSource::new(make_settings(Some("tok")), fake_overcounted.clone());
        let entries = source
            .fetch(
                "over_user",
                DiscogsListType::Wantlist,
                &FetchContext::default(),
            )
            .await
            .expect("overcounted wantlist");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].source_id.as_str(), "dc:301");
        assert_eq!(entries[0].artist, "Sample Duo");
        assert_eq!(fake_overcounted.page_call_count().expect("calls"), 2);

        // Case 3: server repeats `pagination.page == 1` when page 2 is requested.
        let fake_stalled_page = Arc::new(FakeDiscogsClient::new());
        let repeated_page = DiscogsReleasePage {
            pagination: DiscogsPagination {
                page: 1,
                pages: 10,
                per_page: 100,
                items: 10,
            },
            items: vec![valid_item(401, "Looping LP", &["Artist"])],
            malformed_items: 0,
        };
        fake_stalled_page
            .set_collection_page("stall_user", 1, repeated_page.clone())
            .expect("set page 1");
        fake_stalled_page
            .set_collection_page("stall_user", 2, repeated_page)
            .expect("set page 2");
        let source = DiscogsSource::new(make_settings(Some("tok")), fake_stalled_page.clone());
        let entries = source
            .fetch(
                "stall_user",
                DiscogsListType::Collection,
                &FetchContext::default(),
            )
            .await
            .expect("stalled page terminates");
        assert_eq!(entries.len(), 1);
        assert_eq!(fake_stalled_page.page_call_count().expect("calls"), 2);

        // Case 4: server bumps `pagination.page` to 2 with huge `pages` but repeats page 1 items.
        let fake_duplicate_items = Arc::new(FakeDiscogsClient::new());
        let item = valid_item(501, "Duplicate Page LP", &["Artist"]);
        fake_duplicate_items
            .set_collection_page(
                "dup_user",
                1,
                DiscogsReleasePage {
                    pagination: DiscogsPagination {
                        page: 1,
                        pages: 999,
                        per_page: 100,
                        items: 999,
                    },
                    items: vec![item.clone()],
                    malformed_items: 0,
                },
            )
            .expect("set page 1");
        fake_duplicate_items
            .set_collection_page(
                "dup_user",
                2,
                DiscogsReleasePage {
                    pagination: DiscogsPagination {
                        page: 2,
                        pages: 999,
                        per_page: 100,
                        items: 999,
                    },
                    items: vec![item],
                    malformed_items: 0,
                },
            )
            .expect("set page 2");
        let source = DiscogsSource::new(make_settings(Some("tok")), fake_duplicate_items.clone());
        let entries = source
            .fetch(
                "dup_user",
                DiscogsListType::Collection,
                &FetchContext::default(),
            )
            .await
            .expect("duplicate items terminate");
        assert_eq!(entries.len(), 1);
        assert_eq!(fake_duplicate_items.page_call_count().expect("calls"), 2);

        // Case 5: an intermediate page of only malformed entries still advances to page 3.
        let fake_malformed_mid = Arc::new(FakeDiscogsClient::new());
        fake_malformed_mid
            .set_collection_page(
                "mid_user",
                1,
                DiscogsReleasePage {
                    pagination: DiscogsPagination {
                        page: 1,
                        pages: 3,
                        per_page: 100,
                        items: 3,
                    },
                    items: vec![valid_item(601, "First LP", &["Artist A"])],
                    malformed_items: 0,
                },
            )
            .expect("set page 1");
        fake_malformed_mid
            .set_collection_page(
                "mid_user",
                2,
                DiscogsReleasePage {
                    pagination: DiscogsPagination {
                        page: 2,
                        pages: 3,
                        per_page: 100,
                        items: 3,
                    },
                    items: vec![],
                    malformed_items: 2,
                },
            )
            .expect("set page 2");
        fake_malformed_mid
            .set_collection_page(
                "mid_user",
                3,
                DiscogsReleasePage {
                    pagination: DiscogsPagination {
                        page: 3,
                        pages: 3,
                        per_page: 100,
                        items: 3,
                    },
                    items: vec![valid_item(603, "Third LP", &["Artist C"])],
                    malformed_items: 0,
                },
            )
            .expect("set page 3");
        let source = DiscogsSource::new(make_settings(Some("tok")), fake_malformed_mid.clone());
        let entries = source
            .fetch(
                "mid_user",
                DiscogsListType::Collection,
                &FetchContext::default(),
            )
            .await
            .expect("intermediate malformed page continues");
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].source_id.as_str(), "dc:601");
        assert_eq!(entries[1].source_id.as_str(), "dc:603");
        assert_eq!(fake_malformed_mid.page_call_count().expect("calls"), 3);
    }

    #[tokio::test]
    async fn pagination_stops_on_repeated_high_page_and_enforces_hard_page_ceiling() {
        use std::sync::atomic::{AtomicU32, Ordering};

        use soulsync_core::secrets::SecretValue;

        use crate::discogs::{DiscogsFuture, DiscogsReleaseDetails};

        // Case A: server always reports `page: 5, pages: 10` with distinct items per request.
        struct RepeatedHighPageClient {
            calls: AtomicU32,
        }

        impl DiscogsClient for RepeatedHighPageClient {
            fn get_collection_releases_page<'a>(
                &'a self,
                _token: &'a SecretValue,
                _username: &'a str,
                _page: u32,
            ) -> DiscogsFuture<'a, DiscogsReleasePage> {
                Box::pin(async move {
                    let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
                    Ok(DiscogsReleasePage {
                        pagination: DiscogsPagination {
                            page: 5,
                            pages: 10,
                            per_page: 100,
                            items: 1000,
                        },
                        items: vec![valid_item(u64::from(n), &format!("Album {n}"), &["Artist"])],
                        malformed_items: 0,
                    })
                })
            }

            fn get_wantlist_releases_page<'a>(
                &'a self,
                _token: &'a SecretValue,
                _username: &'a str,
                _page: u32,
            ) -> DiscogsFuture<'a, DiscogsReleasePage> {
                Box::pin(async {
                    Err(DiscogsError::NotFound {
                        message: "unused".to_string(),
                    })
                })
            }

            fn get_release<'a>(
                &'a self,
                _token: &'a SecretValue,
                _release_id: &'a str,
            ) -> DiscogsFuture<'a, DiscogsReleaseDetails> {
                Box::pin(async {
                    Err(DiscogsError::NotFound {
                        message: "unused".to_string(),
                    })
                })
            }
        }

        let repeated_client = Arc::new(RepeatedHighPageClient {
            calls: AtomicU32::new(0),
        });
        let source = DiscogsSource::new(make_settings(Some("tok")), repeated_client.clone());
        let entries = source
            .fetch(
                "high_page_user",
                DiscogsListType::Collection,
                &FetchContext::default(),
            )
            .await
            .expect("repeated high page terminates");
        assert_eq!(entries.len(), 1);
        assert_eq!(repeated_client.calls.load(Ordering::SeqCst), 2);

        // Case B: pathological server claims `pages: 100_000` with unique items per page ->
        // hard page ceiling returns InvalidResponse instead of looping forever.
        struct EndlessPagesClient {
            calls: AtomicU32,
        }

        impl DiscogsClient for EndlessPagesClient {
            fn get_collection_releases_page<'a>(
                &'a self,
                _token: &'a SecretValue,
                _username: &'a str,
                page: u32,
            ) -> DiscogsFuture<'a, DiscogsReleasePage> {
                Box::pin(async move {
                    self.calls.fetch_add(1, Ordering::SeqCst);
                    Ok(DiscogsReleasePage {
                        pagination: DiscogsPagination {
                            page,
                            pages: 100_000,
                            per_page: 100,
                            items: 10_000_000,
                        },
                        items: vec![valid_item(
                            u64::from(page),
                            &format!("Endless Album {page}"),
                            &["Artist"],
                        )],
                        malformed_items: 0,
                    })
                })
            }

            fn get_wantlist_releases_page<'a>(
                &'a self,
                _token: &'a SecretValue,
                _username: &'a str,
                _page: u32,
            ) -> DiscogsFuture<'a, DiscogsReleasePage> {
                Box::pin(async {
                    Err(DiscogsError::NotFound {
                        message: "unused".to_string(),
                    })
                })
            }

            fn get_release<'a>(
                &'a self,
                _token: &'a SecretValue,
                _release_id: &'a str,
            ) -> DiscogsFuture<'a, DiscogsReleaseDetails> {
                Box::pin(async {
                    Err(DiscogsError::NotFound {
                        message: "unused".to_string(),
                    })
                })
            }
        }

        let endless_client = Arc::new(EndlessPagesClient {
            calls: AtomicU32::new(0),
        });
        let source = DiscogsSource::new(make_settings(Some("tok")), endless_client.clone());
        let err = source
            .fetch(
                "endless_user",
                DiscogsListType::Collection,
                &FetchContext::default(),
            )
            .await
            .expect_err("hard page ceiling must stop runaway pagination");
        assert!(matches!(
            err,
            SourceError::Discogs(DiscogsError::InvalidResponse { .. })
        ));
        assert_eq!(
            endless_client.calls.load(Ordering::SeqCst),
            MAX_DISCOGS_PAGES
        );
    }
}
