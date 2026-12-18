//! Album folder search, directory scoring, peer browsing, and folder selection
//! (`automator/album_search.py`).

use std::cmp::Reverse;
use std::collections::HashSet;
use std::error::Error;
use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::pacing;
use crate::slskd::{
    join_slskd_path, BrowseDirectory, BrowseResponse, PeerUsername, RemoteDirectory, RemotePath,
    SearchGate, SearchOptions, SearchResponse, Slskd, SlskdError, BROWSE_TIMEOUT,
};

use super::quality::{extract_extension, extract_words, AUDIO_EXTENSIONS};

/// Maximum number of top peers browsed during one album search: pacing row 6,
/// [`pacing::MAX_ALBUM_BROWSES`].
pub const MAX_PEERS_TO_BROWSE: usize = pacing::MAX_ALBUM_BROWSES;

/// Search timeout passed to slskd for album peer discovery: pacing row 7,
/// [`pacing::ALBUM_SEARCH_TIMEOUT`].
pub const ALBUM_SEARCH_TIMEOUT: Duration = pacing::ALBUM_SEARCH_TIMEOUT;

/// Default upper bound on audio files in one candidate album folder (`60`).
pub const MAX_ALBUM_AUDIO_FILES: usize = 60;

const STOP_WORDS: &[&str] = &[
    "a",
    "an",
    "the",
    "of",
    "in",
    "on",
    "at",
    "to",
    "for",
    "by",
    "is",
    "it",
    "its",
    "s",
    "and",
    "or",
    "not",
    "no",
    "with",
    "from",
    "as",
    "but",
    "be",
    "was",
    "are",
    "has",
    "had",
    "have",
    "my",
    "your",
    "all",
    "lp",
    "cd",
    "pt",
    "part",
    "feat",
    "ft",
    "deluxe",
    "remaster",
    "remastered",
    "edition",
];

/// Result of scoring one remote directory path against a target artist and album.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirectoryScore {
    pub artist_matched: bool,
    pub album_score: usize,
}

/// One normalized audio file inside a candidate album directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlbumAudioFile {
    pub filename: RemotePath,
    pub size: u64,
    /// Dotless lowercase audio extension (for example `"flac"` or `"mp3"`).
    pub extension: String,
}

/// One matching directory found inside a peer's browse response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatchedAlbumDirectory {
    pub directory: RemoteDirectory,
    pub files: Vec<AlbumAudioFile>,
    pub has_flac: bool,
    pub score: DirectoryScore,
}

/// Peer-scoped album folder candidate passed into [`select_best_folder`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerAlbumFolderCandidate {
    pub username: PeerUsername,
    pub folder: MatchedAlbumDirectory,
}

/// Winning peer album folder returned by [`select_best_folder`] and [`run_album_search`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectedAlbumFolder {
    pub username: PeerUsername,
    pub directory: RemoteDirectory,
    pub files: Vec<AlbumAudioFile>,
    pub has_flac: bool,
}

/// Options controlling [`run_album_search`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AlbumSearchOptions {
    pub excluded_peers: HashSet<PeerUsername>,
    pub expected_tracks: Option<usize>,
}

/// Typed errors returned by async search strategy operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SearchStrategyError {
    /// Underlying slskd port failure (including [`SlskdError::Unavailable`] and
    /// [`SlskdError::Cancelled`], never swallowed as an empty result).
    Slskd(SlskdError),
}

impl From<SlskdError> for SearchStrategyError {
    fn from(source: SlskdError) -> Self {
        Self::Slskd(source)
    }
}

impl fmt::Display for SearchStrategyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Slskd(source) => write!(f, "search strategy slskd error: {source}"),
        }
    }
}

impl Error for SearchStrategyError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Slskd(source) => Some(source),
        }
    }
}

fn max_files_limit(expected_tracks: Option<usize>) -> usize {
    match expected_tracks {
        Some(count) if count > 0 => MAX_ALBUM_AUDIO_FILES.max(count.saturating_mul(2)),
        _ => MAX_ALBUM_AUDIO_FILES,
    }
}

fn normalized_word_set(text: &str) -> HashSet<String> {
    extract_words(text).into_iter().collect()
}

fn meaningful_words(text: &str) -> HashSet<String> {
    extract_words(text)
        .into_iter()
        .filter(|word| !STOP_WORDS.contains(&word.as_str()))
        .collect()
}

fn extract_audio_files(directory: &BrowseDirectory) -> Vec<AlbumAudioFile> {
    let dir_name = directory.name.as_str();
    let mut audio_files = Vec::new();
    for file in &directory.files {
        let raw_filename = file.filename.as_str();
        if raw_filename.is_empty() {
            continue;
        }
        let ext = extract_extension(raw_filename, &file.extension);
        if !AUDIO_EXTENSIONS.contains(&ext.as_str()) {
            continue;
        }
        let full_path = join_slskd_path(dir_name, raw_filename);
        let Ok(filename) = RemotePath::new(full_path) else {
            continue;
        };
        audio_files.push(AlbumAudioFile {
            filename,
            size: file.size,
            extension: ext.trim_start_matches('.').to_string(),
        });
    }
    audio_files
}

/// Build a Soulseek album search query from an `"Artist - Album"` string.
pub fn build_album_query(title: &str) -> String {
    match title.split_once(" - ") {
        Some((left, right)) => format!("{left} {right}"),
        None => title.to_string(),
    }
}

/// Score a remote directory path against a target artist and album name.
pub fn score_directory(dir_name: &str, artist: &str, album: &str) -> DirectoryScore {
    let path_words = normalized_word_set(dir_name);
    let artist_words = meaningful_words(artist);
    let artist_matched = artist_words.is_empty() || artist_words.is_subset(&path_words);

    let leaf = dir_name
        .rsplit_once('\\')
        .map_or(dir_name, |(_, tail)| tail);
    let leaf_words = meaningful_words(leaf);
    let album_words = meaningful_words(album);
    let album_score = if album_words.is_empty() {
        0
    } else {
        leaf_words.intersection(&album_words).count()
    };

    DirectoryScore {
        artist_matched,
        album_score,
    }
}

/// Filter a peer's [`BrowseResponse`] to matching audio-only folders within the file-count cap,
/// normalizing every file path with [`crate::slskd::join_slskd_path`].
pub fn find_matching_folders(
    browse: &BrowseResponse,
    artist: &str,
    album: &str,
    expected_tracks: Option<usize>,
) -> Vec<MatchedAlbumDirectory> {
    let album_words = meaningful_words(album);
    let min_score = if album_words.is_empty() {
        1
    } else {
        album_words.len().min(2)
    };
    let max_files = max_files_limit(expected_tracks);

    let mut candidates = Vec::new();
    for directory in &browse.directories {
        let score = score_directory(directory.name.as_str(), artist, album);
        if !score.artist_matched || score.album_score < min_score {
            continue;
        }

        let files = extract_audio_files(directory);
        let audio_count = files.len();
        if audio_count == 0 {
            continue;
        }
        if audio_count > max_files {
            tracing::info!(
                directory = %directory.name,
                audio_count,
                max_files,
                "rejecting mega-folder exceeding album audio file cap"
            );
            continue;
        }

        let has_flac = files.iter().any(|file| file.extension == "flac");
        candidates.push(MatchedAlbumDirectory {
            directory: directory.name.clone(),
            files,
            has_flac,
            score,
        });
    }

    candidates.sort_by_key(|dir| (Reverse(dir.score.album_score), Reverse(dir.files.len())));
    candidates
}

/// Select the best album folder across all browsed peer candidates using FLAC-preferred with
/// track-completeness tie-breaking.
pub fn select_best_folder(candidates: &[PeerAlbumFolderCandidate]) -> Option<SelectedAlbumFolder> {
    if candidates.is_empty() {
        return None;
    }

    let mut best_flac: Option<SelectedAlbumFolder> = None;
    let mut best_other: Option<SelectedAlbumFolder> = None;

    for candidate in candidates {
        let mut files = Vec::with_capacity(candidate.folder.files.len());
        for file in &candidate.folder.files {
            let ext = extract_extension(file.filename.as_str(), &file.extension);
            if !AUDIO_EXTENSIONS.contains(&ext.as_str()) {
                continue;
            }
            files.push(AlbumAudioFile {
                filename: file.filename.clone(),
                size: file.size,
                extension: ext.trim_start_matches('.').to_string(),
            });
        }
        if files.is_empty() {
            continue;
        }

        let has_flac = files.iter().any(|file| file.extension == "flac");
        let entry = SelectedAlbumFolder {
            username: candidate.username.clone(),
            directory: candidate.folder.directory.clone(),
            files,
            has_flac,
        };

        let slot = if entry.has_flac {
            &mut best_flac
        } else {
            &mut best_other
        };
        let is_better = match slot {
            None => true,
            Some(current) => entry.files.len() > current.files.len(),
        };
        if is_better {
            *slot = Some(entry);
        }
    }

    match (best_flac, best_other) {
        (Some(flac), Some(other)) => {
            if flac.files.len() >= other.files.len() {
                Some(flac)
            } else {
                Some(other)
            }
        }
        (Some(flac), None) => Some(flac),
        (None, Some(other)) => Some(other),
        (None, None) => None,
    }
}

/// Search Soulseek for an album and return up to [`MAX_PEERS_TO_BROWSE`] candidate peers ordered
/// by free upload slot then upload speed, excluding any peers in `excluded_peers`.
///
/// The search runs through the shared [`SearchGate`], so it waits for any other search in flight
/// and keeps the start gap. Propagates [`SlskdError::Unavailable`] directly without collapsing
/// outages into an empty list.
pub async fn search_album_peers(
    gate: &SearchGate,
    slskd: &dyn Slskd,
    artist: &str,
    album: &str,
    excluded_peers: &HashSet<PeerUsername>,
) -> Result<Vec<PeerUsername>, SearchStrategyError> {
    let search_artist = match artist.split_once(',') {
        Some((first, _)) => first.trim(),
        None => artist,
    };
    let raw_title = if search_artist.is_empty() {
        album.to_string()
    } else {
        format!("{search_artist} - {album}")
    };
    let query = build_album_query(&raw_title);

    let results = gate
        .search(slskd, &query, SearchOptions::album_search())
        .await?;
    if results.is_empty() {
        return Ok(Vec::new());
    }

    let mut seen: HashSet<&PeerUsername> = HashSet::new();
    let mut unique_peers: Vec<&SearchResponse> = Vec::new();
    for response in &results {
        if excluded_peers.contains(&response.username) {
            continue;
        }
        if seen.insert(&response.username) {
            unique_peers.push(response);
        }
    }

    unique_peers.sort_by_key(|resp| (!resp.has_free_upload_slot, Reverse(resp.upload_speed)));

    Ok(unique_peers
        .into_iter()
        .take(MAX_PEERS_TO_BROWSE)
        .map(|resp| resp.username.clone())
        .collect())
}

/// Browse up to [`MAX_PEERS_TO_BROWSE`] peers with [`crate::slskd::BROWSE_TIMEOUT`] and select
/// the best matching album folder.
///
/// Skips individual offline or slow peers while slskd remains ready (`ensure_ready`), and
/// propagates [`SlskdError::Unavailable`] immediately when slskd itself is down or logged out.
pub async fn browse_and_select_folder(
    slskd: &dyn Slskd,
    peers: &[PeerUsername],
    artist: &str,
    album: &str,
    options: &AlbumSearchOptions,
) -> Result<Option<SelectedAlbumFolder>, SearchStrategyError> {
    let mut all_candidates = Vec::new();

    for username in peers.iter().take(MAX_PEERS_TO_BROWSE) {
        if options.excluded_peers.contains(username) {
            continue;
        }

        let browse_result = match slskd.browse(username, BROWSE_TIMEOUT).await {
            Ok(response) => response,
            Err(SlskdError::Cancelled) => {
                return Err(SearchStrategyError::Slskd(SlskdError::Cancelled));
            }
            Err(err @ SlskdError::RateLimited { .. }) => {
                return Err(SearchStrategyError::Slskd(err));
            }
            Err(SlskdError::PeerNotFound { .. }) => {
                tracing::warn!(peer = %username, "peer is offline or blacklisted; skipping");
                continue;
            }
            Err(err @ SlskdError::Unavailable { .. }) => {
                // slskd 0.26.2 returns HTTP 500 for both logged-out browse and single-peer
                // timeouts/failures; probe `ensure_ready()` to separate them.
                match slskd.ensure_ready().await {
                    Ok(_) => {
                        tracing::warn!(
                            peer = %username,
                            error = %err,
                            "failed to browse peer while slskd remains ready; skipping"
                        );
                        continue;
                    }
                    Err(ready_err) => {
                        if ready_err.is_unavailable() || matches!(ready_err, SlskdError::Cancelled)
                        {
                            return Err(SearchStrategyError::Slskd(ready_err));
                        }
                        return Err(SearchStrategyError::Slskd(err));
                    }
                }
            }
            Err(err) => {
                tracing::warn!(peer = %username, error = %err, "failed to browse peer; skipping");
                continue;
            }
        };

        let matching_folders =
            find_matching_folders(&browse_result, artist, album, options.expected_tracks);
        if let Some(best_from_peer) = matching_folders.into_iter().next() {
            all_candidates.push(PeerAlbumFolderCandidate {
                username: username.clone(),
                folder: best_from_peer,
            });
        }
    }

    Ok(select_best_folder(&all_candidates))
}

/// Run the full album discovery flow: peer search through the shared [`SearchGate`], followed by
/// browse and folder selection.
pub async fn run_album_search(
    gate: &SearchGate,
    slskd: &dyn Slskd,
    artist: &str,
    album: &str,
    options: &AlbumSearchOptions,
) -> Result<Option<SelectedAlbumFolder>, SearchStrategyError> {
    let peers = search_album_peers(gate, slskd, artist, album, &options.excluded_peers).await?;
    if peers.is_empty() {
        return Ok(None);
    }
    browse_and_select_folder(slskd, &peers, artist, album, options).await
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Mutex;

    use crate::slskd::{
        BrowseDirectory, BrowseFile, DownloadTransfer, EnqueueFileRequest, EnqueueOutcome,
        SearchId, SearchOptions, SearchResponse, ServerState, SlskdFuture, TransferId,
        UnavailableReason, BROWSE_TIMEOUT,
    };

    use super::*;

    /// A fresh gate on a fake clock: its first search starts without waiting.
    fn test_gate() -> SearchGate {
        SearchGate::new(std::sync::Arc::new(crate::clock::FakeClock::new(
            chrono::DateTime::parse_from_rfc3339("2026-12-08T10:00:00Z")
                .expect("timestamp")
                .with_timezone(&chrono::Utc),
        )))
    }

    fn peer(name: &str) -> PeerUsername {
        PeerUsername::new(name).expect("valid test peer username")
    }

    fn remote_dir(path: &str) -> RemoteDirectory {
        RemoteDirectory::new(path).expect("valid test remote directory")
    }

    fn remote_path(path: &str) -> RemotePath {
        RemotePath::new(path).expect("valid test remote path")
    }

    fn browse_file(filename: &str, size: u64, extension: &str) -> BrowseFile {
        BrowseFile {
            filename: remote_path(filename),
            size,
            extension: extension.to_string(),
            bit_rate: None,
            bit_depth: None,
            sample_rate: None,
            length: None,
            is_variable_bit_rate: None,
        }
    }

    fn search_peer_response(
        username: &str,
        has_free_upload_slot: bool,
        upload_speed: u64,
    ) -> SearchResponse {
        SearchResponse {
            username: peer(username),
            token: 1,
            has_free_upload_slot,
            upload_speed,
            queue_length: 0,
            files: Vec::new(),
            locked_file_count: 0,
        }
    }

    /// Local fake `Slskd` adapter for album search tests (independent of `InMemorySlskd`).
    struct FakeSlskd {
        state: Mutex<FakeSlskdState>,
    }

    struct FakeSlskdState {
        ensure_ready_result: Result<ServerState, SlskdError>,
        search_result: Result<Vec<SearchResponse>, SlskdError>,
        browse_results: HashMap<PeerUsername, Result<BrowseResponse, SlskdError>>,
        recorded_searches: Vec<(String, SearchOptions)>,
        recorded_browses: Vec<(PeerUsername, Duration)>,
        ensure_ready_calls: usize,
        ready_calls_before_result: usize,
    }

    impl FakeSlskd {
        fn new(search_result: Result<Vec<SearchResponse>, SlskdError>) -> Self {
            Self {
                state: Mutex::new(FakeSlskdState {
                    ensure_ready_result: Ok(ServerState::logged_in()),
                    search_result,
                    browse_results: HashMap::new(),
                    recorded_searches: Vec::new(),
                    recorded_browses: Vec::new(),
                    ensure_ready_calls: 0,
                    ready_calls_before_result: 0,
                }),
            }
        }

        fn with_browse(self, username: &str, result: Result<BrowseResponse, SlskdError>) -> Self {
            self.state
                .lock()
                .expect("fake lock")
                .browse_results
                .insert(peer(username), result);
            self
        }

        /// Answer the first `ready_calls` readiness checks as logged in, then `result`.
        fn with_ensure_ready_after(
            self,
            ready_calls: usize,
            result: Result<ServerState, SlskdError>,
        ) -> Self {
            {
                let mut guard = self.state.lock().expect("fake lock");
                guard.ready_calls_before_result = ready_calls;
                guard.ensure_ready_result = result;
            }
            self
        }

        fn recorded_searches(&self) -> Vec<(String, SearchOptions)> {
            self.state
                .lock()
                .expect("fake lock")
                .recorded_searches
                .clone()
        }

        fn recorded_browses(&self) -> Vec<(PeerUsername, Duration)> {
            self.state
                .lock()
                .expect("fake lock")
                .recorded_browses
                .clone()
        }

        fn ensure_ready_calls(&self) -> usize {
            self.state.lock().expect("fake lock").ensure_ready_calls
        }
    }

    impl Slskd for FakeSlskd {
        fn server_state(&self) -> SlskdFuture<'_, ServerState> {
            let result = self
                .state
                .lock()
                .expect("fake lock")
                .ensure_ready_result
                .clone();
            Box::pin(async move { result })
        }

        fn ensure_ready(&self) -> SlskdFuture<'_, ServerState> {
            let result = {
                let mut guard = self.state.lock().expect("fake lock");
                guard.ensure_ready_calls += 1;
                if guard.ensure_ready_calls <= guard.ready_calls_before_result {
                    Ok(ServerState::logged_in())
                } else {
                    guard.ensure_ready_result.clone()
                }
            };
            Box::pin(async move { result })
        }

        fn start_search<'a>(
            &'a self,
            query: &'a str,
            options: SearchOptions,
        ) -> SlskdFuture<'a, crate::slskd::StartedSearch> {
            let query_owned = query.to_string();
            let id_res = SearchId::new("00000000-0000-4000-8000-000000000001");
            {
                let mut guard = self.state.lock().expect("fake lock");
                guard.recorded_searches.push((query_owned.clone(), options));
            }
            Box::pin(async move {
                let id = id_res?;
                Ok(crate::slskd::StartedSearch::new(
                    id,
                    query_owned,
                    true,
                    true,
                ))
            })
        }

        fn finish_search<'a>(
            &'a self,
            _started: crate::slskd::StartedSearch,
            _options: SearchOptions,
        ) -> SlskdFuture<'a, Vec<SearchResponse>> {
            let result = self.state.lock().expect("fake lock").search_result.clone();
            Box::pin(async move { result })
        }

        fn search<'a>(
            &'a self,
            query: &'a str,
            options: SearchOptions,
        ) -> SlskdFuture<'a, Vec<SearchResponse>> {
            let result = {
                let mut guard = self.state.lock().expect("fake lock");
                guard.recorded_searches.push((query.to_string(), options));
                guard.search_result.clone()
            };
            Box::pin(async move { result })
        }

        fn delete_search<'a>(&'a self, _search_id: &'a SearchId) -> SlskdFuture<'a, ()> {
            Box::pin(async { Ok(()) })
        }

        fn cleanup_owned_searches(&self) -> SlskdFuture<'_, usize> {
            Box::pin(async { Ok(0) })
        }

        fn browse<'a>(
            &'a self,
            username: &'a PeerUsername,
            timeout: Duration,
        ) -> SlskdFuture<'a, BrowseResponse> {
            let result = {
                let mut guard = self.state.lock().expect("fake lock");
                guard.recorded_browses.push((username.clone(), timeout));
                guard
                    .browse_results
                    .get(username)
                    .cloned()
                    .unwrap_or_else(|| Ok(BrowseResponse::default()))
            };
            Box::pin(async move { result })
        }

        fn browse_directory<'a>(
            &'a self,
            _username: &'a PeerUsername,
            _directory: &'a RemoteDirectory,
            _timeout: Duration,
        ) -> SlskdFuture<'a, Vec<BrowseFile>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn enqueue<'a>(
            &'a self,
            _username: &'a PeerUsername,
            _files: &'a [EnqueueFileRequest],
        ) -> SlskdFuture<'a, EnqueueOutcome> {
            Box::pin(async { Ok(EnqueueOutcome::default()) })
        }

        fn get_downloads(&self, _include_removed: bool) -> SlskdFuture<'_, Vec<DownloadTransfer>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn count_active_downloads(&self) -> SlskdFuture<'_, usize> {
            Box::pin(async { Ok(0) })
        }

        fn remove_download<'a>(
            &'a self,
            _username: &'a PeerUsername,
            _transfer_id: &'a TransferId,
            _remove: bool,
        ) -> SlskdFuture<'a, ()> {
            Box::pin(async { Ok(()) })
        }
    }

    #[test]
    fn build_album_query_splits_first_artist_album_separator() {
        assert_eq!(build_album_query("Burial - Untrue"), "Burial Untrue");
        assert_eq!(
            build_album_query("Pink Floyd - Wish You Were Here - Remaster"),
            "Pink Floyd Wish You Were Here - Remaster"
        );
        assert_eq!(build_album_query("Untrue"), "Untrue");
        assert_eq!(build_album_query("A-B"), "A-B");
        assert_eq!(build_album_query(""), "");
    }

    #[test]
    fn score_directory_handles_unicode_stop_words_and_leaf_only_album_matching() {
        assert_eq!(
            score_directory(r"D:\Music\Bjork\Homogenic (1997)", "Björk", "Homogenic"),
            DirectoryScore {
                artist_matched: true,
                album_score: 1,
            }
        );
        assert_eq!(
            score_directory(r"D:\Music\Björk\Homogenic (1997)", "Bjork", "Homogenic"),
            DirectoryScore {
                artist_matched: true,
                album_score: 1,
            }
        );
        assert_eq!(
            score_directory(r"D:\Music\Royksopp\Melody AM", "Röyksopp", "Melody AM"),
            DirectoryScore {
                artist_matched: true,
                album_score: 2,
            }
        );
        assert_eq!(
            score_directory(r"D:\Music\Röyksopp\Melody A.M.", "Röyksopp", "Melody A.M."),
            DirectoryScore {
                artist_matched: true,
                album_score: 2,
            }
        );
        assert!(
            score_directory(r"D:\Music\Sigur Ros\Agaetis Byrjun", "Sigur Rós", "Ágætis")
                .artist_matched
        );

        // Stop words excluded from artist and album scoring.
        assert_eq!(
            score_directory(
                r"D:\Music\Beatles\Abbey Road (2019)",
                "The Beatles",
                "The Abbey Road (Deluxe Remastered Edition) [LP]"
            ),
            DirectoryScore {
                artist_matched: true,
                album_score: 2,
            }
        );
        // Album score inspects only the leaf folder, not parent segments.
        assert_eq!(
            score_directory(r"D:\Music\Burial\Untrue\Artwork", "Burial", "Untrue"),
            DirectoryScore {
                artist_matched: true,
                album_score: 0,
            }
        );
        // Wrong artist fails artist_matched.
        assert_eq!(
            score_directory(r"D:\Music\Other\Untrue", "Burial", "Untrue"),
            DirectoryScore {
                artist_matched: false,
                album_score: 1,
            }
        );
    }

    #[test]
    fn find_matching_folders_filters_audio_joins_paths_and_enforces_mega_folder_caps() {
        let dir_60_files: Vec<BrowseFile> = (0..60)
            .map(|i| browse_file(&format!("{i:02} - Track.flac"), 20_000_000, "flac"))
            .collect();
        let dir_61_files: Vec<BrowseFile> = (0..61)
            .map(|i| browse_file(&format!("{i:02} - Track.flac"), 20_000_000, "flac"))
            .collect();
        let dir_80_files: Vec<BrowseFile> = (0..80)
            .map(|i| browse_file(&format!("{i:02} - Track.mp3"), 8_000_000, "mp3"))
            .collect();
        let dir_81_files: Vec<BrowseFile> = (0..81)
            .map(|i| browse_file(&format!("{i:02} - Track.mp3"), 8_000_000, "mp3"))
            .collect();

        let browse = BrowseResponse {
            directories: vec![
                BrowseDirectory {
                    name: remote_dir(r"D:\Music\Burial\Untrue (2007)"),
                    files: vec![
                        browse_file("01 - Archangel.flac", 30_000_000, ""),
                        browse_file(
                            r"D:\Music\Burial\Untrue (2007)\02 - Near Dark.flac",
                            28_000_000,
                            "flac",
                        ),
                        browse_file("folder.jpg", 120_000, "jpg"),
                        browse_file("album.nfo", 4_000, ""),
                        browse_file("Untrue.cue", 2_000, "cue"),
                    ],
                },
                BrowseDirectory {
                    name: remote_dir(r"D:\Music\Burial\Untrue Covers Only"),
                    files: vec![browse_file("cover.jpg", 500_000, "jpg")],
                },
                BrowseDirectory {
                    name: remote_dir(r"D:\Music\Burial\Untrue 60"),
                    files: dir_60_files,
                },
                BrowseDirectory {
                    name: remote_dir(r"D:\Music\Burial\Untrue 61 Mega"),
                    files: dir_61_files,
                },
                BrowseDirectory {
                    name: remote_dir(r"D:\Music\Burial\Untrue 80 Box"),
                    files: dir_80_files,
                },
                BrowseDirectory {
                    name: remote_dir(r"D:\Music\Burial\Untrue 81 TooBig"),
                    files: dir_81_files,
                },
            ],
            locked_directory_count: 0,
        };

        // Default cap (60): keeps the 60-track and 2-track folders, rejects 61/80/81 and covers-only.
        let default_matches = find_matching_folders(&browse, "Burial", "Untrue", None);
        assert_eq!(default_matches.len(), 2);
        assert_eq!(
            default_matches[0].directory.as_str(),
            r"D:\Music\Burial\Untrue 60"
        );
        assert_eq!(default_matches[0].files.len(), 60);

        let two_track = &default_matches[1];
        assert_eq!(
            two_track.directory.as_str(),
            r"D:\Music\Burial\Untrue (2007)"
        );
        assert!(two_track.has_flac);
        let paths: Vec<&str> = two_track
            .files
            .iter()
            .map(|f| f.filename.as_str())
            .collect();
        assert_eq!(
            paths,
            vec![
                r"D:\Music\Burial\Untrue (2007)\01 - Archangel.flac",
                r"D:\Music\Burial\Untrue (2007)\02 - Near Dark.flac",
            ]
        );
        assert!(two_track.files.iter().all(|f| f.extension == "flac"));

        // Expected tracks = 40 raises cap to max(60, 40 * 2) = 80: admits 61 and 80, rejects 81.
        let expanded_matches = find_matching_folders(&browse, "Burial", "Untrue", Some(40));
        let expanded_dirs: Vec<&str> = expanded_matches
            .iter()
            .map(|m| m.directory.as_str())
            .collect();
        assert_eq!(
            expanded_dirs,
            vec![
                r"D:\Music\Burial\Untrue 80 Box",
                r"D:\Music\Burial\Untrue 61 Mega",
                r"D:\Music\Burial\Untrue 60",
                r"D:\Music\Burial\Untrue (2007)",
            ]
        );

        // Expected tracks = 10 keeps the 60 floor (max(60, 20) == 60).
        let floored_matches = find_matching_folders(&browse, "Burial", "Untrue", Some(10));
        assert_eq!(floored_matches.len(), 2);
    }

    #[test]
    fn select_best_folder_prefers_flac_unless_non_flac_is_more_complete() {
        fn make_candidate(
            username: &str,
            dir: &str,
            ext: &str,
            count: usize,
        ) -> PeerAlbumFolderCandidate {
            let files = (0..count)
                .map(|i| AlbumAudioFile {
                    filename: remote_path(&format!(r"{dir}\{i:02} - Track.{ext}")),
                    size: 10_000_000,
                    extension: ext.to_string(),
                })
                .collect();
            PeerAlbumFolderCandidate {
                username: peer(username),
                folder: MatchedAlbumDirectory {
                    directory: remote_dir(dir),
                    files,
                    has_flac: ext == "flac",
                    score: DirectoryScore {
                        artist_matched: true,
                        album_score: 2,
                    },
                },
            }
        }

        // Equal counts: FLAC beats MP3.
        let equal_tie = vec![
            make_candidate("mp3_peer", r"C:\Music\Album MP3", "mp3", 10),
            make_candidate("flac_peer", r"C:\Music\Album FLAC", "flac", 10),
        ];
        let winner = select_best_folder(&equal_tie).expect("winner expected");
        assert_eq!(winner.username, peer("flac_peer"));
        assert!(winner.has_flac);
        assert_eq!(winner.files.len(), 10);

        // Strictly more complete MP3 beats incomplete FLAC.
        let completeness_wins = vec![
            make_candidate("flac_incomplete", r"C:\Music\Album FLAC", "flac", 8),
            make_candidate("mp3_complete", r"C:\Music\Album MP3", "mp3", 12),
        ];
        let winner = select_best_folder(&completeness_wins).expect("winner expected");
        assert_eq!(winner.username, peer("mp3_complete"));
        assert!(!winner.has_flac);
        assert_eq!(winner.files.len(), 12);

        // Equal-count tie within FLAC keeps the first (higher-priority) peer.
        let priority_tie = vec![
            make_candidate("faster_flac_peer", r"C:\Music\Album A", "flac", 10),
            make_candidate("slower_flac_peer", r"C:\Music\Album B", "flac", 10),
        ];
        let winner = select_best_folder(&priority_tie).expect("winner expected");
        assert_eq!(winner.username, peer("faster_flac_peer"));

        assert!(select_best_folder(&[]).is_none());
    }

    #[tokio::test]
    async fn search_album_peers_deduplicates_excludes_sorts_caps_and_propagates_outages() {
        let fake = FakeSlskd::new(Ok(vec![
            search_peer_response("busy_fast", false, 5_000_000),
            search_peer_response("excluded_peer", true, 9_000_000),
            search_peer_response("free_slow", true, 200_000),
            search_peer_response("free_fast", true, 900_000),
            // Duplicate of free_fast with worse metadata must not overwrite first seen.
            search_peer_response("free_fast", false, 1),
            search_peer_response("free_mid", true, 500_000),
            search_peer_response("busy_mid", false, 1_000_000),
            search_peer_response("busy_slow", false, 100_000),
        ]));

        let mut excluded = HashSet::new();
        excluded.insert(peer("excluded_peer"));

        let peers = search_album_peers(&test_gate(), &fake, "Burial, Four Tet", "Moth", &excluded)
            .await
            .expect("peer search should succeed");

        assert_eq!(
            peers,
            vec![
                peer("free_fast"),
                peer("free_mid"),
                peer("free_slow"),
                peer("busy_fast"),
                peer("busy_mid"),
            ]
        );

        let searches = fake.recorded_searches();
        assert_eq!(searches.len(), 1);
        assert_eq!(searches[0].0, "Burial Moth");
        assert_eq!(searches[0].1.timeout, ALBUM_SEARCH_TIMEOUT);
        assert!(searches[0].1.track_owned);

        let unavailable_err = SlskdError::unavailable(UnavailableReason::Unreachable, "DNS down");
        let outage_fake = FakeSlskd::new(Err(unavailable_err.clone()));
        let err = search_album_peers(
            &test_gate(),
            &outage_fake,
            "Burial",
            "Untrue",
            &HashSet::new(),
        )
        .await
        .expect_err("outage must propagate");
        assert_eq!(err, SearchStrategyError::Slskd(unavailable_err));
    }

    #[tokio::test]
    async fn run_album_search_skips_one_offline_peer_when_slskd_is_healthy_and_propagates_outage() {
        let valid_dir = BrowseDirectory {
            name: remote_dir(r"D:\Music\Burial\Untrue (2007)"),
            files: vec![
                browse_file("01 - Archangel.flac", 30_000_000, ""),
                browse_file("02 - Near Dark.flac", 28_000_000, "flac"),
                browse_file("folder.jpg", 100_000, "jpg"),
            ],
        };

        // Scenario 1: first peer returns PeerNotFound (404), second returns HTTP 500 timeout
        // while slskd remains ready (`ensure_ready` Ok), third peer succeeds.
        let healthy_slskd = FakeSlskd::new(Ok(vec![
            search_peer_response("offline_peer", true, 3_000_000),
            search_peer_response("slow_peer", true, 2_000_000),
            search_peer_response("good_peer", true, 1_000_000),
        ]))
        .with_browse(
            "offline_peer",
            Err(SlskdError::PeerNotFound {
                username: peer("offline_peer"),
                detail: "offline".to_string(),
            }),
        )
        .with_browse(
            "slow_peer",
            Err(SlskdError::unavailable(
                UnavailableReason::HttpStatus(500),
                "peer timed out",
            )),
        )
        .with_browse(
            "good_peer",
            Ok(BrowseResponse {
                directories: vec![valid_dir.clone()],
                locked_directory_count: 0,
            }),
        );

        let selected = run_album_search(
            &test_gate(),
            &healthy_slskd,
            "Burial",
            "Untrue",
            &AlbumSearchOptions::default(),
        )
        .await
        .expect("healthy slskd should skip bad peers")
        .expect("good_peer folder should be selected");

        assert_eq!(selected.username, peer("good_peer"));
        assert_eq!(selected.files.len(), 2);
        assert_eq!(
            selected.files[0].filename.as_str(),
            r"D:\Music\Burial\Untrue (2007)\01 - Archangel.flac"
        );
        // One check before the search (SearchGate) and one probe after the HTTP 500 browse.
        assert_eq!(healthy_slskd.ensure_ready_calls(), 2);
        assert_eq!(
            healthy_slskd.recorded_browses(),
            vec![
                (peer("offline_peer"), BROWSE_TIMEOUT),
                (peer("slow_peer"), BROWSE_TIMEOUT),
                (peer("good_peer"), BROWSE_TIMEOUT),
            ]
        );

        // Scenario 2: slskd itself goes down/logged out during browse -> propagate Unavailable
        // immediately without browsing remaining peers.
        let logged_out = SlskdError::unavailable(
            UnavailableReason::LoggedOut {
                server_state: Some("Disconnected".to_string()),
            },
            "disconnected",
        );
        let outage_slskd = FakeSlskd::new(Ok(vec![
            search_peer_response("first_peer", true, 2_000_000),
            search_peer_response("second_peer", true, 1_000_000),
        ]))
        .with_browse(
            "first_peer",
            Err(SlskdError::unavailable(
                UnavailableReason::HttpStatus(500),
                "not logged in",
            )),
        )
        .with_browse(
            "second_peer",
            Ok(BrowseResponse {
                directories: vec![valid_dir.clone()],
                locked_directory_count: 0,
            }),
        )
        // The search's own readiness check passes; the probe after the failed browse does not.
        .with_ensure_ready_after(1, Err(logged_out.clone()));

        let err = run_album_search(
            &test_gate(),
            &outage_slskd,
            "Burial",
            "Untrue",
            &AlbumSearchOptions::default(),
        )
        .await
        .expect_err("slskd outage during browse must propagate");
        assert!(matches!(
            err,
            SearchStrategyError::Slskd(SlskdError::Unavailable { .. })
        ));
        assert_eq!(err, SearchStrategyError::Slskd(logged_out));
        assert_eq!(
            outage_slskd.recorded_browses(),
            vec![(peer("first_peer"), BROWSE_TIMEOUT)]
        );

        // Scenario 3: cancellation during browse propagates immediately without ensure_ready.
        let cancelled_slskd = FakeSlskd::new(Ok(vec![
            search_peer_response("first_peer", true, 2_000_000),
            search_peer_response("second_peer", true, 1_000_000),
        ]))
        .with_browse("first_peer", Err(SlskdError::Cancelled))
        .with_browse(
            "second_peer",
            Ok(BrowseResponse {
                directories: vec![valid_dir],
                locked_directory_count: 0,
            }),
        );

        let err = run_album_search(
            &test_gate(),
            &cancelled_slskd,
            "Burial",
            "Untrue",
            &AlbumSearchOptions::default(),
        )
        .await
        .expect_err("cancellation must propagate");
        assert_eq!(err, SearchStrategyError::Slskd(SlskdError::Cancelled));
        // Only the search's own readiness check: no probe after a cancelled browse.
        assert_eq!(cancelled_slskd.ensure_ready_calls(), 1);
        assert_eq!(
            cancelled_slskd.recorded_browses(),
            vec![(peer("first_peer"), BROWSE_TIMEOUT)]
        );
    }

    #[tokio::test]
    async fn run_album_search_rejects_mega_folder_and_supports_expected_tracks_override() {
        let mega_dir = BrowseDirectory {
            name: remote_dir(r"C:\Music\Burial\Untrue Mega Compilation"),
            files: (0..431)
                .map(|i| browse_file(&format!("{i:03} - Track.flac"), 20_000_000, "flac"))
                .collect(),
        };
        let box_set_75 = BrowseDirectory {
            name: remote_dir(r"C:\Music\Burial\Untrue Box"),
            files: (0..75)
                .map(|i| browse_file(&format!("{i:02} - Track.flac"), 20_000_000, "flac"))
                .collect(),
        };
        let normal_dir = BrowseDirectory {
            name: remote_dir(r"C:\Music\Burial\Untrue"),
            files: (0..13)
                .map(|i| browse_file(&format!("{i:02} - Track.mp3"), 8_000_000, "mp3"))
                .collect(),
        };

        let fake = FakeSlskd::new(Ok(vec![
            search_peer_response("peer_mega", true, 1_000_000),
            search_peer_response("peer_ok", true, 500_000),
        ]))
        .with_browse(
            "peer_mega",
            Ok(BrowseResponse {
                directories: vec![mega_dir.clone()],
                locked_directory_count: 0,
            }),
        )
        .with_browse(
            "peer_ok",
            Ok(BrowseResponse {
                directories: vec![normal_dir],
                locked_directory_count: 0,
            }),
        );

        let selected = run_album_search(
            &test_gate(),
            &fake,
            "Burial",
            "Untrue",
            &AlbumSearchOptions::default(),
        )
        .await
        .expect("search should succeed")
        .expect("normal folder should win over mega folder");
        assert_eq!(selected.username, peer("peer_ok"));
        assert_eq!(selected.files.len(), 13);

        // Only mega-folder exists -> None.
        let only_mega =
            FakeSlskd::new(Ok(vec![search_peer_response("peer_mega", true, 1_000_000)]))
                .with_browse(
                    "peer_mega",
                    Ok(BrowseResponse {
                        directories: vec![mega_dir],
                        locked_directory_count: 0,
                    }),
                );
        assert!(run_album_search(
            &test_gate(),
            &only_mega,
            "Burial",
            "Untrue",
            &AlbumSearchOptions::default(),
        )
        .await
        .expect("mega-only search should return Ok(None)")
        .is_none());

        // Box set with 75 tracks succeeds when expected_tracks = Some(40) (cap = 80).
        let box_fake = FakeSlskd::new(Ok(vec![search_peer_response("peer_box", true, 1_000_000)]))
            .with_browse(
                "peer_box",
                Ok(BrowseResponse {
                    directories: vec![box_set_75],
                    locked_directory_count: 0,
                }),
            );
        let selected = run_album_search(
            &test_gate(),
            &box_fake,
            "Burial",
            "Untrue",
            &AlbumSearchOptions {
                excluded_peers: HashSet::new(),
                expected_tracks: Some(40),
            },
        )
        .await
        .expect("box set search should succeed")
        .expect("75-track box set should be accepted under 80-file cap");
        assert_eq!(selected.username, peer("peer_box"));
        assert_eq!(selected.files.len(), 75);
        assert!(selected.has_flac);
    }

    #[test]
    fn find_matching_folders_enforces_multi_word_min_score_and_stop_word_only_guard() {
        let browse = BrowseResponse {
            directories: vec![
                BrowseDirectory {
                    name: remote_dir(r"D:\Music\Pink Floyd\Dark"),
                    files: vec![browse_file("01.flac", 20_000_000, "flac")],
                },
                BrowseDirectory {
                    name: remote_dir(r"D:\Music\Pink Floyd\Dark Side"),
                    files: vec![
                        browse_file("01.flac", 20_000_000, "flac"),
                        browse_file("02.flac", 20_000_000, "flac"),
                    ],
                },
                BrowseDirectory {
                    name: remote_dir(r"D:\Music\Pink Floyd\Dark Side of the Moon"),
                    files: vec![browse_file("01.flac", 20_000_000, "flac")],
                },
            ],
            locked_directory_count: 0,
        };

        // 3 meaningful album words ("dark", "side", "moon") => min_score = 2.
        // "Dark" (score 1) is rejected; "Dark Side of the Moon" (score 3) sorts ahead of "Dark Side" (score 2).
        let matches =
            find_matching_folders(&browse, "Pink Floyd", "The Dark Side of the Moon", None);
        let dirs: Vec<&str> = matches.iter().map(|m| m.directory.as_str()).collect();
        assert_eq!(
            dirs,
            vec![
                r"D:\Music\Pink Floyd\Dark Side of the Moon",
                r"D:\Music\Pink Floyd\Dark Side",
            ]
        );

        // An album name made exclusively of stop words has album_score 0 < min_score 1 -> no match.
        let stop_only = find_matching_folders(&browse, "Pink Floyd", "The Of", None);
        assert!(stop_only.is_empty());
    }

    #[tokio::test]
    async fn browse_and_select_folder_caps_peers_skips_excluded_and_handles_unicode_end_to_end() {
        let partial_flac = BrowseDirectory {
            name: remote_dir(r"D:\Music\Bjork\Homogenic (1997)"),
            files: (0..6)
                .map(|i| browse_file(&format!("{i:02} - Track.flac"), 25_000_000, "flac"))
                .collect(),
        };
        let complete_mp3 = BrowseDirectory {
            name: remote_dir(r"D:\Music\Bjork\Homogenic"),
            files: (0..10)
                .map(|i| browse_file(&format!("{i:02} - Track.mp3"), 9_000_000, "mp3"))
                .collect(),
        };
        let extra_peer_dir = BrowseDirectory {
            name: remote_dir(r"D:\Music\Bjork\Homogenic"),
            files: (0..10)
                .map(|i| browse_file(&format!("{i:02} - Track.flac"), 30_000_000, "flac"))
                .collect(),
        };

        let fake = FakeSlskd::new(Ok(Vec::new()))
            .with_browse(
                "p1_excluded",
                Ok(BrowseResponse {
                    directories: vec![extra_peer_dir.clone()],
                    locked_directory_count: 0,
                }),
            )
            .with_browse(
                "p2_flac_partial",
                Ok(BrowseResponse {
                    directories: vec![partial_flac],
                    locked_directory_count: 0,
                }),
            )
            .with_browse(
                "p3_mp3_complete",
                Ok(BrowseResponse {
                    directories: vec![complete_mp3],
                    locked_directory_count: 0,
                }),
            )
            .with_browse(
                "p6_beyond_cap",
                Ok(BrowseResponse {
                    directories: vec![extra_peer_dir],
                    locked_directory_count: 0,
                }),
            );

        let peers = vec![
            peer("p1_excluded"),
            peer("p2_flac_partial"),
            peer("p3_mp3_complete"),
            peer("p4_empty"),
            peer("p5_empty"),
            peer("p6_beyond_cap"),
        ];
        let mut excluded_peers = HashSet::new();
        excluded_peers.insert(peer("p1_excluded"));

        let selected = browse_and_select_folder(
            &fake,
            &peers,
            "Björk",
            "Homogenic",
            &AlbumSearchOptions {
                excluded_peers,
                expected_tracks: None,
            },
        )
        .await
        .expect("browse should succeed")
        .expect("complete MP3 folder should beat incomplete FLAC");

        assert_eq!(selected.username, peer("p3_mp3_complete"));
        assert!(!selected.has_flac);
        assert_eq!(selected.files.len(), 10);

        // Excluded peer p1 and peer p6 beyond MAX_PEERS_TO_BROWSE must never be browsed.
        let browsed: Vec<PeerUsername> = fake
            .recorded_browses()
            .into_iter()
            .map(|(u, _)| u)
            .collect();
        assert_eq!(
            browsed,
            vec![
                peer("p2_flac_partial"),
                peer("p3_mp3_complete"),
                peer("p4_empty"),
                peer("p5_empty"),
            ]
        );
    }
    #[tokio::test(flavor = "current_thread")]
    async fn album_search_shares_the_search_gate_with_other_searches() {
        use std::sync::Arc;

        use crate::clock::{Clock, FakeClock};
        use crate::slskd::{InMemorySlskd, SlskdCall};

        let clock = FakeClock::new(
            chrono::DateTime::parse_from_rfc3339("2026-12-08T10:00:00Z")
                .expect("timestamp")
                .with_timezone(&chrono::Utc),
        );
        let shared: Arc<dyn Clock> = Arc::new(clock.clone());
        let gate = SearchGate::new(Arc::clone(&shared));
        let slskd = Arc::new(InMemorySlskd::with_clock(shared));
        slskd
            .set_search_responses(
                "Burial Untrue",
                vec![search_peer_response("album_peer", true, 1_000_000)],
            )
            .expect("responses");

        // A manual search holds the gate while it waits 5 s for results.
        slskd.set_call_delay(SlskdCall::FinishSearch, Some(Duration::from_secs(5)));
        let manual = tokio::spawn({
            let gate = gate.clone();
            let slskd = Arc::clone(&slskd);
            async move {
                gate.search(
                    slskd.as_ref(),
                    "manual query",
                    SearchOptions::manual_search(),
                )
                .await
            }
        });
        clock.wait_for_waiters(1).await;
        slskd.set_call_delay(SlskdCall::FinishSearch, None);

        let album = tokio::spawn({
            let gate = gate.clone();
            let slskd = Arc::clone(&slskd);
            async move {
                search_album_peers(&gate, slskd.as_ref(), "Burial", "Untrue", &HashSet::new()).await
            }
        });
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            slskd.recorded_searches().expect("searches"),
            vec!["manual query"],
            "the album search must not start while another search is in flight"
        );

        clock.advance(Duration::from_secs(5));
        manual.await.expect("join").expect("manual search");
        let peers = album.await.expect("join").expect("album search");
        assert_eq!(peers, vec![peer("album_peer")]);
        assert_eq!(
            slskd.recorded_searches().expect("searches"),
            vec!["manual query", "Burial Untrue"]
        );

        // A second album search right after keeps the 2 s start gap.
        let next = tokio::spawn({
            let gate = gate.clone();
            let slskd = Arc::clone(&slskd);
            async move {
                search_album_peers(&gate, slskd.as_ref(), "Burial", "Untrue", &HashSet::new()).await
            }
        });
        clock.wait_for_waiters(1).await;
        assert_eq!(slskd.call_count(SlskdCall::StartSearch), 2);
        clock.advance(crate::pacing::MIN_SEARCH_START_GAP);
        next.await.expect("join").expect("next album search");
        assert_eq!(slskd.call_count(SlskdCall::StartSearch), 3);
    }
}
