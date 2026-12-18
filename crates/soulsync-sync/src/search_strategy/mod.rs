//! Search ranking, track selection, query-round generation, and album folder discovery.
//!
//! # Architecture and design choice
//!
//! Two shapes were compared for this module.
//!
//! 1. Put all ranking, query building, and album selection behind a single stateful
//!    `SearchStrategy` struct that owns an `HttpSlskd` client and reads SQLite directly. That
//!    shape forces every unit test and golden vector test to construct databases and network
//!    mocks, and blocks manual search from reusing ranking on already-fetched responses.
//! 2. Keep quality ranking, track matching, candidate selection, query-round generation, and
//!    album directory scoring as pure functions over typed domain values (so golden vector files
//!    test them directly with zero I/O), and pass `&dyn Slskd` into the async album discovery
//!    functions so callers inject [`crate::slskd::InMemorySlskd`] in tests and
//!    [`crate::slskd::HttpSlskd`] in production.
//!
//! This module uses shape 2.

mod album;
mod quality;
mod query_rounds;
#[cfg(test)]
mod vectors;

pub use album::{
    browse_and_select_folder, build_album_query, find_matching_folders, run_album_search,
    score_directory, search_album_peers, select_best_folder, AlbumAudioFile, AlbumSearchOptions,
    DirectoryScore, MatchedAlbumDirectory, PeerAlbumFolderCandidate, SearchStrategyError,
    SelectedAlbumFolder, ALBUM_SEARCH_TIMEOUT, MAX_ALBUM_AUDIO_FILES, MAX_PEERS_TO_BROWSE,
};
pub use quality::{
    extract_extension, extract_words, format_tier, get_basename, matches_track, normalize_text,
    rank_candidates, rank_flat_candidates, select_best, CandidateFileInput, QualityTier,
    RankOptions, RankedCandidate, SelectedCandidate, AUDIO_EXTENSIONS, LOSSLESS_EXTENSIONS,
    MAX_SIZE_BYTES, MIN_SIZE_BYTES,
};
pub use query_rounds::{build_query_rounds, QueryRound};
