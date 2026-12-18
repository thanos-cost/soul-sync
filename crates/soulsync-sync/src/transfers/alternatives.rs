//! Alternative-peer search for a stalled or failed track, ported from
//! `automator/poller.py::_queue_alternative_source` (lines 652-693).

use std::collections::HashSet;

use crate::cancel::CancelToken;
use crate::pacing;
use crate::search_strategy::{
    build_query_rounds, select_best, SelectedCandidate, LOSSLESS_EXTENSIONS, MAX_SIZE_BYTES,
    MIN_SIZE_BYTES,
};
use crate::slskd::{PeerUsername, SearchOptions, SlskdError};

use super::TransfersDeps;

/// How one alternative-peer search ended.
#[derive(Debug)]
pub(super) enum AlternativeSearch {
    /// The best matching file from a peer that is not excluded.
    Found(SelectedCandidate),
    /// Every query ran and none matched.
    NotFound,
    /// The cycle's `CancelToken` fired; the song keeps its status.
    Interrupted,
    /// A search failed; the song keeps its status and the next cycle tries again.
    Failed(SlskdError),
}

/// `true` when `format` (with or without its dot) is a lossless extension.
pub(super) fn is_lossless_format(format: &str) -> bool {
    let trimmed = format.trim().trim_start_matches('.').to_ascii_lowercase();
    !trimmed.is_empty()
        && LOSSLESS_EXTENSIONS
            .iter()
            .any(|ext| ext.trim_start_matches('.') == trimmed)
}

/// Run up to [`pacing::MAX_QUERIES_PER_TRACK`] queries (two rounds of two) through the shared
/// `SearchGate`, skipping `excluded` peers. After a query with no result, with no match, or with
/// only a lossy match for a lossless target, wait [`pacing::NO_MATCH_DELAY`] on the `Clock`
/// (pacing contract rule 3); stop at the first match (rule 4).
pub(super) async fn search_alternative(
    deps: &TransfersDeps,
    cancel: &CancelToken,
    artist: &str,
    title: &str,
    excluded: &HashSet<PeerUsername>,
    require_lossless: bool,
) -> AlternativeSearch {
    let queries = build_query_rounds(artist, title)
        .into_iter()
        .flat_map(|round| {
            let match_title = round.match_title;
            round
                .queries
                .into_iter()
                .map(move |query| (query, match_title.clone()))
        })
        .take(pacing::MAX_QUERIES_PER_TRACK);

    for (query, match_title) in queries {
        if cancel.is_cancelled() {
            return AlternativeSearch::Interrupted;
        }
        tracing::info!(
            query = %query,
            excluded_peers = excluded.len(),
            "searching for an alternative peer"
        );
        let search =
            deps.search_gate
                .search(deps.slskd.as_ref(), &query, SearchOptions::track_search());
        let responses = tokio::select! {
            biased;
            () = cancel.cancelled() => return AlternativeSearch::Interrupted,
            result = search => match result {
                Ok(responses) => responses,
                Err(err) => return AlternativeSearch::Failed(err),
            },
        };
        let candidates: Vec<_> = responses
            .into_iter()
            .filter(|response| !excluded.contains(&response.username))
            .collect();
        let best = select_best(
            &candidates,
            artist,
            &match_title,
            MIN_SIZE_BYTES,
            MAX_SIZE_BYTES,
        );
        match best {
            Some(found) if !require_lossless || is_lossless_format(&found.format) => {
                return AlternativeSearch::Found(found);
            }
            Some(found) => {
                tracing::info!(
                    format = %found.format,
                    "skipping a lower-quality alternative for a lossless target"
                );
            }
            None => {}
        }
        tokio::select! {
            biased;
            () = cancel.cancelled() => return AlternativeSearch::Interrupted,
            () = deps.clock.sleep(pacing::NO_MATCH_DELAY) => {}
        }
    }
    AlternativeSearch::NotFound
}
