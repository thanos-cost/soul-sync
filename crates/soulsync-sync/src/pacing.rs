//! Every search-pacing, queue, retry, stall, and engine-timing number Phase 5 uses, in one place.
//!
//! The first section ports the 15-row pacing contract for `SearchGate` and
//! `Pipeline`. Each constant names its row
//! and the line of the legacy setup it comes from. `SearchGate`, `Pipeline`, and
//! `Transfers` read these constants, directly or through
//! [`crate::pipeline::PipelinePacingConfig`], and no other file repeats the numbers.
//!
//! The second section holds engine timings the legacy setup never had, because it ran once a day
//! and never slept. Those values are design decisions made for Phase 5.

use std::time::Duration;

// ---------------------------------------------------------------------------------------------
// Pacing contract rows 1 to 15 (ported from the legacy setup).
// ---------------------------------------------------------------------------------------------

/// Row 1. Searches in flight through `SearchGate` across pipeline, alternative-peer, album, and
/// manual searches. A manual search opened during a run waits for the running search.
pub const SEARCHES_IN_FLIGHT: usize = 1;

/// Row 2. Minimum time between two search starts, enforced by `SearchGate` on `Clock`. From the
/// legacy setup's 2 s wait before the first poll (`shared/soulsync_core/slskd_gateway.py:184`).
pub const MIN_SEARCH_START_GAP: Duration = Duration::from_secs(2);

/// Row 3. Delay after a track, upgrade, or alternative-peer query with no match
/// (`automator/main.py:361-362`, `automator/main.py:808-809`, `automator/poller.py:672-693`).
pub const NO_MATCH_DELAY: Duration = Duration::from_secs(2);

/// Row 4. Delay after a matched query beyond row 2: none. The loops `break` before the sleep.
pub const MATCH_DELAY: Duration = Duration::ZERO;

/// Row 5. Delay after an album that reached the enqueue step (`automator/main.py:691-692`).
pub const ALBUM_ENQUEUED_DELAY: Duration = Duration::from_secs(2);

/// Row 5. Delay after an album search or browse that found nothing: none, because `continue`
/// skips the sleep (`automator/main.py:564-592`).
pub const ALBUM_NOT_FOUND_DELAY: Duration = Duration::ZERO;

/// Row 6. Queries per track, upgrade, or alternative-peer item: two rounds of two
/// (`automator/main.py:215-251`).
pub const MAX_QUERIES_PER_TRACK: usize = 4;

/// Row 6. Queries per album (`automator/main.py:530`).
pub const MAX_QUERIES_PER_ALBUM: usize = 1;

/// Row 6. Peer browses per album after its query (`automator/album_search.py:35`).
pub const MAX_ALBUM_BROWSES: usize = 5;

/// Row 6. Timeout of one album peer browse (`automator/album_search.py:253-360`).
pub const ALBUM_BROWSE_TIMEOUT: Duration = Duration::from_secs(45);

/// Row 7. `searchTimeout` for track, upgrade, and alternative-peer queries
/// (`automator/slskd_client.py:67`).
pub const TRACK_SEARCH_TIMEOUT: Duration = Duration::from_millis(10_000);

/// Row 7. `searchTimeout` for album queries (`automator/album_search.py:38`).
pub const ALBUM_SEARCH_TIMEOUT: Duration = Duration::from_millis(15_000);

/// Row 7. `searchTimeout` for manual searches, unchanged from Phase 3
/// (`crates/soulsync-sync/src/slskd/types.rs:474-479`).
pub const MANUAL_SEARCH_TIMEOUT: Duration = Duration::from_millis(30_000);

/// Row 8. `filterResponses` on every automated search (`slskd_gateway.py:181-183`).
pub const SEARCH_FILTER_RESPONSES: bool = true;

/// Row 8. `maximumPeerQueueLength` on every automated search (`slskd_gateway.py:181-183`).
pub const SEARCH_MAX_PEER_QUEUE_LENGTH: u32 = 50;

/// Row 8. `minimumPeerUploadSpeed` on every automated search (`slskd_gateway.py:181-183`).
pub const SEARCH_MIN_PEER_UPLOAD_SPEED: u32 = 0;

/// Row 9. Wait before the first poll of a started search (`slskd_gateway.py:184`).
pub const SEARCH_FIRST_POLL_DELAY: Duration = Duration::from_secs(2);

/// Row 9. Interval between polls of one search (`slskd_gateway.py:16`, `slskd_gateway.py:257`).
pub const SEARCH_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Row 9. Upper bound of the grace added to `searchTimeout` for the client deadline: the deadline
/// is `timeout + min(SEARCH_DEADLINE_MAX_GRACE, timeout)` (`slskd_gateway.py:210-211`). At the
/// deadline, `PUT` to stop, wait for `endedAt`, read `/responses`, then `DELETE`.
pub const SEARCH_DEADLINE_MAX_GRACE: Duration = Duration::from_secs(10);

/// Row 9. Client deadline of one search with `search_timeout`.
pub fn search_deadline(search_timeout: Duration) -> Duration {
    search_timeout.saturating_add(search_timeout.min(SEARCH_DEADLINE_MAX_GRACE))
}

/// Row 10. Waits before each retry of a `POST /api/v0/searches` that slskd answered with `429`
/// (`crates/soulsync-sync/src/manual_search.rs:343-354`).
pub const RATE_LIMIT_RETRY_DELAYS: [Duration; 3] = [
    Duration::from_millis(50),
    Duration::from_millis(150),
    Duration::from_millis(300),
];

/// Row 10. A `Retry-After` longer than this ends the retries instead of waiting.
pub const RATE_LIMIT_MAX_RETRY_AFTER: Duration = Duration::from_secs(2);

/// Row 11. Consecutive slskd errors that abort a search loop (`automator/main.py:201`).
pub const CIRCUIT_BREAKER_CONSECUTIVE_ERRORS: u32 = 3;

/// Row 12. Free queue slots counted once per loop (`automator/main.py:199`). After the cap the
/// track loop keeps searching and defers matches (`automator/main.py:376-384`); the upgrade loop
/// stops (`automator/main.py:769-771`).
pub const QUEUE_CAP: usize = 1000;

/// Row 13. Album attempts before the album is marked `not_found` (`automator/main.py:530`).
pub const ALBUM_MAX_ATTEMPTS: u32 = 10;

/// Row 13. One transfer poll after every this many album searches, skipped when that album found
/// nothing (`automator/main.py:576-592`, `automator/main.py:669`).
pub const ALBUM_MID_LOOP_POLL_EVERY: usize = 10;

/// Row 14. Cooldown before `not_found`, `no_match`, and `stalled` songs retry
/// (`automator/main.py:716`).
pub const RETRY_COOLDOWN_DAYS: u32 = 7;

/// Row 14. Cooldown between upgrade checks of one delivered MP3 (`automator/main.py:716`).
pub const UPGRADE_CHECK_COOLDOWN_DAYS: u32 = 7;

/// Row 14. Alternative sources tried per song before `stalled_waiting`
/// (`automator/poller.py:54-56`).
pub const MAX_ALTERNATIVE_SOURCES: u32 = 3;

/// Row 14. Active time without byte progress after which a track transfer counts as stalled
/// (`automator/poller.py:54-56`). Compared against `songs.stall_active_secs`, never wall time.
pub const TRACK_STALL_ACTIVE: Duration = Duration::from_secs(24 * 60 * 60);

/// Row 14. Active time without byte progress after which an album transfer counts as stalled
/// (`automator/poller.py:54-56`).
pub const ALBUM_STALL_ACTIVE: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// Row 15. Searches per run: no cap (`automator/state.py:484-498`).
pub const SEARCHES_PER_RUN_CAP: Option<usize> = None;

// ---------------------------------------------------------------------------------------------
// Engine timings with no equivalent in the legacy setup (decided in the Phase 5 design).
// ---------------------------------------------------------------------------------------------

/// Interval of `Scheduler`'s active transfer poll ticks while awake, and the most active time one
/// tick may add to a stall counter. Matches the Downloads page's former 10 s refresh.
pub const ACTIVE_POLL_INTERVAL: Duration = Duration::from_secs(10);

/// Interval between periodic transfer polls and deliveries inside long pipeline search loops so
/// finished downloads are delivered without waiting for every remaining search to finish.
pub const MID_RUN_POLL_INTERVAL: Duration = Duration::from_secs(60);

/// Gap between two checks of the login wait.
pub const LOGIN_CHECK_GAP: Duration = Duration::from_secs(5);

/// Consecutive logged-in checks the login wait requires.
pub const LOGIN_CHECKS_REQUIRED: u32 = 2;

/// The longest one login wait of a pipeline run lasts, before its first search or after a search
/// fails while slskd is logged out. A run still waiting at this limit skips the rest of its
/// searches and its transfer poll.
pub const LOGIN_WAIT_LIMIT: Duration = Duration::from_secs(3 * 60);

/// How long `Scheduler::shutdown` waits for a cancelled run to finish its current step before it
/// marks the run `interrupted` itself.
pub const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

/// Window in which `CoalescingSyncEventObserver` merges `sync:changed` bursts and keeps only the
/// latest `downloads:progress` snapshot.
pub const SYNC_EVENT_COALESCE_WINDOW: Duration = Duration::from_millis(250);

// ---------------------------------------------------------------------------------------------
// Abandoned staged files (decided after code review).
// ---------------------------------------------------------------------------------------------

/// How long a staged binding stays released before the staging delete rule's `Abandoned` reason
/// may delete its file: the album retry cooldown, [`RETRY_COOLDOWN_DAYS`].
pub const ABANDONED_STAGED_FILE_AGE: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// The most abandoned staged files one pipeline run deletes. The cleanup logs how many it held
/// back for the next run.
pub const ABANDONED_DELETES_PER_RUN: usize = 20;

// ---------------------------------------------------------------------------------------------
// Album file retry (decided 2026-12-20).
// ---------------------------------------------------------------------------------------------

/// Album file retries one failed file gets from the same peer before its album resets.
pub const ALBUM_FILE_RETRIES: u32 = 3;

/// Wall clock time between an album file's last failure and its next album file retry.
pub const ALBUM_FILE_RETRY_WAIT: Duration = Duration::from_secs(60 * 60);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn search_deadline_adds_at_most_ten_seconds_of_grace() {
        assert_eq!(
            search_deadline(TRACK_SEARCH_TIMEOUT),
            Duration::from_secs(20)
        );
        assert_eq!(
            search_deadline(ALBUM_SEARCH_TIMEOUT),
            Duration::from_secs(25)
        );
        assert_eq!(
            search_deadline(Duration::from_secs(3)),
            Duration::from_secs(6)
        );
        assert_eq!(search_deadline(Duration::MAX), Duration::MAX);
    }
}
