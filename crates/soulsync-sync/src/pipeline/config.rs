use std::time::Duration;

use crate::pacing;

/// The pacing and limit numbers one pipeline run uses. [`Default`] takes every value from
/// [`crate::pacing`], which cites the line of the legacy setup for each value the legacy setup
/// had. Tests keep the defaults and move a `FakeClock` instead of shrinking them, except the
/// desktop test engine, which sets `login_checks_required` to 1 because its `FakeClock` moves only
/// when a test moves it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PipelinePacingConfig {
    pub no_match_delay: Duration,
    pub match_delay: Duration,
    pub album_enqueued_delay: Duration,
    pub album_not_found_delay: Duration,
    pub max_queries_per_track: usize,
    pub max_album_browses: usize,
    pub album_browse_timeout: Duration,
    pub track_search_timeout: Duration,
    pub album_search_timeout: Duration,
    pub circuit_breaker_consecutive_errors: u32,
    pub queue_cap: usize,
    pub album_max_attempts: u32,
    pub album_mid_loop_poll_every: usize,
    pub mid_run_poll_interval: Duration,
    pub retry_cooldown_days: u32,
    pub upgrade_check_cooldown_days: u32,
    pub login_checks_required: u32,
    pub login_check_gap: Duration,
    pub login_wait_limit: Duration,
}

impl Default for PipelinePacingConfig {
    fn default() -> Self {
        Self {
            no_match_delay: pacing::NO_MATCH_DELAY,
            match_delay: pacing::MATCH_DELAY,
            album_enqueued_delay: pacing::ALBUM_ENQUEUED_DELAY,
            album_not_found_delay: pacing::ALBUM_NOT_FOUND_DELAY,
            max_queries_per_track: pacing::MAX_QUERIES_PER_TRACK,
            max_album_browses: pacing::MAX_ALBUM_BROWSES,
            album_browse_timeout: pacing::ALBUM_BROWSE_TIMEOUT,
            track_search_timeout: pacing::TRACK_SEARCH_TIMEOUT,
            album_search_timeout: pacing::ALBUM_SEARCH_TIMEOUT,
            circuit_breaker_consecutive_errors: pacing::CIRCUIT_BREAKER_CONSECUTIVE_ERRORS,
            queue_cap: pacing::QUEUE_CAP,
            album_max_attempts: pacing::ALBUM_MAX_ATTEMPTS,
            album_mid_loop_poll_every: pacing::ALBUM_MID_LOOP_POLL_EVERY,
            mid_run_poll_interval: pacing::MID_RUN_POLL_INTERVAL,
            retry_cooldown_days: pacing::RETRY_COOLDOWN_DAYS,
            upgrade_check_cooldown_days: pacing::UPGRADE_CHECK_COOLDOWN_DAYS,
            login_checks_required: pacing::LOGIN_CHECKS_REQUIRED,
            login_check_gap: pacing::LOGIN_CHECK_GAP,
            login_wait_limit: pacing::LOGIN_WAIT_LIMIT,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_carry_the_tuned_numbers() {
        let config = PipelinePacingConfig::default();
        assert_eq!(config.no_match_delay, Duration::from_secs(2));
        assert_eq!(config.match_delay, Duration::ZERO);
        assert_eq!(config.album_enqueued_delay, Duration::from_secs(2));
        assert_eq!(config.album_not_found_delay, Duration::ZERO);
        assert_eq!(config.max_queries_per_track, 4);
        assert_eq!(config.max_album_browses, 5);
        assert_eq!(config.album_browse_timeout, Duration::from_secs(45));
        assert_eq!(config.track_search_timeout, Duration::from_secs(10));
        assert_eq!(config.album_search_timeout, Duration::from_secs(15));
        assert_eq!(config.circuit_breaker_consecutive_errors, 3);
        assert_eq!(config.queue_cap, 1000);
        assert_eq!(config.album_max_attempts, 10);
        assert_eq!(config.album_mid_loop_poll_every, 10);
        assert_eq!(config.mid_run_poll_interval, Duration::from_secs(60));
        assert_eq!(config.retry_cooldown_days, 7);
        assert_eq!(config.upgrade_check_cooldown_days, 7);
        assert_eq!(config.login_checks_required, 2);
        assert_eq!(config.login_check_gap, Duration::from_secs(5));
        assert_eq!(config.login_wait_limit, Duration::from_secs(180));
    }
}
