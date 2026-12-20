//! The login wait every search waits behind: slskd must report logged in on a number of checks
//! in a row, one gap apart. The scheduler waits this way after a wake, a resume or a launch that
//! owes a run, and every pipeline run waits this way before its first search.

use std::time::Duration;

use crate::clock::Clock;

use super::{Slskd, SlskdError};

/// How many logged-in checks in a row the wait needs, and the gap between two checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LoginChecks {
    pub required: u32,
    pub gap: Duration,
}

/// Return once slskd has reported logged in on `checks.required` checks in a row,
/// `checks.gap` apart. A failed check starts the count again and goes to `on_failed_check`. A
/// connection that went stale during sleep, or a helper that is reconnecting, fails a check.
pub(crate) async fn wait_for_login(
    slskd: &dyn Slskd,
    clock: &dyn Clock,
    checks: LoginChecks,
    mut on_failed_check: impl FnMut(&SlskdError),
) {
    let mut passes = 0;
    loop {
        match slskd.ensure_ready().await {
            Ok(_) => passes += 1,
            Err(error) => {
                passes = 0;
                on_failed_check(&error);
            }
        }
        if passes >= checks.required.max(1) {
            return;
        }
        clock.sleep(checks.gap).await;
    }
}
