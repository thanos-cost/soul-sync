use std::time::Duration;

use crate::clock::Clock;

use super::{Slskd, SlskdError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LoginChecks {
    pub required: u32,
    pub gap: Duration,
}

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
