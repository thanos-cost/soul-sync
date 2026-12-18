//! Typed slskd 0.26.2 transfer states and the poller's verdicts.
//!
//! `DownloadTransfer::state` arrives as slskd's compound flag string (`"Queued, Remotely"`,
//! `"Completed, TimedOut"`). [`TransferState::parse`] turns every string that
//! slskd 0.26.2 documents into a variant, and anything
//! else into [`TransferState::Unknown`] with the raw text, never into a default.
//! [`TransferVerdict`] names each row of the poller decision matrix.
//! `Transfers` decides which verdict applies from the state plus what SoulSync knows (its own cancels,
//! byte progress across polls, whether slskd has logged in since its restart).

/// One parsed `TransferStates` value of a download.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TransferState {
    /// `"Requested"` (bit 1): waiting for the peer's `TransferResponse`.
    Requested,
    /// `"Queued, Locally"` (2050): in slskd's own queue, also shown during retry backoff.
    QueuedLocally,
    /// `"Queued, Remotely"` (4098): in the peer's upload queue, with no time limit.
    QueuedRemotely,
    /// Bare `"Queued"` (2): slskd's fallback for a malfunction.
    Queued,
    /// `"Initializing"` (4): opening the transfer connection.
    Initializing,
    /// `"InProgress"` (8): bytes are being read.
    InProgress,
    /// `"Completed"` (16) with its disposition flag.
    Completed(TransferEnd),
    /// Any state string SoulSync does not define, kept verbatim.
    Unknown(String),
}

/// How a completed transfer ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TransferEnd {
    /// `"Completed, Succeeded"` (48). The file may not have moved out of `incomplete/` yet.
    Succeeded,
    /// `"Completed, Cancelled"` (80). Never retried by slskd.
    Cancelled,
    /// `"Completed, TimedOut"` (144). Retried by slskd while `attempts < 3`; also the enqueue
    /// timer's first write before `Cancelled`.
    TimedOut,
    /// `"Completed, Errored"` (272). Retried by slskd while `attempts < 3`; also a cancel during
    /// slskd's retry wait, and every unfinished download after an slskd restart.
    Errored,
    /// `"Completed, Rejected"` (528). Never retried by slskd.
    Rejected,
    /// `"Completed, Aborted"` (1040), a size mismatch. Never retried by slskd.
    Aborted,
    /// Bare `"Completed"` (16), slskd's fallback for a malfunction.
    Unspecified,
}

impl TransferState {
    /// Parse slskd's compound state string. Case and spacing around the `", "` separator are
    /// tolerated; flag order is not significant. Unlisted combinations become
    /// [`TransferState::Unknown`].
    pub fn parse(raw: &str) -> Self {
        let mut flags: Vec<String> = raw
            .split(',')
            .map(|part| part.trim().to_ascii_lowercase())
            .filter(|part| !part.is_empty())
            .collect();
        flags.sort();
        let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
        match flags.as_slice() {
            ["requested"] => Self::Requested,
            ["locally", "queued"] => Self::QueuedLocally,
            ["queued", "remotely"] => Self::QueuedRemotely,
            ["queued"] => Self::Queued,
            ["initializing"] => Self::Initializing,
            ["inprogress"] => Self::InProgress,
            ["completed"] => Self::Completed(TransferEnd::Unspecified),
            ["completed", "succeeded"] => Self::Completed(TransferEnd::Succeeded),
            ["cancelled", "completed"] => Self::Completed(TransferEnd::Cancelled),
            ["completed", "timedout"] => Self::Completed(TransferEnd::TimedOut),
            ["completed", "errored"] => Self::Completed(TransferEnd::Errored),
            ["completed", "rejected"] => Self::Completed(TransferEnd::Rejected),
            ["aborted", "completed"] => Self::Completed(TransferEnd::Aborted),
            _ => Self::Unknown(raw.to_string()),
        }
    }

    /// `true` for every `Completed` state.
    pub fn is_completed(&self) -> bool {
        matches!(self, Self::Completed(_))
    }

    /// `true` for the states slskd groups as queued or in progress.
    pub fn is_active(&self) -> bool {
        matches!(
            self,
            Self::Requested
                | Self::QueuedLocally
                | Self::QueuedRemotely
                | Self::Queued
                | Self::Initializing
                | Self::InProgress
        )
    }
}

/// What one observed transfer means for its song, one variant per case of the poller's
/// decision matrix plus the restart cases.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TransferVerdict {
    /// Active state and `bytesTransferred` grew since the last poll: reset the stall counter.
    Progressing,
    /// Active state and no byte progress: a stall candidate. Add active time to the counter.
    NoProgress,
    /// `"Completed, Succeeded"` with no `exception`, but the file is not in the staging folder
    /// yet. Wait for a later poll; never mark it missing on the first poll.
    SucceededAwaitingFile,
    /// `"Completed, Succeeded"` and the file is in the staging folder.
    SucceededWithFile,
    /// `"Completed, Succeeded"` with `exception` set: slskd's move failed and the complete file
    /// stays at its `incomplete/` path. Do not wait for it in `downloads/`.
    SucceededMoveFailed,
    /// Any terminal state after SoulSync sent `DELETE` for this transfer.
    CancelledBySoulSync,
    /// `Rejected`, `Aborted`, or `Cancelled` from the peer or slskd, or `Errored`/`TimedOut` with
    /// `attempts >= 3`. slskd will not retry it.
    TerminalFailure(TransferEnd),
    /// `Errored`/`TimedOut` with `attempts < 3`: possibly slskd's retry flash. Confirm on the next
    /// poll.
    PossibleRetryFlash(TransferEnd),
    /// `"Completed, Errored"` with exception `"Application shut down"` before slskd has logged in
    /// since its restart. Wait for slskd's own re-enqueue.
    RestartArtifact,
    /// The same row once slskd has logged in and no newer row exists for the same
    /// `(username, filename)`: slskd will never retry it, so SoulSync re-enqueues or replaces it.
    RestartOrphan,
    /// A state [`TransferState::parse`] did not recognize. Logged with the raw text and left
    /// untouched.
    UnknownState(String),
}

/// slskd 0.26.2's default `retry.attempts` (`Options.cs:1004-1029`). A failed attempt
/// below it may be retried.
const SLSKD_RETRY_ATTEMPTS: u32 = 3;

/// `exception` slskd writes on every unfinished download at startup (`Application.cs:100`).
pub(crate) const APPLICATION_SHUT_DOWN: &str = "Application shut down";

/// What [`classify`] needs besides the row itself.
#[derive(Debug, Clone, Copy)]
pub(crate) struct VerdictInput<'a> {
    pub(crate) state: &'a TransferState,
    pub(crate) attempts: u32,
    pub(crate) exception: Option<&'a str>,
    pub(crate) bytes_transferred: u64,
    /// SoulSync sent `DELETE` for this transfer ID.
    pub(crate) cancelled_by_soulsync: bool,
    /// slskd reports connected and logged in this tick.
    pub(crate) logged_in: bool,
    /// `stall_check_bytes` recorded at the previous tick.
    pub(crate) previous_bytes: Option<u64>,
    /// The finished file is in the downloads folder. Read only for `"Completed, Succeeded"`
    /// without an `exception`.
    pub(crate) file_present: bool,
}

/// Decide the verdict for one transfer, following the poller decision matrix
/// case by case.
pub(crate) fn classify(input: VerdictInput<'_>) -> TransferVerdict {
    // "Any terminal state after SoulSync sent DELETE for this id: Cancelled by SoulSync", because
    // a cancel during slskd's retry wait reads back as "Completed, Errored".
    if input.cancelled_by_soulsync && input.state.is_completed() {
        return TransferVerdict::CancelledBySoulSync;
    }
    match input.state {
        TransferState::Completed(TransferEnd::Succeeded) => {
            // "Completed, Succeeded with exception present: succeeded download whose move to
            // downloads/ failed"; without it, "wait for file move".
            if input.exception.is_some() {
                TransferVerdict::SucceededMoveFailed
            } else if input.file_present {
                TransferVerdict::SucceededWithFile
            } else {
                TransferVerdict::SucceededAwaitingFile
            }
        }
        // "Completed, Errored and exception == Application shut down: restart artifact (wait for
        // login or re-enqueue)". Once logged in, the row is still listed only when slskd did not
        // re-enqueue it ("An offline peer loses its transfers for good").
        TransferState::Completed(TransferEnd::Errored)
            if input.exception == Some(APPLICATION_SHUT_DOWN) =>
        {
            if input.logged_in {
                TransferVerdict::RestartOrphan
            } else {
                TransferVerdict::RestartArtifact
            }
        }
        // "Rejected, Aborted, Cancelled: terminal failure (never retried by slskd)", whichever
        // attempt produced them.
        TransferState::Completed(
            end @ (TransferEnd::Rejected | TransferEnd::Aborted | TransferEnd::Cancelled),
        ) => TransferVerdict::TerminalFailure(*end),
        // "Errored, TimedOut with attempts >= 3: terminal failure"; below that, "possible in-flight
        // retry flash; confirm on next poll".
        TransferState::Completed(end @ (TransferEnd::Errored | TransferEnd::TimedOut)) => {
            if input.attempts >= SLSKD_RETRY_ATTEMPTS {
                TransferVerdict::TerminalFailure(*end)
            } else {
                TransferVerdict::PossibleRetryFlash(*end)
            }
        }
        TransferState::Completed(TransferEnd::Unspecified) => {
            TransferVerdict::UnknownState("Completed".to_string())
        }
        // Active states: "bytesTransferred increasing: active progress"; "unchanged across polls:
        // stalled candidate".
        state if state.is_active() => match input.previous_bytes {
            Some(previous) if previous == input.bytes_transferred => TransferVerdict::NoProgress,
            _ => TransferVerdict::Progressing,
        },
        TransferState::Unknown(raw) => TransferVerdict::UnknownState(raw.clone()),
        other => TransferVerdict::UnknownState(format!("{other:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_slskd_wire_string_has_its_own_variant() {
        let cases = [
            ("Requested", TransferState::Requested),
            ("Queued, Locally", TransferState::QueuedLocally),
            ("Queued, Remotely", TransferState::QueuedRemotely),
            ("Queued", TransferState::Queued),
            ("Initializing", TransferState::Initializing),
            ("InProgress", TransferState::InProgress),
            (
                "Completed",
                TransferState::Completed(TransferEnd::Unspecified),
            ),
            (
                "Completed, Succeeded",
                TransferState::Completed(TransferEnd::Succeeded),
            ),
            (
                "Completed, Cancelled",
                TransferState::Completed(TransferEnd::Cancelled),
            ),
            (
                "Completed, TimedOut",
                TransferState::Completed(TransferEnd::TimedOut),
            ),
            (
                "Completed, Errored",
                TransferState::Completed(TransferEnd::Errored),
            ),
            (
                "Completed, Rejected",
                TransferState::Completed(TransferEnd::Rejected),
            ),
            (
                "Completed, Aborted",
                TransferState::Completed(TransferEnd::Aborted),
            ),
        ];
        for (raw, expected) in cases {
            assert_eq!(TransferState::parse(raw), expected, "{raw}");
        }
        assert_eq!(
            TransferState::parse("remotely,queued "),
            TransferState::QueuedRemotely
        );
    }

    #[test]
    fn unlisted_strings_stay_unknown_with_their_raw_text() {
        for raw in [
            "",
            "None",
            "Completed, Succeeded, Errored",
            "Queued, Teleported",
            "Paused",
        ] {
            assert_eq!(
                TransferState::parse(raw),
                TransferState::Unknown(raw.to_string()),
                "{raw:?}"
            );
        }
        let unknown = TransferState::parse("Paused");
        assert!(!unknown.is_active());
        assert!(!unknown.is_completed());
        assert!(TransferState::parse("InProgress").is_active());
        assert!(TransferState::parse("Completed, Rejected").is_completed());
    }
}
