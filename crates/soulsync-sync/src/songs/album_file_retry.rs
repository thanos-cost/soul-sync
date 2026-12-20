//! The album file retry rule: when a `failed` album file may be enqueued again from the same
//! peer, and when it has used every retry.
//!
//! [`AlbumFileRecord::retry`] is the only code that reads `retry_count` and `date_failed` to make
//! a decision. Code that decides on an album file retry calls it and reads neither column.

use chrono::{DateTime, TimeDelta, Utc};

use crate::pacing::{ALBUM_FILE_RETRIES, ALBUM_FILE_RETRY_WAIT};

use super::types::{AlbumFileRecord, AlbumFileRetry, AlbumFileStatus};

impl AlbumFileRecord {
    /// The next album file retry of a `failed` file, or `None` for a file in another status.
    ///
    /// A file that used [`ALBUM_FILE_RETRIES`] retries is [`AlbumFileRetry::UsedUp`]. Otherwise
    /// its next retry may start [`ALBUM_FILE_RETRY_WAIT`] after its last failure. A row with no
    /// readable failure time, such as one that failed before sync schema v4, counts from its
    /// queue time, and a row with neither counts from the Unix epoch, so it is due at once.
    pub fn retry(&self) -> Option<AlbumFileRetry> {
        if self.status != AlbumFileStatus::Failed {
            return None;
        }
        if self.retry_count >= ALBUM_FILE_RETRIES {
            return Some(AlbumFileRetry::UsedUp);
        }
        let failed_at = self
            .date_failed
            .as_deref()
            .and_then(parse_utc)
            .or_else(|| parse_utc(&self.date_queued))
            .unwrap_or(DateTime::UNIX_EPOCH);
        let wait = TimeDelta::from_std(ALBUM_FILE_RETRY_WAIT).unwrap_or(TimeDelta::MAX);
        Some(AlbumFileRetry::Scheduled {
            number: self.retry_count + 1,
            not_before: failed_at
                .checked_add_signed(wait)
                .unwrap_or(DateTime::<Utc>::MAX_UTC),
        })
    }
}

fn parse_utc(raw: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw)
        .ok()
        .map(|at| at.with_timezone(&Utc))
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, TimeZone, Utc};

    use crate::slskd::{PeerUsername, RemotePath};

    use super::super::types::{AlbumFileId, AlbumFileRecord, AlbumFileRetry, AlbumFileStatus};
    use super::super::SongId;

    fn at(h: u32, m: u32, s: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 19, h, m, s)
            .single()
            .expect("valid time")
    }

    fn record(
        status: AlbumFileStatus,
        retry_count: u32,
        date_failed: Option<&str>,
    ) -> AlbumFileRecord {
        AlbumFileRecord {
            id: AlbumFileId::new(1).expect("id"),
            source_id: SongId::new("dc:album").expect("song id"),
            slsk_username: PeerUsername::new("peer").expect("peer"),
            filename: RemotePath::new("@@peer\\Album\\04.flac").expect("remote path"),
            size: 1000,
            extension: "flac".to_string(),
            status,
            date_queued: "2026-12-19T13:00:00Z".to_string(),
            date_downloaded: None,
            local_path: None,
            retry_count,
            date_failed: date_failed.map(String::from),
        }
    }

    #[test]
    fn a_failed_album_file_is_scheduled_one_hour_after_its_last_failure() {
        let first = record(AlbumFileStatus::Failed, 0, Some("2026-12-19T13:21:35Z"));
        assert_eq!(
            first.retry(),
            Some(AlbumFileRetry::Scheduled {
                number: 1,
                not_before: at(14, 21, 35),
            })
        );
        let third = record(AlbumFileStatus::Failed, 2, Some("2026-12-19T16:00:00Z"));
        assert_eq!(
            third.retry(),
            Some(AlbumFileRetry::Scheduled {
                number: 3,
                not_before: at(17, 0, 0),
            })
        );
    }

    #[test]
    fn a_failed_album_file_with_three_retries_used_is_used_up() {
        let file = record(AlbumFileStatus::Failed, 3, Some("2026-12-19T16:00:00Z"));
        assert_eq!(file.retry(), Some(AlbumFileRetry::UsedUp));
    }

    #[test]
    fn a_failed_album_file_without_a_failure_time_counts_from_its_queue_time() {
        for date_failed in [None, Some("not a time")] {
            let file = record(AlbumFileStatus::Failed, 0, date_failed);
            assert_eq!(
                file.retry(),
                Some(AlbumFileRetry::Scheduled {
                    number: 1,
                    not_before: at(14, 0, 0),
                }),
                "date_failed {date_failed:?}"
            );
        }
    }

    #[test]
    fn a_failed_album_file_with_no_readable_time_is_due_at_once() {
        let mut file = record(AlbumFileStatus::Failed, 1, None);
        file.date_queued = "garbage".to_string();
        assert_eq!(
            file.retry(),
            Some(AlbumFileRetry::Scheduled {
                number: 2,
                not_before: DateTime::UNIX_EPOCH + chrono::TimeDelta::hours(1),
            })
        );
    }

    #[test]
    fn an_album_file_that_is_not_failed_has_no_retry() {
        for status in [AlbumFileStatus::Queued, AlbumFileStatus::Downloaded] {
            let file = record(status, 1, Some("2026-12-19T13:21:35Z"));
            assert_eq!(file.retry(), None, "{status}");
        }
    }
}
