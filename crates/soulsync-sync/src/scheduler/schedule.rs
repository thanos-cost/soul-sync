//! When the daily `"HH:MM"` next falls.

use chrono::{DateTime, Local, NaiveDate, TimeDelta, TimeZone, Utc};

use crate::settings::ScheduledTime;

use super::ScheduleTimeZone;

/// The first moment after `after` at which the wall clock in `zone` reads `time`.
///
/// On the day clocks go forward, a time inside the skipped hour falls one hour later. On the day
/// they go back, a time that occurs twice counts once.
pub(super) fn next_occurrence(
    zone: ScheduleTimeZone,
    time: ScheduledTime,
    after: DateTime<Utc>,
) -> DateTime<Utc> {
    match zone {
        ScheduleTimeZone::SystemLocal => next_in(&Local, time, after),
        ScheduleTimeZone::Fixed(offset) => next_in(&offset, time, after),
    }
}

fn next_in<Tz: TimeZone>(zone: &Tz, time: ScheduledTime, after: DateTime<Utc>) -> DateTime<Utc> {
    let today = after.with_timezone(zone).date_naive();
    std::iter::successors(Some(today), NaiveDate::succ_opt)
        // Today, tomorrow, and one more in case a zone change swallows a whole day.
        .take(3)
        .filter_map(|date| instant_on(zone, date, time))
        .find(|instant| *instant > after)
        .unwrap_or_else(|| after + TimeDelta::days(1))
}

fn instant_on<Tz: TimeZone>(
    zone: &Tz,
    date: NaiveDate,
    time: ScheduledTime,
) -> Option<DateTime<Utc>> {
    let wall = date.and_hms_opt(u32::from(time.hour()), u32::from(time.minute()), 0)?;
    zone.from_local_datetime(&wall)
        .earliest()
        .or_else(|| {
            zone.from_local_datetime(&(wall + TimeDelta::hours(1)))
                .earliest()
        })
        .map(|instant| instant.with_timezone(&Utc))
}
