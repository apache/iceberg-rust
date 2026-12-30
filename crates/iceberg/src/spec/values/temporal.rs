// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Temporal value conversions for dates, times, and timestamps

use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, NaiveTime, TimeDelta, TimeZone, Utc};

pub(crate) mod date {
    use super::*;

    pub(crate) fn date_to_days(date: &NaiveDate) -> i32 {
        date.signed_duration_since(
            // This is always the same and shouldn't fail
            NaiveDate::from_ymd_opt(1970, 1, 1).unwrap(),
        )
        .num_days() as i32
    }

    /// Returns `None` when the result is outside chrono's representable range.
    pub(crate) fn try_days_to_date(days: i32) -> Option<NaiveDate> {
        DateTime::UNIX_EPOCH
            .checked_add_signed(TimeDelta::try_days(i64::from(days))?)
            .map(|dt| dt.naive_utc().date())
    }

    pub(crate) fn days_to_date(days: i32) -> NaiveDate {
        try_days_to_date(days).expect("date outside chrono's representable range")
    }

    /// The Gregorian calendar repeats every 400 years, which is this many days.
    const DAYS_PER_400_YEARS: i64 = 146_097;

    /// Proleptic Gregorian year, month and day of `days` since the epoch.
    ///
    /// Unlike [`days_to_date`] this covers every `i32`: the day is moved into the
    /// 400-year cycle starting at 1970, which chrono can represent, and the
    /// skipped years are added back.
    pub(crate) fn days_to_ymd(days: i32) -> (i32, u32, u32) {
        let days = i64::from(days);
        let date = days_to_date(days.rem_euclid(DAYS_PER_400_YEARS) as i32);
        let year = i64::from(date.year()) + 400 * days.div_euclid(DAYS_PER_400_YEARS);
        // An `i32` day stays within the years -5877641..=5881580.
        (year as i32, date.month(), date.day())
    }

    /// Formats `days` since the epoch as an ISO-8601 date, for every `i32`.
    ///
    /// Years outside `0..=9999` carry a sign, as chrono and Java's `ISO_LOCAL_DATE`
    /// write them.
    pub(crate) fn days_to_iso_string(days: i32) -> String {
        let (year, month, day) = days_to_ymd(days);
        if (0..=9999).contains(&year) {
            format!("{year:04}-{month:02}-{day:02}")
        } else {
            format!("{year:+05}-{month:02}-{day:02}")
        }
    }

    /// Parses an ISO-8601 date whose year chrono cannot represent, such as
    /// `+294247-01-10`. Returns `None` if the string is not a date or the day
    /// does not fit an `i32`.
    pub(crate) fn iso_string_to_days(s: &str) -> Option<i32> {
        fn two_digits(s: &str) -> Option<u32> {
            if s.len() == 2 && s.bytes().all(|b| b.is_ascii_digit()) {
                s.parse().ok()
            } else {
                None
            }
        }

        // Four digits, or more with a sign, as Java's `ISO_LOCAL_DATE` reads it.
        // An unsigned year past 9999 is rejected, like chrono does.
        fn year(s: &str) -> Option<i32> {
            let digits = s.strip_prefix(['+', '-']).unwrap_or(s);
            let signed = digits.len() < s.len();
            if digits.len() < 4 || (!signed && digits.len() > 4) {
                return None;
            }
            s.parse().ok()
        }

        let mut parts = s.rsplitn(3, '-');
        let day = two_digits(parts.next()?)?;
        let month = two_digits(parts.next()?)?;
        let year = year(parts.next()?)?;
        // The same day in the cycle starting at 2000, which has the same leap years.
        let date = NaiveDate::from_ymd_opt(2000 + year.rem_euclid(400), month, day)?;
        let cycles = i64::from(year.div_euclid(400)) - 5;
        // An `i32` year is too small to overflow this.
        let days = cycles * DAYS_PER_400_YEARS + i64::from(date_to_days(&date));
        i32::try_from(days).ok()
    }

    /// Returns unix epoch.
    pub(crate) fn unix_epoch() -> DateTime<Utc> {
        Utc.timestamp_nanos(0)
    }

    /// Creates date literal from `NaiveDate`, assuming it's utc timezone.
    pub(crate) fn date_from_naive_date(date: NaiveDate) -> i32 {
        (date - unix_epoch().date_naive()).num_days() as i32
    }

    pub(crate) const MICROSECONDS_PER_DAY: i64 = 86_400_000_000;
    pub(crate) const NANOSECONDS_PER_DAY: i64 = 86_400_000_000_000;

    /// Midnight UTC of `days` since the epoch, in microseconds, or `None` if it
    /// overflows `i64`.
    pub(crate) fn days_to_microseconds(days: i32) -> Option<i64> {
        i64::from(days).checked_mul(MICROSECONDS_PER_DAY)
    }

    /// Midnight UTC of `days` since the epoch, in nanoseconds, or `None` if it
    /// overflows `i64` (dates outside roughly the years 1678–2262).
    pub(crate) fn days_to_nanoseconds(days: i32) -> Option<i64> {
        i64::from(days).checked_mul(NANOSECONDS_PER_DAY)
    }
}

pub(crate) mod time {
    use super::*;

    pub(crate) fn time_to_microseconds(time: &NaiveTime) -> i64 {
        time.signed_duration_since(
            // This is always the same and shouldn't fail
            NaiveTime::from_num_seconds_from_midnight_opt(0, 0).unwrap(),
        )
        .num_microseconds()
        .unwrap()
    }

    pub(crate) fn microseconds_to_time(micros: i64) -> NaiveTime {
        let (secs, rem) = (micros / 1_000_000, micros % 1_000_000);

        NaiveTime::from_num_seconds_from_midnight_opt(secs as u32, rem as u32 * 1_000).unwrap()
    }
}

pub(crate) mod timestamp {
    use super::*;

    pub(crate) fn datetime_to_microseconds(time: &NaiveDateTime) -> i64 {
        time.and_utc().timestamp_micros()
    }

    pub(crate) fn try_microseconds_to_datetime(micros: i64) -> Option<NaiveDateTime> {
        DateTime::from_timestamp_micros(micros).map(|dt| dt.naive_utc())
    }

    pub(crate) fn microseconds_to_datetime(micros: i64) -> NaiveDateTime {
        try_microseconds_to_datetime(micros)
            .expect("timestamp outside chrono's representable range")
    }

    pub(crate) fn nanoseconds_to_datetime(nanos: i64) -> NaiveDateTime {
        DateTime::from_timestamp_nanos(nanos).naive_utc()
    }

    /// Formats `micros` since the epoch as an ISO-8601 date and time, for every
    /// `i64`. Within chrono's range this is what `%Y-%m-%dT%H:%M:%S%.f` gives.
    pub(crate) fn microseconds_to_iso_string(micros: i64) -> String {
        // An `i64` microsecond is at most 106,751,991 days from the epoch.
        let days = micros.div_euclid(date::MICROSECONDS_PER_DAY) as i32;
        let time = time::microseconds_to_time(micros.rem_euclid(date::MICROSECONDS_PER_DAY));
        format!(
            "{}T{}",
            date::days_to_iso_string(days),
            time.format("%H:%M:%S%.f")
        )
    }

    /// Parses an ISO-8601 date and time whose year chrono cannot represent.
    /// Returns `None` if the string is not one or the value does not fit an `i64`
    /// microsecond.
    pub(crate) fn iso_string_to_microseconds(s: &str) -> Option<i64> {
        let (date, time) = s.split_once('T')?;
        let days = date::iso_string_to_days(date)?;
        let time = NaiveTime::parse_from_str(time, "%H:%M:%S%.f").ok()?;
        let micros = i128::from(days) * i128::from(date::MICROSECONDS_PER_DAY)
            + i128::from(time::time_to_microseconds(&time));
        i64::try_from(micros).ok()
    }

    /// Nanoseconds since the Unix epoch, or `None` if outside the representable `i64` range
    /// (roughly the years 1678–2262).
    pub(crate) fn datetime_to_nanoseconds(time: &NaiveDateTime) -> Option<i64> {
        time.and_utc().timestamp_nanos_opt()
    }
}

pub(crate) mod timestamptz {
    use super::*;

    pub(crate) fn datetimetz_to_microseconds(time: &DateTime<Utc>) -> i64 {
        time.timestamp_micros()
    }

    pub(crate) fn try_microseconds_to_datetimetz(micros: i64) -> Option<DateTime<Utc>> {
        DateTime::from_timestamp_micros(micros)
    }

    pub(crate) fn microseconds_to_datetimetz(micros: i64) -> DateTime<Utc> {
        try_microseconds_to_datetimetz(micros).expect(
            "timestamp micros outside chrono's representable range (~year -262143..+262142)",
        )
    }

    pub(crate) fn nanoseconds_to_datetimetz(nanos: i64) -> DateTime<Utc> {
        DateTime::from_timestamp_nanos(nanos)
    }

    /// Nanoseconds since the Unix epoch, or `None` if outside the representable `i64` range
    /// (roughly the years 1678–2262).
    pub(crate) fn datetimetz_to_nanoseconds(time: &DateTime<Utc>) -> Option<i64> {
        time.timestamp_nanos_opt()
    }
}
