// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Places in a stream and times, as a person writes them.

use std::str::FromStr;
use std::time::{Duration, SystemTime};

use deras::{Offset, Start};
use jiff::Timestamp;

/// Where `consume` starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Place {
    Earliest,
    Latest,
    Offset(u64),
    Time(Timestamp),
    Ago(Duration),
}

impl Place {
    /// The start this means at `now`.
    pub(crate) fn start(self, now: SystemTime) -> Start {
        match self {
            Self::Earliest => Start::Earliest,
            Self::Latest => Start::Latest,
            Self::Offset(offset) => Start::Offset(Offset::new(offset)),
            Self::Time(at) => Start::Timestamp(at.try_into().unwrap_or(SystemTime::UNIX_EPOCH)),
            Self::Ago(ago) => {
                Start::Timestamp(now.checked_sub(ago).unwrap_or(SystemTime::UNIX_EPOCH))
            }
        }
    }
}

impl FromStr for Place {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        match text {
            "earliest" => return Ok(Self::Earliest),
            "latest" => return Ok(Self::Latest),
            _ => {}
        }
        if let Ok(offset) = text.parse() {
            return Ok(Self::Offset(offset));
        }
        if let Some(ago) = duration(text) {
            return Ok(Self::Ago(ago));
        }
        text.parse().map(Self::Time).map_err(|_| {
            "use earliest, latest, an offset such as 1200, a time such as 2026-01-31T09:00:00Z, \
             or how long ago, such as 15m"
                .to_owned()
        })
    }
}

/// `90s`, `15m`, `2h` or `7d`.
fn duration(text: &str) -> Option<Duration> {
    let (number, unit) = text.split_at_checked(text.len().checked_sub(1)?)?;
    let seconds = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3_600,
        "d" => 86_400,
        _ => return None,
    };
    number
        .bytes()
        .all(|b| b.is_ascii_digit())
        .then(|| number.parse::<u64>().ok()?.checked_mul(seconds))
        .flatten()
        .map(Duration::from_secs)
}

/// A record's time in UTC, to the millisecond.
pub(crate) fn rfc3339(at: SystemTime) -> String {
    Timestamp::try_from(at).map_or_else(|_| "unknown time".to_owned(), |at| format!("{at:.3}"))
}

/// How long ago `at` was, in the largest unit that fits, such as `15m`.
pub(crate) fn ago(at: SystemTime, now: SystemTime) -> String {
    let seconds = now.duration_since(at).unwrap_or_default().as_secs();
    match seconds {
        0..60 => format!("{seconds}s ago"),
        60..3_600 => format!("{}m ago", seconds / 60),
        3_600..86_400 => format!("{}h ago", seconds / 3_600),
        _ => format!("{}d ago", seconds / 86_400),
    }
}

/// Milliseconds since the Unix epoch, before it if negative.
pub(crate) fn unix_ms(at: SystemTime) -> i64 {
    let ms = |d: Duration| i64::try_from(d.as_millis()).unwrap_or(i64::MAX);
    match at.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(since) => ms(since),
        Err(before) => ms(before.duration()).wrapping_neg(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_place_is_read_the_way_people_write_it() {
        let read = |text: &str| text.parse::<Place>();
        assert_eq!(read("earliest"), Ok(Place::Earliest));
        assert_eq!(read("latest"), Ok(Place::Latest));
        assert_eq!(read("1200"), Ok(Place::Offset(1200)));
        for (text, seconds) in [("90s", 90), ("15m", 900), ("2h", 7200), ("7d", 604_800)] {
            assert_eq!(read(text), Ok(Place::Ago(Duration::from_secs(seconds))));
        }
        let at = "2026-01-31T09:00:00Z";
        assert_eq!(read(at), Ok(Place::Time(at.parse().unwrap())));
        for wrong in [
            "",
            "m",
            "-5m",
            "+5m",
            "5w",
            "yesterday",
            "99999999999999999999d",
            "é",
        ] {
            assert!(
                read(wrong).unwrap_err().starts_with("use earliest"),
                "{wrong}"
            );
        }
    }

    #[test]
    fn a_place_becomes_a_start() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
        let at = |seconds| Start::Timestamp(SystemTime::UNIX_EPOCH + Duration::from_secs(seconds));
        assert_eq!(Place::Earliest.start(now), Start::Earliest);
        assert_eq!(Place::Latest.start(now), Start::Latest);
        assert_eq!(Place::Offset(3).start(now), Start::Offset(Offset::new(3)));
        assert_eq!(Place::Ago(Duration::from_mins(1)).start(now), at(940));
        let time = Place::Time("1970-01-01T00:00:07Z".parse().unwrap());
        assert_eq!(time.start(now), at(7));
    }

    #[test]
    fn an_age_is_in_the_largest_unit_that_fits() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
        for (seconds, text) in [
            (0, "0s ago"),
            (59, "59s ago"),
            (60, "1m ago"),
            (3_599, "59m ago"),
            (3_600, "1h ago"),
            (86_399, "23h ago"),
            (200_000, "2d ago"),
        ] {
            assert_eq!(ago(now - Duration::from_secs(seconds), now), text);
        }
        assert_eq!(ago(now + Duration::from_secs(9), now), "0s ago");
    }

    #[test]
    fn times_are_written_in_utc() {
        let at = SystemTime::UNIX_EPOCH + Duration::from_millis(1_767_225_600_042);
        assert_eq!(rfc3339(at), "2026-01-01T00:00:00.042Z");
        assert_eq!(unix_ms(at), 1_767_225_600_042);
        assert_eq!(
            unix_ms(SystemTime::UNIX_EPOCH - Duration::from_millis(5)),
            -5
        );
    }
}
