//! DateTimeUtc and DateTimeUtcFromString use an ISO string on the wire and epoch milliseconds in Rust.

use std::sync::LazyLock;

use regex::{Captures, Regex};
use serde::{Deserialize, Deserializer, Serializer, de, ser};
use time::{Date, Duration, OffsetDateTime, Time, UtcOffset};

use crate::js::js_trim;

const MAX_MILLIS: i64 = 8_640_000_000_000_000;
const ERROR: &str = "Expected a valid UTC DateTime string";

static ISO: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?i)\A(?<y>[0-9]{4}|[+-][0-9]{6})(?:-(?<mo>[0-9]{2})(?:-(?<d>[0-9]{2}))?)?",
        r"(?:[t ](?<h>[0-9]{2}):(?<mi>[0-9]{2})(?::(?<s>[0-9]{2})(?:\.(?<f>[0-9]+))?)?",
        r"(?<z>z|[+-][0-9]{2}:?[0-9]{2})?|z)?\z",
    ))
    .expect("valid ISO date regex")
});

// shortcut: legacy parsing covers common numeric and named-month forms, expand if contracts receive other V8-specific forms.
static LEGACY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?ix)\A(?:[a-z]{3,9},?\s+)?",
        r"(?: (?<a>[0-9]{1,4})[-/](?<b>[0-9]{1,2})[-/](?<c>[0-9]{1,4})",
        r"| (?<month>[a-z]{3,9})\s+(?<day>[0-9]{1,2}),?\s+(?<year>[0-9]{1,4})",
        r"| (?<day2>[0-9]{1,2})\s+(?<month2>[a-z]{3,9})\s+(?<year2>[0-9]{1,4}))",
        r"(?:\s+(?<h>[0-9]{1,2}):(?<mi>[0-9]{2})(?::(?<s>[0-9]{2})(?:\.(?<f>[0-9]+))?)?)?",
        r"\s*(?:gmt|utc)?(?<z>z|[+-][0-9]{2}(?::?[0-9]{2})?)?\z",
    ))
    .expect("valid legacy date regex")
});

fn parse_part<T: std::str::FromStr>(parts: &Captures<'_>, name: &str, default: T) -> Option<T> {
    parts
        .name(name)
        .map_or(Some(default), |value| value.as_str().parse().ok())
}

fn date(year: i32, month: u8, day: u8) -> Option<Date> {
    if !(1..=31).contains(&day) {
        return None;
    }
    Date::from_calendar_date(year, month.try_into().ok()?, 1)
        .ok()?
        .checked_add(Duration::days(i64::from(day - 1)))
}

fn legacy_date(parts: &Captures<'_>) -> Option<Date> {
    let (year, month, day) = if let Some(first) = parts.name("a") {
        let a: u16 = first.as_str().parse().ok()?;
        let b = parse_part(parts, "b", 0_u8)?;
        if a >= 32 || first.len() == 4 {
            (i32::from(a), b, parse_part(parts, "c", 0_u8)?)
        } else {
            (parse_part(parts, "c", 0_i32)?, u8::try_from(a).ok()?, b)
        }
    } else {
        let (month, year, day) = if parts.name("month").is_some() {
            ("month", "year", "day")
        } else {
            ("month2", "year2", "day2")
        };
        let name = parts.name(month)?.as_str()[..3].to_ascii_lowercase();
        let month_number = [
            "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
        ]
        .iter()
        .position(|m| *m == name)?
            + 1;
        (
            parse_part(parts, year, 0_i32)?,
            month_number as u8,
            parse_part(parts, day, 0_u8)?,
        )
    };
    let year = match year {
        0..=49 => 2000 + year,
        50..=99 => 1900 + year,
        _ => year,
    };
    date(year, month, day)
}

fn date_time(date: Date, parts: &Captures<'_>) -> Option<i64> {
    let hour = parse_part(parts, "h", 0_u8)?;
    let minute = parse_part(parts, "mi", 0_u8)?;
    let second = parse_part(parts, "s", 0_u8)?;
    let fraction = parts.name("f").map_or("", |f| f.as_str());
    let millis = fraction
        .bytes()
        .chain([b'0'; 3])
        .take(3)
        .fold(0_u16, |value, digit| value * 10 + u16::from(digit - b'0'));
    let clock = if hour == 24
        && minute == 0
        && second == 0
        && fraction.bytes().all(|digit| digit == b'0')
    {
        date.next_day()?.midnight()
    } else {
        date.with_time(Time::from_hms_milli(hour, minute, second, millis).ok()?)
    };
    let offset = match parts.name("z").map(|z| z.as_str()) {
        Some(zone) if zone.len() > 1 => {
            let hours: i8 = zone[1..3].parse().ok()?;
            let minutes: i8 = if zone.len() == 3 {
                0
            } else {
                zone[zone.len() - 2..].parse().ok()?
            };
            let sign = if zone.starts_with('-') { -1 } else { 1 };
            UtcOffset::from_hms(sign * hours, sign * minutes, 0).ok()?
        }
        _ => UtcOffset::UTC,
    };
    i64::try_from(clock.assume_offset(offset).unix_timestamp_nanos() / 1_000_000).ok()
}

fn parse(input: &str) -> Option<i64> {
    if let Some(parts) = ISO.captures(input) {
        let year = parts.name("y")?.as_str();
        if year == "-000000" {
            return None;
        }
        return date_time(
            date(
                year.parse().ok()?,
                parse_part(&parts, "mo", 1)?,
                parse_part(&parts, "d", 1)?,
            )?,
            &parts,
        );
    }
    let input = js_trim(input);
    // V8 accepts surrounding whitespace on its legacy path, but not around ISO timestamps with T.
    if let Some(parts) = ISO.captures(input)
        && parts.name("h").is_none()
        && !input.starts_with("-000000")
    {
        return date(
            parse_part(&parts, "y", 0)?,
            parse_part(&parts, "mo", 1)?,
            parse_part(&parts, "d", 1)?,
        )
        .map(|day| day.midnight().assume_utc().unix_timestamp() * 1000);
    }
    let parts = LEGACY.captures(input)?;
    date_time(legacy_date(&parts)?, &parts)
}

/// `Date.parse(input)`: epoch milliseconds, NaN where V8 reads no date.
pub fn date_parse(input: &str) -> f64 {
    parse(input)
        .filter(|millis| (-MAX_MILLIS..=MAX_MILLIS).contains(millis))
        .map_or(f64::NAN, |millis| millis as f64)
}

pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<i64, D::Error> {
    parse(&String::deserialize(deserializer)?)
        .filter(|millis| (-MAX_MILLIS..=MAX_MILLIS).contains(millis))
        .ok_or_else(|| de::Error::custom(ERROR))
}

pub fn serialize<S: Serializer>(millis: &i64, serializer: S) -> Result<S::Ok, S::Error> {
    if !(-MAX_MILLIS..=MAX_MILLIS).contains(millis) {
        return Err(ser::Error::custom(ERROR));
    }
    let date = OffsetDateTime::from_unix_timestamp_nanos(i128::from(*millis) * 1_000_000)
        .map_err(ser::Error::custom)?;
    let year = date.year();
    let year = if (0..=9999).contains(&year) {
        format!("{year:04}")
    } else {
        format!("{year:+07}")
    };
    serializer.collect_str(&format_args!(
        "{year}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        u8::from(date.month()),
        date.day(),
        date.hour(),
        date.minute(),
        date.second(),
        date.millisecond()
    ))
}
