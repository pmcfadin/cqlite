//! Cassandra's text forms of `timestamp`, `date`, `time` and `duration`.
//!
//! Authority at `cassandra-5.0.8`: `serializers/TimestampSerializer.java`,
//! `serializers/SimpleDateSerializer.java`, `serializers/TimeSerializer.java`
//! and `cql3/Duration.java`.
//!
//! A timestamp without a time zone takes the server's zone in Cassandra. CQLite
//! has no server, so it reads such a timestamp as UTC, the zone it prints.

use chrono::{Datelike, NaiveDate};
use regex::Regex;
use std::sync::LazyLock as Lazy;

use crate::Value;

const NANOS_PER_DAY: i64 = 86_400_000_000_000;

fn is_raw_integer(s: &str) -> bool {
    let digits = s.strip_prefix('-').unwrap_or(s);
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
}

/// `y-M-d`, optionally `T| H:m[:s][.fraction]`, optionally a zone.
static TIMESTAMP: Lazy<Option<Regex>> = Lazy::new(|| {
    Regex::new(concat!(
        r"^(?P<y>[+-]?\d{1,9})-(?P<mo>\d{1,2})-(?P<d>\d{1,2})",
        r"(?:[T ](?P<h>\d{1,2}):(?P<mi>\d{1,2})(?::(?P<s>\d{1,2}))?(?:\.(?P<f>\d{0,9}))?)?",
        r"(?P<sp> ?)(?P<zone>Z|UTC|GMT|UT|[+-]\d{2}(?::?\d{2})?)?$",
    ))
    .ok()
});

/// Milliseconds since the epoch, as `dateStringToTimestamp`.
pub(super) fn timestamp_millis(source: &str) -> Result<i64, String> {
    if source.eq_ignore_ascii_case("now") {
        return Ok(chrono::Utc::now().timestamp_millis());
    }
    let bad = || {
        "Unable to parse a date/time (named time zones other than UTC and GMT are not supported)"
            .to_string()
    };
    if is_raw_integer(source) {
        return source.parse().map_err(|_| bad());
    }
    let captures = TIMESTAMP
        .as_ref()
        .and_then(|re| re.captures(source))
        .ok_or_else(bad)?;
    let field = |name: &str| -> Option<i64> { captures.name(name)?.as_str().parse().ok() };
    let zone = captures.name("zone").map(|m| m.as_str());
    let spaced = captures.name("sp").is_some_and(|m| !m.as_str().is_empty());
    // A zone NAME needs the space of the `" z"` pattern; a space needs a zone.
    if (spaced && zone.is_none()) || (!spaced && matches!(zone, Some("UTC" | "GMT" | "UT"))) {
        return Err(bad());
    }
    let has_time = captures.name("h").is_some();
    let year = i32::try_from(field("y").ok_or_else(bad)?).map_err(|_| bad())?;
    let month = u32::try_from(field("mo").ok_or_else(bad)?).map_err(|_| bad())?;
    let mut day = u32::try_from(field("d").ok_or_else(bad)?).map_err(|_| bad())?;
    // Java's SMART resolver (the time-of-day patterns) clamps a day of up to 31
    // to the end of a shorter month; `ISO_DATE` alone is strict.
    if (has_time || spaced) && (29..=31).contains(&day) {
        while day > 28 && NaiveDate::from_ymd_opt(year, month, day).is_none() {
            day -= 1;
        }
    }
    let date = NaiveDate::from_ymd_opt(year, month, day).ok_or_else(bad)?;
    let (hour, minute, second) = (
        field("h").unwrap_or(0),
        field("mi").unwrap_or(0),
        field("s").unwrap_or(0),
    );
    let fraction = captures.name("f").map_or("", |m| m.as_str());
    let end_of_day = hour == 24 && minute == 0 && second == 0 && fraction.is_empty();
    if (hour > 23 && !end_of_day) || minute > 59 || second > 59 {
        return Err(bad());
    }
    let millis: i64 = format!("{fraction:0<3}")[..3].parse().map_err(|_| bad())?;
    let days = i64::from(date.num_days_from_ce() - EPOCH_FROM_CE);
    let seconds = days * 86_400 + hour * 3600 + minute * 60 + second;
    Ok((seconds - zone_offset_seconds(zone).ok_or_else(bad)?) * 1000 + millis)
}

fn zone_offset_seconds(zone: Option<&str>) -> Option<i64> {
    let Some(zone) = zone else { return Some(0) };
    let sign = match zone.as_bytes().first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return Some(0),
    };
    let digits: String = zone[1..].chars().filter(|c| *c != ':').collect();
    let hours: i64 = digits.get(..2)?.parse().ok()?;
    let minutes: i64 = digits.get(2..4).map_or(Ok(0), str::parse).ok()?;
    (hours <= 18 && minutes <= 59).then(|| sign * (hours * 3600 + minutes * 60))
}

/// 1970-01-01 is day 719163 of the common era.
const EPOCH_FROM_CE: i32 = 719_163;

/// The integer form of a `date`: the unsigned day number with the epoch at 2^31.
pub(super) fn date_from_raw(raw: i64) -> Result<i32, String> {
    if !(0..=i64::from(u32::MAX)).contains(&raw) {
        return Err("Unable to make unsigned int (for date): out of bounds".to_string());
    }
    i32::try_from(raw - (1i64 << 31)).map_err(|e| e.to_string())
}

/// Days since the epoch, as `dateStringToDays`.
pub(super) fn date_days(source: &str) -> Result<i32, String> {
    let bad = || "Unable to coerce to a formatted date".to_string();
    if is_raw_integer(source) {
        return date_from_raw(source.parse().map_err(|_| bad())?);
    }
    // ISO_LOCAL_DATE, STRICT: at least four year digits, two month and day.
    let (sign, rest) = match source.as_bytes().first() {
        Some(b'-') => (-1, &source[1..]),
        Some(b'+') => (1, &source[1..]),
        _ => (1, source),
    };
    let parts: Vec<&str> = rest.split('-').collect();
    let [y, m, d] = parts.as_slice() else {
        return Err(bad());
    };
    let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if !(digits(y) && digits(m) && digits(d)) || y.len() < 4 || m.len() != 2 || d.len() != 2 {
        return Err(bad());
    }
    let date = NaiveDate::from_ymd_opt(
        sign * y.parse::<i32>().map_err(|_| bad())?,
        m.parse().map_err(|_| bad())?,
        d.parse().map_err(|_| bad())?,
    )
    .ok_or_else(bad)?;
    Ok(date.num_days_from_ce() - EPOCH_FROM_CE)
}

/// Nanoseconds since midnight given as an integer.
pub(super) fn time_from_raw(nanos: i64) -> Result<i64, String> {
    if (0..NANOS_PER_DAY).contains(&nanos) {
        Ok(nanos)
    } else {
        Err("Unable to make long (for time): out of bounds".to_string())
    }
}

/// `hh:mm:ss[.fffffffff]`, as `timeStringToLong`.
pub(super) fn time_nanos(source: &str) -> Result<i64, String> {
    let bad = || "Unable to coerce to a formatted time".to_string();
    if is_raw_integer(source) {
        return time_from_raw(source.parse().map_err(|_| bad())?);
    }
    let mut parts = source.trim().splitn(3, ':');
    let (Some(hour), Some(minute), Some(rest)) = (parts.next(), parts.next(), parts.next()) else {
        return Err(bad());
    };
    let (second, fraction) = match rest.split_once('.') {
        Some((second, fraction)) => (second, Some(fraction)),
        None => (rest, None),
    };
    let part = |s: &str, max: i64| -> Result<i64, String> {
        let n: i64 = s.parse().map_err(|_| bad())?;
        (0..=max).contains(&n).then_some(n).ok_or_else(bad)
    };
    let nanos = match fraction {
        None => 0,
        Some(f) if !f.is_empty() && f.len() <= 9 && f.bytes().all(|b| b.is_ascii_digit()) => {
            format!("{f:0<9}").parse().map_err(|_| bad())?
        }
        Some(_) => return Err(bad()),
    };
    let seconds = part(hour, 23)? * 3600 + part(minute, 59)? * 60 + part(second, 59)?;
    Ok(seconds * 1_000_000_000 + nanos)
}

/// Units in the order Cassandra requires them: (name, months, days, nanos).
const UNITS: &[(&str, i64, i64, i64)] = &[
    ("y", 12, 0, 0),
    ("mo", 1, 0, 0),
    ("w", 0, 7, 0),
    ("d", 0, 1, 0),
    ("h", 0, 0, 3_600_000_000_000),
    ("m", 0, 0, 60_000_000_000),
    ("s", 0, 0, 1_000_000_000),
    ("ms", 0, 0, 1_000_000),
    ("us", 0, 0, 1_000),
    ("µs", 0, 0, 1_000),
    ("ns", 0, 0, 1),
];

static STANDARD_PART: Lazy<Option<Regex>> =
    Lazy::new(|| Regex::new(r"(?i)^(\d+)(y|mo|w|d|h|ms|us|µs|ns|m|s)").ok());

static ISO: Lazy<Option<Regex>> = Lazy::new(|| {
    Regex::new(
        r"^P(?:(\d+)W|(?:(\d+)Y)?(?:(\d+)M)?(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?)$",
    )
    .ok()
});

static ISO_ALTERNATIVE: Lazy<Option<Regex>> =
    Lazy::new(|| Regex::new(r"^P(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})$").ok());

/// A CQL duration literal (`1h30m`, `PT1H30M`, `P0001-00-00T00:00:00`).
pub(super) fn duration(source: &str) -> Option<Value> {
    let (sign, body) = match source.strip_prefix('-') {
        Some(body) => (-1i64, body),
        None => (1, source),
    };
    let (months, days, nanos) = if body.starts_with('P') {
        iso_duration(body)?
    } else {
        standard_duration(body)?
    };
    Some(Value::Duration {
        months: i32::try_from(months.checked_mul(sign)?).ok()?,
        days: i32::try_from(days.checked_mul(sign)?).ok()?,
        nanos: nanos.checked_mul(sign)?,
    })
}

fn add(total: &mut (i64, i64, i64), count: i64, unit: usize) -> Option<()> {
    let (_, months, days, nanos) = *UNITS.get(unit)?;
    total.0 = total.0.checked_add(count.checked_mul(months)?)?;
    total.1 = total.1.checked_add(count.checked_mul(days)?)?;
    total.2 = total.2.checked_add(count.checked_mul(nanos)?)?;
    Some(())
}

fn standard_duration(mut body: &str) -> Option<(i64, i64, i64)> {
    let mut total = (0, 0, 0);
    let mut next_unit = 0;
    if body.is_empty() {
        return None;
    }
    while !body.is_empty() {
        let part = STANDARD_PART.as_ref()?.captures(body)?;
        let name = part.get(2)?.as_str().to_lowercase();
        let unit = UNITS.iter().position(|u| u.0 == name)?;
        if unit < next_unit {
            return None;
        }
        // `us` and `µs` are one unit.
        next_unit = if name == "us" { unit + 2 } else { unit + 1 };
        add(&mut total, part.get(1)?.as_str().parse().ok()?, unit)?;
        body = &body[part.get(0)?.end()..];
    }
    Some(total)
}

fn iso_duration(body: &str) -> Option<(i64, i64, i64)> {
    // Positions in UNITS of the capture groups of each pattern.
    let (captures, units): (_, &[usize]) = match ISO.as_ref()?.captures(body) {
        Some(c) => (c, &[2, 0, 1, 3, 4, 5, 6]),
        None => (
            ISO_ALTERNATIVE.as_ref()?.captures(body)?,
            &[0, 1, 3, 4, 5, 6],
        ),
    };
    let mut total = (0, 0, 0);
    let mut any = false;
    for (group, unit) in units.iter().enumerate() {
        if let Some(count) = captures.get(group + 1) {
            any = true;
            add(&mut total, count.as_str().parse().ok()?, *unit)?;
        }
    }
    any.then_some(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_forms() {
        let noon = 1_700_000_000_000;
        for form in [
            "2023-11-14 22:13:20+0000",
            "2023-11-14T22:13:20Z",
            "2023-11-14 22:13:20",
            "2023-11-14 23:13:20+01:00",
            "2023-11-14 22:13:20 UTC",
            "2023-11-14 22:13:20.000000+00",
        ] {
            assert_eq!(timestamp_millis(form), Ok(noon), "{form}");
        }
        assert_eq!(timestamp_millis("1969-12-31 23:59:59.5"), Ok(-500));
        assert!(timestamp_millis("2023-11-14 22").is_err());
        assert!(timestamp_millis("2023-02-30").is_err());
    }

    #[test]
    fn date_and_time_bounds() {
        assert_eq!(date_days("1970-01-01"), Ok(0));
        assert_eq!(date_days("2147483648"), Ok(0));
        assert!(date_days("2023-1-1").is_err());
        assert_eq!(time_nanos("8:12:54"), Ok(29_574_000_000_000));
        assert!(time_nanos("08:12").is_err());
        assert!(time_from_raw(NANOS_PER_DAY).is_err());
    }

    #[test]
    fn duration_units_must_be_ordered() {
        assert_eq!(duration("1h30m"), duration("PT1H30M"));
        assert_eq!(duration("1H30M"), duration("P0000-00-00T01:30:00"));
        assert!(duration("30m1h").is_none());
        assert!(duration("h").is_none());
        assert!(duration("P").is_none());
    }
}
