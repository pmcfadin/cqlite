//! CQL duration literals. Authority: `cql3/Duration.java` at `cassandra-5.0.8`.

use std::sync::LazyLock as Lazy;

use regex::Regex;

use crate::Value;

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
pub(crate) fn parse(source: &str) -> Option<Value> {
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
    use super::parse as duration;

    #[test]
    fn duration_units_must_be_ordered() {
        assert_eq!(duration("1h30m"), duration("PT1H30M"));
        assert_eq!(duration("1H30M"), duration("P0000-00-00T01:30:00"));
        assert!(duration("30m1h").is_none());
        assert!(duration("h").is_none());
        assert!(duration("P").is_none());
    }
}
