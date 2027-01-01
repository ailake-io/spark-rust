//! Spark's datetime formatting (`date_format`, `from_unixtime`, `to_char`):
//! java.time's `DateTimeFormatterBuilder.appendPattern` printing, with
//! Spark's `y` -> `u` substitution and the US locale's texts. Also java.time's
//! `ZoneId.of` for the session time zone, shared with the parser.

use chrono::{Datelike, NaiveDate, NaiveDateTime, Offset, TimeZone, Timelike};
use chrono_tz::{OffsetComponents, Tz};
use datafusion::common::{DataFusionError, Result};

use crate::spark_zone_names::{NAMES, PARSE_ZONES, ZONES};

/// A java.time `ZoneId`: its id and its rules.
#[derive(Clone, Debug)]
pub(crate) struct Zone {
    pub(crate) id: String,
    /// `None`: a fixed offset (`ZoneOffset`, or `UTC+05:00` style ids).
    pub(crate) region: Option<Tz>,
    pub(crate) fixed: i32,
    /// A `ZoneOffset` (`+05:30`, `Z`): printed as its id, never by name.
    pub(crate) is_offset: bool,
}

/// `ZoneId.SHORT_IDS`, which Spark applies to the session time zone.
const SHORT_IDS: &[(&str, &str)] = &[
    ("ACT", "Australia/Darwin"),
    ("AET", "Australia/Sydney"),
    ("AGT", "America/Argentina/Buenos_Aires"),
    ("ART", "Africa/Cairo"),
    ("AST", "America/Anchorage"),
    ("BET", "America/Sao_Paulo"),
    ("BST", "Asia/Dhaka"),
    ("CAT", "Africa/Harare"),
    ("CNT", "America/St_Johns"),
    ("CST", "America/Chicago"),
    ("CTT", "Asia/Shanghai"),
    ("EAT", "Africa/Addis_Ababa"),
    ("ECT", "Europe/Paris"),
    ("EST", "-05:00"),
    ("HST", "-10:00"),
    ("IET", "America/Indiana/Indianapolis"),
    ("IST", "Asia/Kolkata"),
    ("JST", "Asia/Tokyo"),
    ("MIT", "Pacific/Apia"),
    ("MST", "-07:00"),
    ("NET", "Asia/Yerevan"),
    ("NST", "Pacific/Auckland"),
    ("PLT", "Asia/Karachi"),
    ("PNT", "America/Phoenix"),
    ("PRT", "America/Puerto_Rico"),
    ("PST", "America/Los_Angeles"),
    ("SST", "Pacific/Guadalcanal"),
    ("VST", "Asia/Ho_Chi_Minh"),
];

/// `ZoneOffset.of` of `+h`, `+hh`, `+hh:mm`, `+hhmm`, `+hh:mm:ss`, `+hhmmss`.
fn offset_of(text: &str) -> Option<i32> {
    if !text.is_ascii() {
        return None;
    }
    let (sign, rest) = match text.as_bytes().first()? {
        b'+' => (1, &text[1..]),
        b'-' => (-1, &text[1..]),
        _ => return None,
    };
    let two = |s: &str| -> Option<i32> {
        (s.len() == 2 && s.bytes().all(|b| b.is_ascii_digit()))
            .then(|| s.parse().ok())
            .flatten()
    };
    let (h, m, s) = match rest.len() {
        1 if rest.as_bytes()[0].is_ascii_digit() => (rest.parse().ok()?, 0, 0),
        2 => (two(rest)?, 0, 0),
        4 => (two(&rest[..2])?, two(&rest[2..])?, 0),
        5 if &rest[2..3] == ":" => (two(&rest[..2])?, two(&rest[3..])?, 0),
        6 => (two(&rest[..2])?, two(&rest[2..4])?, two(&rest[4..])?),
        8 if &rest[2..3] == ":" && &rest[5..6] == ":" => {
            (two(&rest[..2])?, two(&rest[3..5])?, two(&rest[6..])?)
        }
        _ => return None,
    };
    if h > 18 || m > 59 || s > 59 || (h == 18 && (m > 0 || s > 0)) {
        return None;
    }
    Some(sign * (h * 3600 + m * 60 + s))
}

/// `ZoneOffset.getId()`.
pub(crate) fn offset_id(seconds: i32) -> String {
    if seconds == 0 {
        return "Z".to_owned();
    }
    let abs = seconds.abs();
    let mut id = format!(
        "{}{:02}:{:02}",
        if seconds < 0 { '-' } else { '+' },
        abs / 3600,
        abs / 60 % 60
    );
    if abs % 60 != 0 {
        id.push_str(&format!(":{:02}", abs % 60));
    }
    id
}

/// A fixed-offset zone, as `ZoneId.ofOffset(prefix, offset)` names it.
pub(crate) fn fixed_zone(prefix: &str, seconds: i32) -> Zone {
    let id = if prefix.is_empty() {
        offset_id(seconds)
    } else if seconds == 0 {
        prefix.to_owned()
    } else {
        format!("{prefix}{}", offset_id(seconds))
    };
    Zone {
        region: None,
        id,
        fixed: seconds,
        is_offset: prefix.is_empty(),
    }
}

/// `ZoneId.of(id)` (with Spark's `SHORT_IDS` for the session time zone).
pub(crate) fn zone_of(id: &str) -> Option<Zone> {
    let id = SHORT_IDS
        .iter()
        .find(|(short, _)| *short == id)
        .map_or(id, |(_, full)| *full);
    if id == "Z" {
        return Some(fixed_zone("", 0));
    }
    if id.starts_with(['+', '-']) {
        return offset_of(id).map(|seconds| fixed_zone("", seconds));
    }
    for prefix in ["UTC", "GMT", "UT"] {
        if let Some(rest) = id.strip_prefix(prefix) {
            if rest.is_empty() {
                return Some(fixed_zone(prefix, 0));
            }
            if rest.starts_with(['+', '-']) {
                return offset_of(rest).map(|seconds| fixed_zone(prefix, seconds));
            }
        }
    }
    let region = id.parse::<Tz>().ok()?;
    Some(Zone {
        id: id.to_owned(),
        region: Some(region),
        fixed: 0,
        is_offset: false,
    })
}

impl Zone {
    /// The offset at an instant (UTC wall time).
    pub(crate) fn offset_at_utc(&self, utc: &NaiveDateTime) -> i32 {
        match self.region {
            Some(tz) => tz.offset_from_utc_datetime(utc).fix().local_minus_utc(),
            None => self.fixed,
        }
    }

    /// The offset of a local date-time (the earlier one in an overlap).
    pub(crate) fn offset_at_local(&self, local: &NaiveDateTime) -> i32 {
        match self.region {
            Some(tz) => match tz.offset_from_local_datetime(local) {
                chrono::LocalResult::Single(offset) | chrono::LocalResult::Ambiguous(offset, _) => {
                    offset.fix().local_minus_utc()
                }
                chrono::LocalResult::None => self.offset_at_utc(local),
            },
            None => self.fixed,
        }
    }

    fn is_daylight(&self, utc: &NaiveDateTime) -> bool {
        self.region
            .is_some_and(|tz| !tz.offset_from_utc_datetime(utc).dst_offset().is_zero())
    }

    /// `z`/`zzzz`/`v`/`vvvv`.
    fn text(&self, utc: &NaiveDateTime, full: bool, generic: bool) -> String {
        if self.is_offset {
            return self.id.clone();
        }
        let Ok(at) = ZONES.binary_search_by(|(id, _)| str::cmp(id, &self.id)) else {
            return self.id.clone();
        };
        let names: Vec<&str> = NAMES[usize::from(ZONES[at].1)].split('|').collect();
        let index = match (generic, full) {
            (true, false) => 2,
            (true, true) => 3,
            (false, _) => {
                let daylight = usize::from(full);
                if self.is_daylight(utc) && !names[4 + daylight].is_empty() {
                    4 + daylight
                } else {
                    daylight
                }
            }
        };
        names[index].to_owned()
    }
}

/// The zone java.time's zone-text parser takes `name` for (`z`, `v`):
/// `full` for long names. `None`: not a name.
pub(crate) fn zone_by_name(name: &str, full: bool) -> Option<&'static str> {
    if let Some((_, zone)) = PARSE_ZONES.iter().find(|(n, _)| *n == name) {
        return Some(*zone);
    }
    ZONES.iter().find_map(|(zone, index)| {
        NAMES[usize::from(*index)]
            .split('|')
            .enumerate()
            .any(|(i, n)| n == name && (i % 2 == 1) == full && !n.starts_with("GMT"))
            .then_some(*zone)
    })
}

/// All zone names of one style, for the parser's longest match.
pub(crate) fn zone_names(full: bool) -> impl Iterator<Item = &'static str> {
    NAMES.iter().flat_map(move |names| {
        names
            .split('|')
            .enumerate()
            .filter(move |(i, n)| (i % 2 == 1) == full && !n.is_empty() && !n.starts_with("GMT"))
            .map(|(_, n)| n)
    })
}

#[derive(Clone, Copy)]
enum Field {
    Era,
    YearOfEra,
    Year,
    Quarter,
    Month,
    Day,
    DayOfYear,
    DayOfWeek,
    AlignedWeekOfMonth,
    AmPm,
    HourOfAmPm,
    ClockHourOfAmPm,
    HourOfDay,
    ClockHourOfDay,
    Minute,
    Second,
    ModifiedJulianDay,
}

#[derive(Clone, Copy)]
enum Style {
    Short,
    Full,
    Narrow,
}

#[derive(Clone, Copy, PartialEq)]
enum Sign {
    Normal,
    NotNegative,
    ExceedsPad,
}

enum Item {
    Literal(String),
    Value(Field, usize, Sign),
    Reduced(Field),
    Fraction(usize),
    Text(Field, Style),
    /// `OffsetIdPrinterParser`: index in java.time's `PATTERNS`, zero text.
    Offset(usize, &'static str),
    LocalizedOffset(bool),
    ZoneText {
        full: bool,
        generic: bool,
    },
    ZoneId,
}

/// `OffsetIdPrinterParser.PATTERNS` (the padded-hour half).
pub(crate) const OFFSET_PATTERNS: [&str; 11] = [
    "+HH",
    "+HHmm",
    "+HH:mm",
    "+HHMM",
    "+HH:MM",
    "+HHMMss",
    "+HH:MM:ss",
    "+HHMMSS",
    "+HH:MM:SS",
    "+HHmmss",
    "+HH:mm:ss",
];

fn bad_pattern(pattern: &str) -> DataFusionError {
    DataFusionError::Execution(format!("unsupported Spark datetime pattern {pattern:?}"))
}

fn compile(pattern: &str) -> Result<Vec<Item>> {
    let era = pattern
        .split('\'')
        .step_by(2)
        .any(|part| part.contains('G'));
    let chars: Vec<char> = pattern.chars().collect();
    let mut items = Vec::new();
    let mut pos = 0;
    while pos < chars.len() {
        let cur = chars[pos];
        if cur.is_ascii_alphabetic() {
            let start = pos;
            while chars.get(pos) == Some(&cur) {
                pos += 1;
            }
            let count = pos - start;
            let cur = if cur == 'y' && !era { 'u' } else { cur };
            let value = |field| match count {
                1 => Some(Item::Value(field, 1, Sign::Normal)),
                2 => Some(Item::Value(field, 2, Sign::NotNegative)),
                _ => None,
            };
            let text = |field, short| match count {
                c if c <= short => Some(Item::Text(field, Style::Short)),
                4 => Some(Item::Text(field, Style::Full)),
                5 => Some(Item::Text(field, Style::Narrow)),
                _ => None,
            };
            let x_index = count + usize::from(count != 1);
            let item = match cur {
                'G' => text(Field::Era, 3),
                'u' | 'y' => {
                    let field = if cur == 'y' {
                        Field::YearOfEra
                    } else {
                        Field::Year
                    };
                    Some(match count {
                        2 => Item::Reduced(field),
                        1..=3 => Item::Value(field, count, Sign::Normal),
                        _ => Item::Value(field, count, Sign::ExceedsPad),
                    })
                }
                'Q' | 'q' | 'M' | 'L' => {
                    let field = if matches!(cur, 'Q' | 'q') {
                        Field::Quarter
                    } else {
                        Field::Month
                    };
                    match count {
                        1 | 2 => value(field),
                        _ => text(field, 3),
                    }
                }
                'E' => text(Field::DayOfWeek, 3),
                'a' if count == 1 => Some(Item::Text(Field::AmPm, Style::Short)),
                'd' => value(Field::Day),
                'h' => value(Field::ClockHourOfAmPm),
                'K' => value(Field::HourOfAmPm),
                'k' => value(Field::ClockHourOfDay),
                'H' => value(Field::HourOfDay),
                'm' => value(Field::Minute),
                's' => value(Field::Second),
                'D' => match count {
                    1 => Some(Item::Value(Field::DayOfYear, 1, Sign::Normal)),
                    2 | 3 => Some(Item::Value(Field::DayOfYear, count, Sign::NotNegative)),
                    _ => None,
                },
                'F' if count == 1 => Some(Item::Value(Field::AlignedWeekOfMonth, 1, Sign::Normal)),
                'g' => Some(Item::Value(Field::ModifiedJulianDay, count, Sign::Normal)),
                'S' if count <= 9 => Some(Item::Fraction(count)),
                'V' if count == 2 => Some(Item::ZoneId),
                'v' if count == 1 || count == 4 => Some(Item::ZoneText {
                    full: count == 4,
                    generic: true,
                }),
                'z' if count <= 4 => Some(Item::ZoneText {
                    full: count == 4,
                    generic: false,
                }),
                'Z' => match count {
                    1..=3 => Some(Item::Offset(3, "+0000")),
                    4 => Some(Item::LocalizedOffset(true)),
                    5 => Some(Item::Offset(6, "Z")),
                    _ => None,
                },
                'O' if count == 1 || count == 4 => Some(Item::LocalizedOffset(count == 4)),
                'X' if count <= 5 => Some(Item::Offset(x_index, "Z")),
                'x' if count <= 5 => Some(Item::Offset(
                    x_index,
                    match count {
                        1 => "+00",
                        c if c % 2 == 0 => "+0000",
                        _ => "+00:00",
                    },
                )),
                _ => None,
            };
            items.push(item.ok_or_else(|| bad_pattern(pattern))?);
            continue;
        }
        pos += 1;
        match cur {
            '\'' => {
                let start = pos;
                while pos < chars.len() {
                    if chars[pos] == '\'' {
                        if chars.get(pos + 1) == Some(&'\'') {
                            pos += 1;
                        } else {
                            break;
                        }
                    }
                    pos += 1;
                }
                if pos >= chars.len() {
                    return Err(bad_pattern(pattern));
                }
                let literal: String = chars[start..pos].iter().collect();
                pos += 1;
                items.push(Item::Literal(if literal.is_empty() {
                    "'".to_owned()
                } else {
                    literal.replace("''", "'")
                }));
            }
            // Optional sections print in full: every field is available.
            '[' | ']' => {}
            '{' | '}' | '#' => return Err(bad_pattern(pattern)),
            other => items.push(Item::Literal(other.to_string())),
        }
    }
    Ok(items)
}

const MONTHS: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];
const DAYS: [&str; 7] = [
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
    "Sunday",
];
const QUARTERS: [&str; 4] = ["1st quarter", "2nd quarter", "3rd quarter", "4th quarter"];

fn value(local: &NaiveDateTime, field: Field) -> i64 {
    let year = i64::from(local.year());
    let hour = i64::from(local.hour());
    match field {
        Field::Era => i64::from(year > 0),
        Field::YearOfEra => {
            if year > 0 {
                year
            } else {
                1 - year
            }
        }
        Field::Year => year,
        Field::Quarter => i64::from(local.month0() / 3 + 1),
        Field::Month => i64::from(local.month()),
        Field::Day => i64::from(local.day()),
        Field::DayOfYear => i64::from(local.ordinal()),
        Field::DayOfWeek => i64::from(local.weekday().number_from_monday()),
        Field::AlignedWeekOfMonth => i64::from(local.day0() / 7 + 1),
        Field::AmPm => i64::from(hour >= 12),
        Field::HourOfAmPm => hour % 12,
        Field::ClockHourOfAmPm => match hour % 12 {
            0 => 12,
            h => h,
        },
        Field::HourOfDay => hour,
        Field::ClockHourOfDay => {
            if hour == 0 {
                24
            } else {
                hour
            }
        }
        Field::Minute => i64::from(local.minute()),
        Field::Second => i64::from(local.second()),
        Field::ModifiedJulianDay => {
            let epoch = NaiveDate::from_ymd_opt(1858, 11, 17).expect("valid date");
            (local.date() - epoch).num_days()
        }
    }
}

fn text(local: &NaiveDateTime, field: Field, style: Style) -> String {
    let full = match field {
        Field::Era => {
            return match (value(local, field), style) {
                (1, Style::Short) => "AD",
                (0, Style::Short) => "BC",
                (1, Style::Full) => "Anno Domini",
                (0, Style::Full) => "Before Christ",
                (1, _) => "A",
                _ => "B",
            }
            .to_owned();
        }
        Field::AmPm => return if local.hour() >= 12 { "PM" } else { "AM" }.to_owned(),
        Field::Quarter => {
            let quarter = value(local, field);
            return match style {
                Style::Short => format!("Q{quarter}"),
                Style::Full => QUARTERS[(quarter - 1) as usize].to_owned(),
                Style::Narrow => quarter.to_string(),
            };
        }
        Field::Month => MONTHS[local.month0() as usize],
        _ => DAYS[local.weekday().num_days_from_monday() as usize],
    };
    match style {
        Style::Full => full.to_owned(),
        Style::Short => full[..3].to_owned(),
        Style::Narrow => full[..1].to_owned(),
    }
}

/// `OffsetIdPrinterParser.format`.
fn offset_text(seconds: i32, index: usize, zero: &str) -> String {
    if seconds == 0 {
        return zero.to_owned();
    }
    let colon = OFFSET_PATTERNS[index].contains(':');
    let sep = if colon { ":" } else { "" };
    let abs = seconds.abs();
    let (hours, minutes, secs) = (abs / 3600 % 100, abs / 60 % 60, abs % 60);
    let mut out = format!("{}{hours:02}", if seconds < 0 { '-' } else { '+' });
    if (3..=8).contains(&index) || (index >= 9 && secs > 0) || (index >= 1 && minutes > 0) {
        out.push_str(&format!("{sep}{minutes:02}"));
        if index == 7 || index == 8 || (index >= 5 && secs > 0) {
            out.push_str(&format!("{sep}{secs:02}"));
        }
    }
    out
}

/// `LocalizedOffsetIdPrinterParser.format`.
fn localized_offset(seconds: i32, full: bool) -> String {
    let mut out = "GMT".to_owned();
    if seconds == 0 {
        return out;
    }
    let abs = seconds.abs();
    let (hours, minutes, secs) = (abs / 3600 % 100, abs / 60 % 60, abs % 60);
    out.push(if seconds < 0 { '-' } else { '+' });
    if full {
        out.push_str(&format!("{hours:02}:{minutes:02}"));
        if secs != 0 {
            out.push_str(&format!(":{secs:02}"));
        }
    } else {
        out.push_str(&hours.to_string());
        if minutes != 0 || secs != 0 {
            out.push_str(&format!(":{minutes:02}"));
            if secs != 0 {
                out.push_str(&format!(":{secs:02}"));
            }
        }
    }
    out
}

/// Formats `local` (the wall time in `timezone`, the session time zone).
/// The pattern must already have passed Spark's checks.
pub(crate) fn format(
    local: &NaiveDateTime,
    pattern: &str,
    timezone: Option<&str>,
) -> Result<String> {
    let items = compile(pattern)?;
    let zone = zone_of(timezone.unwrap_or("UTC")).unwrap_or_else(|| fixed_zone("", 0));
    let offset = zone.offset_at_local(local);
    let utc = local
        .checked_sub_signed(chrono::TimeDelta::seconds(i64::from(offset)))
        .unwrap_or(*local);
    Ok(format_items(&items, local, &utc, &zone, offset))
}

/// Precompiled Spark `DateTimeFormatter` pattern for fast repeated formatting
/// (e.g., CSV and JSON file writers).
pub(crate) struct CompiledFormat {
    items: Vec<Item>,
}

impl CompiledFormat {
    pub(crate) fn compile(pattern: &str) -> Result<Self> {
        if let Some(error) = crate::spark_datetime_parse::pattern_error(pattern, false) {
            return Err(DataFusionError::Execution(error));
        }
        Ok(Self {
            items: compile(pattern)?,
        })
    }

    pub(crate) fn format_utc(&self, utc: &NaiveDateTime, zone: &Zone) -> String {
        let offset = zone.offset_at_utc(utc);
        let local = utc
            .checked_add_signed(chrono::TimeDelta::seconds(i64::from(offset)))
            .unwrap_or(*utc);
        format_items(&self.items, &local, utc, zone, offset)
    }

    pub(crate) fn format_local(&self, local: &NaiveDateTime, zone: &Zone) -> String {
        let offset = zone.offset_at_local(local);
        let utc = local
            .checked_sub_signed(chrono::TimeDelta::seconds(i64::from(offset)))
            .unwrap_or(*local);
        format_items(&self.items, local, &utc, zone, offset)
    }
}

fn format_items(
    items: &[Item],
    local: &NaiveDateTime,
    utc: &NaiveDateTime,
    zone: &Zone,
    offset: i32,
) -> String {
    let mut out = String::new();
    for item in items {
        match item {
            Item::Literal(text) => out.push_str(text),
            Item::Value(field, min, sign) => {
                let value = value(local, *field);
                let digits = value.unsigned_abs().to_string();
                if value < 0 {
                    out.push('-');
                } else if *sign == Sign::ExceedsPad && *min < 19 && digits.len() > *min {
                    out.push('+');
                }
                for _ in digits.len()..*min {
                    out.push('0');
                }
                out.push_str(&digits);
            }
            Item::Reduced(field) => {
                out.push_str(&format!("{:02}", value(local, *field).unsigned_abs() % 100))
            }
            Item::Fraction(width) => {
                out.push_str(&format!("{:09}", local.nanosecond() % 1_000_000_000)[..*width])
            }
            Item::Text(field, style) => out.push_str(&text(local, *field, *style)),
            Item::Offset(index, zero) => out.push_str(&offset_text(offset, *index, zero)),
            Item::LocalizedOffset(full) => out.push_str(&localized_offset(offset, *full)),
            Item::ZoneText { full, generic } => out.push_str(&zone.text(utc, *full, *generic)),
            Item::ZoneId => out.push_str(&zone.id),
        }
    }
    out
}

/// java.time's `LocalDate.of` / `LocalTime.of` checks, as Spark's
/// `DATETIME_FIELD_OUT_OF_BOUNDS` error (`None` when the fields are valid).
pub(crate) fn field_out_of_bounds(
    year: i64,
    month: i64,
    day: i64,
    time: Option<(i64, i64, i64)>,
) -> Option<String> {
    let range = |name: &str, low: i64, high: i64, value: i64| {
        (!(low..=high).contains(&value))
            .then(|| format!("Invalid value for {name} (valid values {low} - {high}): {value}"))
    };
    let message = range("Year", -999_999_999, 999_999_999, year)
        .or_else(|| range("MonthOfYear", 1, 12, month))
        .or_else(|| range("DayOfMonth", 1, 31, day))
        .or_else(|| {
            let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
            let last = match month {
                2 if leap => 29,
                2 => 28,
                4 | 6 | 9 | 11 => 30,
                _ => 31,
            };
            (day > last).then(|| {
                if month == 2 && day == 29 {
                    format!("Invalid date 'February 29' as '{year}' is not a leap year")
                } else {
                    format!(
                        "Invalid date '{} {day}'",
                        MONTHS[month as usize - 1].to_ascii_uppercase()
                    )
                }
            })
        })
        .or_else(|| {
            let (hour, minute, second) = time?;
            range("HourOfDay", 0, 23, hour)
                .or_else(|| range("MinuteOfHour", 0, 59, minute))
                .or_else(|| range("SecondOfMinute", 0, 59, second))
        })?;
    Some(format!(
        "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] {message}.  SQLSTATE: 22023"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fmt(text: &str, pattern: &str, zone: &str) -> String {
        let local = NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f").unwrap();
        format(&local, pattern, Some(zone)).unwrap()
    }

    #[test]
    fn spark_formatting() {
        let sp = "America/Sao_Paulo";
        assert_eq!(
            fmt("2024-01-01 10:00:00", "X XX XXX XXXX XXXXX", sp),
            "-03 -0300 -03:00 -0300 -03:00"
        );
        assert_eq!(
            fmt("2024-01-01 10:00:00", "Z ZZ ZZZ ZZZZ ZZZZZ", sp),
            "-0300 -0300 -0300 GMT-03:00 -03:00"
        );
        assert_eq!(
            fmt("2024-01-01 10:00:00", "z zzzz v vvvv O OOOO VV", sp),
            "BRT Brasilia Standard Time BRT Brasilia Time GMT-3 GMT-03:00 America/Sao_Paulo"
        );
        assert_eq!(
            fmt(
                "2024-02-03 00:05:06",
                "X XX XXX x xx xxx Z ZZZZ ZZZZZ O OOOO z zzzz v vvvv VV",
                "UTC"
            ),
            "Z Z Z +00 +0000 +00:00 +0000 GMT Z GMT GMT UTC Coordinated Universal Time UTC Coordinated Universal Time UTC"
        );
        assert_eq!(
            fmt("2024-02-03 00:05:06", "X x z VV O", "+05:30"),
            "+0530 +0530 +05:30 +05:30 GMT+5:30"
        );
        assert_eq!(
            fmt("2024-02-03 00:05:06", "z VV", "GMT+5"),
            "GMT+05:00 GMT+05:00"
        );
        assert_eq!(
            fmt(
                "2024-07-03 00:05:06",
                "z zzzz v vvvv",
                "America/Los_Angeles"
            ),
            "PDT Pacific Daylight Time PT Pacific Time"
        );
        assert_eq!(
            fmt(
                "1800-07-03 00:05:06",
                "X XXXX XXXXX ZZZZ O",
                "America/Los_Angeles"
            ),
            "-0752 -075258 -07:52:58 GMT-07:52:58 GMT-7:52:58"
        );
        assert_eq!(
            fmt("2024-01-01 13:05:06.123456", "a h hh K KK k kk H HH", sp),
            "PM 1 01 1 01 13 13 13 13"
        );
        assert_eq!(
            fmt("2024-01-01 00:05:06.123456", "a h hh K KK k kk H HH", sp),
            "AM 12 12 0 00 24 24 0 00"
        );
        assert_eq!(
            fmt("2024-02-09 00:05:06", "D DD DDD d dd F", sp),
            "40 40 040 9 09 2"
        );
        assert_eq!(
            fmt("2024-02-09 00:05:06", "Q QQ QQQ QQQQ q qq", sp),
            "1 01 Q1 1st quarter 1 01"
        );
        assert_eq!(
            fmt("2024-02-09 00:05:06.123456", "S SS SSS SSSS SSSSSSSSS", sp),
            "1 12 123 1234 123456000"
        );
        assert_eq!(
            fmt("2024-02-09 00:05:06", "'T'HH''mm 'abc' [yyyy]", sp),
            "T00'05 abc 2024"
        );
        assert_eq!(
            fmt("2024-02-09 00:05:06", "y yy yyy yyyy yyyyy", sp),
            "2024 24 2024 2024 02024"
        );
        assert_eq!(
            fmt("2024-02-03 00:05:06", "G GGGG g", sp),
            "AD Anno Domini 60343"
        );
        assert_eq!(
            fmt("2024-02-03 00:05:06", "E EEEE MMM MMMM L LLLL", sp),
            "Sat Saturday Feb February 2 February"
        );
        assert_eq!(fmt("-0044-03-15 00:00:00", "yyyy G", sp), "0045 BC");
        assert_eq!(fmt("-0044-03-15 00:00:00", "yyyy", sp), "-0044");
        assert_eq!(fmt("2024-02-03 00:05:06", "VV z", "EST"), "-05:00 -05:00");
    }

    #[test]
    fn zone_lookups() {
        assert!(zone_by_name("PST", false).is_some());
        assert_eq!(zone_by_name("CST", false), Some("America/Chicago"));
        assert!(zone_by_name("Pacific Standard Time", true).is_some());
        assert_eq!(zone_by_name("PST", true), None);
        assert!(zone_of("Bad/Zone").is_none());
        assert_eq!(zone_of("UTC+02:00").unwrap().id, "UTC+02:00");
        assert_eq!(zone_of("GMT+0").unwrap().id, "GMT");
    }

    #[test]
    fn field_bounds() {
        let message = |y, m, d, t| field_out_of_bounds(y, m, d, t).unwrap();
        assert!(message(2024, 2, 30, None).contains("Invalid date 'FEBRUARY 30'.  SQLSTATE"));
        assert!(message(2024, 13, 1, None).contains("MonthOfYear (valid values 1 - 12): 13"));
        assert!(message(2023, 2, 29, None).contains("'February 29' as '2023' is not a leap"));
        assert!(message(2024, 1, 1, Some((1, 2, 61))).contains("SecondOfMinute"));
        assert!(
            message(2024, 1, 1, Some((25, 2, 1))).contains("HourOfDay (valid values 0 - 23): 25")
        );
        assert!(field_out_of_bounds(2024, 2, 29, Some((23, 59, 59))).is_none());
    }
}
