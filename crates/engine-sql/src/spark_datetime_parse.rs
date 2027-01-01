//! Spark's parsing of datetime text with a pattern (`to_date`, `to_timestamp`,
//! `to_timestamp_ntz`/`_ltz`, `try_to_timestamp`, `unix_timestamp`): the
//! java.time `DateTimeFormatter` Spark builds (case-insensitive, strict,
//! STRICT resolver, variable-width second fraction), with Spark's checks on
//! the pattern and its error texts. Also validates `date_format` patterns.

use std::sync::Arc;

use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Date32Array, Int64Array, TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs};

use crate::spark_datetime_format::{self as dt_format, OFFSET_PATTERNS, Zone};

/// What the caller returns from the parsed local date-time.
#[derive(Clone, Copy)]
pub(crate) enum Target {
    Date,
    Timestamp,
    UnixSeconds,
}

const WEEK_BASED: &str = "YWwuec";
const UNSUPPORTED: &str = "ABnNp";
const UNSUPPORTED_FOR_PARSING: &str = "EFqQ";
const TOO_LONG: [&str; 8] = [
    "GGGGG", "MMMMM", "LLLLL", "EEEEE", "QQQQQ", "qqqqq", "yyyyyyy", "YYYYYYY",
];
const LEGACY_LETTERS: &str = "GyMdkHmsSEDFwWahKzZYuXL";
const GUIDE: &str = "https://spark.apache.org/docs/latest/sql-ref-datetime-pattern.html";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Field {
    Era,
    YearOfEra,
    Year,
    Month,
    Day,
    DayOfYear,
    AmPm,
    HourOfAmPm,
    ClockHourOfAmPm,
    HourOfDay,
    ClockHourOfDay,
    Minute,
    Second,
    Nano,
    OffsetSeconds,
    ModifiedJulianDay,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Sign {
    Normal,
    NotNegative,
    ExceedsPad,
}

#[derive(Clone, Debug)]
enum Item {
    Literal(Vec<char>),
    Number {
        field: Field,
        min: usize,
        max: usize,
        sign: Sign,
        /// java.time's adjacent value parsing: digits reserved for the fixed
        /// width fields that follow; -1 once made fixed width.
        subsequent: isize,
        /// `yy`: two digits over the base year 2000.
        reduced: bool,
    },
    Fraction {
        min: usize,
        max: usize,
    },
    Text(Field, &'static [(&'static str, i64)]),
    Optional(Vec<Item>),
    /// `X`, `x`, `Z`: index in `OFFSET_PATTERNS`, the zero offset's text.
    Offset(usize, &'static str),
    /// `O`, `ZZZZ`: `GMT+2` (short) or `GMT+02:00` (full).
    LocalizedOffset(bool),
    /// `VV`.
    ZoneId,
    /// `z`, `v`: zone names (long ones when full) or ids.
    ZoneText(bool),
    /// Valid for java.time, but not parsed (Spark rejects them first).
    Unsupported,
}

const MONTHS_SHORT: &[(&str, i64)] = &[
    ("Jan", 1),
    ("Feb", 2),
    ("Mar", 3),
    ("Apr", 4),
    ("May", 5),
    ("Jun", 6),
    ("Jul", 7),
    ("Aug", 8),
    ("Sep", 9),
    ("Oct", 10),
    ("Nov", 11),
    ("Dec", 12),
];
const MONTHS_FULL: &[(&str, i64)] = &[
    ("September", 9),
    ("February", 2),
    ("November", 11),
    ("December", 12),
    ("January", 1),
    ("October", 10),
    ("August", 8),
    ("April", 4),
    ("March", 3),
    ("July", 7),
    ("June", 6),
    ("May", 5),
];
const ERAS_SHORT: &[(&str, i64)] = &[("AD", 1), ("BC", 0)];
const ERAS_FULL: &[(&str, i64)] = &[("Before Christ", 0), ("Anno Domini", 1)];
const AM_PM: &[(&str, i64)] = &[("AM", 0), ("PM", 1)];
const MONTH_NAMES: [&str; 12] = [
    "JANUARY",
    "FEBRUARY",
    "MARCH",
    "APRIL",
    "MAY",
    "JUNE",
    "JULY",
    "AUGUST",
    "SEPTEMBER",
    "OCTOBER",
    "NOVEMBER",
    "DECEMBER",
];

/// Builds the items the way Spark's `DateTimeFormatterHelper` drives
/// `DateTimeFormatterBuilder`; `Err` where java.time rejects the pattern.
struct Builder {
    /// Open optional sections, innermost last; each with its active value
    /// parser (java.time's `valueParserIndex`).
    levels: Vec<(Vec<Item>, Option<usize>)>,
}

impl Builder {
    fn items(&mut self) -> &mut (Vec<Item>, Option<usize>) {
        self.levels.last_mut().expect("builder has a level")
    }

    fn append(&mut self, item: Item) {
        let level = self.items();
        level.0.push(item);
        level.1 = None;
    }

    /// `appendValue(NumberPrinterParser)`: fixed width numbers right after a
    /// number reserve their width in it.
    fn append_value(&mut self, item: Item) {
        let width = match &item {
            Item::Number {
                min,
                max,
                sign: Sign::NotNegative,
                ..
            } if min == max => Some(*max as isize),
            _ => None,
        };
        let level = self.items();
        if let Some(Item::Number { subsequent, .. }) = level.1.map(|active| &mut level.0[active]) {
            if let Some(width) = width {
                *subsequent = (*subsequent).max(0) + width;
                level.0.push(with_fixed_width(item));
                return;
            }
            *subsequent = -1;
        }
        level.0.push(item);
        level.1 = Some(level.0.len() - 1);
    }

    fn append_pattern(&mut self, pattern: &[char], era: bool) -> std::result::Result<(), ()> {
        let mut index = 0;
        while index < pattern.len() {
            let current = pattern[index];
            if current.is_ascii_alphabetic() {
                let start = index;
                while pattern.get(index) == Some(&current) {
                    index += 1;
                }
                self.append_field(current, index - start, era)?;
                continue;
            }
            index += 1;
            match current {
                // Bounded so a crafted pattern cannot recurse without end.
                '[' if self.levels.len() > 32 => return Err(()),
                '[' => self.levels.push((Vec::new(), None)),
                ']' => {
                    if self.levels.len() < 2 {
                        return Err(());
                    }
                    self.close_optional();
                }
                '{' | '}' | '#' => return Err(()),
                other => self.append(Item::Literal(vec![other])),
            }
        }
        Ok(())
    }

    fn close_optional(&mut self) {
        let (items, _) = self.levels.pop().expect("optional level");
        self.append(Item::Optional(items));
    }

    fn append_field(
        &mut self,
        letter: char,
        count: usize,
        era: bool,
    ) -> std::result::Result<(), ()> {
        let number = |field, min, max, sign| Item::Number {
            field,
            min,
            max,
            sign,
            subsequent: 0,
            reduced: false,
        };
        let simple = |field| match count {
            1 => Ok(number(field, 1, 19, Sign::Normal)),
            2 => Ok(number(field, 2, 2, Sign::NotNegative)),
            _ => Err(()),
        };
        match letter {
            'G' => match count {
                1..=3 => self.append(Item::Text(Field::Era, ERAS_SHORT)),
                4 => self.append(Item::Text(Field::Era, ERAS_FULL)),
                5 => self.append(Item::Unsupported),
                _ => return Err(()),
            },
            'y' | 'u' => {
                let field = if era { Field::YearOfEra } else { Field::Year };
                let item = match count {
                    2 => Item::Number {
                        field,
                        min: 2,
                        max: 2,
                        sign: Sign::NotNegative,
                        subsequent: 0,
                        reduced: true,
                    },
                    1..=3 => number(field, count, 19, Sign::Normal),
                    4..=19 => number(field, count, 19, Sign::ExceedsPad),
                    _ => return Err(()),
                };
                self.append_value(item);
            }
            'M' | 'L' => match count {
                1 | 2 => self.append_value(simple(Field::Month)?),
                3 => self.append(Item::Text(Field::Month, MONTHS_SHORT)),
                4 => self.append(Item::Text(Field::Month, MONTHS_FULL)),
                5 => self.append(Item::Unsupported),
                _ => return Err(()),
            },
            'd' => self.append_value(simple(Field::Day)?),
            'h' => self.append_value(simple(Field::ClockHourOfAmPm)?),
            'K' => self.append_value(simple(Field::HourOfAmPm)?),
            'k' => self.append_value(simple(Field::ClockHourOfDay)?),
            'H' => self.append_value(simple(Field::HourOfDay)?),
            'm' => self.append_value(simple(Field::Minute)?),
            's' => self.append_value(simple(Field::Second)?),
            'D' => match count {
                1 => self.append_value(number(Field::DayOfYear, 1, 19, Sign::Normal)),
                2 | 3 => self.append_value(number(Field::DayOfYear, count, 3, Sign::NotNegative)),
                _ => return Err(()),
            },
            'a' if count == 1 => self.append(Item::Text(Field::AmPm, AM_PM)),
            'S' => self.append_fraction(count)?,
            // Formatting only (Spark rejects them for parsing first).
            'E' | 'Q' | 'q' if count <= 5 => self.append(Item::Unsupported),
            'F' if count == 1 => self.append(Item::Unsupported),
            'g' => self.append_value(number(Field::ModifiedJulianDay, count, 19, Sign::Normal)),
            'e' | 'c' | 'w' | 'W' | 'Y' | 'A' | 'n' | 'N' | 'B' => self.append(Item::Unsupported),
            'V' if count == 2 => self.append(Item::ZoneId),
            'v' if count == 1 || count == 4 => self.append(Item::ZoneText(count == 4)),
            'z' if count <= 4 => self.append(Item::ZoneText(count == 4)),
            'O' if count == 1 || count == 4 => self.append(Item::LocalizedOffset(count == 4)),
            'Z' if count == 4 => self.append(Item::LocalizedOffset(true)),
            'Z' if count <= 3 => self.append(Item::Offset(3, "+0000")),
            'Z' if count == 5 => self.append(Item::Offset(6, "Z")),
            'X' | 'x' if count <= 5 => {
                let zero = match (letter, count) {
                    ('X', _) => "Z",
                    (_, 1) => "+00",
                    (_, c) if c % 2 == 0 => "+0000",
                    _ => "+00:00",
                };
                self.append(Item::Offset(count + usize::from(count != 1), zero))
            }
            _ => return Err(()),
        }
        Ok(())
    }

    /// Spark parses `S...` as 1 to that many fraction digits.
    fn append_fraction(&mut self, width: usize) -> std::result::Result<(), ()> {
        if width > 9 {
            return Err(());
        }
        if width == 1 {
            // java.time takes a one-digit fraction as an adjacent value.
            let level = self.items();
            if let Some(active) = level.1 {
                if let Item::Number { subsequent, .. } = &mut level.0[active] {
                    *subsequent = (*subsequent).max(0) + 1;
                }
                level.0.push(Item::Fraction { min: 1, max: 1 });
                return Ok(());
            }
        }
        self.append(Item::Fraction { min: 1, max: width });
        Ok(())
    }
}

fn with_fixed_width(item: Item) -> Item {
    match item {
        Item::Number {
            field,
            min,
            max,
            sign,
            reduced,
            ..
        } => Item::Number {
            field,
            min,
            max,
            sign,
            subsequent: -1,
            reduced,
        },
        other => other,
    }
}

/// Java's `String.split`: trailing empty strings are dropped.
fn java_split(pattern: &str) -> Vec<&str> {
    let mut parts: Vec<&str> = pattern.split('\'').collect();
    while parts.len() > 1 && parts.last() == Some(&"") {
        parts.pop();
    }
    if parts == [""] {
        parts.clear();
    }
    parts
}

fn unquoted_parts(pattern: &str) -> Vec<String> {
    // Spark appends a space so that a trailing quote keeps its part.
    format!("{pattern} ")
        .split('\'')
        .step_by(2)
        .map(str::to_owned)
        .collect()
}

fn compile(pattern: &str) -> std::result::Result<Vec<Item>, ()> {
    if pattern.chars().filter(|c| *c == '\'').count() % 2 == 1 {
        return Err(());
    }
    let era = pattern
        .split('\'')
        .step_by(2)
        .any(|part| part.contains('G'));
    let mut builder = Builder {
        levels: vec![(Vec::new(), None)],
    };
    for (index, part) in java_split(pattern).into_iter().enumerate() {
        if part.is_empty() && index != 0 {
            builder.append(Item::Literal(vec!['\'']));
        } else if index % 2 == 0 {
            let chars: Vec<char> = part.chars().collect();
            let mut rest = &chars[..];
            while !rest.is_empty() {
                let prefix = rest.iter().position(|c| *c == 'S').unwrap_or(rest.len());
                builder.append_pattern(&rest[..prefix], era)?;
                rest = &rest[prefix..];
                let width = rest.iter().take_while(|c| **c == 'S').count();
                if width > 0 {
                    builder.append_fraction(width)?;
                }
                rest = &rest[width..];
            }
        } else {
            builder.append(Item::Literal(part.chars().collect()));
        }
    }
    while builder.levels.len() > 1 {
        builder.close_optional();
    }
    Ok(builder
        .levels
        .pop()
        .map(|(items, _)| items)
        .unwrap_or_default())
}

fn legacy_accepts(pattern: &str) -> bool {
    let chars: Vec<char> = pattern.chars().collect();
    let mut quoted = false;
    let mut index = 0;
    while index < chars.len() {
        let current = chars[index];
        if current == '\'' {
            if chars.get(index + 1) == Some(&'\'') {
                index += 2;
                continue;
            }
            quoted = !quoted;
        } else if !quoted && current.is_ascii_alphabetic() {
            if !LEGACY_LETTERS.contains(current) {
                return false;
            }
            if current == 'X' {
                let run = chars[index..].iter().take_while(|c| **c == 'X').count();
                if run > 3 {
                    return false;
                }
            }
        }
        index += 1;
    }
    !quoted
}

fn spark_pattern_check(pattern: &str, parsing: bool) -> Option<String> {
    for part in unquoted_parts(pattern) {
        if let Some(c) = part.chars().find(|c| WEEK_BASED.contains(*c)) {
            return Some(format!(
                "[INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_WEEK_BASED_PATTERN] You may get a different result due to the upgrading to Spark >= 3.0:\nAll week-based patterns are unsupported since Spark 3.0, detected week-based character: {c}.\nPlease use the SQL function EXTRACT instead. SQLSTATE: 42K0B"
            ));
        }
        if let Some(c) = part
            .chars()
            .find(|c| UNSUPPORTED.contains(*c) || (parsing && UNSUPPORTED_FOR_PARSING.contains(*c)))
        {
            return Some(format!(
                "[INVALID_DATETIME_PATTERN.ILLEGAL_CHARACTER] Unrecognized datetime pattern: {pattern}. Illegal pattern character found in datetime pattern: {c}. Please provide legal character. SQLSTATE: 22007"
            ));
        }
        if let Some(style) = TOO_LONG.iter().find(|style| part.contains(*style)) {
            return Some(format!(
                "[INVALID_DATETIME_PATTERN.LENGTH] Unrecognized datetime pattern: {style}. Too many letters in datetime pattern: {style}. Please reduce pattern length. SQLSTATE: 22007"
            ));
        }
    }
    None
}

/// Spark's error for a pattern it cannot build a formatter from.
pub(crate) fn pattern_error(pattern: &str, parsing: bool) -> Option<String> {
    let error = spark_pattern_check(pattern, parsing).or_else(|| {
        compile(pattern).err().map(|()| {
            format!(
                "[INVALID_DATETIME_PATTERN.WITH_SUGGESTION] Unrecognized datetime pattern: '{}'. You can form a valid datetime pattern with the guide from '{GUIDE}'. SQLSTATE: 22007",
                pattern.replace('\\', "\\\\").replace('\'', "\\'")
            )
        })
    })?;
    if legacy_accepts(pattern) {
        return Some(format!(
            "[INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_PATTERN_RECOGNITION] You may get a different result due to the upgrading to Spark >= 3.0:\nFail to recognize '{pattern}' pattern in the DateTimeFormatter.\n1) You can set \"spark.sql.legacy.timeParserPolicy\" to \"LEGACY\" to restore the behavior before Spark 3.0.\n2) You can form a valid datetime pattern with the guide from '{GUIDE}'. SQLSTATE: 42K0B"
        ));
    }
    Some(error)
}

fn has_unsupported(items: &[Item]) -> bool {
    items.iter().any(|item| match item {
        Item::Unsupported => true,
        Item::Optional(inner) => has_unsupported(inner),
        _ => false,
    })
}

#[derive(Clone, Default)]
struct Parsed {
    fields: Vec<(Field, i64)>,
    /// `TemporalQueries.zone()`'s region or prefixed id (the offset is a field).
    zone: Option<Zone>,
    /// A java.time `DateTimeException` raised while parsing.
    error: Option<String>,
}

impl Parsed {
    fn get(&self, field: Field) -> Option<i64> {
        self.fields
            .iter()
            .find(|(f, _)| *f == field)
            .map(|(_, v)| *v)
    }

    fn take(&mut self, field: Field) -> Option<i64> {
        let at = self.fields.iter().position(|(f, _)| *f == field)?;
        Some(self.fields.remove(at).1)
    }

    /// `setParsedField`: a second, different value is a failure at `start`.
    fn set(
        &mut self,
        field: Field,
        value: i64,
        start: usize,
        end: usize,
    ) -> std::result::Result<usize, usize> {
        match self.get(field) {
            Some(old) if old != value => Err(start),
            Some(_) => Ok(end),
            None => {
                self.fields.push((field, value));
                Ok(end)
            }
        }
    }
}

fn digit(c: char) -> Option<i64> {
    c.to_digit(10).filter(|_| c.is_ascii_digit()).map(i64::from)
}

fn parse_items(
    items: &[Item],
    text: &[char],
    mut pos: usize,
    parsed: &mut Parsed,
) -> std::result::Result<usize, usize> {
    for item in items {
        pos = parse_item(item, text, pos, parsed)?;
    }
    Ok(pos)
}

fn parse_item(
    item: &Item,
    text: &[char],
    position: usize,
    parsed: &mut Parsed,
) -> std::result::Result<usize, usize> {
    let length = text.len();
    match item {
        Item::Literal(literal) => {
            let end = position + literal.len();
            if end > length
                || !text[position..end]
                    .iter()
                    .zip(literal)
                    .all(|(a, b)| a == b || a.to_lowercase().eq(b.to_lowercase()))
            {
                return Err(position);
            }
            Ok(end)
        }
        Item::Text(field, values) => {
            // Longest names first, as java.time tries them.
            for &(name, value) in values.iter() {
                let name: Vec<char> = name.chars().collect();
                let end = position + name.len();
                if end <= length
                    && text[position..end]
                        .iter()
                        .zip(&name)
                        .all(|(a, b)| a.to_lowercase().eq(b.to_lowercase()))
                {
                    return parsed.set(*field, value, position, end);
                }
            }
            Err(position)
        }
        Item::Optional(inner) => {
            let mut attempt = parsed.clone();
            match parse_items(inner, text, position, &mut attempt) {
                Ok(end) => {
                    *parsed = attempt;
                    Ok(end)
                }
                Err(at) if attempt.error.is_some() => {
                    parsed.error = attempt.error;
                    Err(at)
                }
                Err(_) => Ok(position),
            }
        }
        Item::Offset(index, zero) => parse_offset(text, position, *index, zero, parsed),
        Item::LocalizedOffset(full) => parse_localized_offset(text, position, *full, parsed),
        Item::ZoneId => parse_zone(text, position, None, parsed),
        Item::ZoneText(full) => parse_zone(text, position, Some(*full), parsed),
        Item::Fraction { min, max } => {
            if position + min > length {
                return Err(position);
            }
            let end = (position + max).min(length);
            let digits = text[position..end]
                .iter()
                .take_while(|c| digit(**c).is_some())
                .count();
            if digits < *min {
                return Err(position);
            }
            let mut nanos = 0i64;
            for index in 0..9 {
                nanos = nanos * 10
                    + if index < digits {
                        digit(text[position + index]).unwrap_or(0)
                    } else {
                        0
                    };
            }
            parsed.set(Field::Nano, nanos, position, position + digits)
        }
        Item::Number {
            field,
            min,
            max,
            sign,
            subsequent,
            reduced,
        } => parse_number(
            *field,
            *min,
            *max,
            *sign,
            *subsequent,
            *reduced,
            text,
            position,
            parsed,
        ),
        Item::Unsupported => Err(position),
    }
}

#[allow(clippy::too_many_arguments)]
fn parse_number(
    field: Field,
    min: usize,
    max: usize,
    sign: Sign,
    subsequent: isize,
    reduced: bool,
    text: &[char],
    position: usize,
    parsed: &mut Parsed,
) -> std::result::Result<usize, usize> {
    let length = text.len();
    if position == length {
        return Err(position);
    }
    let mut start = position;
    let (mut negative, mut positive) = (false, false);
    match text[position] {
        '+' => {
            if !matches!(sign, Sign::ExceedsPad) {
                return Err(position);
            }
            positive = true;
            start += 1;
        }
        '-' => {
            if !matches!(sign, Sign::Normal | Sign::ExceedsPad) {
                return Err(position);
            }
            negative = true;
            start += 1;
        }
        _ => {}
    }
    let min_end = start + min;
    if min_end > length {
        return Err(start);
    }
    let mut eff_max = max + subsequent.max(0) as usize;
    let mut pos = start;
    let mut total: i128 = 0;
    for pass in 0..2 {
        let max_end = (pos + eff_max).min(length);
        while pos < max_end {
            match digit(text[pos]) {
                Some(d) => {
                    total = total.saturating_mul(10).saturating_add(i128::from(d));
                    pos += 1;
                }
                None => break,
            }
        }
        if pos < min_end {
            return Err(start);
        }
        if subsequent > 0 && pass == 0 {
            let parsed_len = pos - start;
            eff_max = min.max(parsed_len.saturating_sub(subsequent as usize));
            pos = start;
            total = 0;
        } else {
            break;
        }
    }
    if negative {
        if total == 0 {
            return Err(start - 1);
        }
        total = -total;
    } else if sign == Sign::ExceedsPad {
        let parsed_len = pos - start;
        if positive {
            if parsed_len <= min {
                return Err(start - 1);
            }
        } else if parsed_len > min {
            return Err(start);
        }
    }
    let mut value = i64::try_from(total).map_err(|_| start)?;
    if reduced && pos - start == min && value >= 0 {
        value += 2000;
    }
    parsed.set(field, value, start, pos)
}

fn field_name(field: Field) -> (&'static str, &'static str) {
    match field {
        Field::Era => ("Era", "0 - 1"),
        Field::YearOfEra => ("YearOfEra", "1 - 999999999/1000000000"),
        Field::Year => ("Year", "-999999999 - 999999999"),
        Field::Month => ("MonthOfYear", "1 - 12"),
        Field::Day => ("DayOfMonth", "1 - 28/31"),
        Field::DayOfYear => ("DayOfYear", "1 - 365/366"),
        Field::AmPm => ("AmPmOfDay", "0 - 1"),
        Field::HourOfAmPm => ("HourOfAmPm", "0 - 11"),
        Field::ClockHourOfAmPm => ("ClockHourOfAmPm", "1 - 12"),
        Field::HourOfDay => ("HourOfDay", "0 - 23"),
        Field::ClockHourOfDay => ("ClockHourOfDay", "1 - 24"),
        Field::Minute => ("MinuteOfHour", "0 - 59"),
        Field::Second => ("SecondOfMinute", "0 - 59"),
        Field::Nano => ("NanoOfSecond", "0 - 999999999"),
        Field::OffsetSeconds => ("OffsetSeconds", "-64800 - 64800"),
        Field::ModifiedJulianDay => ("ModifiedJulianDay", "-365243178547 - 365241821058"),
    }
}

fn check(field: Field, value: i64) -> std::result::Result<i64, String> {
    let (low, high) = match field {
        Field::Era | Field::AmPm => (0, 1),
        Field::YearOfEra => (1, 999_999_999),
        Field::Year => (-999_999_999, 999_999_999),
        Field::Month => (1, 12),
        Field::Day => (1, 31),
        Field::DayOfYear => (1, 366),
        Field::HourOfAmPm => (0, 11),
        Field::ClockHourOfAmPm => (1, 12),
        Field::HourOfDay => (0, 23),
        Field::ClockHourOfDay => (1, 24),
        Field::Minute | Field::Second => (0, 59),
        Field::Nano => (0, 999_999_999),
        Field::OffsetSeconds => (-64_800, 64_800),
        Field::ModifiedJulianDay => (-365_243_178_547, 365_241_821_058),
    };
    if (low..=high).contains(&value) {
        return Ok(value);
    }
    let (name, range) = field_name(field);
    Err(format!(
        "Invalid value for {name} (valid values {range}): {value}"
    ))
}

fn is_leap(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

/// `LocalDate.of(year, month, day)` with java.time's messages.
fn local_date(year: i64, month: i64, day: i64) -> std::result::Result<NaiveDate, String> {
    check(Field::Year, year)?;
    check(Field::Month, month)?;
    check(Field::Day, day)?;
    let days = match month {
        2 if is_leap(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    };
    if day > days {
        return Err(if month == 2 && day == 29 {
            format!("Invalid date 'February 29' as '{year}' is not a leap year")
        } else {
            format!("Invalid date '{} {day}'", MONTH_NAMES[(month - 1) as usize])
        });
    }
    to_naive(year, month, day)
}

fn to_naive(year: i64, month: i64, day: i64) -> std::result::Result<NaiveDate, String> {
    i32::try_from(year)
        .ok()
        .and_then(|year| NaiveDate::from_ymd_opt(year, month as u32, day as u32))
        .ok_or_else(|| "date value out of range".to_owned())
}

fn year_day(year: i64, day: i64) -> std::result::Result<NaiveDate, String> {
    check(Field::DayOfYear, day)?;
    if day == 366 && !is_leap(year) {
        return Err(format!(
            "Invalid date 'DayOfYear 366' as '{year}' is not a leap year"
        ));
    }
    i32::try_from(year)
        .ok()
        .and_then(|year| NaiveDate::from_yo_opt(year, day as u32))
        .ok_or_else(|| "date value out of range".to_owned())
}

/// java.time's STRICT resolution, then Spark's defaults for absent fields
/// (year 1970, January, day 1, midnight).
fn resolve(mut parsed: Parsed, quoted: &str) -> std::result::Result<NaiveDateTime, String> {
    let java = |message: String| format!("Text '{quoted}' could not be parsed: {message}");
    if let Some(year_of_era) = parsed.take(Field::YearOfEra) {
        check(Field::YearOfEra, year_of_era).map_err(java)?;
        let year = match parsed.take(Field::Era) {
            Some(0) => 1 - year_of_era,
            _ => year_of_era,
        };
        parsed
            .set(Field::Year, year, 0, 0)
            .map_err(|_| java("Conflict found".into()))?;
    }
    // Date.
    let mut date = None;
    if let Some(day) = parsed.take(Field::ModifiedJulianDay) {
        date = NaiveDate::from_ymd_opt(1858, 11, 17)
            .and_then(|epoch| epoch.checked_add_signed(chrono::TimeDelta::try_days(day)?));
        if date.is_none() {
            return Err(java("date value out of range".into()));
        }
    } else if let Some(year) = parsed.get(Field::Year) {
        if let (Some(month), Some(day)) = (parsed.get(Field::Month), parsed.get(Field::Day)) {
            date = Some(local_date(year, month, day).map_err(java)?);
        } else if let Some(day) = parsed.get(Field::DayOfYear) {
            check(Field::Year, year).map_err(java)?;
            date = Some(year_day(year, day).map_err(java)?);
        }
    }
    // Time.
    if let Some(hour) = parsed.take(Field::ClockHourOfDay) {
        let hour = check(Field::ClockHourOfDay, hour).map_err(java)?;
        parsed
            .set(Field::HourOfDay, if hour == 24 { 0 } else { hour }, 0, 0)
            .map_err(|_| java("Conflict found".into()))?;
    }
    if let Some(hour) = parsed.take(Field::ClockHourOfAmPm) {
        let hour = check(Field::ClockHourOfAmPm, hour).map_err(java)?;
        parsed
            .set(Field::HourOfAmPm, if hour == 12 { 0 } else { hour }, 0, 0)
            .map_err(|_| java("Conflict found".into()))?;
    }
    if let (Some(ampm), Some(hour)) = (parsed.get(Field::AmPm), parsed.get(Field::HourOfAmPm)) {
        check(Field::AmPm, ampm).map_err(java)?;
        check(Field::HourOfAmPm, hour).map_err(java)?;
        parsed.take(Field::AmPm);
        parsed.take(Field::HourOfAmPm);
        parsed
            .set(Field::HourOfDay, ampm * 12 + hour, 0, 0)
            .map_err(|_| java("Conflict found".into()))?;
    }
    let mut time = None;
    if let Some(hour) = parsed.get(Field::HourOfDay) {
        let (minute, second, nano) = (
            parsed.get(Field::Minute),
            parsed.get(Field::Second),
            parsed.get(Field::Nano),
        );
        let undefaultable = (minute.is_none() && (second.is_some() || nano.is_some()))
            || (minute.is_some() && second.is_none() && nano.is_some());
        if !undefaultable {
            let hour = check(Field::HourOfDay, hour).map_err(java)?;
            let minute = check(Field::Minute, minute.unwrap_or(0)).map_err(java)?;
            let second = check(Field::Second, second.unwrap_or(0)).map_err(java)?;
            let nano = check(Field::Nano, nano.unwrap_or(0)).map_err(java)?;
            time = NaiveTime::from_hms_nano_opt(
                hour as u32,
                minute as u32,
                second as u32,
                nano as u32,
            );
        }
    }
    for field in [
        Field::AmPm,
        Field::HourOfAmPm,
        Field::HourOfDay,
        Field::Minute,
        Field::Second,
        Field::Nano,
    ] {
        if let Some(value) = parsed.get(field) {
            check(field, value).map_err(java)?;
        }
    }
    // Spark's `toLocalDate`/`toLocalTime` for what java.time left open.
    let date = match date {
        Some(date) => date,
        None => {
            let year = parsed.get(Field::Year).unwrap_or(1970);
            match parsed.get(Field::DayOfYear) {
                Some(day) => year_day(year, day)?,
                None => local_date(
                    year,
                    parsed.get(Field::Month).unwrap_or(1),
                    parsed.get(Field::Day).unwrap_or(1),
                )?,
            }
        }
    };
    let time = match time {
        Some(time) => time,
        None => {
            let hour = parsed
                .get(Field::HourOfDay)
                .or_else(|| parsed.get(Field::HourOfAmPm))
                .unwrap_or(if parsed.get(Field::AmPm) == Some(1) {
                    12
                } else {
                    0
                });
            NaiveTime::from_hms_nano_opt(
                hour as u32,
                parsed.get(Field::Minute).unwrap_or(0) as u32,
                parsed.get(Field::Second).unwrap_or(0) as u32,
                parsed.get(Field::Nano).unwrap_or(0) as u32,
            )
            .ok_or_else(|| "Invalid time".to_owned())?
        }
    };
    Ok(date.and_time(time))
}

/// The items for a parsing pattern; `Ok(None)`: the pattern uses a field
/// this parser leaves to the caller (zones).
fn prepare(pattern: &str) -> std::result::Result<Option<Vec<Item>>, String> {
    if let Some(message) = pattern_error(pattern, true) {
        return Err(message);
    }
    let items = compile(pattern).map_err(|()| format!("invalid datetime pattern {pattern:?}"))?;
    Ok((!has_unsupported(&items)).then_some(items))
}

/// java.time's `parse` of `text` (the local date-time and a parsed zone),
/// its message on failure.
fn parse_with(
    items: &[Item],
    text: &str,
) -> std::result::Result<(NaiveDateTime, Option<Zone>), String> {
    let chars: Vec<char> = text.chars().collect();
    let quoted = if chars.len() > 64 {
        format!("{}...", chars[..64].iter().collect::<String>())
    } else {
        text.to_owned()
    };
    let mut parsed = Parsed::default();
    let result = parse_items(items, &chars, 0, &mut parsed);
    if let Some(message) = parsed.error.take() {
        return Err(format!("Text '{quoted}' could not be parsed: {message}"));
    }
    // A region (or prefixed) zone id wins over a parsed offset.
    let zone = parsed.zone.take().or_else(|| {
        parsed
            .get(Field::OffsetSeconds)
            .map(|seconds| dt_format::fixed_zone("", seconds as i32))
    });
    match result {
        Err(index) => Err(format!(
            "Text '{quoted}' could not be parsed at index {index}"
        )),
        Ok(end) if end < chars.len() => Err(format!(
            "Text '{quoted}' could not be parsed, unparsed text found at index {end}"
        )),
        Ok(_) => resolve(parsed, &quoted).map(|local| (local, zone)),
    }
}

fn eq_ci(a: char, b: char) -> bool {
    a == b || a.to_lowercase().eq(b.to_lowercase())
}

/// End of `expected` matched case-insensitively at `position`.
fn match_ci(text: &[char], position: usize, expected: &str) -> Option<usize> {
    let mut end = position;
    for c in expected.chars() {
        if !eq_ci(*text.get(end)?, c) {
            return None;
        }
        end += 1;
    }
    Some(end)
}

/// `OffsetIdPrinterParser.parse` (strict) for `OFFSET_PATTERNS[index]`.
fn parse_offset(
    text: &[char],
    position: usize,
    index: usize,
    zero: &str,
    parsed: &mut Parsed,
) -> std::result::Result<usize, usize> {
    if position == text.len() {
        return Err(position);
    }
    if let Some(end) = match_ci(text, position, zero) {
        return parsed.set(Field::OffsetSeconds, 0, position, end);
    }
    let negative = match text[position] {
        '+' => 1,
        '-' => -1,
        _ => return Err(position),
    };
    let colon = OFFSET_PATTERNS[index].contains(':');
    // java.time's `array`: [position (negative: failed), hours, minutes, seconds].
    let mut array = [position as i64 + 1, 0, 0, 0];
    let digits = |slot: usize, array: &mut [i64; 4]| -> bool {
        if array[0] < 0 {
            return true;
        }
        let mut pos = array[0] as usize;
        if colon && slot != 1 {
            if text.get(pos) != Some(&':') {
                return false;
            }
            pos += 1;
        }
        let (Some(a), Some(b)) = (
            text.get(pos).copied().and_then(digit),
            text.get(pos + 1).copied().and_then(digit),
        ) else {
            return false;
        };
        let value = a * 10 + b;
        if value > 59 {
            return false;
        }
        array[slot] = value;
        array[0] = (pos + 2) as i64;
        true
    };
    let fail = |array: &mut [i64; 4]| array[0] = -array[0] - 1;
    if !digits(1, &mut array) {
        fail(&mut array);
    }
    match index {
        1 | 2 => {
            digits(2, &mut array);
        }
        3 | 4 => {
            if !digits(2, &mut array) {
                fail(&mut array);
            }
        }
        5..=8 => {
            if !digits(2, &mut array) {
                fail(&mut array);
            }
            if !digits(3, &mut array) && index >= 7 {
                fail(&mut array);
            }
        }
        9 | 10 => {
            if digits(2, &mut array) {
                digits(3, &mut array);
            }
        }
        _ => {}
    }
    if array[0] > 0 {
        if array[1] > 23 {
            parsed.error =
                Some("Value out of range: Hour[0-23], Minute[0-59], Second[0-59]".to_owned());
            return Err(position);
        }
        let seconds = negative * (array[1] * 3600 + array[2] * 60 + array[3]);
        return parsed.set(Field::OffsetSeconds, seconds, position, array[0] as usize);
    }
    Err(position)
}

/// `LocalizedOffsetIdPrinterParser.parse`: `GMT`, `GMT+2`, `GMT+02:00`.
fn parse_localized_offset(
    text: &[char],
    position: usize,
    full: bool,
    parsed: &mut Parsed,
) -> std::result::Result<usize, usize> {
    let Some(mut pos) = match_ci(text, position, "GMT") else {
        return Err(position);
    };
    let end = text.len();
    let negative = match text.get(pos) {
        Some('+') => 1,
        Some('-') => -1,
        _ => return parsed.set(Field::OffsetSeconds, 0, position, pos),
    };
    pos += 1;
    let at = |i: usize| text.get(i).copied().and_then(digit);
    let pair = |i: usize| Some(at(i)? * 10 + at(i + 1)?);
    let (mut h, mut m, mut s);
    m = 0;
    s = 0;
    if full {
        let (Some(hours), Some(':')) = (pair(pos), text.get(pos + 2).copied()) else {
            return Err(position);
        };
        let Some(minutes) = pair(pos + 3) else {
            return Err(position);
        };
        (h, m) = (hours, minutes);
        pos += 5;
        if pos + 2 < end && text[pos] == ':' {
            if let Some(seconds) = pair(pos + 1) {
                s = seconds;
                pos += 3;
            }
        }
    } else {
        let Some(first) = at(pos) else {
            return Err(position);
        };
        h = first;
        pos += 1;
        if pos < end {
            if let Some(second) = at(pos) {
                h = h * 10 + second;
                pos += 1;
            }
            if pos + 2 < end && text[pos] == ':' {
                if let Some(minutes) = pair(pos + 1) {
                    m = minutes;
                    pos += 3;
                    if pos + 2 < end && text[pos] == ':' {
                        if let Some(seconds) = pair(pos + 1) {
                            s = seconds;
                            pos += 3;
                        }
                    }
                }
            }
        }
    }
    let seconds = negative * (h * 3600 + m * 60 + s);
    parsed.set(Field::OffsetSeconds, seconds, position, pos)
}

/// `ZoneIdPrinterParser.parseOffsetBased`.
fn parse_offset_based(
    text: &[char],
    prefix_at: usize,
    position: usize,
    zero: &str,
    parsed: &mut Parsed,
) -> std::result::Result<usize, usize> {
    let prefix: String = text[prefix_at..position]
        .iter()
        .collect::<String>()
        .to_uppercase();
    if position >= text.len() || text[position] == '0' || eq_ci(text[position], 'Z') {
        parsed.zone = Some(dt_format::fixed_zone(&prefix, 0));
        return Ok(position);
    }
    let mut attempt = Parsed::default();
    match parse_offset(text, position, 6, zero, &mut attempt) {
        Ok(end) => {
            let seconds = attempt.get(Field::OffsetSeconds).unwrap_or(0) as i32;
            parsed.zone = Some(dt_format::fixed_zone(&prefix, seconds));
            Ok(end)
        }
        Err(at) if attempt.error.is_some() => {
            parsed.error = attempt.error;
            Err(at)
        }
        Err(_) if zero == "Z" => Err(prefix_at),
        Err(_) => {
            parsed.zone = Some(dt_format::fixed_zone(&prefix, 0));
            Ok(position)
        }
    }
}

/// `ZoneIdPrinterParser.parse` (`VV`, `names` `None`) and
/// `ZoneTextPrinterParser.parse` (`z`/`v`, `names`: long names or short).
fn parse_zone(
    text: &[char],
    position: usize,
    names: Option<bool>,
    parsed: &mut Parsed,
) -> std::result::Result<usize, usize> {
    let length = text.len();
    let Some(&next) = text.get(position) else {
        return Err(position);
    };
    if next == '+' || next == '-' {
        return parse_offset_based(text, position, position, "Z", parsed);
    }
    if length >= position + 2 {
        let after = text[position + 1];
        if eq_ci(next, 'U') && eq_ci(after, 'T') {
            if length >= position + 3 && eq_ci(text[position + 2], 'C') {
                // Zone names starting with "UTC" are matched by name.
                if names.is_none() {
                    return parse_offset_based(text, position, position + 3, "0", parsed);
                }
            } else {
                return parse_offset_based(text, position, position + 2, "0", parsed);
            }
        } else if eq_ci(next, 'G')
            && length >= position + 3
            && eq_ci(after, 'M')
            && eq_ci(text[position + 2], 'T')
        {
            if length >= position + 4 && eq_ci(text[position + 3], '0') {
                parsed.zone = dt_format::zone_of("GMT0");
                return Ok(position + 4);
            }
            return parse_offset_based(text, position, position + 3, "0", parsed);
        }
    }
    // java.time's prefix tree: the longest zone id (or name) at `position`.
    let mut best: Option<(usize, &str, bool)> = None;
    let ids = chrono_tz::TZ_VARIANTS
        .iter()
        .map(|zone| (zone.name(), false));
    let named = names
        .into_iter()
        .flat_map(|full| dt_format::zone_names(full).map(|name| (name, true)));
    for (candidate, is_name) in ids.chain(named) {
        if let Some(end) = match_ci(text, position, candidate) {
            if best.is_none_or(|(longest, _, _)| end > longest) {
                best = Some((end, candidate, is_name));
            }
        }
    }
    let zone = best.and_then(|(end, candidate, is_name)| {
        let id = if is_name {
            dt_format::zone_by_name(candidate, names.unwrap_or(false))?
        } else {
            candidate
        };
        Some((end, dt_format::zone_of(id)?))
    });
    match zone {
        Some((end, zone)) => {
            parsed.zone = Some(zone);
            Ok(end)
        }
        None if eq_ci(next, 'Z') => parsed.set(Field::OffsetSeconds, 0, position, position + 1),
        None => Err(position),
    }
}

fn cannot_parse(message: &str, try_name: &str) -> DataFusionError {
    DataFusionError::Execution(format!(
        "[CANNOT_PARSE_TIMESTAMP] {message}. Use `{try_name}` to tolerate invalid input string and return NULL instead. SQLSTATE: 22007"
    ))
}

fn string_scalar(value: &ScalarValue) -> Option<Option<&str>> {
    match value {
        ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v) => {
            Some(v.as_deref())
        }
        ScalarValue::Null => Some(None),
        _ => None,
    }
}

fn strings(array: &ArrayRef) -> Option<Vec<Option<&str>>> {
    Some(match Array::data_type(array.as_ref()) {
        DataType::Utf8 => array.as_string::<i32>().iter().collect(),
        DataType::LargeUtf8 => array.as_string::<i64>().iter().collect(),
        DataType::Utf8View => array.as_string_view().iter().collect(),
        _ => return None,
    })
}

/// Spark's `to_date`/`to_timestamp*`/`unix_timestamp` of STRING input with a
/// literal pattern (`unix_timestamp`'s default is `yyyy-MM-dd HH:mm:ss`), and
/// `to_date(text)`.
/// `None` when the call has another shape, which the caller evaluates.
pub(crate) fn invoke(
    args: &ScalarFunctionArgs,
    target: Target,
    null_on_error: bool,
    try_name: &str,
) -> Option<Result<ColumnarValue>> {
    // `None`: `to_date(text)`, Spark's CAST to DATE.
    let pattern = match (args.args.get(1), target) {
        (Some(ColumnarValue::Scalar(format)), _) => Some(string_scalar(format)?.map(str::to_owned)),
        (None, Target::UnixSeconds) => Some(Some("yyyy-MM-dd HH:mm:ss".to_owned())),
        (None, Target::Date) => None,
        _ => return None,
    };
    let return_type = args.return_field.data_type().clone();
    let timezone = match (&return_type, target) {
        (DataType::Date32, Target::Date) => None,
        (DataType::Int64, Target::UnixSeconds) => Some(
            args.config_options
                .execution
                .time_zone
                .as_ref()
                .map_or("UTC", |zone| zone.as_str())
                .to_owned(),
        ),
        (DataType::Timestamp(TimeUnit::Microsecond, zone), Target::Timestamp) => {
            zone.as_deref().map(str::to_owned)
        }
        _ => return None,
    };
    if !matches!(
        args.args[0].data_type(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) {
        return None;
    }
    let (texts, scalar): (Vec<Option<&str>>, bool) = match &args.args[0] {
        ColumnarValue::Scalar(value) => (vec![string_scalar(value)?], true),
        ColumnarValue::Array(array) => (strings(array)?, false),
    };
    // Spark builds the formatter on the first non-NULL input.
    let mut items = None;
    let mut values: Vec<Option<i64>> = Vec::with_capacity(texts.len());
    for text in texts {
        let Some(text) = text else {
            values.push(None);
            continue;
        };
        let Some(pattern) = &pattern else {
            match spark_string_to_date(text) {
                Some(days) => values.push(Some(i64::from(days))),
                None if null_on_error => values.push(None),
                None => return Some(Err(cast_invalid_date(text))),
            }
            continue;
        };
        let Some(pattern) = pattern else {
            values.push(None);
            continue;
        };
        if items.is_none() {
            items = match prepare(pattern) {
                Ok(Some(items)) => Some(items),
                Ok(None) => return None,
                Err(message) => return Some(Err(DataFusionError::Execution(message))),
            };
        }
        let (local, zone) = match parse_with(items.as_deref().unwrap_or_default(), text) {
            Ok(parsed) => parsed,
            Err(_) if null_on_error => {
                values.push(None);
                continue;
            }
            Err(message) => return Some(Err(cannot_parse(&message, try_name))),
        };
        // Checked: a parsed zone can push an extreme year out of range.
        let value = match (target, &timezone, &zone) {
            // Spark casts the instant to a DATE in the session time zone.
            (Target::Date, _, Some(zone)) => local
                .checked_sub_signed(chrono::TimeDelta::seconds(i64::from(
                    zone.offset_at_local(&local),
                )))
                .and_then(|utc| {
                    let session = args
                        .config_options
                        .execution
                        .time_zone
                        .as_ref()
                        .and_then(|zone| dt_format::zone_of(zone.as_str()));
                    let offset = session.map_or(0, |session| session.offset_at_utc(&utc));
                    utc.checked_add_signed(chrono::TimeDelta::seconds(i64::from(offset)))
                })
                .map(|local| i64::from(local.date().num_days_from_ce() - 719_163)),
            (Target::Date, _, None) => Some(i64::from(local.date().num_days_from_ce() - 719_163)),
            // TIMESTAMP_NTZ ignores a parsed zone.
            (_, None, _) => Some(local.and_utc().timestamp_micros()),
            (_, Some(_), Some(zone)) if zone.region.is_none() => local
                .and_utc()
                .timestamp_micros()
                .checked_sub(i64::from(zone.fixed) * 1_000_000),
            (_, Some(session), zone) => {
                let name = zone
                    .as_ref()
                    .map_or(session.as_str(), |zone| zone.id.as_str());
                match crate::convert_timezone_local_to_utc_micros(&local, name) {
                    Ok(micros) => Some(micros),
                    Err(error) => return Some(Err(error)),
                }
            }
        };
        let Some(value) = value else {
            if null_on_error {
                values.push(None);
                continue;
            }
            return Some(Err(cannot_parse(
                &format!("Text '{text}' could not be parsed: value out of range"),
                try_name,
            )));
        };
        values.push(Some(match target {
            Target::UnixSeconds => value.div_euclid(1_000_000),
            _ => value,
        }));
    }
    let array: ArrayRef = match (&return_type, target) {
        (DataType::Date32, _) => Arc::new(Date32Array::from(
            values
                .into_iter()
                .map(|v| v.map(|v| v as i32))
                .collect::<Vec<_>>(),
        )),
        (DataType::Int64, _) => Arc::new(Int64Array::from(values)),
        (_, _) => Arc::new(TimestampMicrosecondArray::from(values).with_timezone_opt(timezone)),
    };
    Some(if scalar {
        ScalarValue::try_from_array(&array, 0).map(ColumnarValue::Scalar)
    } else {
        Ok(ColumnarValue::Array(array))
    })
}

/// Spark's `CAST(text AS DATE)` (`stringToDate`): `[+-]yyyy[-[m]m[-[d]d]]`,
/// anything after the day from a space or `T` ignored; days since the epoch.
pub(crate) fn spark_string_to_date(text: &str) -> Option<i32> {
    let bytes = text
        .trim_matches(|c: char| c.is_whitespace() || c.is_control())
        .as_bytes();
    let valid = |segment: usize, digits: usize| {
        if segment == 0 {
            (4..=7).contains(&digits)
        } else {
            (1..=2).contains(&digits)
        }
    };
    let mut segments = [1i32, 1, 1];
    let mut index = 0;
    let (mut value, mut digits) = (0i32, 0usize);
    let mut at = 0;
    let mut sign = 1;
    if let Some(first @ (b'-' | b'+')) = bytes.first() {
        sign = if *first == b'-' { -1 } else { 1 };
        at = 1;
    }
    while at < bytes.len() && index < 3 && !matches!(bytes[at], b' ' | b'T') {
        let byte = bytes[at];
        if index < 2 && byte == b'-' {
            if !valid(index, digits) {
                return None;
            }
            segments[index] = value;
            (value, digits) = (0, 0);
            index += 1;
        } else if byte.is_ascii_digit() {
            value = value.checked_mul(10)?.checked_add(i32::from(byte - b'0'))?;
            digits += 1;
        } else {
            return None;
        }
        at += 1;
    }
    if !valid(index, digits) || (index < 2 && at < bytes.len()) {
        return None;
    }
    segments[index] = value;
    let date = NaiveDate::from_ymd_opt(
        sign * segments[0],
        u32::try_from(segments[1]).ok()?,
        u32::try_from(segments[2]).ok()?,
    )?;
    Some(date.num_days_from_ce() - 719_163)
}

/// ANSI `CAST(text AS DATE)` failure.
pub(crate) fn cast_invalid_date(text: &str) -> DataFusionError {
    DataFusionError::Execution(format!(
        "[CAST_INVALID_INPUT] The value '{text}' of the type \"STRING\" cannot be cast to \"DATE\" because it is malformed. Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed input and return NULL instead. SQLSTATE: 22018"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok(text: &str, pattern: &str) -> String {
        match prepare(pattern) {
            Ok(Some(items)) => parse_with(&items, text)
                .map(|(local, zone)| match zone {
                    Some(zone) => format!("{local} {}", zone.id),
                    None => local.to_string(),
                })
                .unwrap_or_else(|message| message),
            Ok(None) => "unsupported".into(),
            Err(message) => message,
        }
    }

    #[test]
    fn deeply_nested_optional_sections_are_refused() {
        assert!(prepare(&"[".repeat(100_000)).is_err());
    }

    #[test]
    fn spark_parse_results_and_errors() {
        assert_eq!(ok("20240102", "yyyyMMdd"), "2024-01-02 00:00:00");
        assert_eq!(
            ok("2024010", "yyyyMMdd"),
            "Text '2024010' could not be parsed at index 6"
        );
        assert_eq!(
            ok("2024/01/02", "yyyy-MM-dd"),
            "Text '2024/01/02' could not be parsed at index 4"
        );
        assert_eq!(ok("12/31/99", "MM/dd/yy"), "2099-12-31 00:00:00");
        assert_eq!(
            ok("2024-01-02 10:11:12.12", "yyyy-MM-dd HH:mm:ss.SSS"),
            "2024-01-02 10:11:12.120"
        );
        assert_eq!(
            ok("2024-01-02 10:11:12.123456", "yyyy-MM-dd HH:mm:ss.SSSSSS"),
            "2024-01-02 10:11:12.123456"
        );
        assert_eq!(
            ok("2024-01-02 10:11:12.1234567", "yyyy-MM-dd HH:mm:ss.SSSSSS"),
            "Text '2024-01-02 10:11:12.1234567' could not be parsed, unparsed text found at index 26"
        );
        assert_eq!(
            ok("2024-01-02 10:11 PM", "yyyy-MM-dd hh:mm a"),
            "2024-01-02 22:11:00"
        );
        assert_eq!(
            ok("2024-01-02 o'clock", "yyyy-MM-dd 'o''clock'"),
            "2024-01-02 00:00:00"
        );
        assert_eq!(ok("2024", "yyyy"), "2024-01-01 00:00:00");
        assert_eq!(ok("Jan 02 2024", "MMM dd yyyy"), "2024-01-02 00:00:00");
        assert_eq!(
            ok("2024-02-30", "yyyy-MM-dd"),
            "Text '2024-02-30' could not be parsed: Invalid date 'FEBRUARY 30'"
        );
        assert_eq!(
            ok("2023-02-29", "yyyy-MM-dd"),
            "Text '2023-02-29' could not be parsed: Invalid date 'February 29' as '2023' is not a leap year"
        );
        assert_eq!(
            ok("2024-01-02 25:00", "yyyy-MM-dd HH:mm"),
            "Text '2024-01-02 25:00' could not be parsed: Invalid value for HourOfDay (valid values 0 - 23): 25"
        );
        assert_eq!(
            ok("2024-13", "yyyy-MM"),
            "Invalid value for MonthOfYear (valid values 1 - 12): 13"
        );
        assert_eq!(
            ok("202401021011121", "yyyyMMddHHmmss"),
            "Text '202401021011121' could not be parsed at index 0"
        );
        assert_eq!(
            ok("2024-01-02 24:00", "yyyy-MM-dd kk:mm"),
            "2024-01-02 00:00:00"
        );
        assert_eq!(
            ok("2024-01-02", "yyyy-MM-dd[ HH:mm]"),
            "2024-01-02 00:00:00"
        );
        assert_eq!(ok("", ""), "1970-01-01 00:00:00");
        assert_eq!(
            ok("2024-01-02 +01:00", "yyyy-MM-dd XXX"),
            "2024-01-02 00:00:00 +01:00"
        );
        assert_eq!(
            ok("2024-01-02 z", "yyyy-MM-dd XXX"),
            "2024-01-02 00:00:00 Z"
        );
        assert_eq!(
            ok("2024-01-02 +0230", "yyyy-MM-dd X"),
            "2024-01-02 00:00:00 +02:30"
        );
        assert_eq!(
            ok("2024-01-02 +02:30", "yyyy-MM-dd X"),
            "Text '2024-01-02 +02:30' could not be parsed, unparsed text found at index 14"
        );
        assert_eq!(
            ok("2024-01-02 +02", "yyyy-MM-dd XX"),
            "Text '2024-01-02 +02' could not be parsed at index 11"
        );
        assert_eq!(
            ok("2024-01-02 +25", "yyyy-MM-dd X"),
            "Text '2024-01-02 +25' could not be parsed: Value out of range: Hour[0-23], Minute[0-59], Second[0-59]"
        );
        assert_eq!(
            ok("2024-01-02 +023015", "yyyy-MM-dd XXXX"),
            "2024-01-02 00:00:00 +02:30:15"
        );
        assert_eq!(
            ok("2024-01-02 GMT+2:30", "yyyy-MM-dd O"),
            "2024-01-02 00:00:00 +02:30"
        );
        assert_eq!(
            ok("2024-01-02 gmt", "yyyy-MM-dd O"),
            "2024-01-02 00:00:00 Z"
        );
        assert_eq!(
            ok("2024-01-02 GMT+2", "yyyy-MM-dd OOOO"),
            "Text '2024-01-02 GMT+2' could not be parsed at index 11"
        );
        assert_eq!(
            ok("2024-01-02 europe/paris", "yyyy-MM-dd VV"),
            "2024-01-02 00:00:00 Europe/Paris"
        );
        assert_eq!(
            ok("2024-01-02 UTC+02:00", "yyyy-MM-dd VV"),
            "2024-01-02 00:00:00 UTC+02:00"
        );
        assert_eq!(
            ok("2024-01-02 GMT+2", "yyyy-MM-dd VV"),
            "Text '2024-01-02 GMT+2' could not be parsed, unparsed text found at index 14"
        );
        assert_eq!(
            ok("2024-01-02 CST", "yyyy-MM-dd z"),
            "2024-01-02 00:00:00 America/Chicago"
        );
        assert_eq!(
            ok("2024-01-02 Pacific Time", "yyyy-MM-dd vvvv"),
            "2024-01-02 00:00:00 America/Ensenada"
        );
        assert_eq!(
            ok("2024-01-02 UT+02:00", "yyyy-MM-dd z"),
            "2024-01-02 00:00:00 UT+02:00"
        );
        assert_eq!(
            ok("2024-01-02 +02:00 Europe/Paris", "yyyy-MM-dd XXX VV"),
            "2024-01-02 00:00:00 Europe/Paris"
        );
        assert_eq!(ok("60310 10", "g HH"), "2024-01-01 10:00:00");
        assert!(ok("x", "yyyy-MM-dd E").contains("DATETIME_PATTERN_RECOGNITION"));
        assert!(
            ok("x", "yyyy-MM-dd qqqqq")
                .contains("ILLEGAL_CHARACTER] Unrecognized datetime pattern: yyyy-MM-dd qqqqq.")
        );
        assert!(
            ok("x", "yyyy-MM-dd b")
                .contains("WITH_SUGGESTION] Unrecognized datetime pattern: 'yyyy-MM-dd b'.")
        );
        assert!(
            ok("x", "yyyy-MM-dd 'T")
                .contains("WITH_SUGGESTION] Unrecognized datetime pattern: 'yyyy-MM-dd \\'T'.")
        );
        assert!(
            pattern_error("abc", false)
                .unwrap()
                .contains("week-based character: c.")
        );
        assert!(
            pattern_error("qqqqq", false)
                .unwrap()
                .contains("LENGTH] Unrecognized datetime pattern: qqqqq.")
        );
        assert!(pattern_error("yyyy-MM-dd HH:mm:ss.SSS EEE a", false).is_none());
        let date = |text| spark_string_to_date(text).map(|days| days.to_string());
        assert_eq!(date("2024"), Some("19723".into()));
        assert_eq!(date(" 2024-1-2 10:11 "), Some("19724".into()));
        assert_eq!(date("2024-01-02Tx"), Some("19724".into()));
        assert_eq!(date("2024-02-30"), None);
        assert_eq!(date("2024 x"), None);
        assert_eq!(date("02/03/2024"), None);
    }
}
