//! Spark-compatible CSV and JSON file writers.
//!
//! DataFusion's built-in CSV and JSON writers differ from Apache Spark 4.3 in
//! default formatting (UTC timestamps instead of the session time zone, hex
//! binary instead of `[01 02 FF]` in CSV and Base64 in JSON, untrimmed CSV
//! whitespace, unquoted empty strings in CSV, and missing per-write options).
//! This module serializes Arrow `RecordBatch` streams directly using Spark's
//! defaults and full option set across local filesystems, cloud object stores,
//! `partitionBy`, `sortBy`, single-file streaming outputs, encodings, and
//! compression codecs.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Write as _;
use std::path::Path;
use std::sync::Arc;

use base64::Engine as _;
use chrono::{DateTime, NaiveDate, NaiveDateTime};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Decimal128Array, Decimal256Array, FixedSizeBinaryArray,
    FixedSizeListArray, LargeListArray, ListArray, MapArray, RecordBatch,
};
use datafusion::arrow::compute::{self, take};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Date64Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, Schema, SchemaRef, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::config::CsvOptions;
use datafusion::common::parsers::{CompressionTypeVariant, CsvQuoteStyle};
use datafusion::dataframe::DataFrame;
use datafusion::error::{DataFusionError, Result};
use futures::StreamExt;

use crate::spark_complex_string::{java_double_string, java_float_string};
use crate::spark_datetime_format::{CompiledFormat, Zone, fixed_zone, zone_of};
use crate::spark_object_store;
use crate::spark_variant;

/// Spark 4.3 CSV write options.
#[derive(Clone, Debug)]
pub struct SparkCsvWriteOptions {
    pub header: bool,
    pub sep: String,
    pub quote: Option<char>,
    pub escape: Option<char>,
    pub char_to_escape_quote_escaping: Option<char>,
    pub escape_quotes: bool,
    pub quote_all: bool,
    pub null_value: String,
    /// `None` uses Spark's write default (`""` — quoted empty string).
    pub empty_value: Option<String>,
    pub ignore_leading_white_space: bool,
    pub ignore_trailing_white_space: bool,
    pub date_format: Option<String>,
    pub timestamp_format: Option<String>,
    pub timestamp_ntz_format: Option<String>,
    pub line_sep: String,
    pub encoding: String,
    pub session_time_zone: String,
    pub nan_value: String,
    pub positive_inf: String,
    pub negative_inf: String,
}

impl Default for SparkCsvWriteOptions {
    fn default() -> Self {
        Self {
            header: false,
            sep: ",".to_owned(),
            quote: Some('"'),
            escape: Some('\\'),
            char_to_escape_quote_escaping: None,
            escape_quotes: true,
            quote_all: false,
            null_value: String::new(),
            empty_value: None,
            ignore_leading_white_space: true,
            ignore_trailing_white_space: true,
            date_format: None,
            timestamp_format: None,
            timestamp_ntz_format: None,
            line_sep: "\n".to_owned(),
            encoding: "UTF-8".to_owned(),
            session_time_zone: "UTC".to_owned(),
            nan_value: "NaN".to_owned(),
            positive_inf: "Infinity".to_owned(),
            negative_inf: "-Infinity".to_owned(),
        }
    }
}

impl SparkCsvWriteOptions {
    pub fn from_datafusion(options: &CsvOptions, session_time_zone: String) -> Self {
        let mut out = Self {
            session_time_zone,
            ..Self::default()
        };
        if let Some(header) = options.has_header {
            out.header = header;
        }
        out.sep = (options.delimiter as char).to_string();
        out.quote = if options.quote == 0 {
            None
        } else {
            Some(options.quote as char)
        };
        out.escape = options.escape.map(|b| b as char);
        if matches!(options.quote_style, CsvQuoteStyle::Always) {
            out.quote_all = true;
        }
        if let Some(null_value) = &options.null_value {
            out.null_value = null_value.clone();
        }
        if let Some(date_format) = &options.date_format {
            out.date_format = Some(date_format.clone());
        }
        if let Some(timestamp_format) = &options.timestamp_format {
            out.timestamp_format = Some(timestamp_format.clone());
        }
        out
    }

    fn effective_escape_escape(&self) -> Option<char> {
        if let Some(explicit) = self.char_to_escape_quote_escaping {
            return Some(explicit);
        }
        match (self.escape, self.quote) {
            (Some(e), Some(q)) if e != q => Some(e),
            (Some(e), None) => Some(e),
            _ => None,
        }
    }
}

/// Spark 4.3 JSON write options.
#[derive(Clone, Debug)]
pub struct SparkJsonWriteOptions {
    pub date_format: Option<String>,
    pub timestamp_format: Option<String>,
    pub timestamp_ntz_format: Option<String>,
    pub line_sep: String,
    pub encoding: String,
    pub ignore_null_fields: bool,
    pub pretty: bool,
    pub session_time_zone: String,
}

impl Default for SparkJsonWriteOptions {
    fn default() -> Self {
        Self {
            date_format: None,
            timestamp_format: None,
            timestamp_ntz_format: None,
            line_sep: "\n".to_owned(),
            encoding: "UTF-8".to_owned(),
            ignore_null_fields: true,
            pretty: false,
            session_time_zone: "UTC".to_owned(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TextEncoding {
    Utf8,
    Ascii,
    Latin1,
    Utf16Be,
    Utf16Le,
    Utf16WithBom,
    Utf32Be,
    Utf32Le,
}

impl TextEncoding {
    fn parse(name: &str) -> Result<Self> {
        let normalized = name
            .trim()
            .to_ascii_uppercase()
            .replace(['-', '_'], "");
        match normalized.as_str() {
            "" | "UTF8" => Ok(Self::Utf8),
            "USASCII" | "ASCII" => Ok(Self::Ascii),
            "ISO88591" | "LATIN1" | "88591" | "ISOIR100" | "CP819" => Ok(Self::Latin1),
            "UTF16BE" => Ok(Self::Utf16Be),
            "UTF16LE" => Ok(Self::Utf16Le),
            "UTF16" => Ok(Self::Utf16WithBom),
            "UTF32BE" => Ok(Self::Utf32Be),
            "UTF32LE" => Ok(Self::Utf32Le),
            _ => Err(DataFusionError::Plan(format!(
                "unsupported text encoding/charset: {name:?}"
            ))),
        }
    }

    fn bom(self) -> &'static [u8] {
        match self {
            Self::Utf16WithBom => &[0xFE, 0xFF],
            _ => &[],
        }
    }

    fn encode(self, text: &str, out: &mut Vec<u8>) {
        match self {
            Self::Utf8 => out.extend_from_slice(text.as_bytes()),
            Self::Ascii => {
                out.reserve(text.len());
                for ch in text.chars() {
                    out.push(if (ch as u32) < 0x80 { ch as u8 } else { b'?' });
                }
            }
            Self::Latin1 => {
                out.reserve(text.len());
                for ch in text.chars() {
                    out.push(if (ch as u32) <= 0xFF { ch as u8 } else { b'?' });
                }
            }
            Self::Utf16Be | Self::Utf16WithBom => {
                let mut buf = [0u16; 2];
                for ch in text.chars() {
                    for unit in ch.encode_utf16(&mut buf) {
                        out.extend_from_slice(&unit.to_be_bytes());
                    }
                }
            }
            Self::Utf16Le => {
                let mut buf = [0u16; 2];
                for ch in text.chars() {
                    for unit in ch.encode_utf16(&mut buf) {
                        out.extend_from_slice(&unit.to_le_bytes());
                    }
                }
            }
            Self::Utf32Be => {
                for ch in text.chars() {
                    out.extend_from_slice(&(ch as u32).to_be_bytes());
                }
            }
            Self::Utf32Le => {
                for ch in text.chars() {
                    out.extend_from_slice(&(ch as u32).to_le_bytes());
                }
            }
        }
    }
}

struct DatetimeFormatters {
    zone: Zone,
    date: Option<CompiledFormat>,
    timestamp: Option<CompiledFormat>,
    timestamp_ntz: Option<CompiledFormat>,
}

impl DatetimeFormatters {
    fn new(
        session_time_zone: &str,
        date_format: Option<&str>,
        timestamp_format: Option<&str>,
        timestamp_ntz_format: Option<&str>,
    ) -> Result<Self> {
        let zone = zone_of(session_time_zone).unwrap_or_else(|| fixed_zone("", 0));
        let date = date_format.map(CompiledFormat::compile).transpose()?;
        let timestamp = timestamp_format.map(CompiledFormat::compile).transpose()?;
        let timestamp_ntz = timestamp_ntz_format
            .map(CompiledFormat::compile)
            .transpose()?;
        Ok(Self {
            zone,
            date,
            timestamp,
            timestamp_ntz,
        })
    }

    fn format_date_days(&self, days: i32) -> String {
        let date = NaiveDate::from_num_days_from_ce_opt(days + 719_163).unwrap_or_default();
        match &self.date {
            Some(fmt) => {
                let local = date.and_hms_opt(0, 0, 0).unwrap_or_default();
                fmt.format_local(&local, &self.zone)
            }
            None => date.format("%Y-%m-%d").to_string(),
        }
    }

    fn format_timestamp_ltz(&self, utc: NaiveDateTime) -> String {
        match &self.timestamp {
            Some(fmt) => fmt.format_utc(&utc, &self.zone),
            None => {
                let offset = self.zone.offset_at_utc(&utc);
                let local = utc
                    .checked_add_signed(chrono::TimeDelta::seconds(i64::from(offset)))
                    .unwrap_or(utc);
                let mut out = local.format("%Y-%m-%dT%H:%M:%S%.3f").to_string();
                if offset == 0 {
                    out.push('Z');
                } else {
                    let sign = if offset >= 0 { '+' } else { '-' };
                    let abs = offset.unsigned_abs();
                    let h = abs / 3600;
                    let m = (abs % 3600) / 60;
                    let s = abs % 60;
                    if s == 0 {
                        let _ = write!(out, "{sign}{h:02}:{m:02}");
                    } else {
                        let _ = write!(out, "{sign}{h:02}:{m:02}:{s:02}");
                    }
                }
                out
            }
        }
    }

    fn format_timestamp_ntz(&self, local: NaiveDateTime) -> String {
        match &self.timestamp_ntz {
            Some(fmt) => fmt.format_local(&local, &self.zone),
            None => local.format("%Y-%m-%dT%H:%M:%S%.3f").to_string(),
        }
    }
}

fn timestamp_to_naive(unit: &TimeUnit, raw: i64) -> NaiveDateTime {
    let dt = match unit {
        TimeUnit::Second => DateTime::from_timestamp(raw, 0),
        TimeUnit::Millisecond => DateTime::from_timestamp_millis(raw),
        TimeUnit::Microsecond => DateTime::from_timestamp_micros(raw),
        TimeUnit::Nanosecond => Some(DateTime::from_timestamp_nanos(raw)),
    };
    dt.map(|value| value.naive_utc()).unwrap_or_default()
}

fn raw_timestamp(array: &ArrayRef, row: usize) -> (TimeUnit, i64, bool) {
    match array.data_type() {
        DataType::Timestamp(TimeUnit::Second, tz) => (
            TimeUnit::Second,
            array.as_primitive::<TimestampSecondType>().value(row),
            tz.is_some(),
        ),
        DataType::Timestamp(TimeUnit::Millisecond, tz) => (
            TimeUnit::Millisecond,
            array.as_primitive::<TimestampMillisecondType>().value(row),
            tz.is_some(),
        ),
        DataType::Timestamp(TimeUnit::Microsecond, tz) => (
            TimeUnit::Microsecond,
            array.as_primitive::<TimestampMicrosecondType>().value(row),
            tz.is_some(),
        ),
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => (
            TimeUnit::Nanosecond,
            array.as_primitive::<TimestampNanosecondType>().value(row),
            tz.is_some(),
        ),
        _ => unreachable!(),
    }
}

fn format_binary_csv(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 3 + 2);
    out.push('[');
    for (idx, b) in bytes.iter().enumerate() {
        if idx > 0 {
            out.push(' ');
        }
        let _ = write!(out, "{b:02X}");
    }
    out.push(']');
    out
}

fn format_csv_cell_text(
    array: &ArrayRef,
    row: usize,
    dt: &DatetimeFormatters,
    options: &SparkCsvWriteOptions,
) -> Result<String> {
    Ok(match array.data_type() {
        DataType::Utf8 => array.as_string::<i32>().value(row).to_owned(),
        DataType::LargeUtf8 => array.as_string::<i64>().value(row).to_owned(),
        DataType::Utf8View => array.as_string_view().value(row).to_owned(),
        DataType::Binary => format_binary_csv(array.as_binary::<i32>().value(row)),
        DataType::LargeBinary => format_binary_csv(array.as_binary::<i64>().value(row)),
        DataType::FixedSizeBinary(_) => {
            let bin = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .expect("FixedSizeBinaryArray");
            format_binary_csv(bin.value(row))
        }
        DataType::BinaryView => format_binary_csv(array.as_binary_view().value(row)),
        DataType::Date32 => dt.format_date_days(array.as_primitive::<Date32Type>().value(row)),
        DataType::Date64 => {
            let ms = array.as_primitive::<Date64Type>().value(row);
            let days = ms.div_euclid(86_400_000) as i32;
            dt.format_date_days(days)
        }
        DataType::Timestamp(_, _) => {
            let (unit, raw, zoned) = raw_timestamp(array, row);
            let naive = timestamp_to_naive(&unit, raw);
            if zoned {
                dt.format_timestamp_ltz(naive)
            } else {
                dt.format_timestamp_ntz(naive)
            }
        }
        DataType::Float64 => {
            let v = array.as_primitive::<Float64Type>().value(row);
            if v.is_nan() {
                options.nan_value.clone()
            } else if v.is_infinite() {
                if v.is_sign_positive() {
                    options.positive_inf.clone()
                } else {
                    options.negative_inf.clone()
                }
            } else {
                java_double_string(v)
            }
        }
        DataType::Float32 => {
            let v = array.as_primitive::<Float32Type>().value(row);
            if v.is_nan() {
                options.nan_value.clone()
            } else if v.is_infinite() {
                if v.is_sign_positive() {
                    options.positive_inf.clone()
                } else {
                    options.negative_inf.clone()
                }
            } else {
                java_float_string(v)
            }
        }
        DataType::Boolean => {
            if array.as_boolean().value(row) {
                "true".to_owned()
            } else {
                "false".to_owned()
            }
        }
        DataType::Int8 => array.as_primitive::<Int8Type>().value(row).to_string(),
        DataType::Int16 => array.as_primitive::<Int16Type>().value(row).to_string(),
        DataType::Int32 => array.as_primitive::<Int32Type>().value(row).to_string(),
        DataType::Int64 => array.as_primitive::<Int64Type>().value(row).to_string(),
        DataType::UInt8 => array.as_primitive::<UInt8Type>().value(row).to_string(),
        DataType::UInt16 => array.as_primitive::<UInt16Type>().value(row).to_string(),
        DataType::UInt32 => array.as_primitive::<UInt32Type>().value(row).to_string(),
        DataType::UInt64 => array.as_primitive::<UInt64Type>().value(row).to_string(),
        DataType::Decimal128(_, _) => array
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("Decimal128Array")
            .value_as_string(row),
        DataType::Decimal256(_, _) => array
            .as_any()
            .downcast_ref::<Decimal256Array>()
            .expect("Decimal256Array")
            .value_as_string(row),
        DataType::Time32(TimeUnit::Second) => {
            let secs = array.as_primitive::<Time32SecondType>().value(row);
            format_time_nanos(i64::from(secs) * 1_000_000_000)
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            let ms = array.as_primitive::<Time32MillisecondType>().value(row);
            format_time_nanos(i64::from(ms) * 1_000_000)
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let us = array.as_primitive::<Time64MicrosecondType>().value(row);
            format_time_nanos(us * 1_000)
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            let ns = array.as_primitive::<Time64NanosecondType>().value(row);
            format_time_nanos(ns)
        }
        _ => array_value_to_string(array, row)?,
    })
}

fn format_time_nanos(ns: i64) -> String {
    let total_secs = ns.div_euclid(1_000_000_000);
    let nanos = ns.rem_euclid(1_000_000_000);
    let h = (total_secs / 3600) % 24;
    let m = (total_secs % 3600) / 60;
    let s = total_secs % 60;
    if nanos == 0 {
        format!("{h:02}:{m:02}:{s:02}")
    } else {
        let frac = format!("{nanos:09}");
        let trimmed = frac.trim_end_matches('0');
        format!("{h:02}:{m:02}:{s:02}.{trimmed}")
    }
}

fn write_csv_quoted_field(out: &mut String, text: &str, options: &SparkCsvWriteOptions) {
    let Some(quote) = options.quote else {
        out.push_str(text);
        return;
    };
    let needs_quote = options.quote_all
        || (!options.sep.is_empty() && text.contains(options.sep.as_str()))
        || text.contains('\n')
        || text.contains('\r')
        || (!options.line_sep.is_empty() && text.contains(options.line_sep.as_str()))
        || (options.escape_quotes && text.contains(quote));
    if !needs_quote {
        out.push_str(text);
        return;
    }
    let escape = options.escape.unwrap_or(quote);
    let escape_escape = options.effective_escape_escape();
    out.push(quote);
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == quote {
            out.push(escape);
            out.push(quote);
        } else if ch == escape && escape != quote {
            if let Some(esc_esc) = escape_escape {
                let next = chars.peek().copied();
                if next.is_none() || next == Some(quote) || next == Some(escape) {
                    out.push(esc_esc);
                }
            }
            out.push(ch);
        } else {
            out.push(ch);
        }
    }
    out.push(quote);
}

fn write_csv_field(
    out: &mut String,
    array: &ArrayRef,
    row: usize,
    dt: &DatetimeFormatters,
    options: &SparkCsvWriteOptions,
) -> Result<()> {
    if array.is_null(row) {
        if !options.null_value.is_empty() {
            write_csv_quoted_field(out, &options.null_value, options);
        }
        return Ok(());
    }
    let is_string = matches!(
        array.data_type(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    );
    let mut text = format_csv_cell_text(array, row, dt, options)?;
    if is_string {
        let mut slice = text.as_str();
        if options.ignore_leading_white_space {
            slice = slice.trim_start_matches(|c: char| c <= ' ');
        }
        if options.ignore_trailing_white_space {
            slice = slice.trim_end_matches(|c: char| c <= ' ');
        }
        if slice.len() != text.len() {
            text = slice.to_owned();
        }
    }
    if text.is_empty() {
        match &options.empty_value {
            None => {
                // Spark's default emptyValueInWrite is `""` (literal two quote chars).
                if let Some(q) = options.quote {
                    out.push(q);
                    out.push(q);
                }
            }
            Some(ev) if ev.is_empty() => {
                if options.quote_all {
                    if let Some(q) = options.quote {
                        out.push(q);
                        out.push(q);
                    }
                }
            }
            Some(ev) => {
                write_csv_quoted_field(out, ev, options);
            }
        }
        return Ok(());
    }
    write_csv_quoted_field(out, &text, options);
    Ok(())
}

fn write_csv_header(out: &mut String, schema: &Schema, options: &SparkCsvWriteOptions) {
    for (idx, field) in schema.fields().iter().enumerate() {
        if idx > 0 {
            out.push_str(&options.sep);
        }
        let mut name = field.name().as_str();
        if options.ignore_leading_white_space {
            name = name.trim_start_matches(|c: char| c <= ' ');
        }
        if options.ignore_trailing_white_space {
            name = name.trim_end_matches(|c: char| c <= ' ');
        }
        if name.is_empty() {
            if let Some(q) = options.quote {
                out.push(q);
                out.push(q);
            }
        } else {
            write_csv_quoted_field(out, name, options);
        }
    }
    out.push_str(&options.line_sep);
}

fn write_csv_batch(
    out: &mut String,
    batch: &RecordBatch,
    dt: &DatetimeFormatters,
    options: &SparkCsvWriteOptions,
) -> Result<()> {
    let cols = batch.columns();
    for row in 0..batch.num_rows() {
        for (col_idx, col) in cols.iter().enumerate() {
            if col_idx > 0 {
                out.push_str(&options.sep);
            }
            write_csv_field(out, col, row, dt, options)?;
        }
        out.push_str(&options.line_sep);
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// JSON serialization (Spark 4.3 Jackson semantics)
// ---------------------------------------------------------------------------

fn push_json_escaped(out: &mut String, text: &str) {
    out.push('"');
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn write_json_value(
    out: &mut String,
    array: &ArrayRef,
    row: usize,
    dt: &DatetimeFormatters,
    options: &SparkJsonWriteOptions,
) -> Result<()> {
    if array.is_null(row) {
        out.push_str("null");
        return Ok(());
    }
    if spark_variant::is_variant_type(array.data_type()) {
        let single = array.slice(row, 1);
        let strings = spark_variant::json_strings(&single)?;
        match strings.first().and_then(|v| v.as_deref()) {
            Some(text) => out.push_str(text),
            None => out.push_str("null"),
        }
        return Ok(());
    }
    match array.data_type() {
        DataType::Null => out.push_str("null"),
        DataType::Boolean => out.push_str(if array.as_boolean().value(row) {
            "true"
        } else {
            "false"
        }),
        DataType::Int8 => {
            let _ = write!(out, "{}", array.as_primitive::<Int8Type>().value(row));
        }
        DataType::Int16 => {
            let _ = write!(out, "{}", array.as_primitive::<Int16Type>().value(row));
        }
        DataType::Int32 => {
            let _ = write!(out, "{}", array.as_primitive::<Int32Type>().value(row));
        }
        DataType::Int64 => {
            let _ = write!(out, "{}", array.as_primitive::<Int64Type>().value(row));
        }
        DataType::UInt8 => {
            let _ = write!(out, "{}", array.as_primitive::<UInt8Type>().value(row));
        }
        DataType::UInt16 => {
            let _ = write!(out, "{}", array.as_primitive::<UInt16Type>().value(row));
        }
        DataType::UInt32 => {
            let _ = write!(out, "{}", array.as_primitive::<UInt32Type>().value(row));
        }
        DataType::UInt64 => {
            let _ = write!(out, "{}", array.as_primitive::<UInt64Type>().value(row));
        }
        DataType::Float32 => {
            let v = array.as_primitive::<Float32Type>().value(row);
            let text = java_float_string(v);
            if v.is_finite() {
                out.push_str(&text);
            } else {
                push_json_escaped(out, &text);
            }
        }
        DataType::Float64 => {
            let v = array.as_primitive::<Float64Type>().value(row);
            let text = java_double_string(v);
            if v.is_finite() {
                out.push_str(&text);
            } else {
                push_json_escaped(out, &text);
            }
        }
        DataType::Decimal128(_, _) => {
            let dec = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("Decimal128Array");
            out.push_str(&dec.value_as_string(row));
        }
        DataType::Decimal256(_, _) => {
            let dec = array
                .as_any()
                .downcast_ref::<Decimal256Array>()
                .expect("Decimal256Array");
            out.push_str(&dec.value_as_string(row));
        }
        DataType::Utf8 => push_json_escaped(out, array.as_string::<i32>().value(row)),
        DataType::LargeUtf8 => push_json_escaped(out, array.as_string::<i64>().value(row)),
        DataType::Utf8View => push_json_escaped(out, array.as_string_view().value(row)),
        DataType::Binary => {
            let encoded =
                base64::engine::general_purpose::STANDARD.encode(array.as_binary::<i32>().value(row));
            push_json_escaped(out, &encoded);
        }
        DataType::LargeBinary => {
            let encoded =
                base64::engine::general_purpose::STANDARD.encode(array.as_binary::<i64>().value(row));
            push_json_escaped(out, &encoded);
        }
        DataType::FixedSizeBinary(_) => {
            let bin = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .expect("FixedSizeBinaryArray");
            let encoded = base64::engine::general_purpose::STANDARD.encode(bin.value(row));
            push_json_escaped(out, &encoded);
        }
        DataType::BinaryView => {
            let encoded =
                base64::engine::general_purpose::STANDARD.encode(array.as_binary_view().value(row));
            push_json_escaped(out, &encoded);
        }
        DataType::Date32 => {
            let text = dt.format_date_days(array.as_primitive::<Date32Type>().value(row));
            push_json_escaped(out, &text);
        }
        DataType::Date64 => {
            let ms = array.as_primitive::<Date64Type>().value(row);
            let text = dt.format_date_days(ms.div_euclid(86_400_000) as i32);
            push_json_escaped(out, &text);
        }
        DataType::Timestamp(_, _) => {
            let (unit, raw, zoned) = raw_timestamp(array, row);
            let naive = timestamp_to_naive(&unit, raw);
            let text = if zoned {
                dt.format_timestamp_ltz(naive)
            } else {
                dt.format_timestamp_ntz(naive)
            };
            push_json_escaped(out, &text);
        }
        DataType::Struct(fields) => {
            let s = array.as_struct();
            out.push('{');
            let mut first = true;
            for (field, col) in fields.iter().zip(s.columns()) {
                if options.ignore_null_fields && col.is_null(row) {
                    continue;
                }
                if !first {
                    out.push(',');
                }
                first = false;
                push_json_escaped(out, field.name());
                out.push(':');
                write_json_value(out, col, row, dt, options)?;
            }
            out.push('}');
        }
        DataType::List(_) => {
            let list = array
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("ListArray");
            let values = list.value(row);
            write_json_list(out, &values, dt, options)?;
        }
        DataType::LargeList(_) => {
            let list = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .expect("LargeListArray");
            let values = list.value(row);
            write_json_list(out, &values, dt, options)?;
        }
        DataType::FixedSizeList(_, _) => {
            let list = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .expect("FixedSizeListArray");
            let values = list.value(row);
            write_json_list(out, &values, dt, options)?;
        }
        DataType::Map(_, _) => {
            let map = array.as_any().downcast_ref::<MapArray>().expect("MapArray");
            let entries = map.value(row);
            let keys = entries.column(0);
            let values = entries.column(1);
            out.push('{');
            let mut first = true;
            for i in 0..entries.len() {
                if options.ignore_null_fields && values.is_null(i) {
                    continue;
                }
                if !first {
                    out.push(',');
                }
                first = false;
                let key_text = map_key_string(keys, i, dt)?;
                push_json_escaped(out, &key_text);
                out.push(':');
                write_json_value(out, values, i, dt, options)?;
            }
            out.push('}');
        }
        DataType::Dictionary(_, _) => {
            let unpacked = compute::cast(array, &DataType::Utf8)?;
            push_json_escaped(out, unpacked.as_string::<i32>().value(row));
        }
        _ => {
            let text = array_value_to_string(array, row)?;
            push_json_escaped(out, &text);
        }
    }
    Ok(())
}

fn write_json_list(
    out: &mut String,
    values: &ArrayRef,
    dt: &DatetimeFormatters,
    options: &SparkJsonWriteOptions,
) -> Result<()> {
    out.push('[');
    for i in 0..values.len() {
        if i > 0 {
            out.push(',');
        }
        write_json_value(out, values, i, dt, options)?;
    }
    out.push(']');
    Ok(())
}

fn map_key_string(keys: &ArrayRef, index: usize, dt: &DatetimeFormatters) -> Result<String> {
    if keys.is_null(index) {
        return Ok("null".to_owned());
    }
    match keys.data_type() {
        DataType::Utf8 => Ok(keys.as_string::<i32>().value(index).to_owned()),
        DataType::LargeUtf8 => Ok(keys.as_string::<i64>().value(index).to_owned()),
        DataType::Utf8View => Ok(keys.as_string_view().value(index).to_owned()),
        DataType::Date32 => Ok(dt.format_date_days(keys.as_primitive::<Date32Type>().value(index))),
        DataType::Timestamp(_, _) => {
            let (unit, raw, zoned) = raw_timestamp(keys, index);
            let naive = timestamp_to_naive(&unit, raw);
            Ok(if zoned {
                dt.format_timestamp_ltz(naive)
            } else {
                dt.format_timestamp_ntz(naive)
            })
        }
        DataType::Struct(_) => {
            let row = keys.as_struct();
            let parts = row
                .columns()
                .iter()
                .map(|c| map_key_string(c, index, dt))
                .collect::<Result<Vec<_>>>()?;
            Ok(format!("[{}]", parts.join(",")))
        }
        _ => Ok(array_value_to_string(keys, index)?),
    }
}

fn write_json_batch(
    out: &mut String,
    batch: &RecordBatch,
    dt: &DatetimeFormatters,
    options: &SparkJsonWriteOptions,
) -> Result<()> {
    let schema = batch.schema();
    let cols = batch.columns();
    let mut row_buf = String::new();
    for row in 0..batch.num_rows() {
        row_buf.clear();
        row_buf.push('{');
        let mut first = true;
        for (field, col) in schema.fields().iter().zip(cols.iter()) {
            if options.ignore_null_fields && col.is_null(row) {
                continue;
            }
            if !first {
                row_buf.push(',');
            }
            first = false;
            push_json_escaped(&mut row_buf, field.name());
            row_buf.push(':');
            write_json_value(&mut row_buf, col, row, dt, options)?;
        }
        row_buf.push('}');
        if options.pretty {
            let parsed: serde_json::Value = serde_json::from_str(&row_buf).map_err(|e| {
                DataFusionError::Execution(format!("failed to pretty-print JSON row: {e}"))
            })?;
            let pretty = serde_json::to_string_pretty(&parsed).map_err(|e| {
                DataFusionError::Execution(format!("failed to pretty-print JSON row: {e}"))
            })?;
            out.push_str(&pretty);
        } else {
            out.push_str(&row_buf);
        }
        out.push_str(&options.line_sep);
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Compression + File/ObjectStore emission
// ---------------------------------------------------------------------------

fn compress_bytes(raw: &[u8], compression: CompressionTypeVariant) -> Result<Vec<u8>> {
    match compression {
        CompressionTypeVariant::UNCOMPRESSED => Ok(raw.to_vec()),
        CompressionTypeVariant::GZIP => {
            let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            enc.write_all(raw)
                .map_err(|e| DataFusionError::Execution(format!("gzip write error: {e}")))?;
            enc.finish()
                .map_err(|e| DataFusionError::Execution(format!("gzip finish error: {e}")))
        }
        CompressionTypeVariant::BZIP2 => {
            let mut enc = bzip2::write::BzEncoder::new(Vec::new(), bzip2::Compression::default());
            enc.write_all(raw)
                .map_err(|e| DataFusionError::Execution(format!("bzip2 write error: {e}")))?;
            enc.finish()
                .map_err(|e| DataFusionError::Execution(format!("bzip2 finish error: {e}")))
        }
        CompressionTypeVariant::ZSTD => {
            let mut enc = zstd::stream::write::Encoder::new(Vec::new(), 3)
                .map_err(|e| DataFusionError::Execution(format!("zstd init error: {e}")))?;
            enc.write_all(raw)
                .map_err(|e| DataFusionError::Execution(format!("zstd write error: {e}")))?;
            enc.finish()
                .map_err(|e| DataFusionError::Execution(format!("zstd finish error: {e}")))
        }
        CompressionTypeVariant::XZ => {
            let mut enc = liblzma::write::XzEncoder::new(Vec::new(), 6);
            enc.write_all(raw)
                .map_err(|e| DataFusionError::Execution(format!("xz write error: {e}")))?;
            enc.finish()
                .map_err(|e| DataFusionError::Execution(format!("xz finish error: {e}")))
        }
    }
}

fn encode_and_compress(
    text: &str,
    encoding: TextEncoding,
    compression: CompressionTypeVariant,
) -> Result<Vec<u8>> {
    let mut raw = Vec::with_capacity(text.len() + encoding.bom().len());
    raw.extend_from_slice(encoding.bom());
    encoding.encode(text, &mut raw);
    compress_bytes(&raw, compression)
}

async fn write_output_bytes(
    runtime: &Arc<datafusion::execution::runtime_env::RuntimeEnv>,
    path: &str,
    bytes: Vec<u8>,
) -> Result<()> {
    if spark_object_store::is_object_store_path(path) {
        spark_object_store::put(runtime, path, bytes).await
    } else {
        let local = Path::new(path.strip_prefix("file://").unwrap_or(path));
        if let Some(parent) = local.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                DataFusionError::Execution(format!(
                    "could not create output directory {}: {e}",
                    parent.display()
                ))
            })?;
        }
        std::fs::write(local, &bytes).map_err(|e| {
            DataFusionError::Execution(format!("could not write {}: {e}", local.display()))
        })
    }
}

fn hive_escape_partition_value(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        let escape = matches!(
            byte,
            0x00..=0x1F
                | 0x7F
                | b'"'
                | b'#'
                | b'%'
                | b'\''
                | b'*'
                | b'/'
                | b':'
                | b'='
                | b'?'
                | b'\\'
                | b'{'
                | b'['
                | b']'
                | b'^'
        );
        if escape {
            let _ = write!(out, "%{byte:02X}");
        } else {
            out.push(byte as char);
        }
    }
    out
}

fn split_by_partitions(
    batches: &[RecordBatch],
    partition_by: &[String],
) -> Result<(SchemaRef, BTreeMap<Vec<String>, Vec<RecordBatch>>)> {
    let Some(first) = batches.first() else {
        return Err(DataFusionError::Internal("empty batch slice".into()));
    };
    let schema = first.schema();
    let mut part_indices = Vec::with_capacity(partition_by.len());
    for name in partition_by {
        let idx = schema
            .fields()
            .iter()
            .position(|f| f.name().eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "partition column {name:?} not found in schema {:?}",
                    schema.fields().iter().map(|f| f.name()).collect::<Vec<_>>()
                ))
            })?;
        part_indices.push(idx);
    }
    let data_indices: Vec<usize> = (0..schema.fields().len())
        .filter(|i| !part_indices.contains(i))
        .collect();
    let data_fields: Vec<_> = data_indices
        .iter()
        .map(|&i| schema.field(i).clone())
        .collect();
    let data_schema = Arc::new(Schema::new(data_fields));

    let mut groups: BTreeMap<Vec<String>, Vec<RecordBatch>> = BTreeMap::new();
    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let mut row_groups: BTreeMap<Vec<String>, Vec<u32>> = BTreeMap::new();
        for row in 0..batch.num_rows() {
            let mut key = Vec::with_capacity(part_indices.len());
            for &pi in &part_indices {
                let col = batch.column(pi);
                let val = if col.is_null(row) {
                    "__HIVE_DEFAULT_PARTITION__".to_owned()
                } else {
                    array_value_to_string(col, row)?
                };
                key.push(val);
            }
            row_groups.entry(key).or_default().push(row as u32);
        }
        for (key, indices) in row_groups {
            let idx_arr = datafusion::arrow::array::UInt32Array::from(indices);
            let cols: Vec<ArrayRef> = data_indices
                .iter()
                .map(|&ci| take(batch.column(ci).as_ref(), &idx_arr, None))
                .collect::<std::result::Result<_, _>>()?;
            let sub = RecordBatch::try_new(Arc::clone(&data_schema), cols)?;
            groups.entry(key).or_default().push(sub);
        }
    }
    Ok((data_schema, groups))
}

#[derive(Clone)]
enum TextFormat {
    Csv(SparkCsvWriteOptions),
    Json(SparkJsonWriteOptions),
}

impl TextFormat {
    fn extension(&self) -> &'static str {
        match self {
            Self::Csv(_) => "csv",
            Self::Json(_) => "json",
        }
    }

    fn encoding(&self) -> &str {
        match self {
            Self::Csv(o) => &o.encoding,
            Self::Json(o) => &o.encoding,
        }
    }

    fn formatters(&self) -> Result<DatetimeFormatters> {
        match self {
            Self::Csv(o) => DatetimeFormatters::new(
                &o.session_time_zone,
                o.date_format.as_deref(),
                o.timestamp_format.as_deref(),
                o.timestamp_ntz_format.as_deref(),
            ),
            Self::Json(o) => DatetimeFormatters::new(
                &o.session_time_zone,
                o.date_format.as_deref(),
                o.timestamp_format.as_deref(),
                o.timestamp_ntz_format.as_deref(),
            ),
        }
    }

    fn write_header(&self, out: &mut String, schema: &Schema) {
        if let Self::Csv(o) = self {
            if o.header {
                write_csv_header(out, schema, o);
            }
        }
    }

    fn write_batch(
        &self,
        out: &mut String,
        batch: &RecordBatch,
        dt: &DatetimeFormatters,
    ) -> Result<()> {
        match self {
            Self::Csv(o) => write_csv_batch(out, batch, dt, o),
            Self::Json(o) => write_json_batch(out, batch, dt, o),
        }
    }
}

async fn write_text_format(
    mut frame: DataFrame,
    target: &str,
    partition_by: &[String],
    sort_by: Vec<datafusion::logical_expr::SortExpr>,
    single_file: bool,
    compression: CompressionTypeVariant,
    format: TextFormat,
) -> Result<Vec<RecordBatch>> {
    let encoding = TextEncoding::parse(format.encoding())?;
    let dt = format.formatters()?;
    if !sort_by.is_empty() {
        frame = frame.sort(sort_by)?;
    }
    let runtime = frame.task_ctx().runtime_env();
    let schema = Arc::new(frame.schema().as_arrow().clone());

    if single_file {
        let batches = frame.collect().await?;
        let mut text = String::new();
        format.write_header(&mut text, &schema);
        for batch in &batches {
            format.write_batch(&mut text, batch, &dt)?;
        }
        let bytes = encode_and_compress(&text, encoding, compression)?;
        write_output_bytes(&runtime, target, bytes).await?;
        return Ok(Vec::new());
    }

    let base = target.trim_end_matches('/');
    let ext = format.extension();

    if !partition_by.is_empty() {
        let batches = frame.collect().await?;
        if batches.is_empty() {
            // Ensure target directory exists for empty partitioned output.
            if !spark_object_store::is_object_store_path(target) {
                let local = Path::new(base.strip_prefix("file://").unwrap_or(base));
                std::fs::create_dir_all(local).map_err(|e| {
                    DataFusionError::Execution(format!(
                        "could not create output directory {}: {e}",
                        local.display()
                    ))
                })?;
            }
            return Ok(Vec::new());
        }
        let (data_schema, groups) = split_by_partitions(&batches, partition_by)?;
        for (part_vals, part_batches) in groups {
            let mut dir = base.to_owned();
            for (col_name, val) in partition_by.iter().zip(part_vals.iter()) {
                let encoded_val = hive_escape_partition_value(val);
                let _ = write!(dir, "/{col_name}={encoded_val}");
            }
            let file_path = format!("{dir}/part-00000.{ext}");
            let mut text = String::new();
            format.write_header(&mut text, &data_schema);
            for batch in &part_batches {
                format.write_batch(&mut text, batch, &dt)?;
            }
            let bytes = encode_and_compress(&text, encoding, compression)?;
            write_output_bytes(&runtime, &file_path, bytes).await?;
        }
        return Ok(Vec::new());
    }

    // Unpartitioned: stream all physical partitions concurrently (prevents
    // RepartitionExec deadlocks and saturates cores), cancelling and draining
    // every spawned task if any partition fails.
    let task_ctx = Arc::new(frame.task_ctx());
    let plan = frame.create_physical_plan().await?;
    let partition_count = plan
        .properties()
        .output_partitioning()
        .partition_count()
        .max(1);
    let plan_schema = plan.schema();
    let dt = Arc::new(dt);
    let format = Arc::new(format);

    let mut join_set: tokio::task::JoinSet<Result<bool>> = tokio::task::JoinSet::new();
    for partition in 0..partition_count {
        let plan = Arc::clone(&plan);
        let task_ctx = Arc::clone(&task_ctx);
        let plan_schema = Arc::clone(&plan_schema);
        let runtime = Arc::clone(&runtime);
        let dt = Arc::clone(&dt);
        let format = Arc::clone(&format);
        let file_path = format!("{base}/part-{partition:05}.{ext}");
        join_set.spawn(async move {
            let mut stream = plan.execute(partition, task_ctx)?;
            let mut text = String::new();
            let mut has_rows = false;
            while let Some(batch) = stream.next().await {
                let batch = batch?;
                if batch.num_rows() == 0 {
                    continue;
                }
                if !has_rows {
                    format.write_header(&mut text, &plan_schema);
                    has_rows = true;
                }
                format.write_batch(&mut text, &batch, &dt)?;
            }
            if has_rows {
                let bytes = encode_and_compress(&text, encoding, compression)?;
                write_output_bytes(&runtime, &file_path, bytes).await?;
                Ok(true)
            } else {
                Ok(false)
            }
        });
    }

    let mut wrote_any = false;
    let mut first_error: Option<DataFusionError> = None;
    while let Some(res) = join_set.join_next().await {
        match res {
            Ok(Ok(wrote)) => {
                wrote_any |= wrote;
            }
            Ok(Err(err)) => {
                if first_error.is_none() {
                    first_error = Some(err);
                    join_set.abort_all();
                }
            }
            Err(join_err) if !join_err.is_cancelled() => {
                if first_error.is_none() {
                    first_error = Some(DataFusionError::Execution(format!(
                        "text writer partition task failed: {join_err}"
                    )));
                    join_set.abort_all();
                }
            }
            Err(_) => {}
        }
    }
    if let Some(err) = first_error {
        return Err(err);
    }
    if !wrote_any {
        let mut text = String::new();
        format.write_header(&mut text, &plan_schema);
        let file_path = format!("{base}/part-00000.{ext}");
        let bytes = encode_and_compress(&text, encoding, compression)?;
        write_output_bytes(&runtime, &file_path, bytes).await?;
    }
    Ok(Vec::new())
}

pub async fn write_csv(
    frame: DataFrame,
    target: &str,
    partition_by: &[String],
    sort_by: Vec<datafusion::logical_expr::SortExpr>,
    single_file: bool,
    compression: CompressionTypeVariant,
    options: SparkCsvWriteOptions,
) -> Result<Vec<RecordBatch>> {
    write_text_format(
        frame,
        target,
        partition_by,
        sort_by,
        single_file,
        compression,
        TextFormat::Csv(options),
    )
    .await
}

pub async fn write_json(
    frame: DataFrame,
    target: &str,
    partition_by: &[String],
    sort_by: Vec<datafusion::logical_expr::SortExpr>,
    single_file: bool,
    compression: CompressionTypeVariant,
    options: SparkJsonWriteOptions,
) -> Result<Vec<RecordBatch>> {
    write_text_format(
        frame,
        target,
        partition_by,
        sort_by,
        single_file,
        compression,
        TextFormat::Json(options),
    )
    .await
}
