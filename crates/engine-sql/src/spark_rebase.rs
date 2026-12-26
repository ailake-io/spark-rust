//! Spark's `RebaseDateTime`: moving dates and timestamps between the
//! Proleptic Gregorian calendar (Spark 3+) and the hybrid Julian/Gregorian
//! calendar of Spark 2.x and legacy Hive, for LEGACY datetime rebase modes.
//!
//! Timestamps use Spark 4.3.0's own per-time-zone switch tables
//! (`gregorian-julian-rebase-micros.json` and its inverse from
//! spark-sql-api, Apache-2.0, as `zone switches diffs` lines in seconds).
//! Values before the tables (or zones they lack) take Spark's calendar
//! path: the same local fields in the other calendar.

use std::collections::HashMap;
use std::sync::OnceLock;

use chrono::{Datelike, NaiveDate, Offset, TimeZone};
use chrono_tz::OffsetComponents;

use crate::date_trunc::{ParsedTimezone, parse_timezone};

const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SECOND;
/// `RebaseDateTime.lastSwitchGregorianDay`: 1582-10-15.
pub const LAST_SWITCH_GREGORIAN_DAY: i32 = -141_427;
/// `lastSwitchGregorianTs` / `lastSwitchJulianTs`: 1900-01-01T00:00:00Z.
pub const LAST_SWITCH_TS_MICROS: i64 = -2_208_988_800 * MICROS_PER_SECOND;

const GREG_JULIAN_SWITCH_DAYS: [i32; 14] = [
    -719_162, -682_944, -646_420, -609_896, -536_847, -500_323, -463_799, -390_750, -354_226,
    -317_702, -244_653, -208_129, -171_605, -141_427,
];
const GREG_JULIAN_DIFFS: [i32; 14] = [-2, -1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 0];
const JULIAN_GREG_SWITCH_DAYS: [i32; 14] = [
    -719_164, -682_945, -646_420, -609_895, -536_845, -500_320, -463_795, -390_745, -354_220,
    -317_695, -244_645, -208_120, -171_595, -141_427,
];
const JULIAN_GREG_DIFFS: [i32; 14] = [2, 1, 0, -1, -2, -3, -4, -5, -6, -7, -8, -9, -10, 0];

type Tables = HashMap<&'static str, (Vec<i64>, Vec<i64>)>;

fn load(text: &'static str) -> Tables {
    let numbers = |list: &str| list.split(',').map(|n| n.parse::<i64>().expect("rebase table") * MICROS_PER_SECOND).collect();
    text.lines()
        .filter_map(|line| {
            let mut parts = line.split(' ');
            Some((parts.next()?, (numbers(parts.next()?), numbers(parts.next()?))))
        })
        .collect()
}

fn gregorian_julian() -> &'static Tables {
    static TABLES: OnceLock<Tables> = OnceLock::new();
    TABLES.get_or_init(|| load(include_str!("spark_rebase/gregorian_julian.txt")))
}

fn julian_gregorian() -> &'static Tables {
    static TABLES: OnceLock<Tables> = OnceLock::new();
    TABLES.get_or_init(|| load(include_str!("spark_rebase/julian_gregorian.txt")))
}

/// `RebaseDateTime.rebaseDays` / `rebaseMicros`: the diff of the last
/// switch at or before `value`.
fn rebase<T: Copy + PartialOrd + std::ops::Add<Output = T>>(switches: &[T], diffs: &[T], value: T) -> T {
    let mut i = switches.len() - 1;
    while i > 0 && value < switches[i] {
        i -= 1;
    }
    value + diffs[i]
}

fn overflow() -> datafusion::common::DataFusionError {
    datafusion::common::DataFusionError::Execution("datetime calendar rebasing overflowed".into())
}

/// Epoch day of a Julian calendar date (astronomical year).
fn julian_epoch_day(year: i64, month: i64, day: i64) -> i64 {
    let a = (14 - month) / 12;
    let (y, m) = (year + 4800 - a, month + 12 * a - 3);
    day + (153 * m + 2) / 5 + 365 * y + y.div_euclid(4) - 32_083 - 2_440_588
}

/// Julian calendar fields of an epoch day.
fn julian_fields(epoch_day: i64) -> (i64, u32, u32) {
    let c = epoch_day + 2_440_588 + 32_082;
    let d = (4 * c + 3).div_euclid(1_461);
    let e = c - (1_461 * d).div_euclid(4);
    let m = (5 * e + 2).div_euclid(153);
    let day = e - (153 * m + 2).div_euclid(5) + 1;
    let month = m + 3 - 12 * m.div_euclid(10);
    (d - 4_800 + m.div_euclid(10), month as u32, day as u32)
}

/// The hybrid calendar's epoch day for local fields (Julian before
/// 1582-10-15; the lenient GregorianCalendar numbers the skipped days on).
fn hybrid_epoch_day(date: NaiveDate) -> i64 {
    let (y, m, d) = (i64::from(date.year()), i64::from(date.month()), i64::from(date.day()));
    if (y, m, d) >= (1582, 10, 15) {
        i64::from(date.num_days_from_ce()) - 719_163
    } else {
        julian_epoch_day(y, m, d)
    }
}

/// The local date the hybrid calendar shows for an epoch day.
fn hybrid_date(epoch_day: i64) -> Option<NaiveDate> {
    if epoch_day >= i64::from(LAST_SWITCH_GREGORIAN_DAY) {
        return NaiveDate::from_num_days_from_ce_opt(i32::try_from(epoch_day + 719_163).ok()?);
    }
    let (y, m, d) = julian_fields(epoch_day);
    NaiveDate::from_ymd_opt(i32::try_from(y).ok()?, m, d)
}

fn proleptic_date(epoch_day: i64) -> Option<NaiveDate> {
    NaiveDate::from_num_days_from_ce_opt(i32::try_from(epoch_day + 719_163).ok()?)
}

/// `rebaseGregorianToJulianDays`.
pub fn gregorian_to_julian_days(days: i32) -> datafusion::common::Result<i32> {
    if days >= GREG_JULIAN_SWITCH_DAYS[0] {
        return Ok(rebase(&GREG_JULIAN_SWITCH_DAYS, &GREG_JULIAN_DIFFS, days.min(i32::MAX - 10)));
    }
    let date = proleptic_date(i64::from(days)).ok_or_else(overflow)?;
    i32::try_from(hybrid_epoch_day(date)).map_err(|_| overflow())
}

/// `rebaseJulianToGregorianDays`.
pub fn julian_to_gregorian_days(days: i32) -> datafusion::common::Result<i32> {
    if days >= JULIAN_GREG_SWITCH_DAYS[0] {
        return Ok(rebase(&JULIAN_GREG_SWITCH_DAYS, &JULIAN_GREG_DIFFS, days.min(i32::MAX - 10)));
    }
    let date = hybrid_date(i64::from(days)).ok_or_else(overflow)?;
    i32::try_from(i64::from(date.num_days_from_ce()) - 719_163).map_err(|_| overflow())
}

/// java.time's offset at an instant (tzdb, LMT before standard time).
fn zone_offset(zone: &ParsedTimezone, micros: i64) -> Option<i64> {
    Some(match zone {
        ParsedTimezone::Fixed(offset) => i64::from(offset.local_minus_utc()),
        ParsedTimezone::Iana(tz) => {
            let instant = chrono::DateTime::from_timestamp_micros(micros)?.naive_utc();
            i64::from(tz.offset_from_utc_datetime(&instant).fix().local_minus_utc())
        }
    })
}

/// `java.util.TimeZone`'s offset for instants before its transitions: the
/// zone's current standard offset.
fn legacy_raw_offset(zone: &ParsedTimezone) -> i64 {
    match zone {
        ParsedTimezone::Fixed(offset) => i64::from(offset.local_minus_utc()),
        ParsedTimezone::Iana(tz) => {
            let now = chrono::Utc::now().naive_utc();
            tz.offset_from_utc_datetime(&now).base_utc_offset().num_seconds()
        }
    }
}

/// `rebaseGregorianToJulianMicros(timeZone, micros)`.
pub fn gregorian_to_julian_micros(time_zone: &str, micros: i64) -> datafusion::common::Result<i64> {
    if let Some((switches, diffs)) = gregorian_julian().get(time_zone).filter(|(switches, _)| micros >= switches[0]) {
        return Ok(rebase(switches, diffs, micros));
    }
    let zone = parse_timezone(time_zone)?;
    let offset = zone_offset(&zone, micros).ok_or_else(overflow)? * MICROS_PER_SECOND;
    let local = micros.checked_add(offset).ok_or_else(overflow)?;
    let date = proleptic_date(local.div_euclid(MICROS_PER_DAY)).ok_or_else(overflow)?;
    let day = hybrid_epoch_day(date);
    let legacy = legacy_raw_offset(&zone) * MICROS_PER_SECOND;
    day.checked_mul(MICROS_PER_DAY)
        .and_then(|v| v.checked_add(local.rem_euclid(MICROS_PER_DAY)))
        .and_then(|v| v.checked_sub(legacy))
        .ok_or_else(overflow)
}

/// `rebaseJulianToGregorianMicros(timeZone, micros)`.
pub fn julian_to_gregorian_micros(time_zone: &str, micros: i64) -> datafusion::common::Result<i64> {
    if let Some((switches, diffs)) = julian_gregorian().get(time_zone).filter(|(switches, _)| micros >= switches[0]) {
        return Ok(rebase(switches, diffs, micros));
    }
    let zone = parse_timezone(time_zone)?;
    let legacy = legacy_raw_offset(&zone) * MICROS_PER_SECOND;
    let local = micros.checked_add(legacy).ok_or_else(overflow)?;
    let date = hybrid_date(local.div_euclid(MICROS_PER_DAY)).ok_or_else(overflow)?;
    let time = local.rem_euclid(MICROS_PER_DAY);
    let naive = date.and_hms_opt(0, 0, 0).ok_or_else(overflow)?
        + chrono::Duration::microseconds(time);
    let utc = match &zone {
        ParsedTimezone::Fixed(offset) => naive - chrono::Duration::seconds(i64::from(offset.local_minus_utc())),
        ParsedTimezone::Iana(tz) => match tz.from_local_datetime(&naive) {
            chrono::LocalResult::Single(t) | chrono::LocalResult::Ambiguous(t, _) => t.naive_utc(),
            // A gap: java.time moves the local time forward by its length.
            chrono::LocalResult::None => {
                let before = tz.offset_from_utc_datetime(&(naive - chrono::Duration::days(1))).fix();
                naive - chrono::Duration::seconds(i64::from(before.local_minus_utc()))
            }
        },
    };
    Ok(utc.and_utc().timestamp_micros())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_spark_4_3_0() {
        // From Spark 4.3.0 writing LEGACY Avro (America/Sao_Paulo, Asia/Tokyo).
        assert_eq!(gregorian_to_julian_days(-354_285).unwrap(), -354_280);
        assert_eq!(gregorian_to_julian_days(-141_438).unwrap(), -141_428);
        assert_eq!(gregorian_to_julian_days(-98_556).unwrap(), -98_556);
        assert_eq!(gregorian_to_julian_days(-755_993).unwrap(), -755_995);
        assert_eq!(gregorian_to_julian_micros("America/Sao_Paulo", -30_610_176_812_000_000).unwrap(), -30_609_745_200_000_000);
        assert_eq!(gregorian_to_julian_micros("America/Sao_Paulo", -12_220_145_612_876_544).unwrap(), -12_219_282_000_876_544);
        assert_eq!(gregorian_to_julian_micros("Asia/Tokyo", -30_610_221_539_000_000).unwrap(), -30_609_788_400_000_000);
        for days in [-354_285, -141_438, -755_993, 18_262] {
            assert_eq!(julian_to_gregorian_days(gregorian_to_julian_days(days).unwrap()).unwrap(), days);
        }
        for micros in [-30_610_176_812_000_000i64, -12_220_145_612_876_544, 1_577_847_600_000_000] {
            let julian = gregorian_to_julian_micros("America/Sao_Paulo", micros).unwrap();
            assert_eq!(julian_to_gregorian_micros("America/Sao_Paulo", julian).unwrap(), micros);
        }
    }
}

/// A datasource's datetime rebase mode (`LegacyBehaviorPolicy`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RebaseMode {
    Corrected,
    Legacy,
    Exception,
}

impl RebaseMode {
    /// Unknown values were refused when the conf or option was set.
    pub fn parse(value: &str) -> Self {
        match value.trim().to_ascii_uppercase().as_str() {
            "LEGACY" => Self::Legacy,
            "EXCEPTION" => Self::Exception,
            _ => Self::Corrected,
        }
    }
}

/// `QueryExecutionErrors.sparkUpgradeInReadingDatesError`.
pub fn read_ancient_datetime(format: &str, config: &str, option: &str) -> datafusion::common::DataFusionError {
    datafusion::common::DataFusionError::Execution(format!(
        "[INCONSISTENT_BEHAVIOR_CROSS_VERSION.READ_ANCIENT_DATETIME] You may get a different result due to the upgrading to Spark >= 3.0: reading dates before 1582-10-15 or timestamps before 1900-01-01T00:00:00Z from {format} files can be ambiguous, as the files may be written by\nSpark 2.x or legacy versions of Hive, which uses a legacy hybrid calendar that is different from Spark 3.0+'s Proleptic Gregorian calendar.\nSee more details in SPARK-31404.\nYou can set the SQL config \"{config}\" or the datasource option \"{option}\" to \"LEGACY\" to rebase the datetime values w.r.t. the calendar difference during reading.\nTo read the datetime values as it is, set the SQL config or the datasource option to \"CORRECTED\". SQLSTATE: 42K0B"
    ))
}

/// `QueryExecutionErrors.sparkUpgradeInWritingDatesError`, as the cause
/// of a task write failure.
pub fn write_ancient_datetime(format: &str, config: &str) -> String {
    format!(
        "org.apache.spark.SparkUpgradeException: [INCONSISTENT_BEHAVIOR_CROSS_VERSION.WRITE_ANCIENT_DATETIME] You may get a different result due to the upgrading to Spark >= 3.0:\nwriting dates before 1582-10-15 or timestamps before 1900-01-01T00:00:00Z into {format} files can be dangerous, as the files may be read by Spark 2.x or legacy versions of Hive later, which uses a legacy hybrid calendar that is different from Spark 3.0+'s Proleptic Gregorian calendar.\nSee more details in SPARK-31404.\nYou can set \"{config}\" to \"LEGACY\" to rebase the datetime values w.r.t. the calendar difference during writing, to get maximum interoperability.\nOr set the config to \"CORRECTED\" to write the datetime values as it is, if you are sure that the written files will only be read by Spark 3.0+ or other systems that use Proleptic Gregorian calendar. SQLSTATE: 42K0B"
    )
}

type DayFn<'a> = &'a dyn Fn(i32) -> datafusion::common::Result<i32>;
type MicrosFn<'a> = &'a dyn Fn(i64) -> datafusion::common::Result<i64>;

/// `array` with every date (`days`) and TIMESTAMP (`micros`, microsecond
/// UTC instants) value mapped, at any depth; TIMESTAMP_NTZ is untouched.
pub fn map_datetimes(
    array: &datafusion::arrow::array::ArrayRef,
    days: DayFn,
    micros: MicrosFn,
) -> datafusion::common::Result<datafusion::arrow::array::ArrayRef> {
    use datafusion::arrow::array::{Array, AsArray, ListArray, MapArray, StructArray};
    use datafusion::arrow::datatypes::{DataType, Date32Type, TimeUnit, TimestampMicrosecondType};
    use std::sync::Arc;
    let arrow = |e: datafusion::common::DataFusionError| datafusion::arrow::error::ArrowError::ComputeError(e.to_string());
    let back = |e: datafusion::arrow::error::ArrowError| datafusion::common::DataFusionError::Execution(
        e.to_string().trim_start_matches("Compute error: ").to_owned(),
    );
    Ok(match array.data_type() {
        DataType::Date32 => Arc::new(array.as_primitive::<Date32Type>().try_unary::<_, Date32Type, _>(|d| days(d).map_err(arrow)).map_err(back)?),
        DataType::Timestamp(TimeUnit::Microsecond, Some(zone)) => Arc::new(
            array
                .as_primitive::<TimestampMicrosecondType>()
                .try_unary::<_, TimestampMicrosecondType, _>(|m| micros(m).map_err(arrow))
                .map_err(back)?
                .with_timezone(zone.clone()),
        ),
        DataType::Timestamp(TimeUnit::Millisecond, Some(zone)) => Arc::new(
            array
                .as_primitive::<datafusion::arrow::datatypes::TimestampMillisecondType>()
                .try_unary::<_, datafusion::arrow::datatypes::TimestampMillisecondType, _>(|m| {
                    // Spark rebases the microseconds; the switches are whole seconds.
                    micros(m * 1000).map(|v| v.div_euclid(1000)).map_err(arrow)
                })
                .map_err(back)?
                .with_timezone(zone.clone()),
        ),
        DataType::Struct(fields) => {
            let s = array.as_struct();
            let columns = s.columns().iter().map(|c| map_datetimes(c, days, micros)).collect::<datafusion::common::Result<Vec<_>>>()?;
            Arc::new(StructArray::try_new(fields.clone(), columns, s.nulls().cloned())?)
        }
        DataType::List(item) => {
            let l = array.as_list::<i32>();
            Arc::new(ListArray::try_new(item.clone(), l.offsets().clone(), map_datetimes(l.values(), days, micros)?, l.nulls().cloned())?)
        }
        DataType::Map(entries, sorted) => {
            let m = array.as_map();
            let entries_array = map_datetimes(&(Arc::new(m.entries().clone()) as datafusion::arrow::array::ArrayRef), days, micros)?;
            Arc::new(MapArray::try_new(entries.clone(), m.offsets().clone(), entries_array.as_struct().clone(), m.nulls().cloned(), *sorted)?)
        }
        _ => array.clone(),
    })
}

/// Whether `data_type` holds dates or TIMESTAMPs at any depth.
pub fn has_datetimes(data_type: &datafusion::arrow::datatypes::DataType) -> bool {
    use datafusion::arrow::datatypes::DataType;
    match data_type {
        DataType::Date32 | DataType::Timestamp(_, Some(_)) => true,
        DataType::Struct(fields) => fields.iter().any(|f| has_datetimes(f.data_type())),
        DataType::List(f) | DataType::LargeList(f) | DataType::Map(f, _) => has_datetimes(f.data_type()),
        _ => false,
    }
}

/// Spark's Parquet read policy: `spark.sql.parquet.datetimeRebaseModeInRead`
/// and `int96RebaseModeInRead` (or the `datetimeRebaseMode` and
/// `int96RebaseMode` options), for files that do not say how they were written.
#[derive(Clone, Debug)]
pub struct ParquetReadRebase {
    pub datetime: RebaseMode,
    pub int96: RebaseMode,
    pub session_time_zone: String,
}

/// How one Parquet file's values are read (`DataSourceUtils.datetimeRebaseSpec`
/// / `int96RebaseSpec`).
#[derive(Clone, Debug)]
pub struct ParquetFileRebase {
    datetime: RebaseMode,
    int96: RebaseMode,
    time_zone: String,
    int96_columns: std::collections::HashSet<String>,
}

/// `path`'s rebase, or `None` when its values are read as stored.
pub fn parquet_file_rebase(
    path: &str,
    policy: &ParquetReadRebase,
) -> datafusion::common::Result<Option<ParquetFileRebase>> {
    use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
    let file = std::fs::File::open(path)?;
    let reader = SerializedFileReader::new(file)?;
    let metadata = reader.metadata().file_metadata();
    let entries = metadata.key_value_metadata().cloned().unwrap_or_default();
    let meta = |key: &str| {
        entries.iter().find(|entry| entry.key == key).map(|entry| entry.value.clone().unwrap_or_default())
    };
    let version = meta("org.apache.spark.version");
    let spec = |min: &str, legacy_key: &str, configured: RebaseMode| match &version {
        Some(version) if version.as_str() < min || meta(legacy_key).is_some() => RebaseMode::Legacy,
        Some(_) => RebaseMode::Corrected,
        None => configured,
    };
    let datetime = spec("3.0.0", "org.apache.spark.legacyDateTime", policy.datetime);
    let int96 = spec("3.1.0", "org.apache.spark.legacyINT96", policy.int96);
    let int96_columns = metadata
        .schema_descr()
        .columns()
        .iter()
        .filter(|column| column.physical_type() == datafusion::parquet::basic::Type::INT96)
        .filter_map(|column| column.path().parts().first().cloned())
        .collect::<std::collections::HashSet<_>>();
    if datetime == RebaseMode::Corrected && (int96 == RebaseMode::Corrected || int96_columns.is_empty()) {
        return Ok(None);
    }
    Ok(Some(ParquetFileRebase {
        datetime,
        int96,
        time_zone: meta("org.apache.spark.timeZone").unwrap_or_else(|| policy.session_time_zone.clone()),
        int96_columns,
    }))
}

/// The columns of `schema` (one file's) that `rebase` changes, as
/// replacement expressions.
// ponytail: one timestamp mode per top-level column; a struct mixing INT96
// and INT64 timestamps takes the INT96 mode for both.
pub fn parquet_rebase_columns(
    schema: &datafusion::arrow::datatypes::Schema,
    rebase: &ParquetFileRebase,
) -> Vec<(String, datafusion::logical_expr::Expr)> {
    schema
        .fields()
        .iter()
        .filter(|field| has_datetimes(field.data_type()))
        .filter_map(|field| {
            let int96 = rebase.int96_columns.contains(field.name());
            let ts = if int96 { rebase.int96 } else { rebase.datetime };
            if rebase.datetime == RebaseMode::Corrected && ts == RebaseMode::Corrected {
                return None;
            }
            let expr = rebase_expr(false, rebase.datetime, ts, int96, &rebase.time_zone, datafusion::prelude::ident(field.name()));
            Some((field.name().clone(), expr))
        })
        .collect()
}

/// `value` (any type holding dates or TIMESTAMPs) rebased as Spark reads
/// (`write == false`: hybrid to Proleptic) or writes (Proleptic to hybrid)
/// Parquet: `date` mode for dates, `ts` for TIMESTAMPs (INT96 ones when
/// `int96`, which also names the confs in EXCEPTION errors).
pub fn rebase_expr(
    write: bool,
    date: RebaseMode,
    ts: RebaseMode,
    int96: bool,
    time_zone: &str,
    value: datafusion::logical_expr::Expr,
) -> datafusion::logical_expr::Expr {
    datafusion::logical_expr::ScalarUDF::new_from_impl(RebaseRead {
        write,
        date,
        ts,
        int96,
        time_zone: time_zone.to_owned(),
        signature: datafusion::logical_expr::Signature::any(1, datafusion::logical_expr::Volatility::Immutable),
    })
    .call(vec![value])
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct RebaseRead {
    write: bool,
    date: RebaseMode,
    ts: RebaseMode,
    int96: bool,
    time_zone: String,
    signature: datafusion::logical_expr::Signature,
}

impl datafusion::logical_expr::ScalarUDFImpl for RebaseRead {
    fn name(&self) -> &str {
        "spark_rebase_read"
    }
    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }
    fn return_type(&self, types: &[datafusion::arrow::datatypes::DataType]) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        Ok(types.first().cloned().unwrap_or(datafusion::arrow::datatypes::DataType::Null))
    }
    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::FieldRef> {
        Ok(args.arg_fields[0].clone())
    }
    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
        let array = args.args[0].to_array(args.number_rows)?;
        let ancient = |int96: bool| {
            if int96 {
                read_ancient_datetime("Parquet INT96", "spark.sql.parquet.int96RebaseModeInRead", "int96RebaseMode")
            } else {
                read_ancient_datetime("Parquet", "spark.sql.parquet.datetimeRebaseModeInRead", "datetimeRebaseMode")
            }
        };
        let ancient = |int96: bool| {
            if !self.write {
                return ancient(int96);
            }
            let (format, config) = if int96 {
                ("Parquet INT96", "spark.sql.parquet.int96RebaseModeInWrite")
            } else {
                ("Parquet", "spark.sql.parquet.datetimeRebaseModeInWrite")
            };
            datafusion::common::DataFusionError::Execution(write_ancient_datetime(format, config))
        };
        let days = |d: i32| match self.date {
            RebaseMode::Legacy if self.write => gregorian_to_julian_days(d),
            RebaseMode::Legacy => julian_to_gregorian_days(d),
            RebaseMode::Exception if d < LAST_SWITCH_GREGORIAN_DAY => Err(ancient(false)),
            _ => Ok(d),
        };
        let micros = |m: i64| match self.ts {
            RebaseMode::Legacy if self.write => gregorian_to_julian_micros(&self.time_zone, m),
            RebaseMode::Legacy => julian_to_gregorian_micros(&self.time_zone, m),
            RebaseMode::Exception if m < LAST_SWITCH_TS_MICROS => Err(ancient(self.int96)),
            _ => Ok(m),
        };
        Ok(datafusion::logical_expr::ColumnarValue::Array(map_datetimes(&array, &days, &micros)?))
    }
}
