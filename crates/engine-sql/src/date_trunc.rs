//! Native Spark-compatible timestamp truncation.
//!
//! Calendar boundaries are computed in the configured session timezone for
//! LTZ timestamps, then converted back to the input timestamp's instant and
//! unit. NTZ timestamps are truncated as local wall-clock values.

use chrono::{Datelike, Duration, NaiveDate, NaiveDateTime, TimeZone, Timelike};
use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::common::types::{NativeType, logical_date, logical_string};
use datafusion::common::{DataFusionError, Result, ScalarValue, utils::take_function_args};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    Coercion, ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature, TypeSignature, TypeSignatureClass, Volatility,
};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TruncUnit {
    Year,
    Quarter,
    Month,
    Week,
    Day,
    Hour,
    Minute,
    Second,
    Millisecond,
    Microsecond,
}

impl TruncUnit {
    fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "year" | "yyyy" | "yy" => Some(Self::Year),
            "quarter" => Some(Self::Quarter),
            "month" | "mm" | "mon" => Some(Self::Month),
            "week" => Some(Self::Week),
            "day" | "dd" => Some(Self::Day),
            "hour" => Some(Self::Hour),
            "minute" => Some(Self::Minute),
            "second" => Some(Self::Second),
            "millisecond" => Some(Self::Millisecond),
            "microsecond" => Some(Self::Microsecond),
            _ => None,
        }
    }

    fn truncate(self, value: NaiveDateTime) -> Result<NaiveDateTime> {
        let date = value.date();
        let boundary = match self {
            Self::Year => NaiveDate::from_ymd_opt(date.year(), 1, 1),
            Self::Quarter => {
                let first_month = ((date.month0() / 3) * 3) + 1;
                NaiveDate::from_ymd_opt(date.year(), first_month, 1)
            }
            Self::Month => NaiveDate::from_ymd_opt(date.year(), date.month(), 1),
            Self::Week => {
                let monday = date - Duration::days(date.weekday().num_days_from_monday() as i64);
                NaiveDate::from_ymd_opt(monday.year(), monday.month(), monday.day())
            }
            Self::Day => Some(date),
            Self::Hour | Self::Minute | Self::Second | Self::Millisecond | Self::Microsecond => {
                Some(date)
            }
        }
        .ok_or_else(|| DataFusionError::Execution("date_trunc boundary out of range".into()))?;
        let midnight = boundary
            .and_hms_opt(0, 0, 0)
            .ok_or_else(|| DataFusionError::Execution("date_trunc boundary out of range".into()))?;
        let truncated = match self {
            Self::Year | Self::Quarter | Self::Month | Self::Week | Self::Day => Some(midnight),
            Self::Hour => value
                .with_minute(0)
                .and_then(|v| v.with_second(0))
                .and_then(|v| v.with_nanosecond(0)),
            Self::Minute => value.with_second(0).and_then(|v| v.with_nanosecond(0)),
            Self::Second => value.with_nanosecond(0),
            Self::Millisecond => {
                value.with_nanosecond((value.nanosecond() / 1_000_000) * 1_000_000)
            }
            Self::Microsecond => value.with_nanosecond((value.nanosecond() / 1_000) * 1_000),
        }
        .ok_or_else(|| DataFusionError::Execution("date_trunc boundary out of range".into()))?;
        Ok(truncated)
    }
}

#[derive(Debug)]
pub(crate) struct SparkDateTruncFunction {
    signature: Signature,
    timestamp_type_ntz: Arc<AtomicBool>,
    session_timezone: Option<Arc<str>>,
}

impl PartialEq for SparkDateTruncFunction {
    fn eq(&self, other: &Self) -> bool {
        self.signature == other.signature
            && self.session_timezone == other.session_timezone
            && Arc::ptr_eq(&self.timestamp_type_ntz, &other.timestamp_type_ntz)
    }
}

impl Eq for SparkDateTruncFunction {}

impl Hash for SparkDateTruncFunction {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.signature.hash(state);
        self.session_timezone.hash(state);
        (Arc::as_ptr(&self.timestamp_type_ntz) as usize).hash(state);
    }
}

impl SparkDateTruncFunction {
    pub(crate) fn new(
        timestamp_type_ntz: Arc<AtomicBool>,
        session_timezone: Option<String>,
    ) -> Self {
        let session_timezone = session_timezone.map(Arc::from);
        let string_target_timezone = if timestamp_type_ntz.load(Ordering::Relaxed) {
            None
        } else {
            session_timezone.clone()
        };
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Coercible(vec![
                        Coercion::new_exact(TypeSignatureClass::Native(logical_string())),
                        Coercion::new_implicit(
                            TypeSignatureClass::Timestamp,
                            vec![TypeSignatureClass::Native(logical_string())],
                            NativeType::Timestamp(TimeUnit::Microsecond, string_target_timezone),
                        ),
                    ]),
                    // Spark's timestamp truncation implicitly casts DATE to the
                    // session's generic TIMESTAMP type. Keep DATE as an exact
                    // input here so the result can honor timestampType (LTZ/NTZ)
                    // instead of DataFusion's fixed NTZ coercion target.
                    TypeSignature::Coercible(vec![
                        Coercion::new_exact(TypeSignatureClass::Native(logical_string())),
                        Coercion::new_exact(TypeSignatureClass::Native(logical_date())),
                    ]),
                    // TIME: the analyzer turns it into a timestamp on the
                    // current date (spark_temporal_string) before coercion.
                    TypeSignature::Coercible(vec![
                        Coercion::new_exact(TypeSignatureClass::Native(logical_string())),
                        Coercion::new_exact(TypeSignatureClass::Time),
                    ]),
                ],
                Volatility::Immutable,
            ),
            timestamp_type_ntz,
            session_timezone,
        }
    }

    fn date_return_type(&self) -> DataType {
        DataType::Timestamp(
            TimeUnit::Microsecond,
            if self.timestamp_type_ntz.load(Ordering::Relaxed) {
                None
            } else {
                self.session_timezone.clone()
            },
        )
    }

    fn timestamp_value(
        value: &ScalarValue,
        unit: TruncUnit,
        session_timezone: Option<&str>,
    ) -> Result<ScalarValue> {
        let (raw, time_unit, timezone) = match value {
            ScalarValue::TimestampSecond(Some(value), timezone) => {
                (*value, TimeUnit::Second, timezone.clone())
            }
            ScalarValue::TimestampMillisecond(Some(value), timezone) => {
                (*value, TimeUnit::Millisecond, timezone.clone())
            }
            ScalarValue::TimestampMicrosecond(Some(value), timezone) => {
                (*value, TimeUnit::Microsecond, timezone.clone())
            }
            ScalarValue::TimestampNanosecond(Some(value), timezone) => {
                (*value, TimeUnit::Nanosecond, timezone.clone())
            }
            _ => {
                return Err(DataFusionError::Execution(format!(
                    "date_trunc expects a non-null timestamp value, got {}",
                    value.data_type()
                )));
            }
        };

        let naive_utc = timestamp_as_naive(raw, time_unit)?;
        let truncated = if timezone.is_some() {
            let timezone = parse_timezone(session_timezone.unwrap_or("UTC"))?;
            let instant = timestamp_as_utc(raw, time_unit)?;
            let local = match &timezone {
                ParsedTimezone::Fixed(offset) => instant.with_timezone(offset).naive_local(),
                ParsedTimezone::Iana(timezone) => instant.with_timezone(timezone).naive_local(),
            };
            unit.truncate(local)?
        } else {
            unit.truncate(naive_utc)?
        };

        let output = if timezone.is_some() {
            let timezone = parse_timezone(session_timezone.unwrap_or("UTC"))?;
            local_to_instant(truncated, &timezone)?
        } else {
            truncated.and_utc()
        };
        let output_raw = instant_to_unit(output, time_unit)?;
        Ok(match time_unit {
            TimeUnit::Second => ScalarValue::TimestampSecond(Some(output_raw), timezone),
            TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(Some(output_raw), timezone),
            TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(Some(output_raw), timezone),
            TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(Some(output_raw), timezone),
        })
    }

    fn date_value(
        &self,
        days_since_epoch: i64,
        unit: TruncUnit,
        session_timezone: Option<&str>,
    ) -> Result<ScalarValue> {
        let date = NaiveDate::from_ymd_opt(1970, 1, 1)
            .and_then(|epoch| epoch.checked_add_signed(Duration::days(days_since_epoch)))
            .ok_or_else(|| DataFusionError::Execution("date_trunc date out of range".into()))?;
        let midnight = date
            .and_hms_opt(0, 0, 0)
            .ok_or_else(|| DataFusionError::Execution("date_trunc date out of range".into()))?;
        let truncated = unit.truncate(midnight)?;
        if self.timestamp_type_ntz.load(Ordering::Relaxed) {
            Ok(ScalarValue::TimestampMicrosecond(
                Some(truncated.and_utc().timestamp_micros()),
                None,
            ))
        } else {
            let timezone_name = session_timezone.unwrap_or("UTC");
            let timezone = parse_timezone(timezone_name)?;
            let instant = local_to_instant(truncated, &timezone)?;
            Ok(ScalarValue::TimestampMicrosecond(
                Some(instant.timestamp_micros()),
                self.session_timezone.clone(),
            ))
        }
    }
}

impl ScalarUDFImpl for SparkDateTruncFunction {
    fn name(&self) -> &str {
        "date_trunc"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn with_updated_config(&self, config: &datafusion::config::ConfigOptions) -> Option<ScalarUDF> {
        Some(ScalarUDF::new_from_impl(Self::new(
            Arc::clone(&self.timestamp_type_ntz),
            config
                .execution
                .time_zone
                .as_ref()
                .map(|timezone| timezone.as_str().to_owned()),
        )))
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        if args.len() != 2 {
            return Err(DataFusionError::Plan(
                "date_trunc expects a unit and a timestamp".into(),
            ));
        }
        match &args[1] {
            DataType::Timestamp(_, _) => Ok(args[1].clone()),
            DataType::Date32 | DataType::Date64 => Ok(self.date_return_type()),
            DataType::Time32(_) | DataType::Time64(_) => Ok(DataType::Timestamp(
                TimeUnit::Microsecond,
                Some(
                    self.session_timezone
                        .clone()
                        .unwrap_or_else(|| Arc::from("UTC")),
                ),
            )),
            other => Err(DataFusionError::Plan(format!(
                "date_trunc expects a timestamp or date, got {other}"
            ))),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 2 {
            return Err(DataFusionError::Plan(
                "date_trunc expects a unit and a timestamp".into(),
            ));
        }
        let data_type = self.return_type(&[
            args.arg_fields[0].data_type().clone(),
            args.arg_fields[1].data_type().clone(),
        ])?;
        Ok(Arc::new(Field::new(
            "date_trunc",
            data_type,
            // Unsupported units evaluate to NULL even when both input fields are
            // declared non-nullable.
            true,
        )))
    }

    fn simplify(&self, args: Vec<Expr>, _info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let function_args: [Expr; 2] = take_function_args(self.name(), args.clone())?;
        let unit = &function_args[0];
        match unit.as_literal() {
            Some(ScalarValue::Utf8(Some(_value)))
            | Some(ScalarValue::LargeUtf8(Some(_value)))
            | Some(ScalarValue::Utf8View(Some(_value))) => {
                // Spark SQL returns NULL for an unsupported truncation unit.
                // Keep the expression valid so evaluation can produce NULL.
            }
            Some(value) if value.is_null() => {}
            // Spark accepts a string expression here, so the format may vary by
            // row. Evaluation handles invalid values by returning NULL.
            None => {}
            _ => {
                return Err(DataFusionError::Plan(
                    "first argument of date_trunc must be a string expression".into(),
                ));
            }
        }
        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(DataFusionError::Execution(
                "date_trunc expects two arguments".into(),
            ));
        }
        let timestamp_type = args.args[1].data_type();
        let date_input = matches!(&timestamp_type, DataType::Date32 | DataType::Date64);
        let output_type = if date_input {
            self.date_return_type()
        } else {
            timestamp_type.clone()
        };
        if !matches!(
            &timestamp_type,
            DataType::Timestamp(_, _) | DataType::Date32 | DataType::Date64
        ) {
            return Err(DataFusionError::Plan(format!(
                "date_trunc expects a timestamp or date, got {timestamp_type}"
            )));
        }
        let scalar = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let rows = if scalar {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let units = args.args[0].to_array(rows)?;
        let values = args.args[1].to_array(rows)?;
        let null_value = ScalarValue::try_from(&output_type)?;
        let session_timezone = args
            .config_options
            .execution
            .time_zone
            .as_ref()
            .map(|value| value.as_str().to_owned());
        let output = (0..rows)
            .map(|row| {
                let unit_value = ScalarValue::try_from_array(&units, row)?;
                let unit = match unit_value {
                    ScalarValue::Utf8(Some(value))
                    | ScalarValue::LargeUtf8(Some(value))
                    | ScalarValue::Utf8View(Some(value)) => TruncUnit::parse(&value),
                    value if value.is_null() => None,
                    value => {
                        return Err(DataFusionError::Execution(format!(
                            "date_trunc unit must be a string, got {}",
                            value.data_type()
                        )));
                    }
                };
                let value = ScalarValue::try_from_array(&values, row)?;
                let Some(unit) = unit else {
                    return Ok(null_value.clone());
                };
                if value.is_null() {
                    return Ok(null_value.clone());
                }
                let result = match value {
                    ScalarValue::Date32(Some(days)) => {
                        self.date_value(i64::from(days), unit, session_timezone.as_deref())?
                    }
                    ScalarValue::Date64(Some(milliseconds)) => self.date_value(
                        milliseconds.div_euclid(86_400_000),
                        unit,
                        session_timezone.as_deref(),
                    )?,
                    value => Self::timestamp_value(&value, unit, session_timezone.as_deref())?,
                };
                if result.data_type() != output_type {
                    return Err(DataFusionError::Internal(
                        "date_trunc returned an unexpected timestamp type".into(),
                    ));
                }
                Ok(result)
            })
            .collect::<Result<Vec<_>>>()?;
        let output = ScalarValue::iter_to_array(output)?;
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

fn timestamp_as_naive(raw: i64, unit: TimeUnit) -> Result<NaiveDateTime> {
    let timestamp = timestamp_as_utc(raw, unit)?;
    Ok(timestamp.naive_utc())
}

fn timestamp_as_utc(raw: i64, unit: TimeUnit) -> Result<chrono::DateTime<chrono::Utc>> {
    let (seconds, nanos) = match unit {
        TimeUnit::Second => (raw, 0),
        TimeUnit::Millisecond => (
            raw.div_euclid(1_000),
            raw.rem_euclid(1_000) as u32 * 1_000_000,
        ),
        TimeUnit::Microsecond => (
            raw.div_euclid(1_000_000),
            raw.rem_euclid(1_000_000) as u32 * 1_000,
        ),
        TimeUnit::Nanosecond => (
            raw.div_euclid(1_000_000_000),
            raw.rem_euclid(1_000_000_000) as u32,
        ),
    };
    chrono::DateTime::from_timestamp(seconds, nanos)
        .ok_or_else(|| DataFusionError::Execution("date_trunc timestamp out of range".into()))
}

fn instant_to_unit(value: chrono::DateTime<chrono::Utc>, unit: TimeUnit) -> Result<i64> {
    let seconds = value.timestamp() as i128;
    let nanos = value.timestamp_subsec_nanos() as i128;
    let raw = match unit {
        TimeUnit::Second => seconds,
        TimeUnit::Millisecond => seconds * 1_000 + nanos / 1_000_000,
        TimeUnit::Microsecond => seconds * 1_000_000 + nanos / 1_000,
        TimeUnit::Nanosecond => seconds * 1_000_000_000 + nanos,
    };
    i64::try_from(raw)
        .map_err(|_| DataFusionError::Execution("date_trunc result out of range".into()))
}

#[derive(Clone, Copy)]
pub(crate) enum ParsedTimezone {
    Fixed(chrono::FixedOffset),
    Iana(chrono_tz::Tz),
}

pub(crate) fn parse_timezone(value: &str) -> Result<ParsedTimezone> {
    if let Some(offset) = parse_fixed_offset(value) {
        return Ok(ParsedTimezone::Fixed(offset));
    }
    value
        .parse::<chrono_tz::Tz>()
        .map(ParsedTimezone::Iana)
        .map_err(|_| DataFusionError::Execution(format!("invalid timezone identifier: {value}")))
}

pub(crate) fn local_to_instant(
    local: NaiveDateTime,
    timezone: &ParsedTimezone,
) -> Result<chrono::DateTime<chrono::Utc>> {
    match timezone {
        ParsedTimezone::Fixed(offset) => offset
            .from_local_datetime(&local)
            .single()
            .map(|value| value.with_timezone(&chrono::Utc))
            .ok_or_else(|| DataFusionError::Execution("invalid fixed timezone offset".into())),
        ParsedTimezone::Iana(timezone) => match timezone.from_local_datetime(&local) {
            chrono::LocalResult::Single(value) => Ok(value.with_timezone(&chrono::Utc)),
            chrono::LocalResult::Ambiguous(first, _) => Ok(first.with_timezone(&chrono::Utc)),
            chrono::LocalResult::None => {
                // Spark resolves a local time in a DST gap by shifting it forward by
                // the gap length (ZoneRules' earlier-offset policy). Locate the first
                // valid local second after this boundary, then resolve that instant.
                // Exponential search keeps even historical date-line transitions cheap.
                let mut high = 1_i64;
                let mut valid = None;
                while high <= 172_800 {
                    let candidate = local
                        .checked_add_signed(Duration::seconds(high))
                        .ok_or_else(|| {
                            DataFusionError::Execution("date_trunc boundary out of range".into())
                        })?;
                    if matches!(
                        timezone.from_local_datetime(&candidate),
                        chrono::LocalResult::Single(_)
                    ) {
                        valid = Some(candidate);
                        break;
                    }
                    high *= 2;
                }
                let mut upper = valid.ok_or_else(|| {
                    DataFusionError::Execution(
                        "could not resolve date_trunc daylight-saving gap".into(),
                    )
                })?;
                let mut low = 0_i64;
                let mut high = upper.signed_duration_since(local).num_seconds();
                while low + 1 < high {
                    let middle = low + (high - low) / 2;
                    let candidate = local
                        .checked_add_signed(Duration::seconds(middle))
                        .ok_or_else(|| {
                            DataFusionError::Execution("date_trunc boundary out of range".into())
                        })?;
                    if matches!(
                        timezone.from_local_datetime(&candidate),
                        chrono::LocalResult::Single(_)
                    ) {
                        high = middle;
                        upper = candidate;
                    } else {
                        low = middle;
                    }
                }
                let resolved = timezone
                    .from_local_datetime(&upper)
                    .single()
                    .ok_or_else(|| {
                        DataFusionError::Execution(
                            "could not resolve date_trunc daylight-saving gap".into(),
                        )
                    })?;
                Ok(resolved.with_timezone(&chrono::Utc))
            }
        },
    }
}

fn parse_fixed_offset(value: &str) -> Option<chrono::FixedOffset> {
    let value = value
        .strip_prefix("UTC")
        .or_else(|| value.strip_prefix("GMT"))
        .unwrap_or(value);
    if value.eq_ignore_ascii_case("Z") || value.is_empty() {
        return chrono::FixedOffset::east_opt(0);
    }
    let (sign, digits) = match value.as_bytes().first().copied()? {
        b'+' => (1, &value[1..]),
        b'-' => (-1, &value[1..]),
        _ => return None,
    };
    let digits = digits.replace(':', "");
    if digits.len() != 2 && digits.len() != 4 {
        return None;
    }
    let hours = digits.get(..2)?.parse::<i32>().ok()?;
    let minutes = if digits.len() == 4 {
        digits.get(2..)?.parse::<i32>().ok()?
    } else {
        0
    };
    if hours > 23 || minutes > 59 {
        return None;
    }
    chrono::FixedOffset::east_opt(sign * (hours * 3600 + minutes * 60))
}

pub(crate) fn udf(
    timestamp_type_ntz: Arc<AtomicBool>,
    session_timezone: Option<String>,
) -> ScalarUDF {
    ScalarUDF::new_from_impl(SparkDateTruncFunction::new(
        timestamp_type_ntz,
        session_timezone,
    ))
}
