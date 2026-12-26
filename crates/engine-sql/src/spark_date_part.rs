//! Spark-compatible `date_part`/`extract` support for TIME and INTERVAL values.

use chrono::{Datelike, NaiveDate, NaiveDateTime, Timelike};
use datafusion::arrow::array::Array;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

const NANOS_PER_SECOND: i128 = 1_000_000_000;
const NANOS_PER_MINUTE: i128 = 60 * NANOS_PER_SECOND;
const NANOS_PER_HOUR: i128 = 60 * NANOS_PER_MINUTE;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct DatePartFunction {
    signature: Signature,
}

impl DatePartFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for DatePartFunction {
    fn name(&self) -> &str {
        "date_part"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        // Spark casts a STRING value (to DATE or TIMESTAMP by field; a
        // TIMESTAMP serves both).
        let types = types
            .iter()
            .enumerate()
            .map(|(index, data_type)| match data_type {
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View if index == 1 => {
                    DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None)
                }
                other => other.clone(),
            })
            .collect::<Vec<_>>();
        validate_types(&types)?;
        Ok(types)
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        validate_types(types)?;
        Ok(DataType::Int32)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        validate_types(&types)?;
        let part = args
            .scalar_arguments
            .first()
            .and_then(Option::as_deref)
            .and_then(string_value);
        let seconds = part.is_some_and(|part| canonical(part) == "second");
        let interval_part = args
            .arg_fields
            .get(1)
            .is_some_and(|field| matches!(field.data_type(), DataType::Interval(_)));
        let small_interval_part = interval_part
            && part.is_some_and(|part| {
                matches!(
                    canonical(part).as_str(),
                    "year" | "month" | "hour" | "minute"
                )
            });
        let null_part = args
            .arg_fields
            .first()
            .is_some_and(|field| field.data_type() == &DataType::Null);
        let output = if null_part {
            // Spark types date_part(NULL, ...) as DOUBLE.
            DataType::Float64
        } else if seconds {
            DataType::Decimal128(8, 6)
        } else if small_interval_part {
            DataType::Int8
        } else {
            DataType::Int32
        };
        Ok(Arc::new(Field::new("date_part", output, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [part_arg, value_arg] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "date_part expects 2 arguments, got {}",
                args.args.len()
            )));
        };
        let part = match part_arg {
            ColumnarValue::Scalar(value) if value.is_null() => {
                return Ok(ColumnarValue::Scalar(ScalarValue::try_from(
                    args.return_field.data_type(),
                )?));
            }
            ColumnarValue::Scalar(value) => string_value(value).ok_or_else(|| {
                DataFusionError::Plan("date_part field must be a string literal".into())
            })?,
            ColumnarValue::Array(array) if array.len() == 1 && array.is_null(0) => {
                return Ok(ColumnarValue::Scalar(ScalarValue::try_from(
                    args.return_field.data_type(),
                )?));
            }
            _ => {
                return Err(DataFusionError::Plan(
                    "date_part field must be a string literal".into(),
                ));
            }
        };
        let seconds = canonical(part) == "second";
        let output_type = args.return_field.data_type().clone();
        let value_is_scalar = matches!(value_arg, ColumnarValue::Scalar(_));
        let rows = args.number_rows.max(usize::from(value_is_scalar));
        let timezone = args
            .config_options
            .execution
            .time_zone
            .as_ref()
            .map(|timezone| timezone.as_str().to_owned())
            .unwrap_or_else(|| "UTC".into());
        let values = value_arg.to_array(rows)?;
        let mut output = Vec::with_capacity(rows);
        for row in 0..rows {
            if values.is_null(row) {
                output.push(if seconds {
                    ScalarValue::Decimal128(None, 8, 6)
                } else {
                    ScalarValue::Int32(None)
                });
                continue;
            }
            let value = ScalarValue::try_from_array(&values, row)?;
            output.push(extract(&part, &value, &timezone)?);
        }
        let array = cast(
            &ScalarValue::iter_to_array(output.into_iter())?,
            &output_type,
        )?;
        if matches!(part_arg, ColumnarValue::Scalar(_)) && value_is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

fn validate_types(types: &[DataType]) -> Result<()> {
    let [part, value] = types else {
        return Err(DataFusionError::Plan(format!(
            "date_part requires 2 arguments, got {}",
            types.len()
        )));
    };
    let string = matches!(
        part,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
    );
    let supported = matches!(
        value,
        DataType::Null
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
            | DataType::Interval(_)
    );
    if !string || !supported {
        return Err(DataFusionError::Plan(format!(
            "date_part expects a string field and temporal value, got {part} and {value}"
        )));
    }
    Ok(())
}

fn string_value(value: &ScalarValue) -> Option<&str> {
    match value {
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => Some(value),
        _ => None,
    }
}

/// Spark's `DatePart.parseExtractField` aliases, lower case.
pub(crate) fn canonical(part: &str) -> String {
    let part = part.to_ascii_lowercase();
    match part.as_str() {
        "y" | "years" | "yr" | "yrs" => "year",
        "qtr" => "quarter",
        "mon" | "mons" | "months" => "month",
        "w" | "weeks" => "week",
        "d" | "days" => "day",
        "dow" => "dayofweek",
        "dow_iso" => "dayofweek_iso",
        "h" | "hours" | "hr" | "hrs" => "hour",
        "m" | "min" | "mins" | "minutes" => "minute",
        "s" | "sec" | "seconds" | "secs" => "second",
        _ => return part,
    }
    .to_owned()
}

fn extract(part: &str, value: &ScalarValue, session_timezone: &str) -> Result<ScalarValue> {
    let part = canonical(part);
    if part == "second" {
        let micros = match value {
            ScalarValue::Time32Second(Some(v)) => (i128::from(*v) % 60) * 1_000_000,
            ScalarValue::Time32Millisecond(Some(v)) => (i128::from(*v) % 60_000) * 1_000,
            ScalarValue::Time64Microsecond(Some(v)) => i128::from(*v % 60_000_000),
            ScalarValue::Time64Nanosecond(Some(v)) => i128::from(*v % 60_000_000_000 / 1_000),
            ScalarValue::IntervalYearMonth(Some(_)) => 0,
            ScalarValue::IntervalDayTime(Some(interval)) => {
                let (_, millis) =
                    datafusion::arrow::datatypes::IntervalDayTimeType::to_parts(*interval);
                i128::from(millis % 60_000) * 1_000
            }
            ScalarValue::IntervalMonthDayNano(Some(interval)) => {
                i128::from(interval.nanoseconds % NANOS_PER_MINUTE as i64 / 1_000)
            }
            _ => {
                let nanos = timestamp_or_time_nanos(value)?;
                ((nanos.rem_euclid(NANOS_PER_MINUTE)) / 1_000).into()
            }
        };
        return Ok(ScalarValue::Decimal128(Some(micros), 8, 6));
    }

    let number = match value {
        ScalarValue::IntervalYearMonth(Some(months)) => match part.as_str() {
            "year" | "years" => months / 12,
            "month" | "months" => months % 12,
            _ => return unsupported_part(&part, value),
        },
        ScalarValue::IntervalDayTime(Some(interval)) => {
            let (days, millis) =
                datafusion::arrow::datatypes::IntervalDayTimeType::to_parts(*interval);
            interval_component(&part, i64::from(days), i128::from(millis) * 1_000_000)?
        }
        ScalarValue::IntervalMonthDayNano(Some(interval)) => {
            if matches!(
                part.as_str(),
                "year" | "years" | "month" | "months" | "quarter" | "quarters"
            ) {
                match part.as_str() {
                    "year" | "years" => interval.months / 12,
                    "month" | "months" => interval.months % 12,
                    _ => interval.months / 3,
                }
            } else {
                interval_component(
                    &part,
                    i64::from(interval.days),
                    i128::from(interval.nanoseconds),
                )?
            }
        }
        _ => {
            let dt = timestamp_or_date(value, session_timezone)?;
            match part.as_str() {
                "year" => dt.year(),
                "yearofweek" => dt.iso_week().year(),
                "quarter" => dt.quarter() as i32,
                "month" => dt.month() as i32,
                "week" => dt.iso_week().week() as i32,
                "day" => dt.day() as i32,
                "dayofweek" => dt.weekday().num_days_from_sunday() as i32 + 1,
                "dayofweek_iso" => dt.weekday().number_from_monday() as i32,
                "doy" => dt.ordinal() as i32,
                "hour" => dt.hour() as i32,
                "minute" => dt.minute() as i32,
                _ => return unsupported_part(&part, value),
            }
        }
    };
    Ok(ScalarValue::Int32(Some(number)))
}

fn interval_component(part: &str, days: i64, nanos: i128) -> Result<i32> {
    let result = match part {
        "day" | "days" => i128::from(days),
        "hour" | "hours" => nanos / NANOS_PER_HOUR,
        "minute" | "minutes" => (nanos / NANOS_PER_MINUTE) % 60,
        "millisecond" | "milliseconds" => nanos / 1_000_000 % 1_000,
        "microsecond" | "microseconds" => nanos / 1_000 % 1_000_000,
        _ => {
            return Err(DataFusionError::Plan(format!(
                "unsupported date_part field {part}"
            )));
        }
    };
    i32::try_from(result)
        .map_err(|_| DataFusionError::Execution("date_part value out of range".into()))
}

fn timestamp_or_time_nanos(value: &ScalarValue) -> Result<i128> {
    Ok(match value {
        ScalarValue::Time32Second(Some(v)) => i128::from(*v) * NANOS_PER_SECOND,
        ScalarValue::Time32Millisecond(Some(v)) => i128::from(*v) * 1_000_000,
        ScalarValue::Time64Microsecond(Some(v)) => i128::from(*v) * 1_000,
        ScalarValue::Time64Nanosecond(Some(v)) => i128::from(*v),
        ScalarValue::TimestampSecond(Some(v), _) => i128::from(*v) * NANOS_PER_SECOND,
        ScalarValue::TimestampMillisecond(Some(v), _) => i128::from(*v) * 1_000_000,
        ScalarValue::TimestampMicrosecond(Some(v), _) => i128::from(*v) * 1_000,
        ScalarValue::TimestampNanosecond(Some(v), _) => i128::from(*v),
        _ => {
            return Err(DataFusionError::Plan(format!(
                "date_part does not support {}",
                value.data_type()
            )));
        }
    })
}

fn timestamp_or_date(value: &ScalarValue, session_timezone: &str) -> Result<NaiveDateTime> {
    match value {
        ScalarValue::Date32(Some(days)) => NaiveDate::from_ymd_opt(1970, 1, 1)
            .and_then(|epoch| epoch.checked_add_signed(chrono::Duration::days(i64::from(*days))))
            .map(|date| date.and_hms_opt(0, 0, 0).unwrap())
            .ok_or_else(|| DataFusionError::Execution("date_part date out of range".into())),
        ScalarValue::Date64(Some(millis)) => naive_from_nanos(i128::from(*millis) * 1_000_000),
        ScalarValue::TimestampSecond(Some(v), timezone) => timestamp_to_local(
            i128::from(*v) * NANOS_PER_SECOND,
            timezone.is_some(),
            session_timezone,
        ),
        ScalarValue::TimestampMillisecond(Some(v), timezone) => timestamp_to_local(
            i128::from(*v) * 1_000_000,
            timezone.is_some(),
            session_timezone,
        ),
        ScalarValue::TimestampMicrosecond(Some(v), timezone) => {
            timestamp_to_local(i128::from(*v) * 1_000, timezone.is_some(), session_timezone)
        }
        ScalarValue::TimestampNanosecond(Some(v), timezone) => {
            timestamp_to_local(i128::from(*v), timezone.is_some(), session_timezone)
        }
        ScalarValue::Time32Second(Some(v)) => naive_from_nanos(i128::from(*v) * NANOS_PER_SECOND),
        ScalarValue::Time32Millisecond(Some(v)) => naive_from_nanos(i128::from(*v) * 1_000_000),
        ScalarValue::Time64Microsecond(Some(v)) => naive_from_nanos(i128::from(*v) * 1_000),
        ScalarValue::Time64Nanosecond(Some(v)) => naive_from_nanos(i128::from(*v)),
        _ => Err(DataFusionError::Plan(format!(
            "date_part does not support {}",
            value.data_type()
        ))),
    }
}

fn timestamp_to_local(
    nanos: i128,
    with_timezone: bool,
    session_timezone: &str,
) -> Result<NaiveDateTime> {
    let utc = naive_from_nanos(nanos)?;
    if !with_timezone {
        return Ok(utc);
    }
    let timestamp = utc.and_utc();
    let timezone = session_timezone.parse::<chrono_tz::Tz>().map_err(|_| {
        DataFusionError::Plan(format!("invalid session time zone {session_timezone}"))
    })?;
    Ok(timestamp.with_timezone(&timezone).naive_local())
}

fn naive_from_nanos(nanos: i128) -> Result<NaiveDateTime> {
    let seconds = i64::try_from(nanos.div_euclid(NANOS_PER_SECOND))
        .map_err(|_| DataFusionError::Execution("date_part timestamp out of range".into()))?;
    let subsec = nanos.rem_euclid(NANOS_PER_SECOND) as u32;
    chrono::DateTime::from_timestamp(seconds, subsec)
        .map(|value| value.naive_utc())
        .ok_or_else(|| DataFusionError::Execution("date_part timestamp out of range".into()))
}

fn unsupported_part<T>(part: &str, value: &ScalarValue) -> Result<T> {
    Err(DataFusionError::Plan(format!(
        "date_part field {part} is not supported for {}",
        value.data_type()
    )))
}
