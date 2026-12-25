//! Spark-compatible `hour`, `minute`, and `second` extraction for temporal and string inputs.

use chrono::Timelike;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, TimestampMicrosecondArray, new_empty_array,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

const NANOS_PER_SECOND: i128 = 1_000_000_000;
const NANOS_PER_DAY: i128 = 86_400 * NANOS_PER_SECOND;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Part {
    Hour,
    Minute,
    Second,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct TimePartFunction {
    part: Part,
    signature: Signature,
}

impl TimePartFunction {
    pub(crate) fn new(name: &str) -> Result<Self> {
        let part = match name {
            "hour" => Part::Hour,
            "minute" => Part::Minute,
            "second" => Part::Second,
            _ => {
                return Err(DataFusionError::Internal(format!(
                    "unknown Spark time-part function {name}"
                )));
            }
        };
        Ok(Self {
            part,
            signature: Signature::any(1, Volatility::Immutable),
        })
    }

    fn name(&self) -> &'static str {
        match self.part {
            Part::Hour => "hour",
            Part::Minute => "minute",
            Part::Second => "second",
        }
    }

    fn result_type(&self, types: &[DataType]) -> Result<DataType> {
        let [data_type] = types else {
            return Err(DataFusionError::Plan(format!(
                "{} requires exactly 1 argument, got {}",
                self.name(),
                types.len()
            )));
        };
        if is_temporal_or_string(data_type) {
            Ok(DataType::Int32)
        } else {
            Err(DataFusionError::Plan(format!(
                "{} expects a date, timestamp, time, or string, got {data_type}",
                self.name()
            )))
        }
    }
}

impl ScalarUDFImpl for TimePartFunction {
    fn name(&self) -> &str {
        self.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        self.result_type(argument_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        self.result_type(&types)?;
        Ok(Arc::new(Field::new(self.name(), DataType::Int32, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [input] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "{} expects one argument, got {}",
                self.name(),
                args.args.len()
            )));
        };
        let input_type = input.data_type();
        self.result_type(&[input_type.clone()])?;
        let scalar_result = matches!(input, ColumnarValue::Scalar(_));
        let rows = if scalar_result {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        if rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&DataType::Int32)));
        }

        let source = input.to_array(rows)?;
        let session_timezone = args
            .config_options
            .execution
            .time_zone
            .as_ref()
            .map(|timezone| timezone.as_str().to_owned())
            .unwrap_or_else(|| "UTC".to_owned());
        let timestamp_array = match input_type {
            DataType::Date32 | DataType::Date64 => Some(cast(
                &source,
                &DataType::Timestamp(TimeUnit::Nanosecond, None),
            )?),
            // Spark casts STRING to TIMESTAMP in the session time zone
            // (`'10:11:12'` is today at that time).
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                let text = cast(&source, &DataType::Utf8)?;
                let text = text.as_string::<i32>();
                let ansi = args.config_options.execution.enable_ansi_mode;
                let micros = text
                    .iter()
                    .map(|value| {
                        let Some(value) = value else {
                            return Ok(None);
                        };
                        match crate::spark_string_datetime_cast::string_to_session_timestamp(
                            value,
                            &session_timezone,
                        ) {
                            None if ansi => Err(crate::spark_string_datetime_cast::cast_invalid(
                                value,
                                &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                            )),
                            micros => Ok(micros),
                        }
                    })
                    .collect::<Result<TimestampMicrosecondArray>>()?;
                Some(Arc::new(micros.with_timezone(session_timezone.as_str())) as ArrayRef)
            }
            _ => None,
        };
        let source = timestamp_array.as_ref().unwrap_or(&source);

        let mut output = Vec::with_capacity(rows);
        for row in 0..rows {
            if source.is_null(row) {
                output.push(None);
                continue;
            }
            let value = ScalarValue::try_from_array(source, row)?;
            let part = extract_part(&value, self.part, &session_timezone)?;
            output.push(Some(part));
        }
        let array =
            ScalarValue::iter_to_array(output.into_iter().map(|value| ScalarValue::Int32(value)))?
                as ArrayRef;
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

fn is_temporal_or_string(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Null
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
            | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond)
            | DataType::Timestamp(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
    )
}

fn extract_part(value: &ScalarValue, part: Part, session_timezone: &str) -> Result<i32> {
    let nanos = match value {
        ScalarValue::Time32Second(Some(value)) => i128::from(*value) * NANOS_PER_SECOND,
        ScalarValue::Time32Millisecond(Some(value)) => i128::from(*value) * 1_000_000,
        ScalarValue::Time64Microsecond(Some(value)) => i128::from(*value) * 1_000,
        ScalarValue::Time64Nanosecond(Some(value)) => i128::from(*value),
        ScalarValue::TimestampSecond(Some(value), timezone) => {
            return timestamp_part(
                i128::from(*value) * NANOS_PER_SECOND,
                timezone.is_some(),
                part,
                session_timezone,
            );
        }
        ScalarValue::TimestampMillisecond(Some(value), timezone) => {
            return timestamp_part(
                i128::from(*value) * 1_000_000,
                timezone.is_some(),
                part,
                session_timezone,
            );
        }
        ScalarValue::TimestampMicrosecond(Some(value), timezone) => {
            return timestamp_part(
                i128::from(*value) * 1_000,
                timezone.is_some(),
                part,
                session_timezone,
            );
        }
        ScalarValue::TimestampNanosecond(Some(value), timezone) => {
            return timestamp_part(
                i128::from(*value),
                timezone.is_some(),
                part,
                session_timezone,
            );
        }
        _ => {
            return Err(DataFusionError::Internal(format!(
                "{} received an unexpected scalar type {value:?}",
                part.name()
            )));
        }
    };
    part.from_second_of_day(nanos.rem_euclid(NANOS_PER_DAY) / NANOS_PER_SECOND)
}

fn timestamp_part(
    nanos: i128,
    has_timezone: bool,
    part: Part,
    session_timezone: &str,
) -> Result<i32> {
    let seconds = nanos.div_euclid(NANOS_PER_SECOND);
    let subsecond = nanos.rem_euclid(NANOS_PER_SECOND) as u32;
    let seconds = i64::try_from(seconds)
        .map_err(|_| DataFusionError::Execution("timestamp part is out of range".into()))?;
    let utc = chrono::DateTime::<chrono::Utc>::from_timestamp(seconds, subsecond)
        .ok_or_else(|| DataFusionError::Execution("timestamp part is out of range".into()))?;

    if !has_timezone {
        return part.from_second_of_day(i128::from(utc.time().num_seconds_from_midnight()));
    }
    let timezone = crate::date_trunc::parse_timezone(session_timezone)?;
    let (local_hour, local_minute, local_second) = match timezone {
        crate::date_trunc::ParsedTimezone::Fixed(offset) => {
            let local = utc.with_timezone(&offset);
            (local.hour(), local.minute(), local.second())
        }
        crate::date_trunc::ParsedTimezone::Iana(zone) => {
            let local = utc.with_timezone(&zone);
            (local.hour(), local.minute(), local.second())
        }
    };
    match part {
        Part::Hour => Ok(local_hour as i32),
        Part::Minute => Ok(local_minute as i32),
        Part::Second => Ok(local_second as i32),
    }
}

impl Part {
    fn name(self) -> &'static str {
        match self {
            Self::Hour => "hour",
            Self::Minute => "minute",
            Self::Second => "second",
        }
    }

    fn from_second_of_day(self, seconds: i128) -> Result<i32> {
        let value = match self {
            Self::Hour => seconds / 3_600,
            Self::Minute => (seconds / 60) % 60,
            Self::Second => seconds % 60,
        };
        i32::try_from(value).map_err(|_| {
            DataFusionError::Execution(format!("{} result is out of range", self.name()))
        })
    }
}
