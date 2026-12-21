//! Spark SQL time-window helpers used by the SQL rewrite layer.

use datafusion::arrow::array::{
    Array, BinaryArray, ListArray, StructArray, TimestampMicrosecondArray, UInt64Array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, TimeUnit};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDFImpl, Signature, TypeSignature, Volatility,
};
use std::sync::Arc;

const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SECOND;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkWindowArrayFunction {
    signature: Signature,
    session_timezone: Option<Arc<str>>,
}

impl SparkWindowArrayFunction {
    pub(crate) fn new(session_timezone: Option<String>) -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Any(2),
                    TypeSignature::Any(3),
                    TypeSignature::Any(4),
                ],
                Volatility::Immutable,
            ),
            session_timezone: session_timezone.map(Arc::<str>::from),
        }
    }

    fn output_type(
        timestamp_type: &DataType,
        session_timezone: Option<Arc<str>>,
    ) -> Result<DataType> {
        let timezone = match timestamp_type {
            DataType::Timestamp(_, timezone) => timezone.clone(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => session_timezone,
            other => {
                return Err(DataFusionError::Plan(format!(
                    "window expects a timestamp or string, got {other}"
                )));
            }
        };
        let timestamp = DataType::Timestamp(TimeUnit::Microsecond, timezone);
        let fields = Fields::from(vec![
            Field::new("start", timestamp.clone(), false),
            Field::new("end", timestamp, false),
        ]);
        Ok(DataType::List(Arc::new(Field::new(
            "item",
            DataType::Struct(fields),
            false,
        ))))
    }
}

impl ScalarUDFImpl for SparkWindowArrayFunction {
    fn name(&self) -> &str {
        "spark_window_array"
    }

    // String times are read in the session time zone, so follow its changes.
    fn with_updated_config(
        &self,
        config: &datafusion::common::config::ConfigOptions,
    ) -> Option<datafusion::logical_expr::ScalarUDF> {
        Some(datafusion::logical_expr::ScalarUDF::new_from_impl(Self::new(
            config.execution.time_zone.as_ref().map(|zone| zone.as_str().to_owned()),
        )))
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        let [timestamp, duration, rest @ ..] = types else {
            return Err(DataFusionError::Plan(
                "window expects 2 to 4 arguments".into(),
            ));
        };
        if !matches!(rest.len(), 0..=2)
            || !is_string_type(duration)
            || rest.iter().any(|data_type| !is_string_type(data_type))
        {
            return Err(DataFusionError::Plan(
                "window durations must be strings".into(),
            ));
        }
        Self::output_type(timestamp, self.session_timezone.clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(&types)?,
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [timestamp, duration, remaining @ ..] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(
                "window expects 2 to 4 arguments".into(),
            ));
        };
        let input_types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        let output_type = self.return_type(&input_types)?;
        let timezone = match &output_type {
            DataType::List(field) => match field.data_type() {
                DataType::Struct(fields) => match fields[0].data_type() {
                    DataType::Timestamp(_, timezone) => timezone.clone(),
                    _ => None,
                },
                _ => None,
            },
            _ => None,
        };
        let scalar = args
            .args
            .iter()
            .all(|argument| matches!(argument, ColumnarValue::Scalar(_)));
        let rows = args.number_rows.max(usize::from(scalar));
        let timestamp_array = timestamp.to_array(rows)?;
        let timestamp_type = DataType::Timestamp(TimeUnit::Microsecond, timezone.clone());
        let timestamp_array = cast(&timestamp_array, &timestamp_type)?;
        let timestamps = timestamp_array
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or_else(|| DataFusionError::Internal("window timestamp cast failed".into()))?;
        let duration_array = duration.to_array(rows)?;
        let slide_array = remaining
            .first()
            .map(|value| value.to_array(rows))
            .transpose()?;
        let start_time_array = remaining
            .get(1)
            .map(|value| value.to_array(rows))
            .transpose()?;

        let mut offsets = Vec::with_capacity(rows + 1);
        let mut starts = Vec::new();
        let mut ends = Vec::new();
        let mut validity = Vec::with_capacity(rows);
        offsets.push(0_i32);
        for row in 0..rows {
            if timestamps.is_null(row) || duration_array.is_null(row) {
                validity.push(false);
                offsets.push(i32::try_from(starts.len()).map_err(|_| {
                    DataFusionError::Execution("window result exceeds List offset limit".into())
                })?);
                continue;
            }
            let width = duration_micros(ScalarValue::try_from_array(&duration_array, row)?)?;
            let slide = if let Some(array) = &slide_array {
                if array.is_null(row) {
                    validity.push(false);
                    offsets.push(i32::try_from(starts.len()).map_err(|_| {
                        DataFusionError::Execution("window result exceeds List offset limit".into())
                    })?);
                    continue;
                }
                duration_micros(ScalarValue::try_from_array(array, row)?)?
            } else {
                width
            };
            let offset = if let Some(array) = &start_time_array {
                if array.is_null(row) {
                    validity.push(false);
                    offsets.push(i32::try_from(starts.len()).map_err(|_| {
                        DataFusionError::Execution("window result exceeds List offset limit".into())
                    })?);
                    continue;
                }
                duration_micros(ScalarValue::try_from_array(array, row)?)?
            } else {
                0
            };
            let timestamp = timestamps.value(row);
            let latest = timestamp
                .checked_sub(offset)
                .ok_or_else(|| DataFusionError::Execution("window timestamp overflow".into()))?
                .div_euclid(slide)
                .checked_mul(slide)
                .and_then(|value| value.checked_add(offset))
                .ok_or_else(|| DataFusionError::Execution("window timestamp overflow".into()))?;
            let count = width
                .checked_add(slide - 1)
                .ok_or_else(|| DataFusionError::Execution("window duration overflow".into()))?
                .div_euclid(slide);
            let mut row_windows = Vec::new();
            for index in 0..count {
                let start = latest
                    .checked_sub(index.checked_mul(slide).ok_or_else(|| {
                        DataFusionError::Execution("window duration overflow".into())
                    })?)
                    .ok_or_else(|| {
                        DataFusionError::Execution("window timestamp overflow".into())
                    })?;
                let end = start.checked_add(width).ok_or_else(|| {
                    DataFusionError::Execution("window timestamp overflow".into())
                })?;
                if timestamp >= start && timestamp < end {
                    row_windows.push((start, end));
                }
            }
            row_windows.reverse();
            for (start, end) in row_windows {
                starts.push(Some(start));
                ends.push(Some(end));
            }
            validity.push(true);
            offsets.push(i32::try_from(starts.len()).map_err(|_| {
                DataFusionError::Execution("window result exceeds List offset limit".into())
            })?);
        }

        let fields = match &output_type {
            DataType::List(list_field) => match list_field.data_type() {
                DataType::Struct(fields) => fields.clone(),
                _ => unreachable!(),
            },
            _ => unreachable!(),
        };
        let start_array =
            Arc::new(TimestampMicrosecondArray::from(starts).with_timezone_opt(timezone.clone()));
        let end_array = Arc::new(TimestampMicrosecondArray::from(ends).with_timezone_opt(timezone));
        let struct_array = Arc::new(StructArray::try_new(
            fields.clone(),
            vec![start_array, end_array],
            None,
        )?);
        let list_field = Arc::new(Field::new("item", DataType::Struct(fields), false));
        let list = ListArray::try_new(
            list_field,
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            struct_array,
            Some(NullBuffer::from(validity)),
        )?;
        let array = Arc::new(list);
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                array.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct WindowTimeFunction {
    signature: Signature,
}

impl WindowTimeFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for WindowTimeFunction {
    fn name(&self) -> &str {
        "window_time"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        let [DataType::Struct(fields)] = types else {
            return Err(DataFusionError::Plan(
                "window_time expects a window struct".into(),
            ));
        };
        let end = fields
            .iter()
            .find(|field| field.name() == "end")
            .ok_or_else(|| DataFusionError::Plan("window_time requires an end field".into()))?;
        match end.data_type() {
            DataType::Timestamp(unit, timezone) => {
                Ok(DataType::Timestamp(unit.clone(), timezone.clone()))
            }
            other => Err(DataFusionError::Plan(format!(
                "window_time requires timestamp boundaries, got {other}"
            ))),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(&types)?,
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [input] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(
                "window_time expects one window struct".into(),
            ));
        };
        let data_type = input.data_type();
        let output_type = self.return_type(std::slice::from_ref(&data_type))?;
        let scalar = matches!(input, ColumnarValue::Scalar(_));
        let rows = args.number_rows.max(usize::from(scalar));
        let array = input.to_array(rows)?;
        let struct_array = array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| DataFusionError::Execution("window_time expects a struct".into()))?;
        let end_index = struct_array
            .fields()
            .iter()
            .position(|field| field.name() == "end")
            .ok_or_else(|| DataFusionError::Execution("window_time requires end".into()))?;
        let ends = cast(struct_array.column(end_index), &output_type)?;
        let mut output = Vec::with_capacity(rows);
        for row in 0..rows {
            if struct_array.is_null(row) || ends.is_null(row) {
                output.push(ScalarValue::try_new_null(&output_type)?);
            } else {
                let value = ScalarValue::try_from_array(&ends, row)?;
                output.push(subtract_one_microsecond(value)?);
            }
        }
        let result = ScalarValue::iter_to_array(output.into_iter())?;
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

fn subtract_one_microsecond(value: ScalarValue) -> Result<ScalarValue> {
    match value {
        ScalarValue::TimestampSecond(Some(value), timezone) => {
            Ok(ScalarValue::TimestampSecond(value.checked_sub(1), timezone))
        }
        ScalarValue::TimestampMillisecond(Some(value), timezone) => Ok(
            ScalarValue::TimestampMillisecond(value.checked_sub(1), timezone),
        ),
        ScalarValue::TimestampMicrosecond(Some(value), timezone) => Ok(
            ScalarValue::TimestampMicrosecond(value.checked_sub(1), timezone),
        ),
        ScalarValue::TimestampNanosecond(Some(value), timezone) => Ok(
            ScalarValue::TimestampNanosecond(value.checked_sub(1_000), timezone),
        ),
        other => Err(DataFusionError::Execution(format!(
            "window_time received invalid end value {other:?}"
        ))),
    }
}

fn is_string_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
    )
}

fn duration_micros(value: ScalarValue) -> Result<i64> {
    let text = match value {
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => value,
        other => {
            return Err(DataFusionError::Execution(format!(
                "window duration must be a string, got {other:?}"
            )));
        }
    };
    let mut parts = text.split_whitespace();
    let value = parts
        .next()
        .and_then(|part| part.parse::<i64>().ok())
        .ok_or_else(|| DataFusionError::Execution(format!("invalid window duration {text:?}")))?;
    let unit = parts.next().unwrap_or("microseconds").to_ascii_lowercase();
    let multiplier = match unit.as_str() {
        "day" | "days" | "d" => MICROS_PER_DAY,
        "hour" | "hours" | "h" => 3_600 * MICROS_PER_SECOND,
        "minute" | "minutes" | "min" | "mins" => 60 * MICROS_PER_SECOND,
        "second" | "seconds" | "sec" | "secs" | "s" => MICROS_PER_SECOND,
        "millisecond" | "milliseconds" | "ms" => 1_000,
        "microsecond" | "microseconds" | "us" | "µs" => 1,
        "nanosecond" | "nanoseconds" | "ns" => 0,
        _ => {
            return Err(DataFusionError::Execution(format!(
                "unsupported window duration unit {unit:?}"
            )));
        }
    };
    let micros = value
        .checked_mul(multiplier)
        .ok_or_else(|| DataFusionError::Execution("window duration overflow".into()))?;
    if micros <= 0 {
        return Err(DataFusionError::Execution(
            "window duration must be positive".into(),
        ));
    }
    Ok(micros)
}

/// Aggregate Spark session windows as a list so the SQL rewrite can expand
/// merged sessions with `UNNEST` after grouping by the ordinary keys.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkSessionWindowArrayFunction {
    signature: Signature,
    session_timezone: Option<Arc<str>>,
}

impl SparkSessionWindowArrayFunction {
    pub(crate) fn new(session_timezone: Option<String>) -> Self {
        Self {
            signature: Signature::one_of(vec![TypeSignature::Any(2)], Volatility::Immutable),
            session_timezone: session_timezone.map(Arc::<str>::from),
        }
    }

    fn result_type(
        timestamp_type: &DataType,
        session_timezone: Option<Arc<str>>,
    ) -> Result<DataType> {
        let timezone = match timestamp_type {
            DataType::Timestamp(_, timezone) => timezone.clone(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {
                session_timezone
            }
            other => {
                return Err(DataFusionError::Plan(format!(
                    "session_window expects a timestamp or string, got {other}"
                )));
            }
        };
        let timestamp = DataType::Timestamp(TimeUnit::Microsecond, timezone);
        let fields = Fields::from(vec![
            Field::new("start", timestamp.clone(), false),
            Field::new("end", timestamp, false),
            Field::new("count", DataType::UInt64, false),
        ]);
        Ok(DataType::List(Arc::new(Field::new(
            "item",
            DataType::Struct(fields),
            false,
        ))))
    }
}

impl AggregateUDFImpl for SparkSessionWindowArrayFunction {
    fn name(&self) -> &str {
        "spark_session_window_array"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let [timestamp, gap] = args else {
            return Err(DataFusionError::Plan(
                "session_window expects a timestamp and gap duration".into(),
            ));
        };
        if !is_string_type(gap) {
            return Err(DataFusionError::Plan(
                "session_window gap duration must be a string".into(),
            ));
        }
        Self::result_type(timestamp, self.session_timezone.clone())
    }

    fn return_field(&self, fields: &[FieldRef]) -> Result<FieldRef> {
        let types = fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(&types)?,
            true,
        )))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format!("{}_events", args.name),
            DataType::Binary,
            false,
        ))])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let result_type = self.return_type(
            &args
                .expr_fields
                .iter()
                .map(|field| field.data_type().clone())
                .collect::<Vec<_>>(),
        )?;
        let timezone = match &result_type {
            DataType::List(field) => match field.data_type() {
                DataType::Struct(fields) => match fields[0].data_type() {
                    DataType::Timestamp(_, timezone) => timezone.clone(),
                    _ => None,
                },
                _ => None,
            },
            _ => None,
        };
        Ok(Box::new(SessionWindowAccumulator {
            result_type,
            timezone,
            events: Vec::new(),
        }))
    }
}

#[derive(Debug)]
struct SessionWindowAccumulator {
    result_type: DataType,
    timezone: Option<Arc<str>>,
    events: Vec<(i64, i64)>,
}

impl SessionWindowAccumulator {
    fn sessions(&self) -> Vec<(i64, i64, u64)> {
        let mut events = self.events.clone();
        events.sort_unstable_by_key(|(start, end)| (*start, *end));
        let mut sessions: Vec<(i64, i64, u64)> = Vec::new();
        for (start, end) in events {
            if let Some(last) = sessions.last_mut() {
                if start <= last.1 {
                    last.1 = last.1.max(end);
                    last.2 += 1;
                    continue;
                }
            }
            sessions.push((start, end, 1));
        }
        sessions
    }

    fn state_value(&self) -> ScalarValue {
        let mut bytes = Vec::with_capacity(self.events.len() * 16);
        for (start, end) in &self.events {
            bytes.extend_from_slice(&start.to_le_bytes());
            bytes.extend_from_slice(&end.to_le_bytes());
        }
        ScalarValue::Binary(Some(bytes))
    }

    fn list_value(&self, sessions: &[(i64, i64, u64)]) -> Result<ScalarValue> {
        let fields = match &self.result_type {
            DataType::List(field) => match field.data_type() {
                DataType::Struct(fields) => fields.clone(),
                _ => {
                    return Err(DataFusionError::Internal(
                        "session window result is not a struct list".into(),
                    ));
                }
            },
            _ => {
                return Err(DataFusionError::Internal(
                    "session window result is not a list".into(),
                ));
            }
        };
        let starts = Arc::new(
            TimestampMicrosecondArray::from(
                sessions
                    .iter()
                    .map(|value| Some(value.0))
                    .collect::<Vec<_>>(),
            )
            .with_timezone_opt(self.timezone.clone()),
        );
        let ends = Arc::new(
            TimestampMicrosecondArray::from(
                sessions
                    .iter()
                    .map(|value| Some(value.1))
                    .collect::<Vec<_>>(),
            )
            .with_timezone_opt(self.timezone.clone()),
        );
        let counts = Arc::new(UInt64Array::from(
            sessions
                .iter()
                .map(|value| Some(value.2))
                .collect::<Vec<_>>(),
        ));
        let structure = Arc::new(StructArray::try_new(
            fields.clone(),
            vec![starts, ends, counts],
            None,
        )?);
        let list = ListArray::try_new(
            Arc::new(Field::new("item", DataType::Struct(fields), false)),
            OffsetBuffer::new(ScalarBuffer::from(vec![
                0_i32,
                i32::try_from(sessions.len())
                    .map_err(|_| DataFusionError::Execution("too many session windows".into()))?,
            ])),
            structure,
            None,
        )?;
        ScalarValue::try_from_array(&list, 0)
    }
}

impl Accumulator for SessionWindowAccumulator {
    fn update_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let [timestamps, gaps] = arrays else {
            return Err(DataFusionError::Internal(
                "session window accumulator expects timestamp and gap arrays".into(),
            ));
        };
        let timestamp_type = DataType::Timestamp(TimeUnit::Microsecond, self.timezone.clone());
        let timestamps = cast(timestamps, &timestamp_type)?;
        let timestamps = timestamps
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or_else(|| DataFusionError::Internal("session timestamp cast failed".into()))?;
        for row in 0..timestamps.len() {
            if timestamps.is_null(row) || gaps.is_null(row) {
                continue;
            }
            let gap = duration_micros(ScalarValue::try_from_array(gaps, row)?)?;
            let start = timestamps.value(row);
            let end = start.checked_add(gap).ok_or_else(|| {
                DataFusionError::Execution("session window boundary overflow".into())
            })?;
            self.events.push((start, end));
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.list_value(&self.sessions())
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.events.capacity() * std::mem::size_of::<(i64, i64)>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.state_value()])
    }

    fn merge_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let [states] = arrays else {
            return Err(DataFusionError::Internal(
                "session window merge expects one state array".into(),
            ));
        };
        let states = states
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("session window state is not binary".into())
            })?;
        for row in 0..states.len() {
            if states.is_null(row) {
                continue;
            }
            let bytes = states.value(row);
            if bytes.len() % 16 != 0 {
                return Err(DataFusionError::Internal(
                    "invalid session window state".into(),
                ));
            }
            for event in bytes.chunks_exact(16) {
                let start = i64::from_le_bytes(event[..8].try_into().expect("8-byte chunk"));
                let end = i64::from_le_bytes(event[8..].try_into().expect("8-byte chunk"));
                self.events.push((start, end));
            }
        }
        Ok(())
    }
}
