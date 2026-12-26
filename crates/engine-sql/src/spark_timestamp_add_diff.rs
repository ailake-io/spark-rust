//! Spark `timestampadd` / `timestampdiff` and the `product` aggregate.
//!
//! `timestampadd(unit, quantity, timestamp)` adds whole calendar/time units
//! (month/year addition clamps to the end of shorter months, as in Java).
//! `timestampdiff(unit, start, end)` returns complete units between the two
//! timestamps as BIGINT (29 Feb 2020 -> 28 Feb 2021 is 0 complete years).
//! `product` multiplies all non-null values as DOUBLE, NULL when empty.

use std::sync::Arc;

use chrono::{Datelike, Months, NaiveDateTime, Offset, TimeDelta, TimeZone};
use chrono_tz::Tz;
use datafusion::arrow::array::{ArrayRef, BooleanArray, Float64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDFImpl, Signature, Volatility,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unit {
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
    Nanosecond,
}

fn parse_unit(value: &str) -> Result<Unit> {
    let normalized = value.trim().trim_end_matches('S').to_ascii_uppercase();
    match normalized.as_str() {
        "YEAR" => Ok(Unit::Year),
        "QUARTER" => Ok(Unit::Quarter),
        "MONTH" => Ok(Unit::Month),
        "WEEK" => Ok(Unit::Week),
        "DAY" => Ok(Unit::Day),
        "HOUR" => Ok(Unit::Hour),
        "MINUTE" => Ok(Unit::Minute),
        "SECOND" => Ok(Unit::Second),
        "MILLISECOND" => Ok(Unit::Millisecond),
        "MICROSECOND" => Ok(Unit::Microsecond),
        "NANOSECOND" => Ok(Unit::Nanosecond),
        _ => Err(DataFusionError::Execution(format!(
            "timestampadd/diff unsupported unit: {value}"
        ))),
    }
}

fn unit_arg(args: &[ColumnarValue], row: usize) -> Result<Option<Unit>> {
    let value = match &args[0] {
        ColumnarValue::Scalar(scalar) => scalar.clone(),
        ColumnarValue::Array(array) => ScalarValue::try_from_array(array, row)?,
    };
    match value {
        ScalarValue::Utf8(Some(text))
        | ScalarValue::LargeUtf8(Some(text))
        | ScalarValue::Utf8View(Some(text)) => Ok(Some(parse_unit(&text)?)),
        value if value.is_null() => Ok(None),
        other => Err(DataFusionError::Execution(format!(
            "timestampadd/diff unit must be a string, got {}",
            other.data_type()
        ))),
    }
}

fn scalar_at(args: &[ColumnarValue], index: usize, row: usize) -> Result<ScalarValue> {
    match &args[index] {
        ColumnarValue::Scalar(scalar) => Ok(scalar.clone()),
        ColumnarValue::Array(array) => ScalarValue::try_from_array(array, row),
    }
}

/// (local naive wall time, timezone name if LTZ)
fn scalar_to_local(value: &ScalarValue) -> Result<Option<(NaiveDateTime, Option<String>)>> {
    use chrono::DateTime;
    let (raw, unit, timezone) = match value {
        ScalarValue::TimestampSecond(Some(raw), tz) => (*raw, TimeUnit::Second, tz.clone()),
        ScalarValue::TimestampMillisecond(Some(raw), tz) => {
            (*raw, TimeUnit::Millisecond, tz.clone())
        }
        ScalarValue::TimestampMicrosecond(Some(raw), tz) => {
            (*raw, TimeUnit::Microsecond, tz.clone())
        }
        ScalarValue::TimestampNanosecond(Some(raw), tz) => (*raw, TimeUnit::Nanosecond, tz.clone()),
        ScalarValue::TimestampSecond(None, _)
        | ScalarValue::TimestampMillisecond(None, _)
        | ScalarValue::TimestampMicrosecond(None, _)
        | ScalarValue::TimestampNanosecond(None, _)
        | ScalarValue::Null => return Ok(None),
        ScalarValue::Date32(Some(days)) => {
            let date = chrono::NaiveDate::from_num_days_from_ce_opt(days + 719_163)
                .ok_or_else(|| DataFusionError::Execution("date out of range".to_string()))?;
            return Ok(Some((
                date.and_hms_opt(0, 0, 0).expect("midnight is valid"),
                None,
            )));
        }
        ScalarValue::Date32(None) => return Ok(None),
        other => {
            return Err(DataFusionError::Execution(format!(
                "expected timestamp or date, got {}",
                other.data_type()
            )));
        }
    };
    let naive_utc = match unit {
        TimeUnit::Second => DateTime::from_timestamp(raw, 0),
        TimeUnit::Millisecond => DateTime::from_timestamp_millis(raw),
        TimeUnit::Microsecond => DateTime::from_timestamp_micros(raw),
        TimeUnit::Nanosecond => Some(DateTime::from_timestamp_nanos(raw)),
    }
    .ok_or_else(|| DataFusionError::Execution("timestamp out of range".to_string()))?
    .naive_utc();
    let local = match &timezone {
        Some(timezone_name) => {
            let tz: Tz = timezone_name.parse().map_err(|_| {
                DataFusionError::Execution(format!("invalid timezone: {timezone_name}"))
            })?;
            let utc_dt = DateTime::<chrono::Utc>::from_naive_utc_and_offset(naive_utc, chrono::Utc);
            utc_dt.with_timezone(&tz).naive_local()
        }
        None => naive_utc,
    };
    Ok(Some((local, timezone.map(|tz| tz.to_string()))))
}

fn local_to_scalar(
    local: NaiveDateTime,
    timezone: &Option<String>,
    output_type: &DataType,
) -> Result<ScalarValue> {
    let instant_micros = match timezone {
        Some(timezone_name) => {
            let tz: Tz = timezone_name.parse().map_err(|_| {
                DataFusionError::Execution(format!("invalid timezone: {timezone_name}"))
            })?;
            let resolved = match tz.from_local_datetime(&local) {
                chrono::LocalResult::Single(dt) => dt,
                chrono::LocalResult::Ambiguous(earlier, _) => earlier,
                chrono::LocalResult::None => {
                    let before = tz
                        .from_local_datetime(&(local - TimeDelta::days(1)))
                        .earliest()
                        .ok_or_else(|| {
                            DataFusionError::Execution("could not resolve DST gap".to_string())
                        })?;
                    let after = tz
                        .from_local_datetime(&(local + TimeDelta::days(1)))
                        .earliest()
                        .ok_or_else(|| {
                            DataFusionError::Execution("could not resolve DST gap".to_string())
                        })?;
                    let gap = after.offset().fix().local_minus_utc()
                        - before.offset().fix().local_minus_utc();
                    let shifted = local + TimeDelta::seconds(i64::from(gap));
                    match tz.from_local_datetime(&shifted) {
                        chrono::LocalResult::Single(dt) => dt,
                        chrono::LocalResult::Ambiguous(earlier, _) => earlier,
                        chrono::LocalResult::None => {
                            return Err(DataFusionError::Execution(
                                "could not resolve DST gap".to_string(),
                            ));
                        }
                    }
                }
            };
            resolved.timestamp_micros()
        }
        None => local.and_utc().timestamp_micros(),
    };
    Ok(match output_type {
        DataType::Timestamp(TimeUnit::Second, tz) => {
            ScalarValue::TimestampSecond(Some(instant_micros.div_euclid(1_000_000)), tz.clone())
        }
        DataType::Timestamp(TimeUnit::Millisecond, tz) => {
            ScalarValue::TimestampMillisecond(Some(instant_micros.div_euclid(1_000)), tz.clone())
        }
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
            ScalarValue::TimestampNanosecond(Some(instant_micros.saturating_mul(1_000)), tz.clone())
        }
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            ScalarValue::TimestampMicrosecond(Some(instant_micros), tz.clone())
        }
        _ => ScalarValue::TimestampMicrosecond(Some(instant_micros), None),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct TimestampAddFunction {
    signature: Signature,
    aliases: Vec<String>,
    /// The session time zone: a DATE or STRING is Spark's TIMESTAMP in it.
    time_zone: Option<Arc<str>>,
}

impl TimestampAddFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            aliases: vec!["timestamp_add".to_string()],
            time_zone: None,
        }
    }
}

impl ScalarUDFImpl for TimestampAddFunction {
    fn name(&self) -> &str {
        "timestampadd"
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn with_updated_config(
        &self,
        config: &datafusion::config::ConfigOptions,
    ) -> Option<datafusion::logical_expr::ScalarUDF> {
        Some(datafusion::logical_expr::ScalarUDF::new_from_impl(Self {
            time_zone: config.execution.time_zone.as_ref().map(|zone| Arc::from(zone.as_str())),
            ..Self::new()
        }))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 3 {
            return Err(DataFusionError::Plan(
                "timestampadd expects three arguments".into(),
            ));
        }
        // Spark casts a STRING to TIMESTAMP.
        let value = match &arg_types[2] {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                DataType::Timestamp(TimeUnit::Microsecond, self.time_zone.clone())
            }
            other => other.clone(),
        };
        Ok(vec![DataType::Utf8, DataType::Int64, value])
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if arg_types.len() != 3 {
            return Err(DataFusionError::Plan(
                "timestampadd expects three arguments".into(),
            ));
        }
        Ok(match &arg_types[2] {
            DataType::Timestamp(unit, tz) => DataType::Timestamp(unit.clone(), tz.clone()),
            DataType::Date32 | DataType::Date64 => {
                DataType::Timestamp(TimeUnit::Microsecond, self.time_zone.clone())
            }
            other => {
                return Err(DataFusionError::Plan(format!(
                    "timestampadd expects a timestamp or date, got {other}"
                )));
            }
        })
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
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
        if args.args.len() != 3 {
            return Err(DataFusionError::Execution(
                "timestampadd expects three arguments".into(),
            ));
        }
        let output_type = args.return_type().clone();
        let all_scalar = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let rows = if all_scalar {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let mut output = Vec::with_capacity(rows);
        for row in 0..rows {
            let Some(unit) = unit_arg(&args.args, row)? else {
                output.push(ScalarValue::try_from(&output_type)?);
                continue;
            };
            let quantity = scalar_at(&args.args, 1, row)?;
            let timestamp = scalar_at(&args.args, 2, row)?;
            if quantity.is_null() || timestamp.is_null() {
                output.push(ScalarValue::try_from(&output_type)?);
                continue;
            }
            let quantity = cast(&quantity.to_array()?, &DataType::Int64)?
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .ok_or_else(|| {
                    DataFusionError::Execution("timestampadd quantity must be an integer".into())
                })?
                .value(0);
            let Some((local, timezone)) = scalar_to_local(&timestamp)? else {
                output.push(ScalarValue::try_from(&output_type)?);
                continue;
            };
            // A DATE's midnight is in the session zone.
            let timezone = timezone.or_else(|| match &output_type {
                DataType::Timestamp(_, Some(zone)) => Some(zone.to_string()),
                _ => None,
            });
            let shifted = add_unit(local, unit, quantity)?;
            output.push(local_to_scalar(shifted, &timezone, &output_type)?);
        }
        let array = ScalarValue::iter_to_array(output.into_iter())?;
        if all_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

fn add_unit(local: NaiveDateTime, unit: Unit, quantity: i64) -> Result<NaiveDateTime> {
    let overflow = || DataFusionError::Execution("timestampadd overflow".to_string());
    let shifted = match unit {
        Unit::Year | Unit::Quarter | Unit::Month => {
            let months = match unit {
                Unit::Year => quantity.checked_mul(12).ok_or_else(overflow)?,
                Unit::Quarter => quantity.checked_mul(3).ok_or_else(overflow)?,
                _ => quantity,
            };
            if months >= 0 {
                local
                    .checked_add_months(Months::new(u32::try_from(months).map_err(|_| overflow())?))
            } else {
                local.checked_sub_months(Months::new(
                    u32::try_from(months.checked_neg().ok_or_else(overflow)?)
                        .map_err(|_| overflow())?,
                ))
            }
        }
        Unit::Week => {
            local.checked_add_signed(TimeDelta::try_weeks(quantity).ok_or_else(|| overflow())?)
        }
        Unit::Day => {
            local.checked_add_signed(TimeDelta::try_days(quantity).ok_or_else(|| overflow())?)
        }
        Unit::Hour => {
            local.checked_add_signed(TimeDelta::try_hours(quantity).ok_or_else(|| overflow())?)
        }
        Unit::Minute => {
            local.checked_add_signed(TimeDelta::try_minutes(quantity).ok_or_else(|| overflow())?)
        }
        Unit::Second => local.checked_add_signed(TimeDelta::seconds(quantity)),
        Unit::Millisecond => local
            .checked_add_signed(TimeDelta::try_milliseconds(quantity).ok_or_else(|| overflow())?),
        Unit::Microsecond => local.checked_add_signed(TimeDelta::microseconds(quantity)),
        Unit::Nanosecond => local.checked_add_signed(TimeDelta::nanoseconds(quantity)),
    };
    shifted.ok_or_else(overflow)
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct TimestampDiffFunction {
    signature: Signature,
    aliases: Vec<String>,
}

impl TimestampDiffFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            aliases: vec!["timestamp_diff".to_string()],
        }
    }
}

impl ScalarUDFImpl for TimestampDiffFunction {
    fn name(&self) -> &str {
        "timestampdiff"
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 3 {
            return Err(DataFusionError::Plan(
                "timestampdiff expects three arguments".into(),
            ));
        }
        Ok(vec![
            DataType::Utf8,
            arg_types[1].clone(),
            arg_types[2].clone(),
        ])
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if arg_types.len() != 3 {
            return Err(DataFusionError::Plan(
                "timestampdiff expects three arguments".into(),
            ));
        }
        Ok(DataType::Int64)
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Int64, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 3 {
            return Err(DataFusionError::Execution(
                "timestampdiff expects three arguments".into(),
            ));
        }
        let all_scalar = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let rows = if all_scalar {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let mut output = Vec::with_capacity(rows);
        for row in 0..rows {
            let Some(unit) = unit_arg(&args.args, row)? else {
                output.push(ScalarValue::Int64(None));
                continue;
            };
            let start = scalar_at(&args.args, 1, row)?;
            let end = scalar_at(&args.args, 2, row)?;
            if start.is_null() || end.is_null() {
                output.push(ScalarValue::Int64(None));
                continue;
            }
            let (start_local, _) = scalar_to_local(&start)?.expect("non-null timestamp");
            let (end_local, _) = scalar_to_local(&end)?.expect("non-null timestamp");
            output.push(ScalarValue::Int64(Some(diff_units(
                start_local,
                end_local,
                unit,
            ))));
        }
        let array = ScalarValue::iter_to_array(output.into_iter())?;
        if all_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

fn diff_units(start: NaiveDateTime, end: NaiveDateTime, unit: Unit) -> i64 {
    let duration = end.signed_duration_since(start);
    match unit {
        Unit::Nanosecond => duration
            .num_nanoseconds()
            .unwrap_or(if duration.num_seconds() >= 0 {
                i64::MAX
            } else {
                i64::MIN
            }),
        Unit::Microsecond => duration.num_microseconds().unwrap_or(i64::MAX),
        Unit::Millisecond => duration.num_milliseconds(),
        Unit::Second => duration.num_seconds(),
        Unit::Minute => duration.num_minutes(),
        Unit::Hour => duration.num_hours(),
        Unit::Day | Unit::Week => {
            let mut days = (end.date() - start.date()).num_days();
            if days > 0 && end.time() < start.time() {
                days -= 1;
            } else if days < 0 && end.time() > start.time() {
                days += 1;
            }
            if unit == Unit::Day { days } else { days / 7 }
        }
        Unit::Month | Unit::Quarter | Unit::Year => {
            let mut months = (end.year() - start.year()) as i64 * 12
                + (end.month() as i64 - start.month() as i64);
            if months > 0
                && (end.day() < start.day()
                    || (end.day() == start.day() && end.time() < start.time()))
            {
                months -= 1;
            } else if months < 0
                && (end.day() > start.day()
                    || (end.day() == start.day() && end.time() > start.time()))
            {
                months += 1;
            }
            match unit {
                Unit::Month => months,
                Unit::Quarter => months / 3,
                _ => months / 12,
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkProductFunction {
    signature: Signature,
}

impl SparkProductFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for SparkProductFunction {
    // Spark SQL has no `product`: only the DataFrame API's `F.product`.
    fn name(&self) -> &str {
        "spark_product"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 1 {
            return Err(DataFusionError::Plan("product expects one argument".into()));
        }
        Ok(vec![DataType::Float64])
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![
            Arc::new(Field::new(
                format!("{}[product]", args.name),
                DataType::Float64,
                false,
            )),
            Arc::new(Field::new(
                format!("{}[seen]", args.name),
                DataType::Boolean,
                false,
            )),
        ])
    }

    fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(ProductAccumulator {
            product: 1.0,
            seen: false,
        }))
    }
}

#[derive(Debug)]
struct ProductAccumulator {
    product: f64,
    seen: bool,
}

impl Accumulator for ProductAccumulator {
    fn update_batch(&mut self, arrays: &[ArrayRef]) -> Result<()> {
        let values = cast(&arrays[0], &DataType::Float64)?;
        let floats = values
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                DataFusionError::Internal("product cast did not produce Float64".into())
            })?;
        for value in floats.iter().flatten() {
            self.product *= value;
            self.seen = true;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(if self.seen {
            ScalarValue::Float64(Some(self.product))
        } else {
            ScalarValue::Float64(None)
        })
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::Float64(Some(self.product)),
            ScalarValue::Boolean(Some(self.seen)),
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let products = states[0]
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| DataFusionError::Internal("product state was not Float64".into()))?;
        let seens = states[1]
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| DataFusionError::Internal("product state was not Boolean".into()))?;
        for row in 0..products.len() {
            if seens.value(row) {
                if self.seen {
                    self.product *= products.value(row);
                } else {
                    self.product = products.value(row);
                    self.seen = true;
                }
            }
        }
        Ok(())
    }
}
