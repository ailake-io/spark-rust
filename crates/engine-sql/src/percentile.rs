//! Exact Spark-compatible `percentile(value, percentage[, frequency])` aggregate.
//!
//! The accumulator keeps a weighted value histogram, so a frequency argument
//! does not require expanding repeated values in memory. Numeric inputs and
//! scalar or ARRAY percentage literals are supported; result values follow
//! Spark's DOUBLE / ARRAY<DOUBLE> contract; ANSI interval inputs keep their
//! interval type. TIME values are not supported. Each group's distinct values
//! are capped at one million to bound local memory. Approximate percentile aliases
//! are separate functions and remain unimplemented here.

use std::collections::HashMap;
use std::mem::size_of_val;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ListArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, IntervalUnit};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, Signature, TypeSignature, Volatility,
};

const MAX_DISTINCT_VALUES: usize = 1_000_000;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkPercentileFunction {
    signature: Signature,
}

impl SparkPercentileFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(2), TypeSignature::Any(3)],
                Volatility::Immutable,
            ),
        }
    }
}

impl AggregateUDFImpl for SparkPercentileFunction {
    fn name(&self) -> &str {
        "percentile"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let (value_type, percentage_type) = match args {
            [value_type, percentage_type] => (value_type, percentage_type),
            [value_type, percentage_type, frequency_type] => {
                if !is_integral_type(frequency_type) {
                    return Err(DataFusionError::Plan(format!(
                        "percentile frequency must be an integral value, got {frequency_type}"
                    )));
                }
                (value_type, percentage_type)
            }
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "percentile expects two or three arguments, got {}",
                    args.len()
                )));
            }
        };
        if !is_numeric_type(value_type) && !is_interval_type(value_type) {
            return Err(DataFusionError::Plan(format!(
                "percentile requires a numeric or ANSI interval value, got {value_type}"
            )));
        }
        // Spark keeps the interval type for interval inputs and returns DOUBLE otherwise.
        let item_type = if is_interval_type(value_type) {
            value_type.clone()
        } else {
            DataType::Float64
        };
        match percentage_type {
            DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _) => Ok(item_type),
            DataType::List(field) if is_numeric_type(field.data_type()) => Ok(DataType::List(
                Arc::new(Field::new("item", item_type, false)),
            )),
            other => Err(DataFusionError::Plan(format!(
                "percentile percentage must be numeric or an array of numeric values, got {other}"
            ))),
        }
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
        let value_type = args
            .input_fields
            .first()
            .ok_or_else(|| DataFusionError::Plan("percentile requires a value argument".into()))?
            .data_type()
            .clone();
        let value_field = Arc::new(Field::new("item", value_type, false));
        let count_field = Arc::new(Field::new("item", DataType::UInt64, false));
        // The percentage argument is widened to Float64 when it is captured in
        // the accumulator state, independent of the input value type.
        let percentage_field = Arc::new(Field::new("item", DataType::Float64, false));
        Ok(vec![
            Arc::new(Field::new(
                format!("{}_values", args.name),
                DataType::List(Arc::clone(&value_field)),
                false,
            )),
            Arc::new(Field::new(
                format!("{}_counts", args.name),
                DataType::List(count_field),
                false,
            )),
            Arc::new(Field::new(
                format!("{}_percentages", args.name),
                DataType::List(percentage_field),
                true,
            )),
        ])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let return_type = args.return_type().clone();
        let value_type = args
            .expr_fields
            .first()
            .ok_or_else(|| DataFusionError::Plan("percentile requires a value argument".into()))?
            .data_type()
            .clone();
        Ok(Box::new(PercentileAccumulator {
            return_type,
            value_type,
            counts: HashMap::new(),
            percentages: None,
        }))
    }
}

fn is_numeric_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    )
}

fn is_interval_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Interval(
            IntervalUnit::YearMonth | IntervalUnit::DayTime | IntervalUnit::MonthDayNano
        )
    )
}

/// Spark interpolates ANSI intervals over their physical value: months for
/// year-month, microseconds for day-time.
fn coordinate(value: ScalarValue) -> Result<f64> {
    match value {
        ScalarValue::IntervalYearMonth(Some(months)) => Ok(months as f64),
        ScalarValue::IntervalDayTime(Some(value)) => {
            Ok(value.days as f64 * MICROS_PER_DAY + value.milliseconds as f64 * 1_000.0)
        }
        // Sort key only; interpolation handles months separately.
        ScalarValue::IntervalMonthDayNano(Some(value)) => {
            Ok(value.months as f64 * 30.0 * MICROS_PER_DAY + day_time_micros(&value))
        }
        other => numeric_value(other),
    }
}

fn day_time_micros(
    value: &datafusion::arrow::datatypes::IntervalMonthDayNano,
) -> f64 {
    value.days as f64 * MICROS_PER_DAY + (value.nanoseconds / 1_000) as f64
}

const MICROS_PER_DAY: f64 = 86_400_000_000.0;

/// Converts an interpolated coordinate back to the output item type, truncating
/// like Spark's `toInt` / `toLong` on the DOUBLE result.
fn output_value(item_type: &DataType, value: f64) -> Result<ScalarValue> {
    Ok(match item_type {
        DataType::Interval(IntervalUnit::YearMonth) => {
            ScalarValue::IntervalYearMonth(Some(value.trunc() as i32))
        }
        DataType::Interval(IntervalUnit::DayTime) => {
            let millis = (value / 1_000.0).trunc() as i64;
            ScalarValue::new_interval_dt(
                (millis / 86_400_000) as i32,
                (millis % 86_400_000) as i32,
            )
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            let micros = value.trunc() as i64;
            let micros_per_day = MICROS_PER_DAY as i64;
            ScalarValue::new_interval_mdn(
                0,
                (micros / micros_per_day) as i32,
                (micros % micros_per_day) * 1_000,
            )
        }
        _ => ScalarValue::Float64(Some(value)),
    })
}

fn is_integral_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Null
    )
}

#[derive(Debug)]
struct PercentileAccumulator {
    return_type: DataType,
    value_type: DataType,
    // Values retain their source type for exact ordering; frequency avoids row expansion.
    counts: HashMap<ScalarValue, u64>,
    percentages: Option<Vec<f64>>,
}

impl PercentileAccumulator {
    fn set_percentages(&mut self, values: Vec<f64>) -> Result<()> {
        if values
            .iter()
            .any(|value| !value.is_finite() || !(0.0..=1.0).contains(value))
        {
            return Err(DataFusionError::Execution(
                "percentile values must be between 0.0 and 1.0".into(),
            ));
        }
        if let Some(existing) = &self.percentages {
            if existing.len() != values.len()
                || existing
                    .iter()
                    .zip(&values)
                    .any(|(left, right)| left.to_bits() != right.to_bits())
            {
                return Err(DataFusionError::Execution(
                    "percentile percentage must be constant within an aggregate group".into(),
                ));
            }
        } else {
            self.percentages = Some(values);
        }
        Ok(())
    }

    fn add_scalar_value(&mut self, value: ScalarValue, frequency: u64) -> Result<()> {
        if value.is_null() || frequency == 0 {
            return Ok(());
        }
        if self.counts.len() >= MAX_DISTINCT_VALUES && !self.counts.contains_key(&value) {
            return Err(DataFusionError::Execution(format!(
                "percentile exceeds the local distinct-value limit of {MAX_DISTINCT_VALUES}"
            )));
        }
        let count = self.counts.entry(value).or_default();
        *count = count.checked_add(frequency).ok_or_else(|| {
            DataFusionError::Execution("percentile frequency count overflow".into())
        })?;
        Ok(())
    }

    fn sorted_counts(&self) -> Vec<(ScalarValue, u64)> {
        let mut values = self
            .counts
            .iter()
            .map(|(value, count)| (value.clone(), *count))
            .collect::<Vec<_>>();
        // MonthDayNano compares field-wise (1 day < 25 hours fails), so intervals
        // sort by their Spark coordinate instead.
        let by_coordinate = is_interval_type(&self.value_type);
        values.sort_by(|(left, _), (right, _)| {
            if by_coordinate {
                let left = coordinate(left.clone()).unwrap_or(f64::NAN);
                let right = coordinate(right.clone()).unwrap_or(f64::NAN);
                left.total_cmp(&right)
            } else {
                left.partial_cmp(right).unwrap_or(std::cmp::Ordering::Equal)
            }
        });
        values
    }

    fn weighted_value(values: &[(ScalarValue, u64)], rank: u64) -> Result<ScalarValue> {
        let mut cumulative = 0_u64;
        for (value, count) in values {
            cumulative = cumulative.checked_add(*count).ok_or_else(|| {
                DataFusionError::Execution("percentile frequency count overflow".into())
            })?;
            if rank < cumulative {
                return Ok(value.clone());
            }
        }
        Err(DataFusionError::Internal(
            "percentile rank exceeded the aggregate frequency".into(),
        ))
    }

    fn percentile(
        &self,
        values: &[(ScalarValue, u64)],
        percentage: f64,
        item_type: &DataType,
    ) -> Result<ScalarValue> {
        let total = values.iter().try_fold(0_u64, |total, (_, count)| {
            total.checked_add(*count).ok_or_else(|| {
                DataFusionError::Execution("percentile frequency count overflow".into())
            })
        })?;
        if total == 0 {
            return Err(DataFusionError::Internal(
                "percentile cannot evaluate an empty value set".into(),
            ));
        }
        let position = (total - 1) as f64 * percentage;
        let lower = position.floor() as u64;
        let higher = position.ceil() as u64;
        let lower_value = Self::weighted_value(values, lower)?;
        let higher_value = if lower == higher {
            lower_value.clone()
        } else {
            Self::weighted_value(values, higher)?
        };
        let fraction = position - lower as f64;
        let interpolate = |lower: f64, higher: f64| lower + fraction * (higher - lower);
        if let (
            ScalarValue::IntervalMonthDayNano(Some(lower)),
            ScalarValue::IntervalMonthDayNano(Some(higher)),
        ) = (&lower_value, &higher_value)
        {
            // Months (year-month) and days/nanos (day-time) interpolate separately so
            // a month-only interval never turns into days.
            let months = interpolate(lower.months as f64, higher.months as f64);
            let micros = interpolate(day_time_micros(lower), day_time_micros(higher));
            let ScalarValue::IntervalMonthDayNano(Some(mut value)) =
                output_value(item_type, micros)?
            else {
                unreachable!("MonthDayNano item type yields MonthDayNano");
            };
            value.months = months.trunc() as i32;
            return Ok(ScalarValue::IntervalMonthDayNano(Some(value)));
        }
        if lower == higher {
            return output_value(item_type, coordinate(lower_value)?);
        }
        output_value(
            item_type,
            interpolate(coordinate(lower_value)?, coordinate(higher_value)?),
        )
    }

    fn percentages_from_state(array: &ListArray, row: usize) -> Result<Vec<f64>> {
        if array.is_null(row) {
            return Err(DataFusionError::Internal(
                "percentile state percentage list was unexpectedly NULL".into(),
            ));
        }
        let values = array.value(row);
        (0..values.len())
            .map(|index| numeric_value(ScalarValue::try_from_array(&values, index)?))
            .collect()
    }

    fn list_state(values: &[ScalarValue], item_type: DataType, nullable: bool) -> ScalarValue {
        ScalarValue::List(ScalarValue::new_list(values, &item_type, nullable))
    }
}

fn numeric_value(value: ScalarValue) -> Result<f64> {
    let cast = value.cast_to(&DataType::Float64)?;
    match cast {
        ScalarValue::Float64(Some(number)) => Ok(number),
        ScalarValue::Float64(None) => Err(DataFusionError::Execution(
            "percentile argument must be non-NULL".into(),
        )),
        other => Err(DataFusionError::Internal(format!(
            "numeric cast returned unexpected percentile value {other:?}"
        ))),
    }
}

fn frequency_value(value: ScalarValue) -> Result<Option<u64>> {
    if value.is_null() {
        return Ok(None);
    }
    Ok(match value {
        ScalarValue::Int8(Some(value)) if value >= 0 => Some(value as u64),
        ScalarValue::Int16(Some(value)) if value >= 0 => Some(value as u64),
        ScalarValue::Int32(Some(value)) if value >= 0 => Some(value as u64),
        ScalarValue::Int64(Some(value)) if value >= 0 => Some(value as u64),
        ScalarValue::UInt8(Some(value)) => Some(value as u64),
        ScalarValue::UInt16(Some(value)) => Some(value as u64),
        ScalarValue::UInt32(Some(value)) => Some(value as u64),
        ScalarValue::UInt64(Some(value)) => Some(value),
        ScalarValue::Int8(Some(value)) => {
            return Err(DataFusionError::Execution(format!(
                "percentile frequency must be non-negative, got {value}"
            )));
        }
        ScalarValue::Int16(Some(value)) => {
            return Err(DataFusionError::Execution(format!(
                "percentile frequency must be non-negative, got {value}"
            )));
        }
        ScalarValue::Int32(Some(value)) => {
            return Err(DataFusionError::Execution(format!(
                "percentile frequency must be non-negative, got {value}"
            )));
        }
        ScalarValue::Int64(Some(value)) => {
            return Err(DataFusionError::Execution(format!(
                "percentile frequency must be non-negative, got {value}"
            )));
        }
        other => {
            return Err(DataFusionError::Execution(format!(
                "percentile frequency must be a non-NULL integral value, got {other:?}"
            )));
        }
    })
}

fn percentages_from_value(value: ScalarValue) -> Result<Vec<f64>> {
    match value {
        ScalarValue::List(array) => {
            if array.is_null(0) {
                return Err(DataFusionError::Execution(
                    "percentile percentage array must be non-NULL".into(),
                ));
            }
            let values = array.value(0);
            (0..values.len())
                .map(|index| numeric_value(ScalarValue::try_from_array(&values, index)?))
                .collect()
        }
        ScalarValue::LargeList(array) => {
            if array.is_null(0) {
                return Err(DataFusionError::Execution(
                    "percentile percentage array must be non-NULL".into(),
                ));
            }
            let values = array.value(0);
            (0..values.len())
                .map(|index| numeric_value(ScalarValue::try_from_array(&values, index)?))
                .collect()
        }
        scalar => Ok(vec![numeric_value(scalar)?]),
    }
}

impl Accumulator for PercentileAccumulator {
    fn update_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        if !matches!(arrays.len(), 2 | 3) {
            return Err(DataFusionError::Internal(format!(
                "percentile accumulator expects two or three input arrays, got {}",
                arrays.len()
            )));
        }
        for row in 0..arrays[0].len() {
            let value = ScalarValue::try_from_array(&arrays[0], row)?;
            if value.is_null() {
                continue;
            }
            let frequency = if arrays.len() == 3 {
                frequency_value(ScalarValue::try_from_array(&arrays[2], row)?)?
            } else {
                Some(1)
            };
            if frequency.is_none() {
                continue;
            }
            self.set_percentages(percentages_from_value(ScalarValue::try_from_array(
                &arrays[1], row,
            )?)?)?;
            self.add_scalar_value(value, frequency.unwrap_or_default())?;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.counts.is_empty() {
            return ScalarValue::try_new_null(&self.return_type);
        }
        let values = self.sorted_counts();
        let percentages = self.percentages.as_ref().ok_or_else(|| {
            DataFusionError::Internal("percentile percentage was not initialized".into())
        })?;
        let item_type = match &self.return_type {
            DataType::List(field) => field.data_type().clone(),
            other => other.clone(),
        };
        let mut result = percentages
            .iter()
            .map(|percentage| self.percentile(&values, *percentage, &item_type))
            .collect::<Result<Vec<_>>>()?;
        if result.is_empty() {
            return ScalarValue::try_new_null(&self.return_type);
        }
        if matches!(self.return_type, DataType::List(_)) {
            Ok(Self::list_state(&result, item_type, false))
        } else {
            Ok(result.swap_remove(0))
        }
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + self.counts.capacity() * (size_of::<u64>() * 2)
            + self
                .percentages
                .as_ref()
                .map_or(0, |values| values.capacity() * size_of::<f64>())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let values = self.sorted_counts();
        let value_scalars = values
            .iter()
            .map(|(value, _)| value.clone())
            .collect::<Vec<_>>();
        let count_scalars = values
            .iter()
            .map(|(_, count)| ScalarValue::UInt64(Some(*count)))
            .collect::<Vec<_>>();
        let percentage_type =
            DataType::List(Arc::new(Field::new("item", DataType::Float64, false)));
        let percentages = match &self.percentages {
            Some(values) => Self::list_state(
                &values
                    .iter()
                    .map(|value| ScalarValue::Float64(Some(*value)))
                    .collect::<Vec<_>>(),
                DataType::Float64,
                false,
            ),
            None => ScalarValue::try_new_null(&percentage_type)?,
        };
        Ok(vec![
            Self::list_state(&value_scalars, self.value_type.clone(), false),
            Self::list_state(&count_scalars, DataType::UInt64, false),
            percentages,
        ])
    }

    fn merge_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let [values, counts, percentages] = arrays else {
            return Err(DataFusionError::Internal(
                "percentile merge expects values, counts, and percentages state".into(),
            ));
        };
        let values = values.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
            DataFusionError::Internal("percentile values state was not a list".into())
        })?;
        let counts = counts.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
            DataFusionError::Internal("percentile counts state was not a list".into())
        })?;
        let percentages = percentages
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("percentile percentages state was not a list".into())
            })?;
        for row in 0..values.len() {
            if !percentages.is_null(row) {
                self.set_percentages(Self::percentages_from_state(percentages, row)?)?;
            }
            if values.is_null(row) || counts.is_null(row) {
                continue;
            }
            let value_array = values.value(row);
            let count_array = counts.value(row);
            if value_array.len() != count_array.len() {
                return Err(DataFusionError::Internal(
                    "percentile value/count state lengths differ".into(),
                ));
            }
            for index in 0..value_array.len() {
                let value = ScalarValue::try_from_array(&value_array, index)?;
                let frequency = frequency_value(ScalarValue::try_from_array(&count_array, index)?)?
                    .ok_or_else(|| {
                        DataFusionError::Internal("percentile count state was NULL".into())
                    })?;
                self.add_scalar_value(value, frequency)?;
            }
        }
        Ok(())
    }
}
