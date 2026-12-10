//! Spark-compatible `percentile_cont` and `percentile_disc` aggregates.

use std::cmp::Ordering;
use std::mem::size_of_val;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ListArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, ColumnarValue, Expr, Signature, TypeSignature, Volatility,
};

const MAX_VALUES: usize = 1_000_000;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkPercentileWithinGroup {
    name: &'static str,
    discrete: bool,
    signature: Signature,
}

impl SparkPercentileWithinGroup {
    pub(crate) fn continuous() -> Self {
        Self::new("percentile_cont", false)
    }

    pub(crate) fn discrete() -> Self {
        Self::new("percentile_disc", true)
    }

    fn new(name: &'static str, discrete: bool) -> Self {
        Self {
            name,
            discrete,
            signature: Signature::one_of(vec![TypeSignature::Any(2)], Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for SparkPercentileWithinGroup {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let [value_type, percentile_type] = args else {
            return Err(DataFusionError::Plan(format!(
                "{} expects an ordered value and a percentile argument",
                self.name
            )));
        };
        if !is_supported_value(value_type) {
            return Err(DataFusionError::Plan(format!(
                "{} requires a numeric, ANSI interval, or TIME input, got {value_type}",
                self.name
            )));
        }
        if !is_numeric(percentile_type) {
            return Err(DataFusionError::Plan(format!(
                "{} percentile must be numeric, got {percentile_type}",
                self.name
            )));
        }
        if is_numeric(value_type) {
            Ok(DataType::Float64)
        } else {
            Ok(value_type.clone())
        }
    }

    fn return_field(&self, fields: &[FieldRef]) -> Result<FieldRef> {
        let types = fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        Ok(Arc::new(Field::new(
            self.name,
            self.return_type(&types)?,
            true,
        )))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let value_type = args
            .input_fields
            .first()
            .ok_or_else(|| DataFusionError::Plan("percentile requires an ordered value".into()))?
            .data_type()
            .clone();
        Ok(vec![
            Arc::new(Field::new(
                format!("{}_values", args.name),
                DataType::List(Arc::new(Field::new("item", value_type, false))),
                false,
            )),
            Arc::new(Field::new(
                format!("{}_percentage", args.name),
                DataType::Float64,
                true,
            )),
        ])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let value_type = args
            .expr_fields
            .first()
            .ok_or_else(|| DataFusionError::Plan("percentile requires an ordered value".into()))?
            .data_type()
            .clone();
        let percentile_expr = args.exprs.get(1).ok_or_else(|| {
            DataFusionError::Plan("percentile requires a percentile argument".into())
        })?;
        let empty_batch = RecordBatch::new_empty(Arc::new(args.schema.clone()));
        let percentile = match percentile_expr.evaluate(&empty_batch)? {
            ColumnarValue::Scalar(value) => parse_percentile(value)?,
            ColumnarValue::Array(_) => {
                return Err(DataFusionError::Plan(
                    "percentile argument must be foldable".into(),
                ));
            }
        };
        let descending = args
            .order_bys
            .first()
            .is_some_and(|sort| sort.options.descending);
        Ok(Box::new(PercentileWithinGroupAccumulator {
            value_type,
            return_type: args.return_type().clone(),
            percentile,
            descending,
            discrete: self.discrete,
            values: Vec::new(),
        }))
    }

    fn supports_within_group_clause(&self) -> bool {
        true
    }

    fn simplify(
        &self,
    ) -> Option<datafusion::logical_expr::function::AggregateFunctionSimplification> {
        Some(Box::new(|function, _info| {
            let args = &function.params.args;
            if args.len() != 2 {
                return Err(DataFusionError::Plan(
                    "percentile requires an ordered value and a percentile argument".into(),
                ));
            }
            if function.params.order_by.len() != 1 {
                return Err(DataFusionError::Plan(
                    "percentile requires exactly one WITHIN GROUP ordering expression".into(),
                ));
            }
            if function.params.distinct {
                return Err(DataFusionError::Plan(
                    "percentile does not support DISTINCT".into(),
                ));
            }
            if !is_foldable(&args[1]) {
                return Err(DataFusionError::Plan(
                    "percentile argument must be foldable".into(),
                ));
            }
            Ok(Expr::AggregateFunction(function))
        }))
    }
}

fn is_numeric(data_type: &DataType) -> bool {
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

fn is_supported_value(data_type: &DataType) -> bool {
    is_numeric(data_type)
        || matches!(data_type, DataType::Interval(_))
        || matches!(
            data_type,
            DataType::Time32(datafusion::arrow::datatypes::TimeUnit::Second)
                | DataType::Time32(datafusion::arrow::datatypes::TimeUnit::Millisecond)
                | DataType::Time64(datafusion::arrow::datatypes::TimeUnit::Microsecond)
                | DataType::Time64(datafusion::arrow::datatypes::TimeUnit::Nanosecond)
        )
}

fn is_foldable(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_, _) => true,
        Expr::Alias(alias) => is_foldable(&alias.expr),
        Expr::Cast(cast) => is_foldable(&cast.expr),
        Expr::TryCast(cast) => is_foldable(&cast.expr),
        Expr::BinaryExpr(binary) => is_foldable(&binary.left) && is_foldable(&binary.right),
        Expr::Not(inner) | Expr::Negative(inner) => is_foldable(inner),
        Expr::ScalarFunction(function) => {
            function.func.signature().volatility == Volatility::Immutable
                && function.args.iter().all(is_foldable)
        }
        _ => false,
    }
}

fn parse_percentile(value: ScalarValue) -> Result<Option<f64>> {
    if value.is_null() {
        return Ok(None);
    }
    let value = match value.cast_to(&DataType::Float64)? {
        ScalarValue::Float64(Some(value)) => value,
        other => {
            return Err(DataFusionError::Execution(format!(
                "percentile argument must be numeric, got {other:?}"
            )));
        }
    };
    if !value.is_finite() || !(0.0..=1.0).contains(&value) {
        return Err(DataFusionError::Execution(
            "percentile argument must be between 0.0 and 1.0".into(),
        ));
    }
    Ok(Some(value))
}

#[derive(Debug)]
struct PercentileWithinGroupAccumulator {
    value_type: DataType,
    return_type: DataType,
    percentile: Option<f64>,
    descending: bool,
    discrete: bool,
    values: Vec<ScalarValue>,
}

impl PercentileWithinGroupAccumulator {
    fn result(&self) -> Result<ScalarValue> {
        let Some(percentile) = self.percentile else {
            return ScalarValue::try_new_null(&self.return_type);
        };
        if self.values.is_empty() {
            return ScalarValue::try_new_null(&self.return_type);
        }
        let mut values = self.values.clone();
        values.sort_by(|left, right| {
            let ordering = left.partial_cmp(right).unwrap_or(Ordering::Equal);
            if self.descending {
                ordering.reverse()
            } else {
                ordering
            }
        });
        if self.discrete {
            // Spark's discrete percentile selects the first ordered value whose
            // cumulative distribution is at least p: ceil(p * N) - 1.
            let rank = ((percentile * values.len() as f64).ceil() as usize)
                .saturating_sub(1)
                .min(values.len() - 1);
            let value = values
                .get(rank)
                .cloned()
                .ok_or_else(|| DataFusionError::Internal("percentile rank was absent".into()))?;
            return if is_numeric(&self.value_type) {
                Ok(ScalarValue::Float64(Some(numeric_value(value)?)))
            } else {
                Ok(value)
            };
        }
        let position = percentile * (values.len() - 1) as f64;
        let lower_index = position.floor() as usize;
        let higher_index = position.ceil() as usize;
        let lower = values[lower_index].clone();
        if lower_index == higher_index {
            return convert_result(lower, &self.return_type);
        }
        let higher = values[higher_index].clone();
        let fraction = position - lower_index as f64;
        let low = numeric_value(lower)?;
        let high = numeric_value(higher)?;
        let interpolated = low + fraction * (high - low);
        let interval_basis = if matches!(
            self.value_type,
            DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano)
        ) {
            Some(interval_basis(&values[lower_index], &values[higher_index])?)
        } else {
            None
        };
        convert_interpolated(interpolated, &self.return_type, interval_basis)
    }
}

fn numeric_value(value: ScalarValue) -> Result<f64> {
    match value {
        ScalarValue::Time32Second(Some(value)) | ScalarValue::Time32Millisecond(Some(value)) => {
            Ok(f64::from(value))
        }
        ScalarValue::Time64Microsecond(Some(value)) => Ok(value as f64),
        ScalarValue::Time64Nanosecond(Some(value)) => Ok(value as f64),
        ScalarValue::IntervalYearMonth(Some(value)) => Ok(f64::from(value)),
        ScalarValue::IntervalDayTime(Some(value)) => {
            Ok(f64::from(value.days) * 86_400_000.0 + f64::from(value.milliseconds))
        }
        ScalarValue::IntervalMonthDayNano(Some(value)) if value.months == 0 => {
            Ok(f64::from(value.days) * 86_400_000_000_000.0 + value.nanoseconds as f64)
        }
        ScalarValue::IntervalMonthDayNano(Some(value))
            if value.days == 0 && value.nanoseconds == 0 =>
        {
            Ok(f64::from(value.months))
        }
        other => match other.cast_to(&DataType::Float64)? {
            ScalarValue::Float64(Some(value)) => Ok(value),
            other => Err(DataFusionError::Execution(format!(
                "percentile value cannot be interpolated: {other:?}"
            ))),
        },
    }
}

fn convert_result(value: ScalarValue, return_type: &DataType) -> Result<ScalarValue> {
    if value.data_type() == *return_type {
        Ok(value)
    } else {
        value.cast_to(return_type)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IntervalBasis {
    YearMonth,
    DayTime,
}

fn interval_basis(lower: &ScalarValue, higher: &ScalarValue) -> Result<IntervalBasis> {
    let basis = |value: &ScalarValue| match value {
        ScalarValue::IntervalMonthDayNano(Some(value))
            if value.months == 0 && (value.days != 0 || value.nanoseconds != 0) =>
        {
            Some(IntervalBasis::DayTime)
        }
        ScalarValue::IntervalMonthDayNano(Some(value))
            if value.months != 0 && value.days == 0 && value.nanoseconds == 0 =>
        {
            Some(IntervalBasis::YearMonth)
        }
        ScalarValue::IntervalMonthDayNano(Some(_)) => None,
        _ => None,
    };
    let left = basis(lower);
    let right = basis(higher);
    match (left, right) {
        (Some(left), Some(right)) if left != right => Err(DataFusionError::Execution(
            "percentile cannot interpolate mixed year-month/day-time intervals".into(),
        )),
        (Some(value), _) | (_, Some(value)) => Ok(value),
        (None, None) => Ok(IntervalBasis::YearMonth),
    }
}

fn convert_interpolated(
    value: f64,
    data_type: &DataType,
    interval_basis: Option<IntervalBasis>,
) -> Result<ScalarValue> {
    use datafusion::arrow::datatypes::{IntervalDayTimeType, IntervalMonthDayNanoType, TimeUnit};
    Ok(match data_type {
        DataType::Time32(TimeUnit::Second) => ScalarValue::Time32Second(Some(value as i32)),
        DataType::Time32(TimeUnit::Millisecond) => {
            ScalarValue::Time32Millisecond(Some(value as i32))
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            ScalarValue::Time64Microsecond(Some(value as i64))
        }
        DataType::Time64(TimeUnit::Nanosecond) => ScalarValue::Time64Nanosecond(Some(value as i64)),
        DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::YearMonth) => {
            ScalarValue::IntervalYearMonth(Some(value as i32))
        }
        DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::DayTime) => {
            let total_ms = value as i64;
            ScalarValue::IntervalDayTime(Some(IntervalDayTimeType::make_value(
                (total_ms / 86_400_000) as i32,
                (total_ms % 86_400_000) as i32,
            )))
        }
        DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano) => {
            // The source value determines whether the interval is represented
            // in the year-month or day-time family. Mixed components are not a
            // Spark ANSI interval value and are rejected during interpolation.
            if interval_basis.unwrap_or(IntervalBasis::YearMonth) == IntervalBasis::YearMonth {
                ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNanoType::make_value(
                    value as i32,
                    0,
                    0,
                )))
            } else {
                let total_ns = value as i128;
                let day_ns = 86_400_000_000_000_i128;
                ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNanoType::make_value(
                    0,
                    (total_ns / day_ns) as i32,
                    (total_ns % day_ns) as i64,
                )))
            }
        }
        _ => ScalarValue::Float64(Some(value)).cast_to(data_type)?,
    })
}

impl Accumulator for PercentileWithinGroupAccumulator {
    fn update_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        if arrays.is_empty() {
            return Err(DataFusionError::Internal(format!(
                "{} expects an ordered value array, got {} arrays",
                if self.discrete {
                    "percentile_disc"
                } else {
                    "percentile_cont"
                },
                arrays.len()
            )));
        }
        for row in 0..arrays[0].len() {
            let value = ScalarValue::try_from_array(&arrays[0], row)?;
            if !value.is_null() {
                if self.values.len() >= MAX_VALUES {
                    return Err(DataFusionError::Execution(format!(
                        "percentile exceeds the local limit of {MAX_VALUES} non-NULL values per group"
                    )));
                }
                self.values.push(value);
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.result()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let values =
            ScalarValue::List(ScalarValue::new_list(&self.values, &self.value_type, false));
        let percentile = match self.percentile {
            Some(value) => ScalarValue::Float64(Some(value)),
            None => ScalarValue::try_new_null(&DataType::Float64)?,
        };
        Ok(vec![values, percentile])
    }

    fn merge_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let [values, percentiles] = arrays else {
            return Err(DataFusionError::Internal(
                "percentile merge expects values and percentile state".into(),
            ));
        };
        let values = values.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
            DataFusionError::Internal("percentile values state was not a list".into())
        })?;
        for row in 0..values.len() {
            if !percentiles.is_null(row) {
                let percentile = match ScalarValue::try_from_array(percentiles, row)? {
                    ScalarValue::Float64(Some(value)) => Some(value),
                    other => parse_percentile(other)?,
                };
                if self.percentile.is_some() && self.percentile != percentile {
                    return Err(DataFusionError::Execution(
                        "percentile argument must be constant within an aggregate group".into(),
                    ));
                }
                self.percentile = percentile;
            }
            if values.is_null(row) {
                continue;
            }
            let row_values = values.value(row);
            if self.values.len() + row_values.len() > MAX_VALUES {
                return Err(DataFusionError::Execution(format!(
                    "percentile exceeds the local limit of {MAX_VALUES} non-NULL values per group"
                )));
            }
            for index in 0..row_values.len() {
                self.values
                    .push(ScalarValue::try_from_array(&row_values, index)?);
            }
        }
        Ok(())
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.values.capacity() * size_of::<ScalarValue>()
    }
}
