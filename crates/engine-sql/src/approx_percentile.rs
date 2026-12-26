//! Spark-compatible approximate percentile aggregates.
//!
//! The aggregate implementation uses Spark's Greenwald–Khanna quantile
//! summary. The local accumulator keeps bounded raw input values in its state
//! so DataFusion can merge partial groups; each final query compresses those
//! values with the requested accuracy. It supports numeric, ANSI interval, and
//! TIME Arrow inputs and one million non-NULL values per group.

use std::collections::HashMap;
use std::mem::size_of_val;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ListArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, Expr, Signature, TypeSignature, Volatility,
};

const MAX_VALUES_PER_GROUP: usize = 1_000_000;
const DEFAULT_ACCURACY: u64 = 10_000;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkApproxPercentileFunction {
    name: String,
    signature: Signature,
}

impl SparkApproxPercentileFunction {
    pub(crate) fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            signature: Signature::one_of(
                vec![TypeSignature::Any(2), TypeSignature::Any(3)],
                Volatility::Immutable,
            ),
        }
    }
}

impl AggregateUDFImpl for SparkApproxPercentileFunction {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let [value_type, percentile_type] = args else {
            if let [value_type, percentile_type, accuracy_type] = args {
                validate_types(value_type, percentile_type, Some(accuracy_type))?;
                return Ok(result_type(value_type, percentile_type));
            }
            return Err(DataFusionError::Plan(format!(
                "{} expects two or three arguments, got {}",
                self.name,
                args.len()
            )));
        };
        validate_types(value_type, percentile_type, None)?;
        Ok(result_type(value_type, percentile_type))
    }

    fn return_field(&self, fields: &[FieldRef]) -> Result<FieldRef> {
        let types = fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let interval_type = fields.first().and_then(|field| {
            field
                .metadata()
                .get(crate::spark_interval_literal_rewrite::SPARK_INTERVAL_TYPE_METADATA)
                .cloned()
        });
        let field = Field::new(self.name(), self.return_type(&types)?, true);
        let field = if let Some(interval_type) = interval_type {
            field.with_metadata(
                [(
                    crate::spark_interval_literal_rewrite::SPARK_INTERVAL_TYPE_METADATA.to_owned(),
                    interval_type,
                )]
                .into_iter()
                .collect::<HashMap<_, _>>(),
            )
        } else {
            field
        };
        Ok(Arc::new(field))
    }

    fn simplify(
        &self,
    ) -> Option<datafusion::logical_expr::function::AggregateFunctionSimplification> {
        Some(Box::new(|function, _info| {
            let arguments = &function.params.args;
            if arguments.len() < 2 || arguments.len() > 3 {
                return Err(DataFusionError::Plan(
                    "approximate percentile expects two or three arguments".into(),
                ));
            }
            if !is_foldable(&arguments[1]) {
                return Err(DataFusionError::Plan(
                    "approximate percentile percentage must be foldable".into(),
                ));
            }
            if arguments
                .get(2)
                .is_some_and(|accuracy| !is_foldable(accuracy))
            {
                return Err(DataFusionError::Plan(
                    "approximate percentile accuracy must be foldable".into(),
                ));
            }
            Ok(Expr::AggregateFunction(function))
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let values_field = Arc::new(Field::new("item", DataType::Float64, false));
        let percentages_field = Arc::new(Field::new("item", DataType::Float64, false));
        Ok(vec![
            Arc::new(Field::new(
                format!("{}_values", args.name),
                DataType::List(values_field),
                false,
            )),
            Arc::new(Field::new(
                format!("{}_percentages", args.name),
                DataType::List(percentages_field),
                true,
            )),
            Arc::new(Field::new(
                format!("{}_accuracy", args.name),
                DataType::UInt64,
                false,
            )),
            Arc::new(Field::new(
                format!("{}_interval_basis", args.name),
                DataType::UInt8,
                false,
            )),
        ])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(ApproxPercentileAccumulator {
            return_type: args.return_type().clone(),
            values: Vec::new(),
            percentages: None,
            accuracy: DEFAULT_ACCURACY,
            interval_basis: None,
        }))
    }
}

fn is_foldable(expression: &Expr) -> bool {
    match expression {
        Expr::Literal(_, _) => true,
        Expr::Alias(alias) => is_foldable(&alias.expr),
        Expr::Cast(cast) => is_foldable(&cast.expr),
        Expr::TryCast(cast) => is_foldable(&cast.expr),
        Expr::BinaryExpr(binary) => is_foldable(&binary.left) && is_foldable(&binary.right),
        Expr::Not(inner)
        | Expr::IsNotNull(inner)
        | Expr::IsNull(inner)
        | Expr::IsTrue(inner)
        | Expr::IsFalse(inner)
        | Expr::IsUnknown(inner)
        | Expr::IsNotTrue(inner)
        | Expr::IsNotFalse(inner)
        | Expr::IsNotUnknown(inner)
        | Expr::Negative(inner) => is_foldable(inner),
        Expr::ScalarFunction(function) => {
            function.func.signature().volatility == Volatility::Immutable
                && function.args.iter().all(is_foldable)
        }
        _ => false,
    }
}

fn validate_types(
    value_type: &DataType,
    percentile_type: &DataType,
    accuracy_type: Option<&DataType>,
) -> Result<()> {
    if !is_supported_value(value_type) {
        return Err(DataFusionError::Plan(format!(
            "approximate percentile requires a numeric, ANSI interval, or TIME input, got {value_type}"
        )));
    }
    let valid_percentile = if let DataType::List(field) = percentile_type {
        is_numeric(field.data_type())
    } else {
        is_numeric(percentile_type)
    };
    if !valid_percentile {
        return Err(DataFusionError::Plan(format!(
            "approximate percentile percentage must be numeric or an array of numeric values, got {percentile_type}"
        )));
    }
    if let Some(accuracy_type) = accuracy_type {
        if !is_integral(accuracy_type) {
            return Err(DataFusionError::Plan(format!(
                "approximate percentile accuracy must be integral, got {accuracy_type}"
            )));
        }
    }
    Ok(())
}

fn result_type(value_type: &DataType, percentile_type: &DataType) -> DataType {
    if matches!(percentile_type, DataType::List(_)) {
        DataType::List(Arc::new(Field::new("item", value_type.clone(), false)))
    } else {
        value_type.clone()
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
        || matches!(data_type, DataType::Interval(_) | DataType::Date32 | DataType::Timestamp(..))
        || matches!(
            data_type,
            DataType::Time32(datafusion::arrow::datatypes::TimeUnit::Second)
                | DataType::Time32(datafusion::arrow::datatypes::TimeUnit::Millisecond)
                | DataType::Time64(datafusion::arrow::datatypes::TimeUnit::Microsecond)
                | DataType::Time64(datafusion::arrow::datatypes::TimeUnit::Nanosecond)
        )
}

fn is_integral(data_type: &DataType) -> bool {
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
    )
}

#[derive(Debug)]
struct ApproxPercentileAccumulator {
    return_type: DataType,
    values: Vec<f64>,
    percentages: Option<Vec<f64>>,
    accuracy: u64,
    interval_basis: Option<IntervalBasis>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IntervalBasis {
    YearMonth,
    DayTime,
}

impl ApproxPercentileAccumulator {
    fn observe_interval_basis(&mut self, value: &ScalarValue) -> Result<()> {
        let candidate = match value {
            ScalarValue::IntervalYearMonth(Some(_)) => Some(IntervalBasis::YearMonth),
            ScalarValue::IntervalDayTime(Some(_)) => Some(IntervalBasis::DayTime),
            ScalarValue::IntervalMonthDayNano(Some(value)) => {
                if value.months != 0 && (value.days != 0 || value.nanoseconds != 0) {
                    return Err(DataFusionError::Execution(
                        "approximate percentile does not accept mixed year-month/day-time intervals"
                            .into(),
                    ));
                }
                if value.months != 0 {
                    Some(IntervalBasis::YearMonth)
                } else if value.days != 0 || value.nanoseconds != 0 {
                    Some(IntervalBasis::DayTime)
                } else {
                    None
                }
            }
            _ => None,
        };
        if let Some(candidate) = candidate {
            if self.interval_basis.is_some_and(|basis| basis != candidate) {
                return Err(DataFusionError::Execution(
                    "approximate percentile does not accept mixed year-month/day-time intervals"
                        .into(),
                ));
            }
            self.interval_basis = Some(candidate);
        }
        Ok(())
    }

    fn set_parameters(&mut self, percentages: Vec<f64>, accuracy: u64) -> Result<()> {
        if percentages
            .iter()
            .any(|value| !value.is_finite() || !(0.0..=1.0).contains(value))
        {
            return Err(DataFusionError::Execution(
                "approximate percentile values must be between 0.0 and 1.0".into(),
            ));
        }
        if accuracy == 0 {
            return Err(DataFusionError::Execution(
                "approximate percentile accuracy must be positive".into(),
            ));
        }
        if let Some(existing) = &self.percentages {
            if existing.len() != percentages.len()
                || existing
                    .iter()
                    .zip(&percentages)
                    .any(|(left, right)| left.to_bits() != right.to_bits())
                || self.accuracy != accuracy
            {
                return Err(DataFusionError::Execution(
                    "approximate percentile and accuracy must be constant within an aggregate group"
                        .into(),
                ));
            }
        } else {
            self.percentages = Some(percentages);
            self.accuracy = accuracy;
        }
        Ok(())
    }

    fn query(&self) -> Result<ScalarValue> {
        if self.values.is_empty() {
            return ScalarValue::try_new_null(&self.return_type);
        }
        let percentages = self.percentages.as_deref().ok_or_else(|| {
            DataFusionError::Internal("approximate percentile was not initialized".into())
        })?;
        let mut summary = SparkQuantileSummary::new(1.0 / self.accuracy as f64);
        for value in &self.values {
            summary.insert(*value);
        }
        let results = summary.query(percentages);
        let scalars = results
            .into_iter()
            .map(|value| result_value(value, element_type(&self.return_type), self.interval_basis))
            .collect::<Result<Vec<_>>>()?;
        if matches!(self.return_type, DataType::List(_)) {
            Ok(ScalarValue::List(ScalarValue::new_list(
                &scalars,
                element_type(&self.return_type),
                false,
            )))
        } else {
            scalars
                .into_iter()
                .next()
                .map_or_else(|| ScalarValue::try_new_null(&self.return_type), Ok)
        }
    }

    fn set_values(&mut self, new_values: impl IntoIterator<Item = f64>) -> Result<()> {
        for value in new_values {
            if self.values.len() >= MAX_VALUES_PER_GROUP {
                return Err(DataFusionError::Execution(format!(
                    "approximate percentile exceeds the local limit of {MAX_VALUES_PER_GROUP} non-NULL values per group"
                )));
            }
            self.values.push(value);
        }
        Ok(())
    }
}

fn element_type(data_type: &DataType) -> &DataType {
    match data_type {
        DataType::List(field) => field.data_type(),
        other => other,
    }
}

fn numeric_value(value: ScalarValue, interval_basis: Option<IntervalBasis>) -> Result<f64> {
    match value {
        ScalarValue::Time32Second(Some(value)) | ScalarValue::Time32Millisecond(Some(value)) => {
            return Ok(f64::from(value));
        }
        // DATE is its day number, TIMESTAMP its epoch count.
        ScalarValue::Date32(Some(value)) => return Ok(f64::from(value)),
        ScalarValue::TimestampSecond(Some(value), _)
        | ScalarValue::TimestampMillisecond(Some(value), _)
        | ScalarValue::TimestampMicrosecond(Some(value), _)
        | ScalarValue::TimestampNanosecond(Some(value), _) => return Ok(value as f64),
        ScalarValue::Time64Microsecond(Some(value)) => return Ok(value as f64),
        ScalarValue::Time64Nanosecond(Some(value)) => return Ok(value as f64),
        ScalarValue::IntervalYearMonth(Some(value)) => return Ok(f64::from(value)),
        ScalarValue::IntervalDayTime(Some(value)) => {
            return Ok(f64::from(value.days) * 86_400_000.0 + f64::from(value.milliseconds));
        }
        ScalarValue::IntervalMonthDayNano(Some(value)) => {
            return match interval_basis {
                Some(IntervalBasis::YearMonth) if value.days == 0 && value.nanoseconds == 0 => {
                    Ok(f64::from(value.months))
                }
                Some(IntervalBasis::DayTime) if value.months == 0 => {
                    Ok(f64::from(value.days) * 86_400_000_000_000.0 + value.nanoseconds as f64)
                }
                None if value.months == 0 => {
                    Ok(f64::from(value.days) * 86_400_000_000_000.0 + value.nanoseconds as f64)
                }
                _ => Err(DataFusionError::Execution(
                    "approximate percentile interval values must use one ANSI interval family"
                        .into(),
                )),
            };
        }
        ScalarValue::Time32Second(None)
        | ScalarValue::Time32Millisecond(None)
        | ScalarValue::Time64Microsecond(None)
        | ScalarValue::Time64Nanosecond(None) => {
            return Err(DataFusionError::Execution(
                "approximate percentile value must not be NULL".into(),
            ));
        }
        other => return numeric_cast_value(other),
    }
}

fn numeric_cast_value(value: ScalarValue) -> Result<f64> {
    match value.cast_to(&DataType::Float64)? {
        ScalarValue::Float64(Some(value)) => Ok(value),
        ScalarValue::Float64(None) => Err(DataFusionError::Execution(
            "approximate percentile value must not be NULL".into(),
        )),
        other => Err(DataFusionError::Internal(format!(
            "numeric cast returned unexpected approximate percentile value {other:?}"
        ))),
    }
}

fn result_value(
    value: f64,
    data_type: &DataType,
    interval_basis: Option<IntervalBasis>,
) -> Result<ScalarValue> {
    Ok(match data_type {
        DataType::Date32 => ScalarValue::Date32(Some(value as i32)),
        DataType::Timestamp(..) => ScalarValue::Int64(Some(value as i64)).cast_to(data_type)?,
        DataType::Time32(datafusion::arrow::datatypes::TimeUnit::Second) => {
            ScalarValue::Time32Second(Some(value as i32))
        }
        DataType::Time32(datafusion::arrow::datatypes::TimeUnit::Millisecond) => {
            ScalarValue::Time32Millisecond(Some(value as i32))
        }
        DataType::Time64(datafusion::arrow::datatypes::TimeUnit::Microsecond) => {
            ScalarValue::Time64Microsecond(Some(value as i64))
        }
        DataType::Time64(datafusion::arrow::datatypes::TimeUnit::Nanosecond) => {
            ScalarValue::Time64Nanosecond(Some(value as i64))
        }
        DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::YearMonth) => {
            ScalarValue::IntervalYearMonth(Some(value as i32))
        }
        DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::DayTime) => {
            let total_millis = value as i64;
            let days = total_millis / 86_400_000;
            let millis = total_millis % 86_400_000;
            ScalarValue::IntervalDayTime(Some(
                datafusion::arrow::datatypes::IntervalDayTimeType::make_value(
                    days as i32,
                    millis as i32,
                ),
            ))
        }
        DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano) => {
            match interval_basis.unwrap_or(IntervalBasis::YearMonth) {
                IntervalBasis::YearMonth => ScalarValue::IntervalMonthDayNano(Some(
                    datafusion::arrow::datatypes::IntervalMonthDayNanoType::make_value(
                        value as i32,
                        0,
                        0,
                    ),
                )),
                IntervalBasis::DayTime => {
                    let total_nanos = value as i128;
                    let day_nanos = 86_400_000_000_000_i128;
                    let days = total_nanos / day_nanos;
                    let nanos = total_nanos % day_nanos;
                    ScalarValue::IntervalMonthDayNano(Some(
                        datafusion::arrow::datatypes::IntervalMonthDayNanoType::make_value(
                            0,
                            days as i32,
                            nanos as i64,
                        ),
                    ))
                }
            }
        }
        _ => ScalarValue::Float64(Some(value)).cast_to(data_type)?,
    })
}

fn accuracy_value(value: ScalarValue) -> Result<u64> {
    macro_rules! positive_or_error {
        ($value:expr) => {{
            let value = $value;
            if value <= 0 {
                return Err(DataFusionError::Execution(format!(
                    "approximate percentile accuracy must be positive, got {value}"
                )));
            }
            if value > i32::MAX as _ {
                return Err(DataFusionError::Execution(format!(
                    "approximate percentile accuracy must not exceed {}, got {value}",
                    i32::MAX
                )));
            }
            value as u64
        }};
    }
    match value {
        ScalarValue::Int8(Some(value)) => Ok(positive_or_error!(value)),
        ScalarValue::Int16(Some(value)) => Ok(positive_or_error!(value)),
        ScalarValue::Int32(Some(value)) => Ok(positive_or_error!(value)),
        ScalarValue::Int64(Some(value)) => Ok(positive_or_error!(value)),
        ScalarValue::UInt8(Some(value)) => Ok(value as u64),
        ScalarValue::UInt16(Some(value)) => Ok(value as u64),
        ScalarValue::UInt32(Some(value)) if value <= i32::MAX as u32 => Ok(value as u64),
        ScalarValue::UInt64(Some(value)) if value <= i32::MAX as u64 => Ok(value),
        ScalarValue::UInt32(Some(value)) => Err(DataFusionError::Execution(format!(
            "approximate percentile accuracy must not exceed {}, got {value}",
            i32::MAX
        ))),
        ScalarValue::UInt64(Some(value)) => Err(DataFusionError::Execution(format!(
            "approximate percentile accuracy must not exceed {}, got {value}",
            i32::MAX
        ))),
        ScalarValue::Null => Err(DataFusionError::Execution(
            "approximate percentile accuracy must not be NULL".into(),
        )),
        other => Err(DataFusionError::Execution(format!(
            "approximate percentile accuracy must be a positive integer, got {other:?}"
        ))),
    }
}

fn percentages_from_value(value: ScalarValue) -> Result<Vec<f64>> {
    match value {
        ScalarValue::List(array) => {
            if array.is_null(0) {
                return Err(DataFusionError::Execution(
                    "approximate percentile array must not be NULL".into(),
                ));
            }
            let values = array.value(0);
            (0..values.len())
                .map(|index| numeric_value(ScalarValue::try_from_array(&values, index)?, None))
                .collect()
        }
        ScalarValue::LargeList(array) => {
            if array.is_null(0) {
                return Err(DataFusionError::Execution(
                    "approximate percentile array must not be NULL".into(),
                ));
            }
            let values = array.value(0);
            (0..values.len())
                .map(|index| numeric_value(ScalarValue::try_from_array(&values, index)?, None))
                .collect()
        }
        ScalarValue::Null => Err(DataFusionError::Execution(
            "approximate percentile must not be NULL".into(),
        )),
        scalar => Ok(vec![numeric_value(scalar, None)?]),
    }
}

impl Accumulator for ApproxPercentileAccumulator {
    fn update_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        if !matches!(arrays.len(), 2 | 3) {
            return Err(DataFusionError::Internal(format!(
                "approximate percentile expects two or three input arrays, got {}",
                arrays.len()
            )));
        }
        for row in 0..arrays[0].len() {
            let percentages =
                percentages_from_value(ScalarValue::try_from_array(&arrays[1], row)?)?;
            let accuracy = if arrays.len() == 3 {
                accuracy_value(ScalarValue::try_from_array(&arrays[2], row)?)?
            } else {
                DEFAULT_ACCURACY
            };
            self.set_parameters(percentages, accuracy)?;
            let value = ScalarValue::try_from_array(&arrays[0], row)?;
            if !value.is_null() {
                self.observe_interval_basis(&value)?;
                self.set_values([numeric_value(value, self.interval_basis)?])?;
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.query()
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + self.values.capacity() * std::mem::size_of::<f64>()
            + self
                .percentages
                .as_ref()
                .map_or(0, |values| values.capacity() * std::mem::size_of::<f64>())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let values = self
            .values
            .iter()
            .map(|value| ScalarValue::Float64(Some(*value)))
            .collect::<Vec<_>>();
        let percentages = match self.percentages.as_ref() {
            None => ScalarValue::try_new_null(&DataType::List(Arc::new(Field::new(
                "item",
                DataType::Float64,
                false,
            ))))?,
            Some(values) => ScalarValue::List(ScalarValue::new_list(
                &values
                    .iter()
                    .map(|value| ScalarValue::Float64(Some(*value)))
                    .collect::<Vec<_>>(),
                &DataType::Float64,
                false,
            )),
        };
        Ok(vec![
            ScalarValue::List(ScalarValue::new_list(&values, &DataType::Float64, false)),
            percentages,
            ScalarValue::UInt64(Some(self.accuracy)),
            ScalarValue::UInt8(Some(match self.interval_basis {
                None => 0,
                Some(IntervalBasis::YearMonth) => 1,
                Some(IntervalBasis::DayTime) => 2,
            })),
        ])
    }

    fn merge_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let [values, percentages, accuracies, interval_bases] = arrays else {
            return Err(DataFusionError::Internal(
                "approximate percentile merge expects values, percentages, accuracy, and interval basis state"
                    .into(),
            ));
        };
        let values = values.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
            DataFusionError::Internal("approximate percentile values state was not a list".into())
        })?;
        let percentages = percentages
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                DataFusionError::Internal(
                    "approximate percentile percentage state was not a list".into(),
                )
            })?;
        for row in 0..values.len() {
            if !interval_bases.is_null(row) {
                let basis = match ScalarValue::try_from_array(interval_bases, row)? {
                    ScalarValue::UInt8(Some(1)) => Some(IntervalBasis::YearMonth),
                    ScalarValue::UInt8(Some(2)) => Some(IntervalBasis::DayTime),
                    ScalarValue::UInt8(Some(0)) => None,
                    other => {
                        return Err(DataFusionError::Internal(format!(
                            "invalid approximate percentile interval basis state {other:?}"
                        )));
                    }
                };
                if let Some(basis) = basis {
                    if self
                        .interval_basis
                        .is_some_and(|existing| existing != basis)
                    {
                        return Err(DataFusionError::Execution(
                            "approximate percentile does not accept mixed year-month/day-time intervals"
                                .into(),
                        ));
                    }
                    self.interval_basis = Some(basis);
                }
            }
            if !percentages.is_null(row) {
                let row_percentages = percentages.value(row);
                let parsed = (0..row_percentages.len())
                    .map(|index| {
                        numeric_value(ScalarValue::try_from_array(&row_percentages, index)?, None)
                    })
                    .collect::<Result<Vec<_>>>()?;
                let accuracy = accuracy_value(ScalarValue::try_from_array(accuracies, row)?)?;
                self.set_parameters(parsed, accuracy)?;
            }
            if values.is_null(row) {
                continue;
            }
            let row_values = values.value(row);
            let parsed = (0..row_values.len())
                .map(|index| numeric_value(ScalarValue::try_from_array(&row_values, index)?, None))
                .collect::<Result<Vec<_>>>()?;
            self.set_values(parsed)?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct Sample {
    value: f64,
    g: i64,
    delta: i64,
}

struct SparkQuantileSummary {
    relative_error: f64,
    samples: Vec<Sample>,
    head: Vec<f64>,
    count: i64,
}

impl SparkQuantileSummary {
    const COMPRESS_THRESHOLD: usize = 10_000;
    const HEAD_SIZE: usize = 50_000;

    fn new(relative_error: f64) -> Self {
        Self {
            relative_error,
            samples: Vec::new(),
            head: Vec::new(),
            count: 0,
        }
    }

    fn insert(&mut self, value: f64) {
        self.head.push(value);
        if self.head.len() >= Self::HEAD_SIZE {
            self.flush_head();
            if self.samples.len() >= Self::COMPRESS_THRESHOLD {
                self.compress();
            }
        }
    }

    fn query(&mut self, probabilities: &[f64]) -> Vec<f64> {
        self.flush_head();
        self.compress();
        if self.samples.is_empty() {
            return Vec::new();
        }
        let target_error = self
            .samples
            .iter()
            .map(|sample| sample.delta + sample.g)
            .max()
            .unwrap_or(i64::MIN)
            / 2;
        let mut ordered = probabilities
            .iter()
            .copied()
            .enumerate()
            .collect::<Vec<_>>();
        ordered.sort_by(|(_, left), (_, right)| left.total_cmp(right));
        let mut results = vec![0.0; probabilities.len()];
        let mut index = 0;
        let mut min_rank = self.samples[0].g;
        for (result_index, probability) in ordered {
            if probability <= self.relative_error {
                results[result_index] = self.samples[0].value;
            } else if probability >= 1.0 - self.relative_error {
                results[result_index] = self.samples.last().expect("non-empty").value;
            } else {
                let rank = (probability * self.count as f64).ceil() as i64;
                loop {
                    let sample = self.samples[index];
                    let max_rank = min_rank + sample.delta;
                    if max_rank - target_error <= rank && rank <= min_rank + target_error {
                        results[result_index] = sample.value;
                        break;
                    }
                    if index + 1 >= self.samples.len() {
                        results[result_index] = self.samples.last().expect("non-empty").value;
                        break;
                    }
                    index += 1;
                    min_rank += self.samples[index].g;
                }
            }
        }
        results
    }

    fn flush_head(&mut self) {
        if self.head.is_empty() {
            return;
        }
        self.head.sort_by(f64::total_cmp);
        let sorted = std::mem::take(&mut self.head);
        let mut merged = Vec::with_capacity(self.samples.len() + sorted.len());
        let mut sample_index = 0;
        for (observation_index, value) in sorted.iter().copied().enumerate() {
            while sample_index < self.samples.len() && self.samples[sample_index].value <= value {
                merged.push(self.samples[sample_index]);
                sample_index += 1;
            }
            self.count += 1;
            let delta = if merged.is_empty()
                || (sample_index == self.samples.len() && observation_index + 1 == sorted.len())
            {
                0
            } else {
                (2.0 * self.relative_error * self.count as f64).floor() as i64
            };
            merged.push(Sample { value, g: 1, delta });
        }
        merged.extend_from_slice(&self.samples[sample_index..]);
        self.samples = merged;
    }

    fn compress(&mut self) {
        if self.samples.is_empty() {
            return;
        }
        let threshold = 2.0 * self.relative_error * self.count as f64;
        let mut compressed = Vec::with_capacity(self.samples.len());
        let mut head = *self.samples.last().expect("non-empty sample summary");
        for index in (1..self.samples.len().saturating_sub(1)).rev() {
            let current = self.samples[index];
            if ((current.g + head.g + head.delta) as f64) < threshold {
                head.g += current.g;
            } else {
                compressed.push(head);
                head = current;
            }
        }
        compressed.push(head);
        let minimum = self.samples[0];
        if minimum.value <= head.value && self.samples.len() > 1 {
            compressed.push(minimum);
        }
        compressed.reverse();
        self.samples = compressed;
    }
}
