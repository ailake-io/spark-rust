//! Spark's continuous `median` aggregate.
//!
//! DataFusion's built-in median accepts numeric values only. Spark also accepts
//! ANSI year-month/day-time intervals and TIME. This UDAF replaces `median`:
//! temporal inputs use the local accumulator below, every other input is
//! delegated unchanged to DataFusion's median (including its coercion and
//! groups accumulator).

use std::mem::size_of_val;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ListArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, IntervalUnit, TimeUnit};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, GroupsAccumulator, Signature, Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkMedianFunction {
    signature: Signature,
    numeric: AggregateUDF,
}

impl SparkMedianFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            numeric: datafusion::functions_aggregate::median::median_udaf()
                .as_ref()
                .clone(),
        }
    }
}

impl AggregateUDFImpl for SparkMedianFunction {
    fn name(&self) -> &str {
        "median"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if let [data_type] = arg_types {
            if is_temporal_type(data_type) {
                return Ok(arg_types.to_vec());
            }
        }
        let fields = arg_types
            .iter()
            .map(|data_type| Arc::new(Field::new("item", data_type.clone(), true)))
            .collect::<Vec<_>>();
        Ok(fields_with_udf(&fields, &self.numeric)?
            .iter()
            .map(|field| field.data_type().clone())
            .collect())
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [data_type] if is_temporal_type(data_type) => Ok(data_type.clone()),
            _ => self.numeric.return_type(args),
        }
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        let types = arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        Ok(Arc::new(crate::try_avg::interval_result_field(
            Field::new(self.name(), self.return_type(&types)?, true),
            arg_fields.first(),
        )))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let input = args
            .input_fields
            .first()
            .ok_or_else(|| DataFusionError::Plan("median requires a value argument".to_owned()))?;
        if !is_temporal_type(input.data_type()) {
            return self.numeric.state_fields(args);
        }
        let values = DataType::List(Arc::new(Field::new(
            "item",
            input.data_type().clone(),
            false,
        )));
        Ok(vec![Arc::new(Field::new(
            format!("{}_values", args.name),
            values,
            false,
        ))])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let return_type = args.return_type().clone();
        if !is_temporal_type(&return_type) {
            return self.numeric.accumulator(args);
        }
        Ok(Box::new(TemporalMedianAccumulator {
            return_type,
            values: Vec::new(),
        }))
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        !is_temporal_type(args.return_type()) && self.numeric.groups_accumulator_supported(args)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        self.numeric.create_groups_accumulator(args)
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.numeric.inner().order_sensitivity()
    }
}

fn is_temporal_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::DayTime)
            | DataType::Interval(IntervalUnit::MonthDayNano)
            | DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
            | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond)
    )
}

#[derive(Debug)]
struct TemporalMedianAccumulator {
    return_type: DataType,
    values: Vec<ScalarValue>,
}

impl TemporalMedianAccumulator {
    fn push(&mut self, value: ScalarValue) -> Result<()> {
        if value.is_null() {
            return Ok(());
        }
        if self.values.len() == 1_000_000 {
            return Err(DataFusionError::Execution(
                "median exceeds the local value limit of 1000000".to_owned(),
            ));
        }
        self.values.push(value);
        Ok(())
    }

    fn sorted(&self) -> Vec<ScalarValue> {
        let mut values = self.values.clone();
        values.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        values
    }

    fn median(&self) -> Result<ScalarValue> {
        if self.values.is_empty() {
            return ScalarValue::try_new_null(&self.return_type);
        }
        let values = self.sorted();
        let interval_basis = interval_basis(&values);
        let middle = values.len() / 2;
        if values.len() % 2 == 1 {
            return Ok(values[middle].clone());
        }
        let lower = coordinate(&values[middle - 1], interval_basis)?;
        let upper = coordinate(&values[middle], interval_basis)?;
        // Spark interpolates the complete value at p = 0.5, then truncates the
        // result toward zero to the interval/TIME storage precision. Truncating
        // the delta first is incorrect for negative values and intervals that
        // cross zero (for example, (-3 + 2) / 2 is 0, not -3 + 5 / 2 = -1).
        let midpoint = lower
            .checked_add(upper)
            .ok_or_else(|| DataFusionError::Execution("median midpoint overflow".into()))?
            / 2;
        scalar_from_coordinate(&self.return_type, midpoint, interval_basis)
    }
}

#[derive(Clone, Copy)]
enum IntervalBasis {
    YearMonth,
    DayTime,
}

fn interval_basis(values: &[ScalarValue]) -> IntervalBasis {
    if values.iter().any(|value| {
        matches!(value, ScalarValue::IntervalMonthDayNano(Some(value)) if value.months != 0)
    }) {
        IntervalBasis::YearMonth
    } else if values.iter().any(|value| {
        matches!(value, ScalarValue::IntervalMonthDayNano(Some(value)) if value.days != 0 || value.nanoseconds != 0)
    }) {
        IntervalBasis::DayTime
    } else {
        IntervalBasis::YearMonth
    }
}

fn coordinate(value: &ScalarValue, interval_basis: IntervalBasis) -> Result<i128> {
    let invalid =
        || DataFusionError::Internal(format!("unexpected temporal median value {value:?}"));
    Ok(match value {
        ScalarValue::IntervalYearMonth(Some(months)) => i128::from(*months),
        ScalarValue::IntervalDayTime(Some(packed)) => {
            i128::from(packed.days) * 86_400_000 + i128::from(packed.milliseconds)
        }
        ScalarValue::IntervalMonthDayNano(Some(value)) => match interval_basis {
            IntervalBasis::YearMonth if value.days == 0 && value.nanoseconds == 0 => {
                i128::from(value.months)
            }
            IntervalBasis::DayTime if value.months == 0 => {
                i128::from(value.days) * 86_400_000_000_000 + i128::from(value.nanoseconds)
            }
            _ => return Err(invalid()),
        },
        ScalarValue::Time32Second(Some(value)) => i128::from(*value),
        ScalarValue::Time32Millisecond(Some(value)) => i128::from(*value),
        ScalarValue::Time64Microsecond(Some(value)) => i128::from(*value),
        ScalarValue::Time64Nanosecond(Some(value)) => i128::from(*value),
        _ => return Err(invalid()),
    })
}

fn scalar_from_coordinate(
    data_type: &DataType,
    value: i128,
    interval_basis: IntervalBasis,
) -> Result<ScalarValue> {
    let overflow = || DataFusionError::Execution(format!("median result overflows {data_type}"));
    Ok(match data_type {
        DataType::Interval(IntervalUnit::YearMonth) => {
            ScalarValue::IntervalYearMonth(Some(i32::try_from(value).map_err(|_| overflow())?))
        }
        DataType::Interval(IntervalUnit::DayTime) => {
            let day_ms = 86_400_000_i128;
            let days = value / day_ms;
            let millis = value % day_ms;
            ScalarValue::IntervalDayTime(Some(
                datafusion::arrow::datatypes::IntervalDayTimeType::make_value(
                    i32::try_from(days).map_err(|_| overflow())?,
                    i32::try_from(millis).map_err(|_| overflow())?,
                ),
            ))
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => match interval_basis {
            IntervalBasis::YearMonth => ScalarValue::IntervalMonthDayNano(Some(
                datafusion::arrow::datatypes::IntervalMonthDayNanoType::make_value(
                    i32::try_from(value).map_err(|_| overflow())?,
                    0,
                    0,
                ),
            )),
            IntervalBasis::DayTime => {
                let day_ns = 86_400_000_000_000_i128;
                let days = value / day_ns;
                let nanos = value % day_ns;
                ScalarValue::IntervalMonthDayNano(Some(
                    datafusion::arrow::datatypes::IntervalMonthDayNanoType::make_value(
                        0,
                        i32::try_from(days).map_err(|_| overflow())?,
                        i64::try_from(nanos).map_err(|_| overflow())?,
                    ),
                ))
            }
        },
        DataType::Time32(TimeUnit::Second) => {
            ScalarValue::Time32Second(Some(i32::try_from(value).map_err(|_| overflow())?))
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            ScalarValue::Time32Millisecond(Some(i32::try_from(value).map_err(|_| overflow())?))
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            ScalarValue::Time64Microsecond(Some(i64::try_from(value).map_err(|_| overflow())?))
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            ScalarValue::Time64Nanosecond(Some(i64::try_from(value).map_err(|_| overflow())?))
        }
        _ => {
            return Err(DataFusionError::Internal(format!(
                "unsupported temporal median result type {data_type}"
            )));
        }
    })
}

impl Accumulator for TemporalMedianAccumulator {
    fn update_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let [values] = arrays else {
            return Err(DataFusionError::Internal(format!(
                "median expects one input array, got {}",
                arrays.len()
            )));
        };
        for row in 0..values.len() {
            self.push(ScalarValue::try_from_array(values, row)?)?;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.median()
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.values.capacity() * size_of::<ScalarValue>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::List(ScalarValue::new_list(
            &self.values,
            &self.return_type,
            false,
        ))])
    }

    fn merge_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let [state] = arrays else {
            return Err(DataFusionError::Internal(
                "median merge expects one values state".to_owned(),
            ));
        };
        let state = state
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| DataFusionError::Internal("median state was not a list".to_owned()))?;
        for row in 0..state.len() {
            if state.is_null(row) {
                continue;
            }
            let values = state.value(row);
            for index in 0..values.len() {
                self.push(ScalarValue::try_from_array(&values, index)?)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interpolates_ansi_intervals_and_time_at_storage_precision() {
        assert_eq!(
            scalar_from_coordinate(
                &DataType::Interval(IntervalUnit::YearMonth),
                5,
                IntervalBasis::YearMonth,
            )
            .unwrap(),
            ScalarValue::IntervalYearMonth(Some(5))
        );
        assert_eq!(
            scalar_from_coordinate(
                &DataType::Interval(IntervalUnit::DayTime),
                43_200_000,
                IntervalBasis::DayTime,
            )
            .unwrap(),
            ScalarValue::IntervalDayTime(Some(
                datafusion::arrow::datatypes::IntervalDayTimeType::make_value(0, 43_200_000)
            ))
        );
        assert_eq!(
            scalar_from_coordinate(
                &DataType::Time64(TimeUnit::Microsecond),
                4_500_000,
                IntervalBasis::DayTime,
            )
            .unwrap(),
            ScalarValue::Time64Microsecond(Some(4_500_000))
        );
    }

    #[test]
    fn ignores_nulls_and_returns_null_for_empty_input() {
        let mut accumulator = TemporalMedianAccumulator {
            return_type: DataType::Time64(TimeUnit::Microsecond),
            values: Vec::new(),
        };
        accumulator
            .push(ScalarValue::Time64Microsecond(None))
            .unwrap();
        assert_eq!(
            accumulator.evaluate().unwrap(),
            ScalarValue::Time64Microsecond(None)
        );
    }

    #[test]
    fn midpoint_truncates_complete_negative_and_cross_zero_intervals() {
        let mut year_month = TemporalMedianAccumulator {
            return_type: DataType::Interval(IntervalUnit::YearMonth),
            values: vec![
                ScalarValue::IntervalYearMonth(Some(-3)),
                ScalarValue::IntervalYearMonth(Some(2)),
            ],
        };
        assert_eq!(
            year_month.evaluate().unwrap(),
            ScalarValue::IntervalYearMonth(Some(0))
        );

        let mut day_time = TemporalMedianAccumulator {
            return_type: DataType::Interval(IntervalUnit::DayTime),
            values: vec![
                ScalarValue::new_interval_dt(0, -3),
                ScalarValue::new_interval_dt(0, 2),
            ],
        };
        assert_eq!(
            day_time.evaluate().unwrap(),
            ScalarValue::new_interval_dt(0, 0)
        );

        // A negative midpoint between two values also needs truncation after
        // interpolation: (-3 + -2) / 2 truncates to -2, not -3 + 1 / 2 = -3.
        day_time.values = vec![
            ScalarValue::new_interval_dt(0, -3),
            ScalarValue::new_interval_dt(0, -2),
        ];
        assert_eq!(
            day_time.evaluate().unwrap(),
            ScalarValue::new_interval_dt(0, -2)
        );
    }
}
