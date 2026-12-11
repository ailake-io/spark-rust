//! Spark interval arithmetic helpers for operations missing in DataFusion.

use datafusion::arrow::array::Array;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkIntervalAbsFunction {
    signature: Signature,
}

impl SparkIntervalAbsFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkIntervalAbsFunction {
    fn name(&self) -> &str {
        "spark_interval_abs"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        let [data_type] = types else {
            return Err(DataFusionError::Plan(
                "abs(interval) requires one argument".into(),
            ));
        };
        if !matches!(data_type, DataType::Interval(_)) {
            return Err(DataFusionError::Plan(format!(
                "abs(interval) requires an interval, got {data_type}"
            )));
        }
        Ok(data_type.clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [field] = args.arg_fields.as_ref() else {
            return Err(DataFusionError::Plan(
                "abs(interval) requires one argument".into(),
            ));
        };
        self.return_type(std::slice::from_ref(field.data_type()))?;
        Ok(Arc::new(
            Field::new(self.name(), field.data_type().clone(), field.is_nullable())
                .with_metadata(field.metadata().clone()),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [input] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(
                "abs(interval) requires one argument".into(),
            ));
        };
        let scalar = matches!(input, ColumnarValue::Scalar(_));
        let rows = if scalar {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let values = input.to_array(rows)?;
        let mut output = Vec::with_capacity(rows);
        for row in 0..rows {
            if values.is_null(row) {
                output.push(ScalarValue::try_new_null(values.data_type())?);
                continue;
            }
            let value = ScalarValue::try_from_array(&values, row)?;
            output.push(abs_interval(value)?);
        }
        let array = ScalarValue::iter_to_array(output.into_iter())?;
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

fn abs_interval(value: ScalarValue) -> Result<ScalarValue> {
    let overflow = || DataFusionError::Execution("abs(interval) overflow".into());
    match value {
        ScalarValue::IntervalYearMonth(Some(months)) => months
            .checked_abs()
            .map(|months| ScalarValue::IntervalYearMonth(Some(months)))
            .ok_or_else(overflow),
        ScalarValue::IntervalDayTime(Some(value)) => {
            let (days, millis) = datafusion::arrow::datatypes::IntervalDayTimeType::to_parts(value);
            let days = days.checked_abs().ok_or_else(overflow)?;
            let millis = millis.checked_abs().ok_or_else(overflow)?;
            Ok(ScalarValue::IntervalDayTime(Some(
                datafusion::arrow::datatypes::IntervalDayTimeType::make_value(days, millis),
            )))
        }
        ScalarValue::IntervalMonthDayNano(Some(value)) => Ok(ScalarValue::IntervalMonthDayNano(
            Some(datafusion::arrow::datatypes::IntervalMonthDayNano {
                months: value.months.checked_abs().ok_or_else(overflow)?,
                days: value.days.checked_abs().ok_or_else(overflow)?,
                nanoseconds: value.nanoseconds.checked_abs().ok_or_else(overflow)?,
            }),
        )),
        other => Err(DataFusionError::Execution(format!(
            "abs(interval) received non-interval {other:?}"
        ))),
    }
}
