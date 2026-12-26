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

/// Spark's ANSI `make_interval`: an overflow raises instead of DataFusion's
/// NULL, so the result is NULL only for a NULL argument.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkMakeIntervalFunction {
    inner: datafusion_spark::function::datetime::make_interval::SparkMakeInterval,
}

impl SparkMakeIntervalFunction {
    pub(crate) fn new() -> Self {
        Self {
            inner: datafusion_spark::function::datetime::make_interval::SparkMakeInterval::new(),
        }
    }
}

impl ScalarUDFImpl for SparkMakeIntervalFunction {
    fn name(&self) -> &str {
        "make_interval"
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types: Vec<_> = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        // Spark casts a seconds column to DECIMAL(18, 6); a cast that may
        // overflow (bigint, floating point, wider decimals) is nullable.
        // Literals here are folded constants (`1` arrives as Int64).
        let secs_may_overflow = args.scalar_arguments.get(6).is_some_and(|s| s.is_none())
            && args.arg_fields.get(6).is_some_and(|f| match f.data_type() {
                DataType::Int64 | DataType::UInt64 | DataType::Float32 | DataType::Float64 => true,
                DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => {
                    i16::from(*p) - i16::from(*s) > 12 || *s > 6
                }
                _ => false,
            });
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(&types)?,
            secs_may_overflow || args.arg_fields.iter().any(|f| f.is_nullable()),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ansi = args.config_options.execution.enable_ansi_mode;
        let rows = args.number_rows;
        let inputs = args
            .args
            .iter()
            .map(|value| value.to_array(rows))
            .collect::<Result<Vec<_>>>()?;
        let result = self.inner.invoke_with_args(args)?;
        if !ansi {
            return Ok(result);
        }
        let output = result.to_array(rows)?;
        for row in 0..rows {
            if !output.is_null(row) || inputs.iter().any(|input| input.is_null(row)) {
                continue;
            }
            // Spark casts the seconds to DECIMAL(18, 6) first.
            let seconds = inputs
                .get(6)
                .and_then(|secs| ScalarValue::try_from_array(secs, row).ok())
                .and_then(|secs| secs.cast_to(&DataType::Float64).ok());
            if let Some(ScalarValue::Float64(Some(secs))) = seconds {
                if !(secs.abs() < 1e12) {
                    return Err(DataFusionError::Execution(format!(
                        "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION]  {secs} cannot be represented as Decimal(18, 6). If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error, and return NULL instead. SQLSTATE: 22003"
                    )));
                }
            }
            return Err(DataFusionError::Execution(
                "[ARITHMETIC_OVERFLOW] overflow. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error. SQLSTATE: 22003".into(),
            ));
        }
        Ok(result)
    }
}
