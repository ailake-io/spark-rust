//! Native Spark SQL `sign` and `log1p` implementations.

use datafusion::arrow::array::{
    Array, Float64Array, IntervalDayTimeArray, IntervalMonthDayNanoArray, IntervalYearMonthArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, IntervalUnit};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct UnaryMathFunction {
    name: &'static str,
    signature: Signature,
}

impl UnaryMathFunction {
    pub(crate) fn new(name: &'static str) -> Self {
        Self {
            name,
            signature: Signature::one_of(vec![TypeSignature::Any(1)], Volatility::Immutable),
        }
    }

    fn is_supported(&self, data_type: &DataType) -> bool {
        is_numeric_or_null(data_type)
            || (matches!(self.name, "sign" | "signum") && is_interval(data_type))
    }
}

fn is_interval(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Interval(_))
}

fn interval_signs(array: &dyn Array) -> Option<Vec<Option<f64>>> {
    let sign = |negative: bool, zero: bool| {
        if zero {
            0.0
        } else if negative {
            -1.0
        } else {
            1.0
        }
    };
    match array.data_type() {
        DataType::Interval(IntervalUnit::YearMonth) => {
            let values = array.as_any().downcast_ref::<IntervalYearMonthArray>()?;
            Some(
                values
                    .iter()
                    .map(|value| value.map(|months| sign(months < 0, months == 0)))
                    .collect(),
            )
        }
        DataType::Interval(IntervalUnit::DayTime) => {
            let values = array.as_any().downcast_ref::<IntervalDayTimeArray>()?;
            Some(
                values
                    .iter()
                    .map(|value| {
                        value.map(|interval| {
                            let total =
                                interval.days as i128 * 86_400_000 + interval.milliseconds as i128;
                            sign(total < 0, total == 0)
                        })
                    })
                    .collect(),
            )
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            let values = array.as_any().downcast_ref::<IntervalMonthDayNanoArray>()?;
            Some(
                values
                    .iter()
                    .map(|value| {
                        value.map(|interval| {
                            // Components of a normalized interval share a sign;
                            // the first non-zero component decides.
                            let first = [
                                interval.months as i128,
                                interval.days as i128,
                                interval.nanoseconds as i128,
                            ]
                            .into_iter()
                            .find(|component| *component != 0)
                            .unwrap_or(0);
                            sign(first < 0, first == 0)
                        })
                    })
                    .collect(),
            )
        }
        _ => None,
    }
}

impl ScalarUDFImpl for UnaryMathFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.len() != 1 || !self.is_supported(&argument_types[0]) {
            return Err(DataFusionError::Plan(format!(
                "{} expects one numeric argument, got {argument_types:?}",
                self.name
            )));
        }
        Ok(DataType::Float64)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let data_type = self.return_type(&types)?;
        let nullable = args.arg_fields[0].is_nullable() || types[0] == DataType::Null;
        Ok(Arc::new(Field::new(self.name, data_type, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let input = args.args.first().ok_or_else(|| {
            DataFusionError::Execution(format!("{} expects one argument", self.name))
        })?;
        let input_type = input.data_type();
        self.return_type(&[input_type.clone()])?;
        let values = ColumnarValue::values_to_arrays(std::slice::from_ref(input))?;
        if is_interval(&input_type) {
            let signs = interval_signs(&*values[0]).ok_or_else(|| {
                DataFusionError::Internal("interval cast did not produce an interval array".into())
            })?;
            return Ok(ColumnarValue::Array(Arc::new(Float64Array::from(signs))));
        }
        let array = cast(&values[0], &DataType::Float64)?;
        let floats = array
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                DataFusionError::Internal("numeric cast did not produce Float64Array".into())
            })?;
        let output = floats
            .iter()
            .map(|value| {
                value.map(|x| match self.name {
                    "sign" | "signum" => {
                        if x == 0.0 {
                            x
                        } else {
                            x.signum()
                        }
                    }
                    "log1p" => x.ln_1p(),
                    _ => unreachable!("registered unary math function"),
                })
            })
            .collect::<Vec<_>>();
        Ok(ColumnarValue::Array(Arc::new(Float64Array::from(output))))
    }
}

fn is_numeric_or_null(data_type: &DataType) -> bool {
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
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
            | DataType::Null
    )
}
