//! Spark's SQL `TIME` precision is microseconds, while DataFusion providers
//! commonly return nanosecond TIME values.

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature, Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkTimeMicrosecondFunction {
    signature: Signature,
}

impl SparkTimeMicrosecondFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(1), TypeSignature::Any(3)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for SparkTimeMicrosecondFunction {
    fn name(&self) -> &str {
        "spark_time_microsecond"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Time64(TimeUnit::Microsecond))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 1 && args.args.len() != 3 {
            return Err(DataFusionError::Execution(format!(
                "spark_time_microsecond expects one or three arguments, got {}",
                args.args.len()
            )));
        }
        let adjust = if args.args.len() == 3 {
            match scalar_at(&args.args[2], 0)? {
                ScalarValue::Utf8(Some(pattern))
                | ScalarValue::LargeUtf8(Some(pattern))
                | ScalarValue::Utf8View(Some(pattern)) => pattern.contains("SSSSSS"),
                _ => false,
            }
        } else {
            false
        };
        let all_scalar = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let rows = if all_scalar { 1 } else { args.number_rows };
        let mut output = Vec::with_capacity(rows);
        for row in 0..rows {
            output.push(scalar_to_microseconds(
                &scalar_at(&args.args[0], row)?,
                adjust,
            )?);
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

/// Internal identity wrapper used to keep explicit TIME casts distinguishable
/// from typed TIME literals after SQL parsing and analyzer rewrites.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkExplicitTimeCastFunction {
    signature: Signature,
}

impl SparkExplicitTimeCastFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(vec![TypeSignature::Any(2)], Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkExplicitTimeCastFunction {
    fn name(&self) -> &str {
        "spark_explicit_time_cast"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        arg_types.first().cloned().ok_or_else(|| {
            DataFusionError::Execution(
                "spark_explicit_time_cast expects a value and a marker".to_string(),
            )
        })
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 2 || arg_types[1] != DataType::Boolean {
            return Err(DataFusionError::Execution(
                "spark_explicit_time_cast expects a value and a boolean marker".to_string(),
            ));
        }
        Ok(arg_types.to_vec())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        args.args.first().cloned().ok_or_else(|| {
            DataFusionError::Execution(
                "spark_explicit_time_cast expects a value and a marker".to_string(),
            )
        })
    }
}

fn scalar_at(value: &ColumnarValue, row: usize) -> Result<ScalarValue> {
    match value {
        ColumnarValue::Scalar(value) => Ok(value.clone()),
        ColumnarValue::Array(array) => ScalarValue::try_from_array(array, row),
    }
}

fn scalar_to_microseconds(value: &ScalarValue, adjust_fraction: bool) -> Result<ScalarValue> {
    match value {
        ScalarValue::Time64Nanosecond(Some(mut value)) => {
            if adjust_fraction {
                let fraction = value.rem_euclid(1_000_000_000);
                if fraction < 1_000_000 {
                    value = value - fraction + fraction * 1_000;
                }
            }
            Ok(ScalarValue::Time64Microsecond(Some(value / 1_000)))
        }
        ScalarValue::Time64Nanosecond(None)
        | ScalarValue::Time64Microsecond(None)
        | ScalarValue::Null => Ok(ScalarValue::Time64Microsecond(None)),
        ScalarValue::Time64Microsecond(Some(value)) => {
            Ok(ScalarValue::Time64Microsecond(Some(*value)))
        }
        other => Err(DataFusionError::Execution(format!(
            "spark_time_microsecond received {}",
            other.data_type()
        ))),
    }
}
