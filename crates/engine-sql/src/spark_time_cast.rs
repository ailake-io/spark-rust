//! Spark's SQL `TIME` precision is microseconds, while DataFusion providers
//! commonly return nanosecond TIME values.

use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;

const TIME_PRECISION_METADATA: &str = "spark.time.precision";

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkTimeMicrosecondFunction {
    signature: Signature,
}

impl SparkTimeMicrosecondFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Any(1),
                    TypeSignature::Any(2),
                    TypeSignature::Any(3),
                ],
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

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() == 2 {
            let precision = args
                .scalar_arguments
                .get(1)
                .and_then(|value| value.as_ref().copied())
                .map(time_precision)
                .transpose()?
                .unwrap_or(6);
            let mut metadata = std::collections::HashMap::new();
            metadata.insert(TIME_PRECISION_METADATA.to_string(), precision.to_string());
            return Ok(Arc::new(
                Field::new(
                    self.name(),
                    time_data_type(precision),
                    args.arg_fields[0].is_nullable(),
                )
                .with_metadata(metadata),
            ));
        }
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Time64(TimeUnit::Microsecond),
            args.arg_fields
                .first()
                .is_none_or(|field| field.is_nullable()),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 1 && args.args.len() != 2 && args.args.len() != 3 {
            return Err(DataFusionError::Execution(format!(
                "spark_time_microsecond expects one, two, or three arguments, got {}",
                args.args.len()
            )));
        }
        let precision = if args.args.len() == 2 {
            Some(time_precision(&scalar_at(&args.args[1], 0)?)?)
        } else {
            None
        };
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
            let value = scalar_at(&args.args[0], row)?;
            output.push(match precision {
                Some(precision) => scalar_to_time_precision(&value, precision)?,
                None => scalar_to_microseconds(&value, adjust)?,
            });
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

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        args.arg_fields.first().cloned().ok_or_else(|| {
            DataFusionError::Execution(
                "spark_explicit_time_cast expects a value and a marker".to_string(),
            )
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        args.args.first().cloned().ok_or_else(|| {
            DataFusionError::Execution(
                "spark_explicit_time_cast expects a value and a marker".to_string(),
            )
        })
    }
}

fn time_precision(value: &ScalarValue) -> Result<u8> {
    let value = match value {
        ScalarValue::Int8(Some(value)) => i64::from(*value),
        ScalarValue::Int16(Some(value)) => i64::from(*value),
        ScalarValue::Int32(Some(value)) => i64::from(*value),
        ScalarValue::Int64(Some(value)) => *value,
        ScalarValue::UInt8(Some(value)) => i64::from(*value),
        ScalarValue::UInt16(Some(value)) => i64::from(*value),
        ScalarValue::UInt32(Some(value)) => i64::from(*value),
        ScalarValue::UInt64(Some(value)) => i64::try_from(*value).unwrap_or(i64::MAX),
        ScalarValue::Null => {
            return Err(DataFusionError::Plan(
                "TIME precision cannot be NULL".into(),
            ));
        }
        other => {
            return Err(DataFusionError::Plan(format!(
                "TIME precision must be an integer, got {}",
                other.data_type()
            )));
        }
    };
    u8::try_from(value)
        .ok()
        .filter(|precision| *precision <= 6)
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "TIME precision must be between 0 and 6, got {value}"
            ))
        })
}

fn time_data_type(precision: u8) -> DataType {
    match precision {
        0 => DataType::Time32(TimeUnit::Second),
        1..=3 => DataType::Time32(TimeUnit::Millisecond),
        _ => DataType::Time64(TimeUnit::Microsecond),
    }
}

fn scalar_to_time_precision(value: &ScalarValue, precision: u8) -> Result<ScalarValue> {
    let nanos = match value {
        ScalarValue::Time32Second(Some(value)) => i64::from(*value) * 1_000_000_000,
        ScalarValue::Time32Millisecond(Some(value)) => i64::from(*value) * 1_000_000,
        ScalarValue::Time64Microsecond(Some(value)) => *value * 1_000,
        ScalarValue::Time64Nanosecond(Some(value)) => *value,
        ScalarValue::Null
        | ScalarValue::Time32Second(None)
        | ScalarValue::Time32Millisecond(None)
        | ScalarValue::Time64Microsecond(None)
        | ScalarValue::Time64Nanosecond(None) => {
            return Ok(match time_data_type(precision) {
                DataType::Time32(TimeUnit::Second) => ScalarValue::Time32Second(None),
                DataType::Time32(TimeUnit::Millisecond) => ScalarValue::Time32Millisecond(None),
                _ => ScalarValue::Time64Microsecond(None),
            });
        }
        other => {
            return Err(DataFusionError::Execution(format!(
                "spark_time_microsecond received {}",
                other.data_type()
            )));
        }
    };
    let quantum = 10_i64.pow(u32::from(9 - precision));
    let quantized_nanos = nanos.div_euclid(quantum) * quantum;
    Ok(match time_data_type(precision) {
        DataType::Time32(TimeUnit::Second) => {
            ScalarValue::Time32Second(Some((quantized_nanos / 1_000_000_000) as i32))
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            ScalarValue::Time32Millisecond(Some((quantized_nanos / 1_000_000) as i32))
        }
        _ => ScalarValue::Time64Microsecond(Some(quantized_nanos / 1_000)),
    })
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
