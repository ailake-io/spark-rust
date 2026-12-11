//! Spark's `ceil(x, scale)`/`floor(x, scale)`. The value becomes a decimal
//! (integral and floating inputs use Spark's implicit decimal precision) and is
//! rounded up/down to `scale` digits; `scale` may be negative. One-argument
//! calls keep the engine's existing function.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, Decimal128Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Field, FieldRef};
use datafusion::arrow::error::ArrowError;
use datafusion::common::{DataFusionError, Result, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ScaledRounding {
    inner: ScalarUDF,
    ceil: bool,
    signature: Signature,
}

impl ScaledRounding {
    pub(crate) fn new(inner: ScalarUDF, ceil: bool) -> Self {
        Self {
            inner,
            ceil,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

/// Spark's decimal type for a numeric input (`DecimalType.forType`).
fn as_decimal(data_type: &DataType) -> Option<(u8, i8)> {
    Some(match data_type {
        DataType::Int8 | DataType::UInt8 => (3, 0),
        DataType::Int16 | DataType::UInt16 => (5, 0),
        DataType::Int32 | DataType::UInt32 => (10, 0),
        DataType::Int64 | DataType::UInt64 => (20, 0),
        DataType::Float32 => (14, 7),
        DataType::Float64 => (30, 15),
        DataType::Decimal128(p, s) => (*p, *s),
        _ => return None,
    })
}

fn result_type(input: (u8, i8), target: i64) -> (u8, i8) {
    let (precision, scale) = (i64::from(input.0), i64::from(input.1));
    let new_scale = target.clamp(0, scale.max(0));
    let mut new_precision = precision - scale + 1 + new_scale;
    if target < 0 {
        new_precision = new_precision.max(1 - target);
    }
    (new_precision.clamp(1, 38) as u8, new_scale as i8)
}

impl ScalarUDFImpl for ScaledRounding {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            // The engine's one-argument ceil/floor take any numeric type as is.
            [value] if value.is_numeric() || value == &DataType::Null => Ok(arg_types.to_vec()),
            [value, _] if as_decimal(value).is_some() || value == &DataType::Null => {
                let value = if value == &DataType::Null {
                    DataType::Int32
                } else {
                    value.clone()
                };
                Ok(vec![value, DataType::Int32])
            }
            _ => plan_err!(
                "{} expects a numeric value and an integer scale",
                self.name()
            ),
        }
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        if args.arg_fields.len() == 1 {
            return self.inner.return_field_from_args(args);
        }
        let Some(Some(target)) = args.scalar_arguments.get(1) else {
            return plan_err!("{} scale must be a constant integer", self.name());
        };
        let target = scalar_i64(target)?;
        if !(-38..=38).contains(&target) {
            return plan_err!(
                "{} scale must be between -38 and 38, got {target}",
                self.name()
            );
        }
        let Some(input) = as_decimal(args.arg_fields[0].data_type()) else {
            return plan_err!("{} expects a numeric value", self.name());
        };
        let (precision, scale) = result_type(input, target);
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Decimal128(precision, scale),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() == 1 {
            return self.inner.invoke_with_args(args);
        }
        let ColumnarValue::Scalar(target) = &args.args[1] else {
            return exec_err!("{} scale must be a constant integer", self.name());
        };
        let target = scalar_i64(target)?;
        let DataType::Decimal128(out_precision, out_scale) = args.return_field.data_type().clone()
        else {
            return exec_err!("{} has an unexpected return type", self.name());
        };
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let value = args.args[0].to_array(args.number_rows)?;
        let Some((precision, scale)) = as_decimal(value.data_type()) else {
            return exec_err!("{} expects a numeric value", self.name());
        };
        let decimal = cast(&value, &DataType::Decimal128(precision, scale))?;
        // Scale is within [-38, 38] (checked while planning) and the input
        // scale is at most 38, so both powers fit i128; the product may not.
        let drop_digits = u32::try_from(i64::from(scale) - target).unwrap_or(0);
        let factor = 10_i128
            .checked_pow(drop_digits)
            .ok_or_else(|| DataFusionError::Execution(format!("{} overflow", self.name())))?;
        let restore = 10_i128.pow(u32::try_from(-target).unwrap_or(0));
        let rounded: Decimal128Array =
            decimal
                .as_primitive::<Decimal128Type>()
                .try_unary(|unscaled| {
                    let quotient = if self.ceil {
                        -(-unscaled).div_euclid(factor)
                    } else {
                        unscaled.div_euclid(factor)
                    };
                    quotient.checked_mul(restore).ok_or_else(|| {
                        ArrowError::ComputeError("ceil/floor result overflows DECIMAL(38)".into())
                    })
                })?;
        let rounded: ArrayRef =
            Arc::new(rounded.with_precision_and_scale(out_precision, out_scale)?);
        if scalar {
            ScalarValue::try_from_array(&rounded, 0).map(ColumnarValue::Scalar)
        } else {
            Ok(ColumnarValue::Array(rounded))
        }
    }
}

fn scalar_i64(value: &ScalarValue) -> Result<i64> {
    match value.cast_to(&DataType::Int64)? {
        ScalarValue::Int64(Some(value)) => Ok(value),
        _ => plan_err!("ceil/floor scale must be a non-NULL integer"),
    }
}
