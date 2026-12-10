//! Native Spark SQL `bround` with HALF_EVEN rounding.
//!
//! The scalar function preserves integer/floating types and derives the
//! rounded decimal precision/scale from Spark's constant scale argument.

use bigdecimal::{BigDecimal, RoundingMode};
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;

const MAX_FLOAT_SCALE: i32 = 1000;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct BRoundFunction {
    signature: Signature,
}

impl BRoundFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(1), TypeSignature::Any(2)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for BRoundFunction {
    fn name(&self) -> &str {
        "bround"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        let (value_type, _) = validate_types(argument_types)?;
        output_type(value_type, 0)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let (value_type, has_scale) = validate_types(&types)?;
        let scale = if has_scale {
            match args.scalar_arguments.get(1).copied().flatten() {
                Some(value) => scale_from_scalar(value)?.unwrap_or(0),
                None if is_decimal(value_type) => {
                    return Err(DataFusionError::Plan(
                        "bround scale must be a constant INT literal when rounding DECIMAL, so its output type can be determined".into(),
                    ));
                }
                // DataFusion exposes only bare literal arguments here. A
                // foldable expression such as `-1` or `CAST(1 AS INT)` is
                // evaluated as a scalar at execution, but its value is not
                // available to derive the output type. Non-decimal Spark
                // numeric types preserve their type for every scale.
                None => 0,
            }
        } else {
            0
        };
        let data_type = output_type(value_type, scale)?;
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        let (input_type, has_scale) = validate_types(&types)?;
        let output_type = args.return_type().clone();
        let (scale, scale_is_null) = if has_scale {
            let ColumnarValue::Scalar(value) = &args.args[1] else {
                return Err(DataFusionError::Execution(
                    "bround scale must be a constant INT".into(),
                ));
            };
            match scale_from_scalar(value)? {
                Some(scale) => (scale, false),
                None => (0, true),
            }
        } else {
            (0, false)
        };
        let scalar_result = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let rows = if scalar_result {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let input = args.args[0].clone().into_array(rows)?;
        let null_output = scale_is_null;
        let mut output = Vec::with_capacity(rows);
        for row in 0..rows {
            if null_output {
                output.push(ScalarValue::try_new_null(&output_type)?);
                continue;
            }
            let value = ScalarValue::try_from_array(&input, row)?;
            output.push(round_scalar(
                value,
                input_type,
                &output_type,
                scale,
                args.config_options.execution.enable_ansi_mode,
            )?);
        }
        let array: ArrayRef = ScalarValue::iter_to_array(output)?;
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

fn validate_types(types: &[DataType]) -> Result<(&DataType, bool)> {
    match types {
        [value] if is_spark_numeric(value) => Ok((value, false)),
        [value, scale] if is_integer_type(scale) && is_spark_numeric(value) => Ok((value, true)),
        [value, DataType::Null] if is_spark_numeric(value) => Ok((value, true)),
        [value, scale] if is_spark_numeric(value) => Err(DataFusionError::Plan(format!(
            "bround scale must be INT, got {scale}"
        ))),
        [value] => Err(DataFusionError::Plan(format!(
            "bround expects a numeric value, got {value}"
        ))),
        [_, _] => Err(DataFusionError::Plan(
            "bround scale must be INT or NULL".into(),
        )),
        _ => Err(DataFusionError::Plan(format!(
            "bround expects one or two arguments, got {}",
            types.len()
        ))),
    }
}

fn is_spark_numeric(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
    )
}

fn is_decimal(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Decimal32(_, _) | DataType::Decimal64(_, _) | DataType::Decimal128(_, _)
    )
}

fn is_integer_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    )
}

fn scale_from_scalar(value: &ScalarValue) -> Result<Option<i32>> {
    let scale = match value {
        ScalarValue::Int8(value) => value.map(i32::from),
        ScalarValue::Int16(value) => value.map(i32::from),
        ScalarValue::Int32(value) => *value,
        ScalarValue::Int64(value) => value
            .map(i32::try_from)
            .transpose()
            .map_err(|_| DataFusionError::Plan("bround scale is out of INT range".into()))?,
        ScalarValue::Null => None,
        other => {
            return Err(DataFusionError::Plan(format!(
                "bround scale must be a constant INT, got {other:?}"
            )));
        }
    };
    Ok(scale)
}

fn output_type(input: &DataType, scale: i32) -> Result<DataType> {
    let decimal = |precision: u8, input_scale: i8, constructor: fn(u8, i8) -> DataType| {
        let p = i32::from(precision);
        let s = i32::from(input_scale);
        if scale < 0 {
            let integral_digits = p.saturating_sub(s).saturating_add(1);
            let requested_precision = (-i64::from(scale) + 1).min(i64::from(u8::MAX)) as i32;
            let new_precision = integral_digits.max(requested_precision).clamp(1, 38) as u8;
            constructor(new_precision, 0)
        } else {
            let new_scale = s.min(scale).clamp(0, 38) as i8;
            let new_precision = (p - s + 1 + i32::from(new_scale)).clamp(1, 38) as u8;
            constructor(new_precision, new_scale)
        }
    };
    Ok(match input {
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) => {
            decimal(*p, *s, DataType::Decimal128)
        }
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64 => input.clone(),
        other => {
            return Err(DataFusionError::Plan(format!(
                "bround does not support {other}"
            )));
        }
    })
}

fn round_scalar(
    value: ScalarValue,
    input_type: &DataType,
    output_type: &DataType,
    scale: i32,
    ansi: bool,
) -> Result<ScalarValue> {
    if value.is_null() {
        return ScalarValue::try_new_null(output_type);
    }
    match value {
        ScalarValue::Float32(Some(value)) => {
            if !value.is_finite() {
                Ok(ScalarValue::Float32(Some(value)))
            } else {
                let rounded = round_float(value as f64, scale)? as f32;
                Ok(ScalarValue::Float32(Some(rounded)))
            }
        }
        ScalarValue::Float64(Some(value)) => {
            if !value.is_finite() {
                Ok(ScalarValue::Float64(Some(value)))
            } else {
                Ok(ScalarValue::Float64(Some(round_float(value, scale)?)))
            }
        }
        ScalarValue::Int8(Some(value)) => {
            Ok(ScalarValue::Int8(Some(
                round_integer(i128::from(value), scale, 8, ansi)? as i8,
            )))
        }
        ScalarValue::Int16(Some(value)) => {
            Ok(ScalarValue::Int16(Some(
                round_integer(i128::from(value), scale, 16, ansi)? as i16,
            )))
        }
        ScalarValue::Int32(Some(value)) => {
            Ok(ScalarValue::Int32(Some(
                round_integer(i128::from(value), scale, 32, ansi)? as i32,
            )))
        }
        ScalarValue::Int64(Some(value)) => {
            Ok(ScalarValue::Int64(Some(
                round_integer(i128::from(value), scale, 64, ansi)? as i64,
            )))
        }
        ScalarValue::Decimal32(Some(value), _, input_scale) => {
            round_decimal(i128::from(value), input_scale, output_type, scale)
        }
        ScalarValue::Decimal64(Some(value), _, input_scale) => {
            round_decimal(i128::from(value), input_scale, output_type, scale)
        }
        ScalarValue::Decimal128(Some(value), _, input_scale) => {
            round_decimal(value, input_scale, output_type, scale)
        }
        other => Err(DataFusionError::Execution(format!(
            "bround received unsupported {} value {other:?}",
            input_type
        ))),
    }
}

fn round_integer(value: i128, scale: i32, bits: u32, ansi: bool) -> Result<i128> {
    if scale >= 0 {
        return Ok(value);
    }
    if scale < -20 {
        return Ok(0);
    }
    let rounded =
        BigDecimal::from(value).with_scale_round(i64::from(scale), RoundingMode::HalfEven);
    let result = rounded
        .with_scale(0)
        .to_string()
        .parse::<i128>()
        .map_err(|_| DataFusionError::Execution("bround integer overflow".into()))?;
    let (min, max) = match bits {
        8 => (i128::from(i8::MIN), i128::from(i8::MAX)),
        16 => (i128::from(i16::MIN), i128::from(i16::MAX)),
        32 => (i128::from(i32::MIN), i128::from(i32::MAX)),
        _ => (i128::from(i64::MIN), i128::from(i64::MAX)),
    };
    if result < min || result > max {
        if ansi {
            return Err(DataFusionError::Execution(
                "[ARITHMETIC_OVERFLOW] bround result overflows input type".into(),
            ));
        }
        let wrapped = match bits {
            8 => i128::from(result as i8),
            16 => i128::from(result as i16),
            32 => i128::from(result as i32),
            _ => i128::from(result as i64),
        };
        return Ok(wrapped);
    }
    Ok(result)
}

fn round_float(value: f64, scale: i32) -> Result<f64> {
    if scale > MAX_FLOAT_SCALE {
        return Ok(value);
    }
    if scale < -400 {
        return Ok(0.0);
    }
    let value = BigDecimal::try_from(value).map_err(|error| {
        DataFusionError::Execution(format!(
            "could not convert bround input to decimal: {error}"
        ))
    })?;
    let rounded = value.with_scale_round(i64::from(scale), RoundingMode::HalfEven);
    rounded.to_string().parse::<f64>().map_err(|error| {
        DataFusionError::Execution(format!("bround float conversion failed: {error}"))
    })
}

fn round_decimal(
    value: i128,
    input_scale: i8,
    output_type: &DataType,
    scale: i32,
) -> Result<ScalarValue> {
    let (precision, output_scale) = decimal_precision_scale(output_type).ok_or_else(|| {
        DataFusionError::Internal("bround decimal output type was not decimal".into())
    })?;
    let decimal = BigDecimal::from((value, i64::from(input_scale)));
    let target_scale = if scale < 0 {
        scale.max(-39)
    } else {
        i32::from(input_scale).min(scale)
    };
    let rounded = decimal.with_scale_round(i64::from(target_scale), RoundingMode::HalfEven);
    let unscaled = rounded
        .with_scale(i64::from(output_scale))
        .as_bigint_and_exponent()
        .0
        .to_string()
        .parse::<i128>()
        .ok();
    let Some(unscaled) =
        unscaled.filter(|value| value.unsigned_abs().to_string().len() <= usize::from(precision))
    else {
        return ScalarValue::try_new_null(output_type);
    };
    match output_type {
        DataType::Decimal32(_, _) => Ok(ScalarValue::Decimal32(
            i32::try_from(unscaled).ok(),
            precision,
            output_scale,
        )),
        DataType::Decimal64(_, _) => Ok(ScalarValue::Decimal64(
            i64::try_from(unscaled).ok(),
            precision,
            output_scale,
        )),
        DataType::Decimal128(_, _) => Ok(ScalarValue::Decimal128(
            Some(unscaled),
            precision,
            output_scale,
        )),
        _ => Err(DataFusionError::Internal(
            "bround decimal output type was not supported".into(),
        )),
    }
}

fn decimal_precision_scale(data_type: &DataType) -> Option<(u8, i8)> {
    match data_type {
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale) => Some((*precision, *scale)),
        _ => None,
    }
}
