//! Local numeric implementations of Spark SQL `try_*` arithmetic.
//!
//! The functions use checked scalar arithmetic and turn arithmetic failures
//! (including divide-by-zero) into SQL NULL, matching Catalyst's TRY eval
//! mode. Integer and floating arithmetic preserve Spark's native types;
//! decimal arithmetic uses Spark's result precision/scale and NULL-on-overflow
//! behavior. `try_divide` converts numeric inputs to DOUBLE. Interval and
//! date/timestamp coercions still need parity work.

use bigdecimal::{BigDecimal, RoundingMode, ToPrimitive};
use datafusion::arrow::array::{new_empty_array, Array, ArrayRef};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::str::FromStr;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum ArithmeticKind {
    Add,
    Subtract,
    Multiply,
    Divide,
    Mod,
}

impl ArithmeticKind {
    fn name(self) -> &'static str {
        match self {
            Self::Add => "try_add",
            Self::Subtract => "try_subtract",
            Self::Multiply => "try_multiply",
            Self::Divide => "try_divide",
            Self::Mod => "try_mod",
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct TryArithmeticFunction {
    kind: ArithmeticKind,
    signature: Signature,
}

impl TryArithmeticFunction {
    pub(crate) fn new(name: &str) -> Result<Self> {
        let kind = match name {
            "try_add" => ArithmeticKind::Add,
            "try_subtract" => ArithmeticKind::Subtract,
            "try_multiply" => ArithmeticKind::Multiply,
            "try_divide" => ArithmeticKind::Divide,
            "try_mod" => ArithmeticKind::Mod,
            _ => {
                return Err(DataFusionError::Internal(format!(
                    "unknown TRY arithmetic function {name}"
                )));
            }
        };
        Ok(Self {
            kind,
            signature: Signature::any(2, Volatility::Immutable),
        })
    }

    fn result_type(&self, types: &[DataType]) -> Result<DataType> {
        let [left, right] = types else {
            return Err(DataFusionError::Plan(format!(
                "{} requires exactly 2 arguments, got {}",
                self.kind.name(),
                types.len()
            )));
        };
        if self.kind != ArithmeticKind::Divide
            && (*left == DataType::Null || *right == DataType::Null)
            && (is_decimal(left) || is_decimal(right))
        {
            return Ok(if *left == DataType::Null {
                right.clone()
            } else {
                left.clone()
            });
        }

        let has_decimal = is_decimal(left) || is_decimal(right);
        let supported = if self.kind == ArithmeticKind::Divide {
            (is_supported_numeric(left) || is_supported_decimal(left))
                && (is_supported_numeric(right) || is_supported_decimal(right))
        } else if has_decimal {
            (is_supported_numeric(left) || is_decimal(left))
                && (is_supported_numeric(right) || is_decimal(right))
        } else {
            is_supported_numeric(left) && is_supported_numeric(right)
        };
        if !supported {
            return Err(DataFusionError::Plan(format!(
                "{} does not support argument types {left} and {right} in the current native implementation",
                self.kind.name()
            )));
        }
        if has_decimal && self.kind != ArithmeticKind::Divide {
            if matches!(left, DataType::Float32 | DataType::Float64)
                || matches!(right, DataType::Float32 | DataType::Float64)
            {
                return Ok(DataType::Float64);
            }
            if let (Some((p1, s1)), Some((p2, s2))) =
                (decimal_operand(left), decimal_operand(right))
            {
                return Ok(spark_decimal_result_type(self.kind, p1, s1, p2, s2));
            }
        }
        if self.kind == ArithmeticKind::Divide {
            if left == &DataType::Null && right == &DataType::Null {
                return Ok(DataType::Null);
            }
            return Ok(DataType::Float64);
        }
        if left == &DataType::Null {
            return Ok(right.clone());
        }
        if right == &DataType::Null {
            return Ok(left.clone());
        }
        datafusion::logical_expr::type_coercion::binary::type_union_resolution(types).ok_or_else(
            || {
                DataFusionError::Plan(format!(
                    "{} operands have no common numeric type: {left} and {right}",
                    self.kind.name()
                ))
            },
        )
    }
}

impl ScalarUDFImpl for TryArithmeticFunction {
    fn name(&self) -> &str {
        self.kind.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        self.result_type(argument_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        Ok(Arc::new(Field::new(
            self.name(),
            self.result_type(&types)?,
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        let output_type = self.result_type(&types)?;
        let scalar_result = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let rows = if scalar_result {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        if rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&output_type)));
        }

        if let DataType::Decimal128(precision, scale) = &output_type {
            return invoke_decimal_arithmetic(
                self.kind,
                args.args[0].to_array(rows)?,
                args.args[1].to_array(rows)?,
                &types[0],
                &types[1],
                *precision,
                *scale,
                output_type,
                scalar_result,
            );
        }

        let compute_type = if self.kind == ArithmeticKind::Divide {
            DataType::Float64
        } else if types[0] == DataType::Null {
            types[1].clone()
        } else {
            self.result_type(&types)?
        };
        let left = cast(&args.args[0].to_array(rows)?, &compute_type)?;
        let right = cast(&args.args[1].to_array(rows)?, &compute_type)?;
        let mut output = Vec::with_capacity(rows);

        for row in 0..rows {
            if left.is_null(row) || right.is_null(row) {
                output.push(ScalarValue::try_new_null(&output_type)?);
                continue;
            }
            let left_value = ScalarValue::try_from_array(&left, row)?;
            let right_value = ScalarValue::try_from_array(&right, row)?;
            if matches!(self.kind, ArithmeticKind::Divide | ArithmeticKind::Mod)
                && is_zero(&right_value)
            {
                output.push(ScalarValue::try_new_null(&output_type)?);
                continue;
            }

            // Java's integral remainder is defined for MIN_VALUE % -1 and
            // evaluates to zero. Rust's checked remainder reports overflow
            // for the same pair, but Spark's Remainder expression does not
            // apply the special overflow check used by integral division.
            if self.kind == ArithmeticKind::Mod
                && is_min_remainder_by_negative_one(&left_value, &right_value)
            {
                output.push(ScalarValue::new_zero(&output_type)?);
                continue;
            }

            let result = match self.kind {
                ArithmeticKind::Add => left_value.add_checked(&right_value),
                ArithmeticKind::Subtract => left_value.sub_checked(&right_value),
                ArithmeticKind::Multiply => left_value.mul_checked(&right_value),
                ArithmeticKind::Divide => left_value.div(&right_value),
                ArithmeticKind::Mod => left_value.rem(&right_value),
            }
            .ok();
            let Some(result) = result else {
                output.push(ScalarValue::try_new_null(&output_type)?);
                continue;
            };
            let result_array = result.to_array_of_size(1)?;
            let result_array = cast(&result_array, &output_type)?;
            output.push(ScalarValue::try_from_array(&result_array, 0)?);
        }

        let array = ScalarValue::iter_to_array(output.into_iter())?;
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(array as ArrayRef))
        }
    }
}

fn is_supported_numeric(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Null
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
    )
}

fn is_supported_decimal(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Decimal32(..)
            | DataType::Decimal64(..)
            | DataType::Decimal128(..)
            | DataType::Decimal256(..)
    )
}

fn is_decimal(data_type: &DataType) -> bool {
    is_supported_decimal(data_type)
}

fn decimal_operand(data_type: &DataType) -> Option<(u8, i8)> {
    match data_type {
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => Some((*p, *s)),
        DataType::Int8 => Some((3, 0)),
        DataType::Int16 => Some((5, 0)),
        DataType::Int32 => Some((10, 0)),
        DataType::Int64 => Some((20, 0)),
        _ => None,
    }
}

fn spark_decimal_result_type(kind: ArithmeticKind, p1: u8, s1: i8, p2: u8, s2: i8) -> DataType {
    let scale = s1.max(s2);
    let integral1 = i32::from(p1) - i32::from(s1);
    let integral2 = i32::from(p2) - i32::from(s2);
    let (precision, scale) = match kind {
        ArithmeticKind::Add | ArithmeticKind::Subtract => (
            i32::from(scale) + integral1.max(integral2) + 1,
            i32::from(scale),
        ),
        ArithmeticKind::Multiply => (
            i32::from(p1) + i32::from(p2) + 1,
            i32::from(s1) + i32::from(s2),
        ),
        ArithmeticKind::Mod => (
            integral1.min(integral2) + i32::from(scale),
            i32::from(scale),
        ),
        ArithmeticKind::Divide => unreachable!("try_divide has a DOUBLE result"),
    };
    let scale = if precision > 38 {
        let integral_digits = precision - scale;
        let min_scale = if scale < 0 { scale } else { scale.min(6) };
        (38 - integral_digits).max(min_scale)
    } else {
        scale
    };
    DataType::Decimal128(
        precision.clamp(1, 38) as u8,
        scale.clamp(i32::from(i8::MIN), i32::from(i8::MAX)) as i8,
    )
}

fn invoke_decimal_arithmetic(
    kind: ArithmeticKind,
    left: ArrayRef,
    right: ArrayRef,
    left_type: &DataType,
    right_type: &DataType,
    precision: u8,
    scale: i8,
    output_type: DataType,
    scalar_result: bool,
) -> Result<ColumnarValue> {
    use datafusion::arrow::array::Decimal128Array;

    let (left_precision, left_scale) = decimal_operand(left_type).unwrap_or((precision, scale));
    let (right_precision, right_scale) = decimal_operand(right_type).unwrap_or((precision, scale));
    let left = cast(&left, &DataType::Decimal128(left_precision, left_scale))?;
    let right = cast(&right, &DataType::Decimal128(right_precision, right_scale))?;
    let left = left
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .ok_or_else(|| {
            DataFusionError::Internal("decimal try arithmetic expected DECIMAL128".into())
        })?;
    let right = right
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .ok_or_else(|| {
            DataFusionError::Internal("decimal try arithmetic expected DECIMAL128".into())
        })?;
    let mut output = Vec::with_capacity(left.len());
    for row in 0..left.len() {
        if left.is_null(row) || right.is_null(row) {
            output.push(ScalarValue::try_new_null(&output_type)?);
            continue;
        }
        let lhs = decimal_value(left.value(row), left_scale)?;
        let rhs = decimal_value(right.value(row), right_scale)?;
        let result = match kind {
            ArithmeticKind::Add => lhs + rhs,
            ArithmeticKind::Subtract => lhs - rhs,
            ArithmeticKind::Multiply => lhs * rhs,
            ArithmeticKind::Mod if rhs == BigDecimal::from(0) => {
                output.push(ScalarValue::try_new_null(&output_type)?);
                continue;
            }
            ArithmeticKind::Mod => lhs % rhs,
            ArithmeticKind::Divide => unreachable!("try_divide uses floating-point arithmetic"),
        }
        .with_scale_round(i64::from(scale), RoundingMode::HalfUp);
        let (coefficient, _) = result.as_bigint_and_exponent();
        if coefficient.to_str_radix(10).trim_start_matches('-').len() > usize::from(precision) {
            output.push(ScalarValue::try_new_null(&output_type)?);
            continue;
        }
        let Some(value) = coefficient.to_i128() else {
            output.push(ScalarValue::try_new_null(&output_type)?);
            continue;
        };
        output.push(ScalarValue::Decimal128(Some(value), precision, scale));
    }
    let array = ScalarValue::iter_to_array(output.into_iter())?;
    if scalar_result {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &array, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(array))
    }
}

fn decimal_value(coefficient: i128, scale: i8) -> Result<BigDecimal> {
    BigDecimal::from_str(&format!("{coefficient}e{}", -i64::from(scale))).map_err(|error| {
        DataFusionError::Internal(format!("invalid decimal try arithmetic value: {error}"))
    })
}

fn is_zero(value: &ScalarValue) -> bool {
    match value {
        ScalarValue::Int8(Some(value)) => *value == 0,
        ScalarValue::Int16(Some(value)) => *value == 0,
        ScalarValue::Int32(Some(value)) => *value == 0,
        ScalarValue::Int64(Some(value)) => *value == 0,
        ScalarValue::Float32(Some(value)) => *value == 0.0,
        ScalarValue::Float64(Some(value)) => *value == 0.0,
        _ => false,
    }
}

fn is_min_remainder_by_negative_one(left: &ScalarValue, right: &ScalarValue) -> bool {
    matches!(
        (left, right),
        (
            ScalarValue::Int8(Some(i8::MIN)),
            ScalarValue::Int8(Some(-1))
        ) | (
            ScalarValue::Int16(Some(i16::MIN)),
            ScalarValue::Int16(Some(-1))
        ) | (
            ScalarValue::Int32(Some(i32::MIN)),
            ScalarValue::Int32(Some(-1))
        ) | (
            ScalarValue::Int64(Some(i64::MIN)),
            ScalarValue::Int64(Some(-1))
        )
    )
}
