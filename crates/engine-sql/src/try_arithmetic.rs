//! Local numeric implementations of Spark SQL `try_*` arithmetic.
//!
//! The functions use checked scalar arithmetic and turn arithmetic failures
//! (including divide-by-zero) into SQL NULL, matching Catalyst's TRY eval
//! mode. This initial implementation covers signed integer and floating
//! inputs. `try_divide` also accepts DECIMAL and converts it to DOUBLE as
//! Spark does; interval and date/timestamp coercions still need parity work.

use datafusion::arrow::array::{new_empty_array, Array, ArrayRef};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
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
        let supported = if self.kind == ArithmeticKind::Divide {
            (is_supported_numeric(left) || is_supported_decimal(left))
                && (is_supported_numeric(right) || is_supported_decimal(right))
        } else {
            is_supported_numeric(left) && is_supported_numeric(right)
        };
        if !supported {
            return Err(DataFusionError::Plan(format!(
                "{} does not support argument types {left} and {right} in the current native implementation",
                self.kind.name()
            )));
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
