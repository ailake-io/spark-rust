//! Spark's DECIMAL arithmetic (`DecimalPrecision` with
//! `spark.sql.decimalOperations.allowPrecisionLoss=true`): result
//! precision/scale per operator, integral operands widened to DECIMAL
//! (literals to their own digit count), HALF_UP rounding, and overflow as
//! an error under ANSI or NULL otherwise.

use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray, Decimal128Array};
use datafusion::arrow::datatypes::{DataType, Decimal128Type, i256};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    BinaryExpr, ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::optimizer::AnalyzerRule;

const MAX_PRECISION: i16 = 38;

#[derive(Debug, Default)]
pub struct SparkDecimalArithmeticRule;

fn op_name(op: Operator) -> Option<&'static str> {
    Some(match op {
        Operator::Plus => "spark_decimal_add",
        Operator::Minus => "spark_decimal_subtract",
        Operator::Multiply => "spark_decimal_multiply",
        Operator::Divide => "spark_decimal_divide",
        Operator::Modulo => "spark_decimal_remainder",
        _ => return None,
    })
}

/// The DECIMAL type Spark gives an operand, or `None` when it is neither
/// decimal nor integral.
fn operand_decimal(expr: &Expr, schema: &DFSchema) -> Option<(i16, i16)> {
    // Integer literals arrive as `CAST(Int64 literal AS INT)` and/or negated.
    let mut inner = expr;
    loop {
        match inner {
            // ponytail: an explicit `CAST(2 AS INT)` looks the same and is typed
            // like the literal (Spark: DECIMAL(10,0)).
            Expr::Cast(cast) if cast.field.data_type() == &DataType::Int32 => inner = &cast.expr,
            Expr::Negative(negated) => inner = negated,
            _ => break,
        }
    }
    let literal = match inner {
        Expr::Literal(value, _) => Some(value),
        _ => None,
    };
    if let Some(value) = literal {
        let digits = match value {
            ScalarValue::Int8(Some(v)) => Some(*v as i128),
            ScalarValue::Int16(Some(v)) => Some(*v as i128),
            ScalarValue::Int32(Some(v)) => Some(*v as i128),
            ScalarValue::Int64(Some(v)) => Some(*v as i128),
            _ => None,
        }
        .map(|v| {
            v.unsigned_abs()
                .checked_ilog10()
                .map_or(1, |d| d as i16 + 1)
        });
        if let Some(digits) = digits {
            return Some((digits, 0));
        }
    }
    match expr.get_type(schema).ok()? {
        DataType::Decimal128(p, s) => Some((p as i16, s as i16)),
        DataType::Int8 => Some((3, 0)),
        DataType::Int16 => Some((5, 0)),
        DataType::Int32 => Some((10, 0)),
        DataType::Int64 => Some((20, 0)),
        _ => None,
    }
}

fn adjust(precision: i16, scale: i16) -> (i16, i16) {
    if precision <= MAX_PRECISION {
        return (precision, scale);
    }
    let int_digits = precision - scale;
    let min_scale = scale.min(6);
    (MAX_PRECISION, (MAX_PRECISION - int_digits).max(min_scale))
}

fn result_type(name: &str, (p1, s1): (i16, i16), (p2, s2): (i16, i16)) -> (i16, i16) {
    match name {
        "spark_decimal_add" | "spark_decimal_subtract" => {
            let scale = s1.max(s2);
            adjust((p1 - s1).max(p2 - s2) + scale + 1, scale)
        }
        "spark_decimal_multiply" => adjust(p1 + p2 + 1, s1 + s2),
        "spark_decimal_divide" => {
            let scale = 6.max(s1 + p2 + 1);
            adjust(p1 - s1 + s2 + scale, scale)
        }
        _ => {
            let scale = s1.max(s2);
            adjust((p1 - s1).min(p2 - s2) + scale, scale)
        }
    }
}

impl AnalyzerRule for SparkDecimalArithmeticRule {
    fn name(&self) -> &str {
        "spark_decimal_arithmetic"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| {
            let schema = merge_schema(&plan.inputs());
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let rewritten = expr.transform_up(|expr| {
                    // `try_add(c, 1)`: operands typed as Spark's DECIMALs.
                    if let Some(call) = try_decimal_call(&expr, &schema)? {
                        return Ok(Transformed::yes(call));
                    }
                    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = &expr else {
                        return Ok(Transformed::no(expr));
                    };
                    let Some(function) = op_name(*op) else {
                        return Ok(Transformed::no(expr));
                    };
                    let is_decimal =
                        |e: &Expr| matches!(e.get_type(&schema), Ok(DataType::Decimal128(..)));
                    if !(is_decimal(left) || is_decimal(right)) {
                        return Ok(Transformed::no(expr));
                    }
                    let (Some(l), Some(r)) = (
                        operand_decimal(left, &schema),
                        operand_decimal(right, &schema),
                    ) else {
                        return Ok(Transformed::no(expr));
                    };
                    let args = vec![
                        left.as_ref()
                            .clone()
                            .cast_to(&DataType::Decimal128(l.0 as u8, l.1 as i8), &schema)?,
                        right
                            .as_ref()
                            .clone()
                            .cast_to(&DataType::Decimal128(r.0 as u8, r.1 as i8), &schema)?,
                    ];
                    Ok(Transformed::yes(Expr::ScalarFunction(
                        ScalarFunction::new_udf(
                            Arc::new(ScalarUDF::new_from_impl(SparkDecimalArithmetic::from_name(
                                function,
                            )?)),
                            args,
                        ),
                    )))
                })?;
                Ok(rewritten.update_data(|expr| name.restore(expr)))
            })
        })
        .map(|transformed| transformed.data)
    }
}

/// `try_add(c, 1)`: operands typed as Spark's DECIMALs (a literal by its digits).
fn try_decimal_call(expr: &Expr, schema: &DFSchema) -> Result<Option<Expr>> {
    let Expr::ScalarFunction(call) = expr else {
        return Ok(None);
    };
    let name = call.func.name();
    if !matches!(
        name,
        "try_add" | "try_subtract" | "try_multiply" | "try_divide" | "try_mod" | "pmod"
    ) {
        return Ok(None);
    }
    let [left, right] = call.args.as_slice() else {
        return Ok(None);
    };
    let is_decimal = |e: &Expr| matches!(e.get_type(schema), Ok(DataType::Decimal128(..)));
    // Two DECIMALs keep their types (`try_*` types them itself).
    let decimals = (is_decimal(left), is_decimal(right));
    if decimals == (false, false) || (decimals == (true, true) && name != "pmod") {
        return Ok(None);
    }
    let (Some(l), Some(r)) = (operand_decimal(left, schema), operand_decimal(right, schema)) else {
        return Ok(None);
    };
    let args = vec![
        left.clone().cast_to(&DataType::Decimal128(l.0 as u8, l.1 as i8), schema)?,
        right.clone().cast_to(&DataType::Decimal128(r.0 as u8, r.1 as i8), schema)?,
    ];
    let call = Expr::ScalarFunction(ScalarFunction::new_udf(Arc::clone(&call.func), args));
    if name != "pmod" {
        return Ok(Some(call));
    }
    // Spark's pmod is a remainder: DECIMAL(min(p1 - s1, p2 - s2) + s, s).
    let scale = l.1.max(r.1);
    let (precision, scale) = adjust((l.0 - l.1).min(r.0 - r.1) + scale, scale);
    let target = DataType::Decimal128(precision as u8, scale as i8);
    if expr.get_type(schema).ok().as_ref() == Some(&target) {
        return Ok(None);
    }
    Ok(Some(call.cast_to(&target, schema)?))
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkDecimalArithmetic {
    name: &'static str,
    signature: Signature,
}

impl SparkDecimalArithmetic {
    pub(crate) fn from_name(name: &str) -> Result<Self> {
        let name = [
            "spark_decimal_add",
            "spark_decimal_subtract",
            "spark_decimal_multiply",
            "spark_decimal_divide",
            "spark_decimal_remainder",
        ]
        .into_iter()
        .find(|known| *known == name)
        .ok_or_else(|| DataFusionError::Internal(format!("unknown decimal operation {name}")))?;
        Ok(Self {
            name,
            signature: Signature::any(2, Volatility::Immutable),
        })
    }
}

fn decimal_of(data_type: &DataType) -> Option<(i16, i16)> {
    match data_type {
        DataType::Decimal128(p, s) => Some((*p as i16, *s as i16)),
        _ => None,
    }
}

fn pow10(exp: i16) -> Option<i256> {
    let mut value = i256::ONE;
    for _ in 0..exp {
        value = value.checked_mul(i256::from_i128(10))?;
    }
    Some(value)
}

/// `numerator / denominator` rounded HALF_UP (away from zero on ties).
fn div_half_up(numerator: i256, denominator: i256) -> Option<i256> {
    let quotient = numerator.checked_div(denominator)?;
    let remainder = numerator.checked_rem(denominator)?;
    let twice = remainder.checked_mul(i256::from_i128(2))?.wrapping_abs();
    if twice >= denominator.wrapping_abs() {
        let negative = (numerator < i256::ZERO) != (denominator < i256::ZERO);
        return Some(if negative {
            quotient - i256::ONE
        } else {
            quotient + i256::ONE
        });
    }
    Some(quotient)
}

/// Value at `from` scale rescaled to `to` scale.
fn rescale(value: i256, from: i16, to: i16) -> Option<i256> {
    if to >= from {
        value.checked_mul(pow10(to - from)?)
    } else {
        div_half_up(value, pow10(from - to)?)
    }
}

impl ScalarUDFImpl for SparkDecimalArithmetic {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    // ANSI: overflow raises; division is always nullable, as Spark's `Divide`.
    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<datafusion::arrow::datatypes::FieldRef> {
        let types: Vec<_> = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        Ok(std::sync::Arc::new(
            datafusion::arrow::datatypes::Field::new(
                self.name(),
                self.return_type(&types)?,
                self.name == "spark_decimal_divide"
                    || args.arg_fields.iter().any(|f| f.is_nullable()),
            ),
        ))
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        // Must not fail: an Err here breaks planning of unrelated calls.
        let (p, s) = match (
            arg_types.first().and_then(decimal_of),
            arg_types.get(1).and_then(decimal_of),
        ) {
            (Some(l), Some(r)) => result_type(self.name, l, r),
            _ => (MAX_PRECISION, 6),
        };
        Ok(DataType::Decimal128(p as u8, s as i8))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ansi = args.config_options.execution.enable_ansi_mode;
        let scalar = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let (Some(l), Some(r)) = (
            decimal_of(arrays[0].data_type()),
            decimal_of(arrays[1].data_type()),
        ) else {
            return Err(DataFusionError::Internal(format!(
                "{} expects DECIMAL arguments",
                self.name
            )));
        };
        let (precision, scale) = result_type(self.name, l, r);
        let limit = pow10(precision).expect("10^38 fits in i256");
        let left = arrays[0].as_primitive::<Decimal128Type>();
        let right = arrays[1].as_primitive::<Decimal128Type>();
        let common = l.1.max(r.1);
        let mut out = Vec::with_capacity(left.len());
        for (a, b) in left.iter().zip(right.iter()) {
            let (Some(a), Some(b)) = (a, b) else {
                out.push(None);
                continue;
            };
            let (a, b) = (i256::from_i128(a), i256::from_i128(b));
            let value = match self.name {
                "spark_decimal_add" | "spark_decimal_subtract" | "spark_decimal_remainder" => {
                    let a = rescale(a, l.1, common);
                    let b = rescale(b, r.1, common);
                    match (a, b) {
                        (Some(a), Some(b)) if self.name == "spark_decimal_remainder" => {
                            if b == i256::ZERO {
                                if ansi {
                                    return Err(DataFusionError::Execution(
                                        "[REMAINDER_BY_ZERO] Remainder by zero. Use `try_mod` to \
                                         tolerate divisor being 0 and return NULL instead. If \
                                         necessary set \"spark.sql.ansi.enabled\" to \"false\" \
                                         to bypass this error. SQLSTATE: 22012"
                                            .into(),
                                    ));
                                }
                                out.push(None);
                                continue;
                            }
                            a.checked_rem(b).and_then(|v| rescale(v, common, scale))
                        }
                        (Some(a), Some(b)) => if self.name == "spark_decimal_add" {
                            a.checked_add(b)
                        } else {
                            a.checked_sub(b)
                        }
                        .and_then(|v| rescale(v, common, scale)),
                        _ => None,
                    }
                }
                "spark_decimal_multiply" => {
                    a.checked_mul(b).and_then(|v| rescale(v, l.1 + r.1, scale))
                }
                _ => {
                    if b == i256::ZERO {
                        if ansi {
                            return Err(divide_by_zero());
                        }
                        out.push(None);
                        continue;
                    }
                    // a/10^s1 / (b/10^s2) at `scale`: a * 10^(scale + s2 - s1) / b.
                    // ponytail: i256 holds ~76 digits; exponents beyond that
                    // report overflow (Spark's BigDecimal would not).
                    let shift = scale + r.1 - l.1;
                    if shift >= 0 {
                        pow10(shift)
                            .and_then(|f| a.checked_mul(f))
                            .and_then(|n| div_half_up(n, b))
                    } else {
                        pow10(-shift)
                            .and_then(|f| b.checked_mul(f))
                            .and_then(|d| div_half_up(a, d))
                    }
                }
            };
            match value
                .filter(|v| v.wrapping_abs() < limit)
                .and_then(|v| v.to_i128())
            {
                Some(v) => out.push(Some(v)),
                None if ansi => {
                    let shown = value.map(|v| format_decimal(v, scale)).unwrap_or_default();
                    return Err(DataFusionError::Execution(format!(
                        "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION]  {shown} cannot be \
                         represented as Decimal({precision}, {scale}). If necessary set \
                         \"spark.sql.ansi.enabled\" to \"false\" to bypass this error, and \
                         return NULL instead. SQLSTATE: 22003"
                    )));
                }
                None => out.push(None),
            }
        }
        let array =
            Decimal128Array::from(out).with_precision_and_scale(precision as u8, scale as i8)?;
        if scalar {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?));
        }
        Ok(ColumnarValue::Array(Arc::new(array)))
    }
}

fn format_decimal(value: i256, scale: i16) -> String {
    let digits = value.wrapping_abs().to_string();
    let sign = if value < i256::ZERO { "-" } else { "" };
    let scale = scale.max(0) as usize;
    if scale == 0 {
        return format!("{sign}{digits}");
    }
    let digits = format!("{digits:0>width$}", width = scale + 1);
    let (int, frac) = digits.split_at(digits.len() - scale);
    format!("{sign}{int}.{frac}")
}

fn divide_by_zero() -> DataFusionError {
    DataFusionError::Execution(
        "[DIVIDE_BY_ZERO] Division by zero. Use `try_divide` to tolerate divisor being 0 \
         and return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" \
         to bypass this error. SQLSTATE: 22012"
            .into(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spark_result_types() {
        assert_eq!(result_type("spark_decimal_divide", (3, 1), (1, 0)), (8, 6));
        assert_eq!(
            result_type("spark_decimal_divide", (3, 1), (10, 0)),
            (14, 12)
        );
        assert_eq!(
            result_type("spark_decimal_divide", (10, 2), (5, 1)),
            (17, 8)
        );
        assert_eq!(
            result_type("spark_decimal_multiply", (3, 1), (1, 0)),
            (5, 1)
        );
        assert_eq!(
            result_type("spark_decimal_multiply", (38, 10), (38, 10)),
            (38, 6)
        );
        assert_eq!(result_type("spark_decimal_add", (3, 1), (5, 2)), (6, 2));
    }

    #[test]
    fn rounds_half_up() {
        let v = |x: i128| i256::from_i128(x);
        assert_eq!(div_half_up(v(5), v(2)), Some(v(3)));
        assert_eq!(div_half_up(v(-5), v(2)), Some(v(-3)));
        assert_eq!(div_half_up(v(4), v(3)), Some(v(1)));
        assert_eq!(rescale(v(12345), 3, 1), Some(v(123)));
        assert_eq!(rescale(v(12355), 3, 1), Some(v(124)));
        assert_eq!(format_decimal(v(-5), 2), "-0.05");
        assert_eq!(format_decimal(v(150), 0), "150");
    }
}
