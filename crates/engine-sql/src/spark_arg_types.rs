//! Spark argument and result types DataFusion derives differently:
//! - `rint(decimal)` works on DOUBLE;
//! - `a % b` on decimals (integers count as their implicit decimal) has
//!   Spark's `DecimalPrecision` result type `min(p1-s1, p2-s2) + max(s1, s2)`;
//! - `round`/`bround(decimal, scale)` return Spark's narrowed decimal type.

use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result};
use datafusion::logical_expr::expr::{AggregateFunction, ScalarFunction};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator};
use datafusion::optimizer::AnalyzerRule;

#[derive(Debug, Default)]
pub(crate) struct SparkArgTypesRule;

impl AnalyzerRule for SparkArgTypesRule {
    fn name(&self) -> &str {
        "spark_argument_types"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| {
            let schema = merge_schema(&plan.inputs());
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let rewritten = expr.transform_up(|expr| rewrite(expr, &schema))?;
                Ok(rewritten.update_data(|expr| name.restore(expr)))
            })
        })
        .map(|transformed| transformed.data)
    }
}

fn implicit_decimal(data_type: &DataType) -> Option<(u8, i8)> {
    Some(match data_type {
        DataType::Int8 => (3, 0),
        DataType::Int16 => (5, 0),
        DataType::Int32 => (10, 0),
        DataType::Int64 => (20, 0),
        DataType::Decimal128(p, s) => (*p, *s),
        _ => return None,
    })
}

fn rewrite(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let type_of = |expr: &Expr| expr.get_type(schema).ok();
    match expr {
        // ResolveGroupingFunction yields INT bits of `__grouping_id`; Spark's grouping is TINYINT.
        Expr::Cast(cast)
            if cast.field.data_type() == &DataType::Int32
                && cast
                    .expr
                    .column_refs()
                    .iter()
                    .any(|column| column.name == "__grouping_id") =>
        {
            Ok(Transformed::yes(datafusion::logical_expr::cast(
                *cast.expr,
                DataType::Int8,
            )))
        }
        Expr::ScalarFunction(mut function)
            if function.name() == "rint"
                && function.args.len() == 1
                && matches!(type_of(&function.args[0]), Some(DataType::Decimal128(..))) =>
        {
            let value = function.args.remove(0);
            function
                .args
                .push(value.cast_to(&DataType::Float64, schema)?);
            Ok(Transformed::yes(Expr::ScalarFunction(ScalarFunction {
                func: Arc::clone(&function.func),
                args: function.args,
            })))
        }
        Expr::ScalarFunction(mut function)
            if function.name() == "not"
                && function.args.len() == 1
                && matches!(
                    type_of(&function.args[0]),
                    Some(DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
                ) =>
        {
            let value = function.args.remove(0);
            function.args.push(value.cast_to(&DataType::Boolean, schema)?);
            Ok(Transformed::yes(Expr::ScalarFunction(function)))
        }
        // ponytail: sum/avg of an all-NULL column still fail; DataFusion's sum
        // resolves its type while planning, before analyzer rules run.
        Expr::AggregateFunction(mut aggregate)
            if matches!(aggregate.func.name(), "sum" | "avg")
                && aggregate.params.args.len() == 1
                && type_of(&aggregate.params.args[0]) == Some(DataType::Null) =>
        {
            let value = aggregate.params.args.remove(0);
            aggregate
                .params
                .args
                .push(value.cast_to(&DataType::Float64, schema)?);
            Ok(Transformed::yes(Expr::AggregateFunction(
                AggregateFunction {
                    func: aggregate.func,
                    params: aggregate.params,
                },
            )))
        }
        Expr::BinaryExpr(BinaryExpr {
            ref left,
            op: Operator::Modulo,
            ref right,
        }) => {
            let target = remainder_type(type_of(left), type_of(right));
            cast_result(expr, target, schema)
        }
        // Spark casts NaN and ±Infinity to DECIMAL as NULL, ANSI or not;
        // Arrow's cast fails on them.
        Expr::Cast(ref cast)
            if matches!(cast.field.data_type(), DataType::Decimal128(..))
                && matches!(
                    type_of(&cast.expr),
                    Some(DataType::Float64 | DataType::Float32)
                )
                && !matches!(&*cast.expr, Expr::ScalarFunction(f) if f.func.name() == "spark_finite") =>
        {
            let finite = Expr::ScalarFunction(ScalarFunction {
                func: Arc::new(datafusion::logical_expr::ScalarUDF::new_from_impl(
                    Finite::new(),
                )),
                args: vec![(*cast.expr).clone()],
            });
            Ok(Transformed::yes(Expr::Cast(
                datafusion::logical_expr::Cast {
                    expr: Box::new(finite),
                    field: Arc::clone(&cast.field),
                },
            )))
        }
        // Spark rounds doubles through BigDecimal: -0.0 comes out 0.0.
        Expr::ScalarFunction(ScalarFunction { ref func, ref args })
            if func.name() == "round"
                && args.len() == 2
                && matches!(
                    type_of(&args[0]),
                    Some(DataType::Float64 | DataType::Float32)
                ) =>
        {
            Ok(Transformed::yes(Expr::ScalarFunction(ScalarFunction {
                func: Arc::new(datafusion::logical_expr::ScalarUDF::new_from_impl(
                    FloatRound::new(),
                )),
                // DataFusion's round takes INT places; type coercion runs later.
                args: vec![
                    args[0].clone(),
                    args[1].clone().cast_to(&DataType::Int32, schema)?,
                ],
            })))
        }
        Expr::ScalarFunction(ref function)
            if matches!(function.name(), "round" | "bround") && function.args.len() == 2 =>
        {
            let target = match (type_of(&function.args[0]), &function.args[1]) {
                (Some(DataType::Decimal128(precision, scale)), Expr::Literal(value, _)) => value
                    .cast_to(&DataType::Int64)
                    .ok()
                    .and_then(|value| match value {
                        datafusion::common::ScalarValue::Int64(Some(target)) => Some(target),
                        _ => None,
                    })
                    .map(|target| {
                        let new_scale = target.clamp(0, i64::from(scale));
                        let digits = i64::from(precision) - i64::from(scale) + 1 + new_scale;
                        let digits = if target < 0 {
                            digits.max(1 - target)
                        } else {
                            digits
                        };
                        DataType::Decimal128(digits.clamp(1, 38) as u8, new_scale as i8)
                    }),
                _ => None,
            };
            cast_result(expr, target, schema)
        }
        Expr::ScalarFunction(ref function)
            if function.name() == "mod" && function.args.len() == 2 =>
        {
            let target = remainder_type(type_of(&function.args[0]), type_of(&function.args[1]));
            cast_result(expr, target, schema)
        }
        expr => Ok(Transformed::no(expr)),
    }
}

/// Spark's remainder type when at least one side is a decimal.
fn remainder_type(left: Option<DataType>, right: Option<DataType>) -> Option<DataType> {
    let (left, right) = (left?, right?);
    if !matches!(left, DataType::Decimal128(..)) && !matches!(right, DataType::Decimal128(..)) {
        return None;
    }
    let ((p1, s1), (p2, s2)) = (implicit_decimal(&left)?, implicit_decimal(&right)?);
    let scale = s1.max(s2);
    let integral = (i16::from(p1) - i16::from(s1)).min(i16::from(p2) - i16::from(s2));
    let precision = (integral + i16::from(scale)).clamp(1, 38) as u8;
    Some(DataType::Decimal128(precision, scale))
}

fn cast_result(
    expr: Expr,
    target: Option<DataType>,
    schema: &DFSchema,
) -> Result<Transformed<Expr>> {
    match target {
        Some(target) if expr.get_type(schema).ok().as_ref() != Some(&target) => {
            Ok(Transformed::yes(expr.cast_to(&target, schema)?))
        }
        _ => Ok(Transformed::no(expr)),
    }
}

/// `round(double, scale)` with a -0.0 result turned into 0.0, as Spark's
/// BigDecimal rounding gives.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct FloatRound {
    signature: datafusion::logical_expr::Signature,
}

impl FloatRound {
    pub(crate) fn new() -> Self {
        Self {
            signature: datafusion::logical_expr::Signature::any(
                2,
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for FloatRound {
    fn name(&self) -> &str {
        "spark_float_round"
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::{Float32Type, Float64Type};
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::ColumnarValue;
        // `+ 0.0` maps -0.0 to 0.0 and leaves every other value alone.
        Ok(
            match datafusion::functions::math::round().invoke_with_args(args)? {
                ColumnarValue::Array(array) => ColumnarValue::Array(match array.data_type() {
                    DataType::Float64 => Arc::new(
                        array
                            .as_primitive::<Float64Type>()
                            .unary::<_, Float64Type>(|v| v + 0.0),
                    ),
                    DataType::Float32 => Arc::new(
                        array
                            .as_primitive::<Float32Type>()
                            .unary::<_, Float32Type>(|v| v + 0.0),
                    ),
                    _ => array,
                }),
                ColumnarValue::Scalar(ScalarValue::Float64(Some(v))) => {
                    ColumnarValue::Scalar(ScalarValue::Float64(Some(v + 0.0)))
                }
                ColumnarValue::Scalar(ScalarValue::Float32(Some(v))) => {
                    ColumnarValue::Scalar(ScalarValue::Float32(Some(v + 0.0)))
                }
                other => other,
            },
        )
    }
}

/// `spark_finite(x)`: x, or NULL for NaN and ±Infinity.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct Finite {
    signature: datafusion::logical_expr::Signature,
}

impl Finite {
    pub(crate) fn new() -> Self {
        Self {
            signature: datafusion::logical_expr::Signature::any(
                1,
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for Finite {
    fn name(&self) -> &str {
        "spark_finite"
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::{Array, AsArray};
        use datafusion::arrow::datatypes::{Float32Type, Float64Type};
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::ColumnarValue;
        Ok(match &args.args[0] {
            ColumnarValue::Array(array) => ColumnarValue::Array(match array.data_type() {
                DataType::Float64 => Arc::new(
                    array
                        .as_primitive::<Float64Type>()
                        .iter()
                        .map(|v| v.filter(|v| v.is_finite()))
                        .collect::<datafusion::arrow::array::Float64Array>(),
                ),
                DataType::Float32 => Arc::new(
                    array
                        .as_primitive::<Float32Type>()
                        .iter()
                        .map(|v| v.filter(|v| v.is_finite()))
                        .collect::<datafusion::arrow::array::Float32Array>(),
                ),
                _ => Arc::clone(array),
            }),
            ColumnarValue::Scalar(ScalarValue::Float64(v)) => {
                ColumnarValue::Scalar(ScalarValue::Float64(v.filter(|v| v.is_finite())))
            }
            ColumnarValue::Scalar(ScalarValue::Float32(v)) => {
                ColumnarValue::Scalar(ScalarValue::Float32(v.filter(|v| v.is_finite())))
            }
            other => other.clone(),
        })
    }
}
