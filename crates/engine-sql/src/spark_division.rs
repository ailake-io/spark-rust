//! Spark (ANSI) division. `/` on integral or floating operands returns
//! DOUBLE (`3 / 2` is `1.5`) and a zero divisor fails with DIVIDE_BY_ZERO;
//! DataFusion keeps integer division and returns `inf` for doubles. `a DIV b`
//! truncates integral or decimal operands to BIGINT.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float64Array, Int64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Float64Type, Int64Type, IntervalUnit,
};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DataFusionError, Result, ScalarValue, plan_err};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    BinaryExpr, ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::optimizer::AnalyzerRule;

fn divide_by_zero() -> DataFusionError {
    DataFusionError::Execution(
        "[DIVIDE_BY_ZERO] Division by zero. Use `try_divide` to tolerate divisor being 0 and \
         return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to \
         bypass this error. SQLSTATE: 22012"
            .into(),
    )
}

#[derive(Debug, Default)]
pub(crate) struct SparkDivisionRule;

impl AnalyzerRule for SparkDivisionRule {
    fn name(&self) -> &str {
        "spark_double_division"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        let ansi = config.execution.enable_ansi_mode;
        plan.transform_up_with_subqueries(|plan| {
            let schema = merge_schema(&plan.inputs());
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let rewritten = expr.transform_up(|expr| {
                    // Non-ANSI `a % 0` is NULL (ANSI raises REMAINDER_BY_ZERO).
                    if let Expr::BinaryExpr(BinaryExpr {
                        left,
                        op: Operator::Modulo,
                        right,
                    }) = &expr
                    {
                        let guarded = matches!(right.as_ref(), Expr::ScalarFunction(f) if f.name() == "nullif");
                        if !ansi && !guarded {
                            let zero = datafusion::logical_expr::lit(0_i32)
                                .cast_to(&right.get_type(&schema)?, &schema)?;
                            return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                                left.clone(),
                                Operator::Modulo,
                                Box::new(datafusion::functions::expr_fn::nullif(
                                    right.as_ref().clone(),
                                    zero,
                                )),
                            ))));
                        }
                        return Ok(Transformed::no(expr));
                    }
                    let Expr::BinaryExpr(BinaryExpr {
                        left,
                        op: Operator::Divide,
                        right,
                    }) = &expr
                    else {
                        return Ok(Transformed::no(expr));
                    };
                    let double_division = [left, right].iter().all(|side| {
                        side.get_type(&schema)
                            .is_ok_and(|t| t.is_integer() || t.is_floating() || t == DataType::Null)
                    });
                    if !double_division {
                        return Ok(Transformed::no(expr));
                    }
                    let args = vec![
                        left.as_ref().clone().cast_to(&DataType::Float64, &schema)?,
                        right
                            .as_ref()
                            .clone()
                            .cast_to(&DataType::Float64, &schema)?,
                    ];
                    Ok(Transformed::yes(Expr::ScalarFunction(
                        ScalarFunction::new_udf(
                            Arc::new(ScalarUDF::new_from_impl(DoubleDivide::new())),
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

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct DoubleDivide {
    signature: Signature,
}

impl DoubleDivide {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::exact(
                vec![DataType::Float64, DataType::Float64],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for DoubleDivide {
    fn name(&self) -> &str {
        "spark_double_divide"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ansi = args.config_options.execution.enable_ansi_mode;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let (left, right) = (
            arrays[0].as_primitive::<Float64Type>(),
            arrays[1].as_primitive::<Float64Type>(),
        );
        let values = left
            .iter()
            .zip(right.iter())
            .map(|pair| match pair {
                (Some(_), Some(divisor)) if divisor == 0.0 => {
                    if ansi { Err(divide_by_zero()) } else { Ok(None) }
                }
                (Some(dividend), Some(divisor)) => Ok(Some(dividend / divisor)),
                _ => Ok(None),
            })
            .collect::<Result<Float64Array>>()?;
        columnar(Arc::new(values), &args.args)
    }
}

/// Scalar result when every input was scalar.
fn columnar(array: ArrayRef, inputs: &[ColumnarValue]) -> Result<ColumnarValue> {
    if inputs
        .iter()
        .all(|input| matches!(input, ColumnarValue::Scalar(_)))
    {
        ScalarValue::try_from_array(&array, 0).map(ColumnarValue::Scalar)
    } else {
        Ok(ColumnarValue::Array(array))
    }
}

/// Spark's `div`: truncating division of integral, decimal, or year-month intervals.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct IntegralDivide {
    signature: Signature,
}

impl IntegralDivide {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

fn decimal_scale(data_type: &DataType) -> Option<i8> {
    match data_type {
        DataType::Decimal128(_, scale) | DataType::Decimal256(_, scale) => Some(*scale),
        _ => None,
    }
}

impl ScalarUDFImpl for IntegralDivide {
    fn name(&self) -> &str {
        "div"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [left, right] = arg_types else {
            return plan_err!("div expects two arguments");
        };
        if is_year_month_interval(left) && is_year_month_interval(right) {
            return Ok(vec![left.clone(), right.clone()]);
        }
        let numeric =
            |t: &DataType| t.is_integer() || decimal_scale(t).is_some() || t == &DataType::Null;
        if !numeric(left) || !numeric(right) {
            return plan_err!("div expects integral or decimal arguments, got {left} and {right}");
        }
        let scale = decimal_scale(left).max(decimal_scale(right));
        let target = match scale {
            Some(scale) => DataType::Decimal128(38, scale.max(0)),
            None => DataType::Int64,
        };
        Ok(vec![target.clone(), target])
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ansi = args.config_options.execution.enable_ansi_mode;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        if is_year_month_interval(arrays[0].data_type())
            && is_year_month_interval(arrays[1].data_type())
        {
            let mut output = Vec::with_capacity(arrays[0].len());
            for row in 0..arrays[0].len() {
                if arrays[0].is_null(row) || arrays[1].is_null(row) {
                    output.push(None);
                    continue;
                }
                let ScalarValue::IntervalYearMonth(Some(dividend)) =
                    ScalarValue::try_from_array(&arrays[0], row)?
                else {
                    return Err(DataFusionError::Internal(
                        "div expected year-month interval values".into(),
                    ));
                };
                let ScalarValue::IntervalYearMonth(Some(divisor)) =
                    ScalarValue::try_from_array(&arrays[1], row)?
                else {
                    return Err(DataFusionError::Internal(
                        "div expected year-month interval values".into(),
                    ));
                };
                if divisor == 0 {
                    if ansi {
                        return Err(divide_by_zero());
                    }
                    output.push(None);
                    continue;
                }
                output.push(Some(i64::from(dividend / divisor)));
            }
            return columnar(Arc::new(Int64Array::from(output)), &args.args);
        }
        // Both sides share one scale after coercion, so dividing the unscaled
        // values truncates exactly.
        let pairs: Vec<(Option<i128>, Option<i128>)> = match arrays[0].data_type() {
            DataType::Decimal128(..) => arrays[0]
                .as_primitive::<Decimal128Type>()
                .iter()
                .zip(arrays[1].as_primitive::<Decimal128Type>().iter())
                .collect(),
            _ => {
                let left = cast(&arrays[0], &DataType::Int64)?;
                let right = cast(&arrays[1], &DataType::Int64)?;
                left.as_primitive::<Int64Type>()
                    .iter()
                    .zip(right.as_primitive::<Int64Type>().iter())
                    .map(|(a, b)| (a.map(i128::from), b.map(i128::from)))
                    .collect()
            }
        };
        let values = pairs
            .into_iter()
            .map(|pair| match pair {
                (Some(_), Some(0)) => {
                    if ansi { Err(divide_by_zero()) } else { Ok(None) }
                }
                (Some(dividend), Some(divisor)) => {
                    i64::try_from(dividend / divisor).map(Some).map_err(|_| {
                        DataFusionError::Execution(
                            "[ARITHMETIC_OVERFLOW] Overflow in integral divide. Use 'try_divide' to tolerate overflow and return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error. SQLSTATE: 22003"
                                .into(),
                        )
                    })
                }
                _ => Ok(None),
            })
            .collect::<Result<Int64Array>>()?;
        columnar(Arc::new(values), &args.args)
    }
}

fn is_year_month_interval(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Interval(IntervalUnit::YearMonth))
}
