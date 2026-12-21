//! ANSI integer arithmetic: Spark raises ARITHMETIC_OVERFLOW where
//! DataFusion's `+ - *` wrap around. Under `spark.sql.ansi.enabled`, INT and
//! BIGINT `+ - *` become checked functions.

use std::sync::Arc;

use datafusion::arrow::compute::kernels::numeric;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    BinaryExpr, ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::optimizer::AnalyzerRule;

#[derive(Debug, Default)]
pub(crate) struct SparkOverflowRule;

fn result_type(left: &DataType, right: &DataType) -> Option<DataType> {
    match (left, right) {
        (DataType::Int64, DataType::Int64 | DataType::Int32 | DataType::Int16 | DataType::Int8)
        | (DataType::Int32 | DataType::Int16 | DataType::Int8, DataType::Int64) => {
            Some(DataType::Int64)
        }
        (DataType::Int32, DataType::Int32 | DataType::Int16 | DataType::Int8)
        | (DataType::Int16 | DataType::Int8, DataType::Int32) => Some(DataType::Int32),
        _ => None,
    }
}

impl AnalyzerRule for SparkOverflowRule {
    fn name(&self) -> &str {
        "spark_ansi_integer_overflow"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        if !config.execution.enable_ansi_mode {
            return Ok(plan);
        }
        plan.transform_up_with_subqueries(|plan| {
            let schema = merge_schema(&plan.inputs());
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let rewritten = expr.transform_up(|expr| {
                    if let Expr::AggregateFunction(aggregate) = &expr {
                        return checked_sum(aggregate, &schema)
                            .map(|e| e.map_or_else(|| Transformed::no(expr.clone()), Transformed::yes));
                    }
                    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = &expr else {
                        return Ok(Transformed::no(expr));
                    };
                    let op = match op {
                        Operator::Plus => CheckedOp::Add,
                        Operator::Minus => CheckedOp::Subtract,
                        Operator::Multiply => CheckedOp::Multiply,
                        _ => return Ok(Transformed::no(expr)),
                    };
                    let (Ok(left_type), Ok(right_type)) =
                        (left.get_type(&schema), right.get_type(&schema))
                    else {
                        return Ok(Transformed::no(expr));
                    };
                    let Some(target) = result_type(&left_type, &right_type) else {
                        return Ok(Transformed::no(expr));
                    };
                    let args = vec![
                        left.as_ref().clone().cast_to(&target, &schema)?,
                        right.as_ref().clone().cast_to(&target, &schema)?,
                    ];
                    Ok(Transformed::yes(Expr::ScalarFunction(
                        ScalarFunction::new_udf(
                            Arc::new(ScalarUDF::new_from_impl(CheckedArithmetic::new(op))),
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum CheckedOp {
    Add,
    Subtract,
    Multiply,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct CheckedArithmetic {
    op: CheckedOp,
    signature: Signature,
}

impl CheckedArithmetic {
    pub(crate) fn new(op: CheckedOp) -> Self {
        Self {
            op,
            signature: Signature::any(2, Volatility::Immutable),
        }
    }

    pub(crate) fn from_name(name: &str) -> Option<Self> {
        Some(Self::new(match name {
            "spark_checked_add" => CheckedOp::Add,
            "spark_checked_subtract" => CheckedOp::Subtract,
            "spark_checked_multiply" => CheckedOp::Multiply,
            _ => return None,
        }))
    }
}

impl ScalarUDFImpl for CheckedArithmetic {
    fn name(&self) -> &str {
        match self.op {
            CheckedOp::Add => "spark_checked_add",
            CheckedOp::Subtract => "spark_checked_subtract",
            CheckedOp::Multiply => "spark_checked_multiply",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let left = args.args[0].to_array(rows)?;
        let right = args.args[1].to_array(rows)?;
        let result = match self.op {
            CheckedOp::Add => numeric::add(&left, &right),
            CheckedOp::Subtract => numeric::sub(&left, &right),
            CheckedOp::Multiply => numeric::mul(&left, &right),
        };
        let try_name = match self.op {
            CheckedOp::Add => "try_add",
            CheckedOp::Subtract => "try_subtract",
            CheckedOp::Multiply => "try_multiply",
        };
        let result = result.map_err(|_| {
            let width = if left.data_type() == &DataType::Int64 {
                "long"
            } else {
                "integer"
            };
            DataFusionError::Execution(format!(
                "[ARITHMETIC_OVERFLOW] {width} overflow. Use '{try_name}' to tolerate overflow \
                 and return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \
                 \"false\" to bypass this error. SQLSTATE: 22003"
            ))
        })?;
        if scalar {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&result, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

/// Spark's `'1' + 1`: a string operand of `+ - * / %` against a number is
/// cast to DOUBLE (both sides become DOUBLE); DataFusion refuses to coerce.
#[derive(Debug, Default)]
pub(crate) struct SparkStringArithmeticRule;

impl AnalyzerRule for SparkStringArithmeticRule {
    fn name(&self) -> &str {
        "spark_string_arithmetic"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        let is_string = |t: &DataType| {
            matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
        };
        plan.transform_up_with_subqueries(|plan| {
            let schema = merge_schema(&plan.inputs());
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let rewritten = expr.transform_up(|expr| {
                    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = &expr else {
                        return Ok(Transformed::no(expr));
                    };
                    if !matches!(
                        op,
                        Operator::Plus
                            | Operator::Minus
                            | Operator::Multiply
                            | Operator::Divide
                            | Operator::Modulo
                    ) {
                        return Ok(Transformed::no(expr));
                    }
                    let (Ok(lt), Ok(rt)) = (left.get_type(&schema), right.get_type(&schema))
                    else {
                        return Ok(Transformed::no(expr));
                    };
                    let numeric_or_string = |t: &DataType| t.is_numeric() || is_string(t);
                    if !(is_string(&lt) || is_string(&rt))
                        || !numeric_or_string(&lt)
                        || !numeric_or_string(&rt)
                    {
                        return Ok(Transformed::no(expr));
                    }
                    let double = |e: &Expr| {
                        Expr::Cast(datafusion::logical_expr::Cast::new(
                            Box::new(e.clone()),
                            DataType::Float64,
                        ))
                    };
                    Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(double(left)),
                        *op,
                        Box::new(double(right)),
                    ))))
                })?;
                Ok(rewritten.update_data(|expr| name.restore(expr)))
            })
        })
        .map(|t| t.data)
    }
}

/// ANSI `sum` over integers: Spark's BIGINT result raises ARITHMETIC_OVERFLOW
/// where DataFusion's sum wraps.
fn checked_sum(
    aggregate: &datafusion::logical_expr::expr::AggregateFunction,
    schema: &datafusion::common::DFSchema,
) -> Result<Option<Expr>> {
    let params = &aggregate.params;
    if aggregate.func.name() != "sum" || params.distinct || params.args.len() != 1 {
        return Ok(None);
    }
    // Already rewritten (sum's own signature is not exact Int64).
    if aggregate.func.signature() == &CheckedSum::default().signature {
        return Ok(None);
    }
    let arg_type = params.args[0].get_type(schema)?;
    if !matches!(
        arg_type,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    ) {
        return Ok(None);
    }
    let mut rewritten = aggregate.clone();
    rewritten.func = Arc::new(datafusion::logical_expr::AggregateUDF::new_from_impl(
        CheckedSum::default(),
    ));
    rewritten.params.args = vec![params.args[0].clone().cast_to(&DataType::Int64, schema)?];
    Ok(Some(Expr::AggregateFunction(rewritten)))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct CheckedSum {
    signature: Signature,
}

impl Default for CheckedSum {
    fn default() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
        }
    }
}

impl datafusion::logical_expr::AggregateUDFImpl for CheckedSum {
    fn name(&self) -> &str {
        "sum"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }
    fn accumulator(
        &self,
        _: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> Result<Box<dyn datafusion::logical_expr::Accumulator>> {
        Ok(Box::<CheckedSumAccumulator>::default())
    }
    fn state_fields(
        &self,
        args: datafusion::logical_expr::function::StateFieldsArgs,
    ) -> Result<Vec<datafusion::arrow::datatypes::FieldRef>> {
        Ok(vec![Arc::new(datafusion::arrow::datatypes::Field::new(
            format!("{}[sum]", args.name),
            DataType::Int64,
            true,
        ))])
    }
}

#[derive(Debug, Default)]
struct CheckedSumAccumulator {
    sum: Option<i64>,
}

impl CheckedSumAccumulator {
    fn add(&mut self, values: &datafusion::arrow::array::ArrayRef, negate: bool) -> Result<()> {
        use datafusion::arrow::array::AsArray;
        let values = values.as_primitive::<datafusion::arrow::datatypes::Int64Type>();
        for value in values.iter().flatten() {
            let current = self.sum.unwrap_or(0);
            let next = if negate {
                current.checked_sub(value)
            } else {
                current.checked_add(value)
            };
            self.sum = Some(next.ok_or_else(|| {
                DataFusionError::Execution(
                    "[ARITHMETIC_OVERFLOW] long overflow. Use 'try_sum' to tolerate overflow and \
                     return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" \
                     to bypass this error. SQLSTATE: 22003"
                        .into(),
                )
            })?);
        }
        Ok(())
    }
}

impl datafusion::logical_expr::Accumulator for CheckedSumAccumulator {
    fn update_batch(&mut self, values: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        self.add(&values[0], false)
    }
    fn retract_batch(&mut self, values: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        self.add(&values[0], true)
    }
    fn supports_retract_batch(&self) -> bool {
        true
    }
    fn merge_batch(&mut self, states: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        self.add(&states[0], false)
    }
    fn state(&mut self) -> Result<Vec<datafusion::common::ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }
    fn evaluate(&mut self) -> Result<datafusion::common::ScalarValue> {
        Ok(datafusion::common::ScalarValue::Int64(self.sum))
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }
}

/// SQL `'a' + 1`: the planner computes the projection type before analyzer
/// rules run, so string arithmetic is cast to DOUBLE here, as Spark does.
#[derive(Debug)]
pub(crate) struct StringArithmeticPlanner;

impl datafusion::logical_expr::planner::ExprPlanner for StringArithmeticPlanner {
    fn plan_binary_op(
        &self,
        expr: datafusion::logical_expr::planner::RawBinaryExpr,
        schema: &datafusion::common::DFSchema,
    ) -> Result<datafusion::logical_expr::planner::PlannerResult<datafusion::logical_expr::planner::RawBinaryExpr>>
    {
        use datafusion::logical_expr::planner::PlannerResult;
        use sqlparser::ast::BinaryOperator as B;
        let op = match expr.op {
            B::Plus => Operator::Plus,
            B::Minus => Operator::Minus,
            B::Multiply => Operator::Multiply,
            B::Divide => Operator::Divide,
            B::Modulo => Operator::Modulo,
            _ => return Ok(PlannerResult::Original(expr)),
        };
        let is_string =
            |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
        let (Ok(lt), Ok(rt)) = (expr.left.get_type(schema), expr.right.get_type(schema)) else {
            return Ok(PlannerResult::Original(expr));
        };
        let ok = |t: &DataType| t.is_numeric() || is_string(t) || t.is_null();
        if !(is_string(&lt) || is_string(&rt)) || !ok(&lt) || !ok(&rt) {
            return Ok(PlannerResult::Original(expr));
        }
        let double = |e: Expr| {
            Expr::Cast(datafusion::logical_expr::Cast::new(Box::new(e), DataType::Float64))
        };
        Ok(PlannerResult::Planned(Expr::BinaryExpr(BinaryExpr::new(
            Box::new(double(expr.left)),
            op,
            Box::new(double(expr.right)),
        ))))
    }
}
