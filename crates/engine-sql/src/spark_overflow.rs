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
                        return checked_sum(aggregate, &schema).map(|e| {
                            e.map_or_else(|| Transformed::no(expr.clone()), Transformed::yes)
                        });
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
        let is_string =
            |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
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
                    let (Ok(lt), Ok(rt)) = (left.get_type(&schema), right.get_type(&schema)) else {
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

/// SQL binary operators with a string, boolean or fractional operand, as
/// Spark 4 coerces them. The planner computes projection types before
/// analyzer rules run, so the casts (and Spark's analysis errors) happen
/// here. Under ANSI a string against an integral operand becomes BIGINT,
/// against a fractional one DOUBLE, and two strings are an error; without
/// ANSI string arithmetic is DOUBLE.
#[derive(Debug)]
pub(crate) struct StringArithmeticPlanner {
    /// `spark.sql.ansi.enabled` of the session.
    pub(crate) ansi: Arc<std::sync::atomic::AtomicBool>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OpKind {
    Arithmetic,
    IntegralDivide,
    Bitwise,
}

fn is_text(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_fractional(data_type: &DataType) -> bool {
    data_type.is_floating()
        || matches!(
            data_type,
            DataType::Decimal128(..) | DataType::Decimal256(..)
        )
}

pub(crate) fn spark_type(data_type: &DataType) -> String {
    match data_type {
        DataType::Null => "VOID".into(),
        _ if is_text(data_type) => "STRING".into(),
        _ => crate::spark_ddl_type_name(data_type)
            .unwrap_or_else(|_| data_type.to_string())
            .to_uppercase(),
    }
}

/// Spark's SQL text of an operand, as analysis errors show it.
pub(crate) fn spark_text(expr: &Expr) -> String {
    use datafusion::common::ScalarValue;
    match expr {
        Expr::Column(column) => column.name.clone(),
        Expr::Alias(alias) => spark_text(&alias.expr),
        Expr::Literal(value, _) => match value {
            ScalarValue::Utf8(Some(text))
            | ScalarValue::LargeUtf8(Some(text))
            | ScalarValue::Utf8View(Some(text)) => text.clone(),
            ScalarValue::Float64(Some(value)) => format!("{value:?}"),
            ScalarValue::Float32(Some(value)) => format!("{value:?}"),
            value if value.is_null() => "NULL".into(),
            value => value.to_string(),
        },
        // Suffixed (`3.0D`) and narrowed integer literals.
        Expr::Cast(cast)
            if matches!(cast.expr.as_ref(), Expr::Literal(value, _)
                if (is_text(&value.data_type()) && cast.field.data_type().is_numeric())
                    || (value.data_type().is_integer() && cast.field.data_type().is_integer())) =>
        {
            spark_text(&cast.expr)
        }
        Expr::Cast(cast)
            if matches!(cast.expr.as_ref(), Expr::Literal(value, _) if is_text(&value.data_type()))
                && matches!(cast.field.data_type(), DataType::Date32) =>
        {
            format!("DATE '{}'", spark_text(&cast.expr))
        }
        Expr::Cast(cast)
            if matches!(cast.expr.as_ref(), Expr::Literal(value, _) if is_text(&value.data_type()))
                && matches!(cast.field.data_type(), DataType::Timestamp(..)) =>
        {
            format!(
                "{} '{}'",
                spark_type(cast.field.data_type()),
                spark_text(&cast.expr)
            )
        }
        Expr::Cast(cast) => format!(
            "CAST({} AS {})",
            spark_text(&cast.expr),
            spark_type(cast.field.data_type())
        ),
        Expr::BinaryExpr(binary) => format!(
            "({} {} {})",
            spark_text(&binary.left),
            binary.op,
            spark_text(&binary.right)
        ),
        other => other.schema_name().to_string(),
    }
}

/// `date + n` / `date - n` are Spark's `date_add`/`date_sub`, whose day
/// count must be INT, SMALLINT or TINYINT.
fn date_arithmetic(
    symbol: &str,
    left: &Expr,
    lt: &DataType,
    right: &Expr,
    rt: &DataType,
) -> Result<()> {
    let date = |t: &DataType| t == &DataType::Date32;
    let (function, date_expr, days, days_type) = match symbol {
        "+" if date(lt) => ("date_add", left, right, rt),
        // A string before a DATE is read as the date.
        "+" if date(rt) && is_text(lt) => ("date_add", left, right, rt),
        "+" if date(rt) => ("date_add", right, left, lt),
        "-" if date(lt) && !is_text(rt) => ("date_sub", left, right, rt),
        _ => return Ok(()),
    };
    if date(days_type) && date(lt) && date(rt) {
        return Ok(());
    }
    let shown = if is_text(days_type) {
        &DataType::Date32
    } else {
        days_type
    };
    if matches!(
        shown,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Null
    ) || !(shown.is_numeric() || date(shown))
    {
        return Ok(());
    }
    let days = spark_text(days);
    Err(DataFusionError::Plan(format!(
        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{function}({}, {days})\" due to data type mismatch: The second parameter requires the (\"INT\" or \"SMALLINT\" or \"TINYINT\") type, however \"{days}\" has the type \"{}\". SQLSTATE: 42K09",
        spark_text(date_expr),
        spark_type(shown)
    )))
}

/// Casts for the two operands (`None` keeps one), or Spark's analysis error.
fn operand_types(
    kind: OpKind,
    symbol: &str,
    ansi: bool,
    left: &DataType,
    right: &DataType,
    text: &dyn Fn() -> String,
) -> Result<(Option<DataType>, Option<DataType>)> {
    let wrong = |data_type: &DataType| {
        let required = match (kind, symbol) {
            (OpKind::Bitwise, _) => "\"INTEGRAL\"",
            (OpKind::IntegralDivide, _) => {
                "(\"BIGINT\" or \"DECIMAL\" or \"INTERVAL YEAR TO MONTH\" or \"INTERVAL DAY TO SECOND\")"
            }
            (_, "+" | "-") => {
                "(\"NUMERIC\" or \"INTERVAL DAY TO SECOND\" or \"INTERVAL YEAR TO MONTH\" or \"INTERVAL\")"
            }
            (_, "/") => "(\"DOUBLE\" or \"DECIMAL\")",
            _ => "\"NUMERIC\"",
        };
        Err(DataFusionError::Plan(format!(
            "[DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE] Cannot resolve \"{}\" due to data type mismatch: the binary operator requires the input type {required}, not \"{}\". SQLSTATE: 42K09",
            text(),
            spark_type(data_type)
        )))
    };
    let different = |left: String, right: String| {
        Err(DataFusionError::Plan(format!(
            "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"{}\" due to data type mismatch: the left and right operands of the binary operator have incompatible types (\"{left}\" and \"{right}\"). SQLSTATE: 42K09",
            text()
        )))
    };
    // String promotion.
    let (mut left_type, mut right_type) = (left.clone(), right.clone());
    let mut casts = (None, None);
    if !ansi && (is_text(left) || is_text(right)) {
        // Legacy: strings are DOUBLE.
        let ok = |t: &DataType| t.is_numeric() || is_text(t) || t.is_null();
        if kind == OpKind::Arithmetic {
            return Ok(if ok(left) && ok(right) {
                (Some(DataType::Float64), Some(DataType::Float64))
            } else {
                casts
            });
        }
        if is_text(left) {
            casts.0 = Some(DataType::Float64);
            left_type = DataType::Float64;
        }
        if is_text(right) {
            casts.1 = Some(DataType::Float64);
            right_type = DataType::Float64;
        }
    } else if is_text(left) || is_text(right) {
        let other = if is_text(left) { right } else { left };
        if is_text(other) || other.is_null() {
            return wrong(&DataType::Utf8);
        }
        if !other.is_numeric() {
            return Ok(casts);
        }
        let target = if other.is_integer() {
            DataType::Int64
        } else {
            DataType::Float64
        };
        if is_text(left) {
            casts.0 = Some(target.clone());
            left_type = target;
        } else {
            casts.1 = Some(target.clone());
            right_type = target;
        }
        if kind == OpKind::Arithmetic && !other.is_integer() {
            return Ok((Some(DataType::Float64), Some(DataType::Float64)));
        }
    }
    let (left, right) = (&left_type, &right_type);
    match kind {
        OpKind::Arithmetic => {
            let boolean = |t: &DataType| t == &DataType::Boolean;
            if boolean(left) && boolean(right) {
                return wrong(left);
            }
            if (boolean(left) && right.is_numeric()) || (boolean(right) && left.is_numeric()) {
                return different(spark_type(left), spark_type(right));
            }
        }
        OpKind::IntegralDivide => {
            // Integral operands become BIGINT; a decimal next to a float
            // or double becomes DOUBLE.
            let normalize = |t: &DataType, other: &DataType| {
                if t.is_integer() {
                    DataType::Int64
                } else if matches!(t, DataType::Decimal128(..) | DataType::Decimal256(..))
                    && other.is_floating()
                {
                    DataType::Float64
                } else {
                    t.clone()
                }
            };
            let (l, r) = (normalize(left, right), normalize(right, left));
            let invalid = |t: &DataType| t.is_floating() || t == &DataType::Boolean;
            if invalid(&l) || invalid(&r) {
                return if l == r {
                    wrong(&l)
                } else {
                    different(spark_type(&l), spark_type(&r))
                };
            }
        }
        OpKind::Bitwise => {
            if (left.is_integer() || left.is_null()) && (right.is_integer() || right.is_null()) {
                return Ok(casts);
            }
            if left == right {
                return wrong(left);
            }
            let name = |t: &DataType, other: &DataType| {
                let digits = match t {
                    DataType::Int8 => 3,
                    DataType::Int16 => 5,
                    DataType::Int32 => 10,
                    DataType::Int64 => 20,
                    _ => return spark_type(t),
                };
                if is_fractional(other) && !other.is_floating() {
                    format!("DECIMAL({digits},0)")
                } else {
                    spark_type(t)
                }
            };
            return different(name(left, right), name(right, left));
        }
    }
    Ok(casts)
}

impl datafusion::logical_expr::planner::ExprPlanner for StringArithmeticPlanner {
    fn plan_binary_op(
        &self,
        mut expr: datafusion::logical_expr::planner::RawBinaryExpr,
        schema: &datafusion::common::DFSchema,
    ) -> Result<
        datafusion::logical_expr::planner::PlannerResult<
            datafusion::logical_expr::planner::RawBinaryExpr,
        >,
    > {
        use datafusion::logical_expr::planner::PlannerResult;
        use sqlparser::ast::BinaryOperator as B;
        let (kind, symbol, op) = match expr.op {
            B::Plus => (OpKind::Arithmetic, "+", Some(Operator::Plus)),
            B::Minus => (OpKind::Arithmetic, "-", Some(Operator::Minus)),
            B::Multiply => (OpKind::Arithmetic, "*", Some(Operator::Multiply)),
            B::Divide => (OpKind::Arithmetic, "/", Some(Operator::Divide)),
            B::Modulo => (OpKind::Arithmetic, "%", Some(Operator::Modulo)),
            B::MyIntegerDivide => (OpKind::IntegralDivide, "div", None),
            B::BitwiseAnd => (OpKind::Bitwise, "&", None),
            B::BitwiseOr => (OpKind::Bitwise, "|", None),
            B::BitwiseXor | B::PGBitwiseXor => (OpKind::Bitwise, "^", None),
            B::Eq | B::NotEq | B::Lt | B::LtEq | B::Gt | B::GtEq | B::Spaceship => {
                // ANSI compares a string with an integral value as BIGINT.
                if !self.ansi.load(std::sync::atomic::Ordering::Relaxed) {
                    return Ok(PlannerResult::Original(expr));
                }
                let (Ok(lt), Ok(rt)) = (expr.left.get_type(schema), expr.right.get_type(schema))
                else {
                    return Ok(PlannerResult::Original(expr));
                };
                let bigint = |e: Expr| {
                    Expr::Cast(datafusion::logical_expr::Cast::new(
                        Box::new(e),
                        DataType::Int64,
                    ))
                };
                if is_text(&lt) && rt.is_integer() {
                    expr.left = bigint(expr.left);
                } else if is_text(&rt) && lt.is_integer() {
                    expr.right = bigint(expr.right);
                }
                return Ok(PlannerResult::Original(expr));
            }
            _ => return Ok(PlannerResult::Original(expr)),
        };
        let (Ok(lt), Ok(rt)) = (expr.left.get_type(schema), expr.right.get_type(schema)) else {
            return Ok(PlannerResult::Original(expr));
        };
        let cast = |e: Expr, data_type: DataType| {
            Expr::Cast(datafusion::logical_expr::Cast::new(Box::new(e), data_type))
        };
        let text = || {
            format!(
                "({} {symbol} {})",
                spark_text(&expr.left),
                spark_text(&expr.right)
            )
        };
        date_arithmetic(symbol, &expr.left, &lt, &expr.right, &rt)?;
        let (left_cast, right_cast) = operand_types(
            kind,
            symbol,
            self.ansi.load(std::sync::atomic::Ordering::Relaxed),
            &lt,
            &rt,
            &text,
        )?;
        if kind != OpKind::IntegralDivide && left_cast.is_none() && right_cast.is_none() {
            return Ok(PlannerResult::Original(expr));
        }
        if let Some(data_type) = left_cast {
            expr.left = cast(expr.left, data_type);
        }
        if let Some(data_type) = right_cast {
            expr.right = cast(expr.right, data_type);
        }
        if kind == OpKind::IntegralDivide {
            return Ok(PlannerResult::Planned(Expr::ScalarFunction(
                ScalarFunction::new_udf(
                    Arc::new(ScalarUDF::new_from_impl(
                        crate::spark_division::IntegralDivide::new(),
                    )),
                    vec![expr.left, expr.right],
                ),
            )));
        }
        Ok(PlannerResult::Original(expr))
    }
}

/// DataFrame expressions: the operand coercion of [`StringArithmeticPlanner`]
/// applied to built `BinaryExpr`s, whose types DataFusion would refuse.
pub(crate) fn coerce_operands(
    expr: Expr,
    schema: &datafusion::common::DFSchema,
    ansi: bool,
) -> Result<Transformed<Expr>> {
    expr.transform_up(|expr| {
        let Expr::BinaryExpr(BinaryExpr { left, op, right }) = &expr else {
            return Ok(Transformed::no(expr));
        };
        let (Ok(lt), Ok(rt)) = (left.get_type(schema), right.get_type(schema)) else {
            return Ok(Transformed::no(expr));
        };
        let cast = |e: &Expr, data_type: DataType| {
            Box::new(Expr::Cast(datafusion::logical_expr::Cast::new(
                Box::new(e.clone()),
                data_type,
            )))
        };
        let (kind, symbol) = match op {
            Operator::Plus => (OpKind::Arithmetic, "+"),
            Operator::Minus => (OpKind::Arithmetic, "-"),
            Operator::Multiply => (OpKind::Arithmetic, "*"),
            Operator::Divide => (OpKind::Arithmetic, "/"),
            Operator::Modulo => (OpKind::Arithmetic, "%"),
            Operator::BitwiseAnd => (OpKind::Bitwise, "&"),
            Operator::BitwiseOr => (OpKind::Bitwise, "|"),
            Operator::BitwiseXor => (OpKind::Bitwise, "^"),
            Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsNotDistinctFrom
                if ansi =>
            {
                // ANSI compares a string with an integral value as BIGINT.
                let (left, right) = if is_text(&lt) && rt.is_integer() {
                    (cast(left, DataType::Int64), right.clone())
                } else if is_text(&rt) && lt.is_integer() {
                    (left.clone(), cast(right, DataType::Int64))
                } else {
                    return Ok(Transformed::no(expr));
                };
                return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                    left, *op, right,
                ))));
            }
            _ => return Ok(Transformed::no(expr)),
        };
        date_arithmetic(symbol, left, &lt, right, &rt)?;
        let text = || format!("({} {symbol} {})", spark_text(left), spark_text(right));
        let (left_cast, right_cast) = operand_types(kind, symbol, ansi, &lt, &rt, &text)?;
        if left_cast.is_none() && right_cast.is_none() {
            return Ok(Transformed::no(expr));
        }
        let side = |e: &Box<Expr>, to: Option<DataType>| match to {
            Some(data_type) => cast(e, data_type),
            None => e.clone(),
        };
        Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
            side(left, left_cast),
            *op,
            side(right, right_cast),
        ))))
    })
}
