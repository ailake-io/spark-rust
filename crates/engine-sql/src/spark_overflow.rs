//! ANSI integer arithmetic: Spark raises ARITHMETIC_OVERFLOW where
//! DataFusion's `+ - *` wrap around. Under `spark.sql.ansi.enabled`,
//! integer `+ - *` become checked functions (TINYINT/SMALLINT raise
//! BINARY_ARITHMETIC_OVERFLOW).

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
        (DataType::Int16, DataType::Int16 | DataType::Int8) | (DataType::Int8, DataType::Int16) => {
            Some(DataType::Int16)
        }
        (DataType::Int8, DataType::Int8) => Some(DataType::Int8),
        _ => None,
    }
}

impl AnalyzerRule for SparkOverflowRule {
    fn name(&self) -> &str {
        "spark_ansi_integer_overflow"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        let ansi = config.execution.enable_ansi_mode;
        plan.transform_up_with_subqueries(|plan| {
            let grouped = match &plan {
                LogicalPlan::Aggregate(aggregate) => Some(!aggregate.group_expr.is_empty()),
                _ => None,
            };
            let window = matches!(plan, LogicalPlan::Window(_));
            if grouped.is_none() && !ansi && !window {
                return Ok(Transformed::no(plan));
            }
            let schema = merge_schema(&plan.inputs());
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let rewritten = expr.transform_up(|expr| {
                    // `sum(d) OVER (..)`: checked per frame like an
                    // ungrouped sum (NULL without ANSI).
                    if let Expr::WindowFunction(function) = &expr {
                        if let Some(sum) = decimal_window_sum(function, &schema, ansi)? {
                            return Ok(Transformed::yes(sum));
                        }
                        return Ok(Transformed::no(expr));
                    }
                    if let Expr::AggregateFunction(aggregate) = &expr {
                        if let Some(grouped) = grouped {
                            if let Some(sum) = decimal_sum(aggregate, &schema, ansi, grouped)? {
                                return Ok(Transformed::yes(sum));
                            }
                        }
                        if !ansi {
                            return Ok(Transformed::no(expr.clone()));
                        }
                        return checked_sum(aggregate, &schema).map(|e| {
                            e.map_or_else(|| Transformed::no(expr.clone()), Transformed::yes)
                        });
                    }
                    if !ansi {
                        return Ok(Transformed::no(expr));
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
        .and_then(|plan| {
            if ansi {
                Ok(plan)
            } else {
                lenient_decimal_avg(plan)
            }
        })
    }
}

/// Spark's BINARY_ARITHMETIC_OVERFLOW for TINYINT/SMALLINT operands: the
/// first overflowing pair, printed as SMALLINT literals like Spark does.
fn small_int_overflow(
    left: &datafusion::arrow::array::ArrayRef,
    right: &datafusion::arrow::array::ArrayRef,
    op: CheckedOp,
) -> Option<String> {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::Int64Type;
    let (min, max) = match left.data_type() {
        DataType::Int8 => (i64::from(i8::MIN), i64::from(i8::MAX)),
        DataType::Int16 => (i64::from(i16::MIN), i64::from(i16::MAX)),
        _ => return None,
    };
    let (symbol, function) = match op {
        CheckedOp::Add => ("+", "try_add"),
        CheckedOp::Subtract => ("-", "try_subtract"),
        CheckedOp::Multiply => ("*", "try_multiply"),
    };
    let left = datafusion::arrow::compute::cast(left, &DataType::Int64).ok()?;
    let right = datafusion::arrow::compute::cast(right, &DataType::Int64).ok()?;
    let left = left.as_primitive::<Int64Type>();
    let right = right.as_primitive::<Int64Type>();
    left.iter().zip(right.iter()).find_map(|(a, b)| {
        let (a, b) = (a?, b?);
        let value = match op {
            CheckedOp::Add => a + b,
            CheckedOp::Subtract => a - b,
            CheckedOp::Multiply => a * b,
        };
        (value < min || value > max).then(|| {
            format!(
                "[BINARY_ARITHMETIC_OVERFLOW] {a}S {symbol} {b}S caused overflow. Use `{function}` to ignore overflow problem and return NULL. SQLSTATE: 22003"
            )
        })
    })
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

    // Overflow raises: NULL only from a NULL operand.
    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<datafusion::arrow::datatypes::FieldRef> {
        Ok(std::sync::Arc::new(
            datafusion::arrow::datatypes::Field::new(
                self.name(),
                args.arg_fields[0].data_type().clone(),
                args.arg_fields.iter().any(|f| f.is_nullable()),
            ),
        ))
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
            if let Some(message) = small_int_overflow(&left, &right, self.op) {
                return DataFusionError::Execution(message);
            }
            DataFusionError::Execution(format!(
                "[ARITHMETIC_OVERFLOW] overflow. Use '{try_name}' to tolerate overflow \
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

/// Without ANSI, a DECIMAL `avg` whose result overflows its type is NULL
/// instead of an error. (DECIMAL `sum` is handled by [`DecimalSum`].)
fn lenient_decimal_avg(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|plan| {
        let schema = merge_schema(&plan.inputs());
        plan.map_expressions(|expr| {
            expr.transform_up(|expr| {
                // `avg(d) OVER (..)` too.
                if let Expr::WindowFunction(function) = &expr {
                    use datafusion::logical_expr::expr::WindowFunctionDefinition;
                    let WindowFunctionDefinition::AggregateUDF(udaf) = &function.fun else {
                        return Ok(Transformed::no(expr));
                    };
                    let lenient = datafusion::logical_expr::AggregateUDF::new_from_impl(
                        crate::spark_avg::SparkAvgFunction::lenient(),
                    );
                    let decimal = function.params.args.first().is_some_and(|arg| {
                        matches!(
                            arg.get_type(&schema),
                            Ok(DataType::Decimal128(..) | DataType::Decimal256(..))
                        )
                    });
                    if udaf.name() != "avg" || !decimal || **udaf == lenient {
                        return Ok(Transformed::no(expr));
                    }
                    let mut rewritten = function.as_ref().clone();
                    rewritten.fun = WindowFunctionDefinition::AggregateUDF(Arc::new(lenient));
                    return Ok(Transformed::yes(Expr::WindowFunction(Box::new(rewritten))));
                }
                let Expr::AggregateFunction(aggregate) = &expr else {
                    return Ok(Transformed::no(expr));
                };
                if aggregate.func.name() != "avg" {
                    return Ok(Transformed::no(expr));
                }
                let lenient = datafusion::logical_expr::AggregateUDF::new_from_impl(
                    crate::spark_avg::SparkAvgFunction::lenient(),
                );
                let decimal = aggregate.params.args.first().is_some_and(|arg| {
                    matches!(
                        arg.get_type(&schema),
                        Ok(DataType::Decimal128(..) | DataType::Decimal256(..))
                    )
                });
                if !decimal || *aggregate.func == lenient {
                    return Ok(Transformed::no(expr));
                }
                let mut rewritten = aggregate.clone();
                rewritten.func = Arc::new(lenient);
                Ok(Transformed::yes(Expr::AggregateFunction(rewritten)))
            })
        })
    })
    .map(|transformed| transformed.data)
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
    fn groups_accumulator_supported(
        &self,
        _: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> bool {
        true
    }
    fn create_groups_accumulator(
        &self,
        _: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> Result<Box<dyn datafusion::logical_expr::GroupsAccumulator>> {
        Ok(Box::<CheckedSumGroups>::default())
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

fn int_sum_overflow() -> DataFusionError {
    DataFusionError::Execution(
        "[ARITHMETIC_OVERFLOW] overflow. Use 'try_add' to tolerate overflow and \
         return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" \
         to bypass this error. SQLSTATE: 22003"
            .into(),
    )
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
            self.sum = Some(next.ok_or_else(int_sum_overflow)?);
        }
        Ok(())
    }
}

/// Vectorized `GroupsAccumulator` for ANSI `sum(INT/BIGINT)` so grouped
/// integer sums avoid per-group boxed accumulator allocations while keeping
/// exact `[ARITHMETIC_OVERFLOW]` checks.
#[derive(Debug, Default)]
struct CheckedSumGroups {
    sums: Vec<i64>,
    seen: Vec<bool>,
}

impl CheckedSumGroups {
    fn resize(&mut self, groups: usize) {
        if groups > self.sums.len() {
            self.sums.resize(groups, 0);
            self.seen.resize(groups, false);
        }
    }

    fn finish_array(
        &mut self,
        emit_to: datafusion::logical_expr::EmitTo,
    ) -> datafusion::arrow::array::ArrayRef {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::buffer::{NullBuffer, ScalarBuffer};
        let sums = emit_to.take_needed(&mut self.sums);
        let seen = emit_to.take_needed(&mut self.seen);
        let nulls = if seen.iter().all(|&present| present) {
            None
        } else {
            Some(NullBuffer::from(seen))
        };
        Arc::new(Int64Array::new(ScalarBuffer::from(sums), nulls))
    }
}

impl datafusion::logical_expr::GroupsAccumulator for CheckedSumGroups {
    fn update_batch(
        &mut self,
        values: &[datafusion::arrow::array::ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&datafusion::arrow::array::BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        use datafusion::arrow::array::{Array, AsArray};
        self.resize(total_num_groups);
        let values = values[0].as_primitive::<datafusion::arrow::datatypes::Int64Type>();
        let raw = values.values();
        match opt_filter {
            None if values.null_count() == 0 => {
                for (&value, &group) in raw.iter().zip(group_indices.iter()) {
                    self.sums[group] = self.sums[group]
                        .checked_add(value)
                        .ok_or_else(int_sum_overflow)?;
                    self.seen[group] = true;
                }
            }
            None => {
                for (row, &group) in group_indices.iter().enumerate() {
                    if values.is_valid(row) {
                        self.sums[group] = self.sums[group]
                            .checked_add(raw[row])
                            .ok_or_else(int_sum_overflow)?;
                        self.seen[group] = true;
                    }
                }
            }
            Some(filter) => {
                for (row, &group) in group_indices.iter().enumerate() {
                    if values.is_valid(row) && filter.is_valid(row) && filter.value(row) {
                        self.sums[group] = self.sums[group]
                            .checked_add(raw[row])
                            .ok_or_else(int_sum_overflow)?;
                        self.seen[group] = true;
                    }
                }
            }
        }
        Ok(())
    }

    fn merge_batch(
        &mut self,
        states: &[datafusion::arrow::array::ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        self.update_batch(states, group_indices, None, total_num_groups)
    }

    fn convert_to_state(
        &self,
        values: &[datafusion::arrow::array::ArrayRef],
        opt_filter: Option<&datafusion::arrow::array::BooleanArray>,
    ) -> Result<Vec<datafusion::arrow::array::ArrayRef>> {
        use datafusion::arrow::array::{Array, AsArray, Int64Array};
        use datafusion::arrow::buffer::NullBuffer;
        let Some(filter) = opt_filter else {
            return Ok(vec![Arc::clone(&values[0])]);
        };
        let values = values[0].as_primitive::<datafusion::arrow::datatypes::Int64Type>();
        let valid: Vec<bool> = (0..values.len())
            .map(|row| values.is_valid(row) && filter.is_valid(row) && filter.value(row))
            .collect();
        let out = Int64Array::new(values.values().clone(), Some(NullBuffer::from(valid)));
        Ok(vec![Arc::new(out)])
    }

    fn evaluate(
        &mut self,
        emit_to: datafusion::logical_expr::EmitTo,
    ) -> Result<datafusion::arrow::array::ArrayRef> {
        Ok(self.finish_array(emit_to))
    }

    fn state(
        &mut self,
        emit_to: datafusion::logical_expr::EmitTo,
    ) -> Result<Vec<datafusion::arrow::array::ArrayRef>> {
        Ok(vec![self.finish_array(emit_to)])
    }

    fn size(&self) -> usize {
        self.sums.capacity() * std::mem::size_of::<i64>()
            + self.seen.capacity() * std::mem::size_of::<bool>()
            + std::mem::size_of_val(self)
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
        _ if data_type.is_nested() => crate::spark_error_sql::type_sql(data_type),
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
            value => crate::spark_string_datetime_cast::literal_sql(value)
                .unwrap_or_else(|| value.to_string()),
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
        Expr::InList(in_list) => format!(
            "({} {}IN ({}))",
            spark_text(&in_list.expr),
            if in_list.negated { "NOT " } else { "" },
            in_list.list.iter().map(spark_text).collect::<Vec<_>>().join(", ")
        ),
        Expr::Case(case) => {
            let mut text = String::from("CASE");
            if let Some(operand) = &case.expr {
                text += &format!(" {}", spark_text(operand));
            }
            for (when, then) in &case.when_then_expr {
                text += &format!(" WHEN {} THEN {}", spark_text(when), spark_text(then));
            }
            if let Some(other) = &case.else_expr {
                text += &format!(" ELSE {}", spark_text(other));
            }
            text + " END"
        }
        Expr::BinaryExpr(binary) if binary.op == datafusion::logical_expr::Operator::IsNotDistinctFrom => {
            format!("({} <=> {})", spark_text(&binary.left), spark_text(&binary.right))
        }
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

/// The digits of an integer literal (`CAST(Int64(n) AS Int32)` too).
fn literal_digits(expr: &Expr) -> Option<usize> {
    match expr {
        Expr::Literal(value, _) if value.data_type().is_integer() && !value.is_null() => {
            Some(value.to_string().trim_start_matches('-').len())
        }
        Expr::Cast(cast) if cast.field.data_type().is_integer() => literal_digits(&cast.expr),
        _ => None,
    }
}

/// Casts for the two operands (`None` keeps one), or Spark's analysis error.
fn operand_types(
    kind: OpKind,
    symbol: &str,
    ansi: bool,
    left: &DataType,
    right: &DataType,
    text: &dyn Fn() -> String,
    digits: [Option<usize>; 2],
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
            // ANSI: an integral with FLOAT is DOUBLE.
            let integral_float =
                |x: &DataType, y: &DataType| x.is_integer() && y == &DataType::Float32;
            if ansi && (integral_float(left, right) || integral_float(right, left)) {
                return Ok((Some(DataType::Float64), Some(DataType::Float64)));
            }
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
            // An integer literal next to a DECIMAL takes only its digits.
            let name = |t: &DataType, other: &DataType, literal: Option<usize>| {
                let digits = match t {
                    DataType::Int8 => 3,
                    DataType::Int16 => 5,
                    DataType::Int32 => 10,
                    DataType::Int64 => 20,
                    _ => return spark_type(t),
                };
                let digits = literal.unwrap_or(digits);
                if is_fractional(other) && !other.is_floating() {
                    format!("DECIMAL({digits},0)")
                } else {
                    spark_type(t)
                }
            };
            return different(name(left, right, digits[0]), name(right, left, digits[1]));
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
        let (kind, symbol, _op) = match expr.op {
            B::Plus => (OpKind::Arithmetic, "+", Some(Operator::Plus)),
            B::Minus => (OpKind::Arithmetic, "-", Some(Operator::Minus)),
            B::Multiply => (OpKind::Arithmetic, "*", Some(Operator::Multiply)),
            B::Divide => (OpKind::Arithmetic, "/", Some(Operator::Divide)),
            B::Modulo => (OpKind::Arithmetic, "%", Some(Operator::Modulo)),
            B::MyIntegerDivide => (OpKind::IntegralDivide, "div", None),
            B::BitwiseAnd => (OpKind::Bitwise, "&", None),
            B::BitwiseOr => (OpKind::Bitwise, "|", None),
            B::BitwiseXor | B::PGBitwiseXor => (OpKind::Bitwise, "^", None),
            // Spark's AND / OR inputs: text cast to BOOLEAN, other types refused.
            B::And | B::Or => {
                let op = if expr.op == B::And { Operator::And } else { Operator::Or };
                let binary = datafusion::logical_expr::BinaryExpr::new(
                    Box::new(expr.left.clone()),
                    op,
                    Box::new(expr.right.clone()),
                );
                let rewritten = crate::spark_cast_rules::rewrite_logical(binary, schema)?;
                if let (true, Expr::BinaryExpr(binary)) = (rewritten.transformed, rewritten.data) {
                    expr.left = *binary.left;
                    expr.right = *binary.right;
                }
                return Ok(PlannerResult::Original(expr));
            }
            B::Eq | B::NotEq | B::Lt | B::LtEq | B::Gt | B::GtEq | B::Spaceship => {
                // Spark has one day-time interval type; the engine has two.
                if let (Ok(lt), Ok(rt)) = (expr.left.get_type(schema), expr.right.get_type(schema))
                {
                    if day_time(&lt) && day_time(&rt) && lt != rt {
                        expr.left = as_duration(expr.left, &lt);
                        expr.right = as_duration(expr.right, &rt);
                        return Ok(PlannerResult::Original(expr));
                    }
                }
                let (Ok(lt), Ok(rt)) = (expr.left.get_type(schema), expr.right.get_type(schema))
                else {
                    return Ok(PlannerResult::Original(expr));
                };
                if let Some((left, right)) =
                    string_decimal_comparison(&expr.left, &lt, &expr.right, &rt)
                {
                    expr.left = left;
                    expr.right = right;
                    return Ok(PlannerResult::Original(expr));
                }
                let ansi = self.ansi.load(std::sync::atomic::Ordering::Relaxed);
                if let Some((left, right)) = crate::spark_wider_type::comparison_operands(
                    &expr.left,
                    &lt,
                    &expr.right,
                    &rt,
                    ansi,
                ) {
                    expr.left = left;
                    expr.right = right;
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
        if let Some(planned) = interval_scaling(symbol, &expr.left, &lt, &expr.right, &rt) {
            return Ok(PlannerResult::Planned(planned));
        }
        // Spark's `SubtractDates` is an `INTERVAL DAY`, not a day count.
        // (Through UTC timestamps: Spark types those casts as non-nullable.)
        if symbol == "-" && lt == DataType::Date32 && rt == DataType::Date32 {
            let timestamp = |e: Expr| {
                Expr::Cast(datafusion::logical_expr::Cast::new(
                    Box::new(e),
                    DataType::Timestamp(
                        datafusion::arrow::datatypes::TimeUnit::Microsecond,
                        Some("UTC".into()),
                    ),
                ))
            };
            return Ok(PlannerResult::Planned(day_interval(Expr::BinaryExpr(
                BinaryExpr::new(
                    Box::new(timestamp(expr.left)),
                    Operator::Minus,
                    Box::new(timestamp(expr.right)),
                ),
            ))));
        }
        // `timestamp - date`: the date is a timestamp at its midnight (local
        // for TIMESTAMP), so the result is an INTERVAL DAY TO SECOND in
        // microseconds, as Spark's `SubtractTimestamps`.
        if symbol == "-" {
            let midnight = |date: Expr, target: &DataType| {
                let naive = cast(
                    date,
                    DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None),
                );
                match target {
                    DataType::Timestamp(_, Some(zone)) => cast(
                        naive,
                        DataType::Timestamp(
                            datafusion::arrow::datatypes::TimeUnit::Microsecond,
                            Some(zone.clone()),
                        ),
                    ),
                    _ => naive,
                }
            };
            let micros = |e: Expr, data_type: &DataType| match data_type {
                DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, _) => e,
                DataType::Timestamp(_, zone) => cast(
                    e,
                    DataType::Timestamp(
                        datafusion::arrow::datatypes::TimeUnit::Microsecond,
                        zone.clone(),
                    ),
                ),
                _ => e,
            };
            let planned = match (&lt, &rt) {
                (DataType::Timestamp(..), DataType::Date32) => Some((
                    micros(expr.left.clone(), &lt),
                    midnight(expr.right.clone(), &lt),
                )),
                (DataType::Date32, DataType::Timestamp(..)) => Some((
                    midnight(expr.left.clone(), &rt),
                    micros(expr.right.clone(), &rt),
                )),
                _ => None,
            };
            if let Some((left, right)) = planned {
                return Ok(PlannerResult::Planned(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(left),
                    Operator::Minus,
                    Box::new(right),
                ))));
            }
        }
        // `date + INTERVAL DAY` is Spark's `date_add(d, days)`: a date.
        if symbol == "+" && (day_typed(&expr.left, schema) || day_typed(&expr.right, schema)) {
            let (date, days) = match (&lt, &rt) {
                (DataType::Date32, _) => (expr.left, expr.right),
                (_, DataType::Date32) => (expr.right, expr.left),
                _ => return Ok(PlannerResult::Original(expr)),
            };
            let timestamp = Expr::Cast(datafusion::logical_expr::Cast::new(
                Box::new(date),
                DataType::Timestamp(
                    datafusion::arrow::datatypes::TimeUnit::Microsecond,
                    Some("UTC".into()),
                ),
            ));
            return Ok(PlannerResult::Planned(cast(
                Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(timestamp),
                    Operator::Plus,
                    Box::new(days),
                )),
                DataType::Date32,
            )));
        }
        // Spark analyzes bottom-up: a mistyped comparison operand
        // (`1 + (dt = 3)`) is reported before this operation.
        for side in [&expr.left, &expr.right] {
            let Expr::BinaryExpr(inner) = side else { continue };
            if !matches!(
                inner.op,
                Operator::Eq | Operator::NotEq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
            ) {
                continue;
            }
            if let (Ok(a), Ok(b)) = (inner.left.get_type(schema), inner.right.get_type(schema)) {
                if let Some(error) = crate::spark_cast_rules::comparison_mismatch(
                    &inner.left,
                    &a,
                    inner.op,
                    &inner.right,
                    &b,
                    false,
                ) {
                    return Err(error);
                }
            }
        }
        let (left_cast, right_cast) = operand_types(
            kind,
            symbol,
            self.ansi.load(std::sync::atomic::Ordering::Relaxed),
            &lt,
            &rt,
            &text,
            [literal_digits(&expr.left), literal_digits(&expr.right)],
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

/// Spark compares a STRING with a DECIMAL as DOUBLE, with or without ANSI
/// (there is no fitting DECIMAL, SPARK-22469).
fn string_decimal_comparison(
    left: &Expr,
    lt: &DataType,
    right: &Expr,
    rt: &DataType,
) -> Option<(Expr, Expr)> {
    let decimal = |t: &DataType| matches!(t, DataType::Decimal128(..) | DataType::Decimal256(..));
    if !((is_text(lt) && decimal(rt)) || (is_text(rt) && decimal(lt))) {
        return None;
    }
    let double = |e: &Expr| {
        Expr::Cast(datafusion::logical_expr::Cast::new(
            Box::new(e.clone()),
            DataType::Float64,
        ))
    };
    Some((double(left), double(right)))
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
                if string_decimal_comparison(left, &lt, right, &rt).is_some() =>
            {
                let (left, right) =
                    string_decimal_comparison(left, &lt, right, &rt).expect("checked by the guard");
                return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(left),
                    *op,
                    Box::new(right),
                ))));
            }
            Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsNotDistinctFrom => {
                let Some((left, right)) =
                    crate::spark_wider_type::comparison_operands(left, &lt, right, &rt, ansi)
                else {
                    return Ok(Transformed::no(expr));
                };
                return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(left),
                    *op,
                    Box::new(right),
                ))));
            }
            _ => return Ok(Transformed::no(expr)),
        };
        date_arithmetic(symbol, left, &lt, right, &rt)?;
        let text = || format!("({} {symbol} {})", spark_text(left), spark_text(right));
        let (left_cast, right_cast) =
            operand_types(kind, symbol, ansi, &lt, &rt, &text, [literal_digits(left), literal_digits(right)])?;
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

/// Spark names `date + n` / `date - n` after the `date_add`/`date_sub` they
/// resolve to; the SQL names come from the query text, before types are
/// known. Renames the top projection's aliases once types are resolved
/// (and the columns a `Sort`/`Limit` above reads).
pub(crate) fn name_date_arithmetic(plan: LogicalPlan) -> Result<LogicalPlan> {
    Ok(rename_dates(plan)?.0)
}

fn rename_dates(plan: LogicalPlan) -> Result<(LogicalPlan, Vec<(String, String)>)> {
    use datafusion::logical_expr::{Limit, Sort};
    match plan {
        LogicalPlan::Sort(sort) => {
            let (input, renamed) = rename_dates(Arc::unwrap_or_clone(sort.input))?;
            let expr = sort
                .expr
                .into_iter()
                .map(|sort| {
                    let expr = sort.expr.clone().transform_up(|e| match &e {
                        Expr::Column(column) if column.relation.is_none() => {
                            match renamed.iter().find(|(old, _)| *old == column.name) {
                                Some((_, new)) => Ok(Transformed::yes(Expr::Column(
                                    datafusion::common::Column::from_name(new.clone()),
                                ))),
                                None => Ok(Transformed::no(e)),
                            }
                        }
                        _ => Ok(Transformed::no(e)),
                    })?;
                    Ok(sort.with_expr(expr.data))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok((
                LogicalPlan::Sort(Sort {
                    expr,
                    input: Arc::new(input),
                    fetch: sort.fetch,
                }),
                renamed,
            ))
        }
        LogicalPlan::Limit(limit) => {
            let (input, renamed) = rename_dates(Arc::unwrap_or_clone(limit.input))?;
            Ok((
                LogicalPlan::Limit(Limit {
                    skip: limit.skip,
                    fetch: limit.fetch,
                    input: Arc::new(input),
                }),
                renamed,
            ))
        }
        LogicalPlan::Projection(projection) => {
            // Under an aggregate, a column stands for its aggregate expression.
            let (source, schema) = match projection.input.as_ref() {
                LogicalPlan::Aggregate(aggregate) => (
                    aggregate
                        .group_expr
                        .iter()
                        .chain(&aggregate.aggr_expr)
                        .map(|expr| (expr.schema_name().to_string(), expr.clone()))
                        .collect::<Vec<_>>(),
                    Arc::clone(aggregate.input.schema()),
                ),
                input => (Vec::new(), Arc::clone(input.schema())),
            };
            let mut names = projection
                .expr
                .iter()
                .map(|expr| expr.schema_name().to_string())
                .collect::<std::collections::HashSet<_>>();
            let mut renamed = Vec::new();
            let mut exprs = Vec::with_capacity(projection.expr.len());
            for expr in &projection.expr {
                let Expr::Alias(alias) = expr else {
                    exprs.push(expr.clone());
                    continue;
                };
                let named = match alias.expr.as_ref() {
                    Expr::Column(column) => source
                        .iter()
                        .find(|(name, _)| *name == column.name)
                        .map(|(_, expr)| expr)
                        .unwrap_or(&alias.expr),
                    other => other,
                };
                let mut name = alias.name.clone();
                date_names(named, &schema, &mut name);
                if name.contains('[') {
                    struct_field_names(named, &schema, &mut name);
                }
                if name == alias.name {
                    exprs.push(expr.clone());
                    continue;
                }
                // Spark allows duplicate names; the engine marks them `\u{1}N`.
                let base = name.clone();
                let mut index = 2;
                while names.contains(&name) {
                    name = format!("{base}\u{1}{index}");
                    index += 1;
                }
                names.insert(name.clone());
                renamed.push((alias.name.clone(), name.clone()));
                exprs.push(alias.expr.as_ref().clone().alias(name));
            }
            if renamed.is_empty() {
                return Ok((LogicalPlan::Projection(projection), renamed));
            }
            Ok((
                LogicalPlan::Projection(datafusion::logical_expr::Projection::try_new(
                    exprs,
                    Arc::clone(&projection.input),
                )?),
                renamed,
            ))
        }
        other => Ok((other, Vec::new())),
    }
}

/// Spark names a struct field read by subscript as a field (`st['x']` is
/// `st.x`, `n[0]['y']` is `n[0].y`); the SQL names come from the text, before
/// types are known. Rewrites each such `base[key]` found in `name`.
fn struct_field_names(expr: &Expr, schema: &datafusion::common::DFSchema, name: &mut String) {
    // The texts the SQL names may spell an access chain with (subscripts,
    // fields, a leading qualifier) and Spark's text; whether it is a struct
    // field read by a string key.
    fn texts(expr: &Expr, schema: &datafusion::common::DFSchema) -> Option<(Vec<String>, String, bool)> {
        match expr {
            Expr::Column(column) => {
                let mut written = vec![column.name.clone()];
                if let Some(relation) = &column.relation {
                    written.push(format!("{}.{}", relation.table(), column.name));
                }
                Some((written, column.name.clone(), false))
            }
            Expr::ScalarFunction(function)
                if matches!(function.func.name(), "spark_extract_value" | "get_field") && function.args.len() == 2 =>
            {
                let key = match &function.args[1] {
                    Expr::Cast(cast) => cast.expr.as_ref(),
                    other => other,
                };
                let Expr::Literal(key, _) = key else { return None };
                use datafusion::common::ScalarValue as V;
                let (text, field) = match key {
                    V::Utf8(Some(k)) | V::Utf8View(Some(k)) | V::LargeUtf8(Some(k)) => (k.clone(), true),
                    other if !other.is_null() => (other.to_string(), false),
                    _ => return None,
                };
                let (written, spark, _) = texts(&function.args[0], schema)?;
                // Each struct step doubles the spellings: bound the chain.
                if written.len() > 32 {
                    return None;
                }
                let structured = matches!(function.args[0].get_type(schema).ok()?, DataType::Struct(_));
                let field = structured && field;
                let mut out: Vec<String> = written.iter().map(|w| format!("{w}[{text}]")).collect();
                if field {
                    out.extend(written.iter().map(|w| format!("{w}.{text}")));
                }
                let spark = if field { format!("{spark}.{text}") } else { format!("{spark}[{text}]") };
                Some((out, spark, field))
            }
            _ => None,
        }
    }
    // Outermost first: its text covers the inner accesses.
    let _ = expr.apply(|e| {
        if let Some((written, spark, true)) = texts(e, schema) {
            // Longest spelling first (`t.q.a[b]` before `q.a[b]`).
            let mut written = written;
            written.sort_by_key(|w| std::cmp::Reverse(w.len()));
            if let Some(found) = written.iter().find(|w| *w != &spark && w.contains('[') && name.contains(w.as_str())) {
                *name = name.replace(found.as_str(), &spark);
            }
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    });
}

/// `expr`'s name text with date arithmetic spelled as Spark's calls,
/// rewriting each `(l op r)` found in `name`.
fn date_names(expr: &Expr, schema: &datafusion::common::DFSchema, name: &mut String) -> String {
    // `date + INTERVAL DAY`, planned as `CAST(CAST(d AS TIMESTAMP) + i AS DATE)`.
    if let Some((date, days)) = date_plus_days(expr, schema) {
        let (date, days) = (date_text(date), date_text(days));
        let to = format!("date_add({date}, extractansiintervaldays({days}))");
        for from in [format!("({date} + {days})"), format!("({days} + {date})")] {
            if name.contains(&from) {
                *name = name.replacen(&from, &to, 1);
                break;
            }
        }
        return to;
    }
    let Expr::BinaryExpr(binary) = expr else {
        let args = match expr {
            Expr::ScalarFunction(function) => function.args.as_slice(),
            Expr::AggregateFunction(function) => function.params.args.as_slice(),
            _ => &[],
        };
        for arg in args {
            date_names(arg, schema, name);
        }
        return spark_text(expr);
    };
    let left = date_names(&binary.left, schema, name);
    let right = date_names(&binary.right, schema, name);
    let symbol = match binary.op {
        Operator::Plus => "+",
        Operator::Minus => "-",
        _ => return format!("({left} {} {right})", binary.op),
    };
    let from = format!("({left} {symbol} {right})");
    let (Ok(lt), Ok(rt)) = (binary.left.get_type(schema), binary.right.get_type(schema)) else {
        return from;
    };
    let days = |t: &DataType| matches!(t, DataType::Int8 | DataType::Int16 | DataType::Int32);
    let to = match symbol {
        "+" if lt == DataType::Date32 && days(&rt) => format!("date_add({left}, {right})"),
        "+" if rt == DataType::Date32 && days(&lt) => format!("date_add({right}, {left})"),
        "-" if lt == DataType::Date32 && days(&rt) => format!("date_sub({left}, {right})"),

        _ => return from,
    };
    if name.contains(&from) {
        *name = name.replacen(&from, &to, 1);
    }
    to
}

/// The date and the `INTERVAL DAY` of a planned `date + interval`.
fn date_plus_days<'a>(
    expr: &'a Expr,
    schema: &datafusion::common::DFSchema,
) -> Option<(&'a Expr, &'a Expr)> {
    let Expr::Cast(cast) = expr else {
        return None;
    };
    if cast.field.data_type() != &DataType::Date32 {
        return None;
    }
    let Expr::BinaryExpr(sum) = cast.expr.as_ref() else {
        return None;
    };
    let Expr::Cast(date) = sum.left.as_ref() else {
        return None;
    };
    (sum.op == Operator::Plus
        && date.expr.get_type(schema).ok() == Some(DataType::Date32)
        && day_typed(&sum.right, schema))
    .then_some((date.expr.as_ref(), sum.right.as_ref()))
}

/// Spark's text of a date or a `date - date` interval as planned.
fn date_text(expr: &Expr) -> String {
    match expr {
        Expr::ScalarFunction(marker) if marker.name().starts_with("spark_interval_type_") => {
            date_text(&marker.args[0])
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::Minus => format!(
            "({} - {})",
            date_text(&binary.left),
            date_text(&binary.right)
        ),
        Expr::Cast(cast)
            if matches!(cast.field.data_type(), DataType::Timestamp(..))
                && !matches!(cast.expr.as_ref(), Expr::Literal(..)) =>
        {
            date_text(&cast.expr)
        }
        other => spark_text(other),
    }
}

/// `value` marked as Spark's `INTERVAL DAY`.
fn day_interval(value: Expr) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(datafusion::logical_expr::ScalarUDF::new_from_impl(
            crate::spark_interval_literal_rewrite::SparkIntervalTypeMarker::new("day"),
        )),
        vec![value],
    ))
}

/// Whether `expr` is an `INTERVAL DAY` (a marked day-time duration).
fn day_typed(expr: &Expr, schema: &datafusion::common::DFSchema) -> bool {
    expr.to_field(schema).is_ok_and(|(_, field)| {
        field
            .metadata()
            .get(crate::spark_interval_literal_rewrite::SPARK_INTERVAL_TYPE_METADATA)
            .is_some_and(|kind| kind == "day")
    })
}

fn day_time(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Duration(datafusion::arrow::datatypes::TimeUnit::Microsecond)
            | DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano)
    )
}

fn interval_udf(function: IntervalFunction, args: Vec<Expr>) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(datafusion::logical_expr::ScalarUDF::new_from_impl(function)),
        args,
    ))
}

/// A day-time interval as BIGINT microseconds, for comparisons across the
/// engine's two day-time representations.
fn as_duration(expr: Expr, _data_type: &DataType) -> Expr {
    interval_udf(IntervalFunction::micros(), vec![expr])
}

/// Spark's `MultiplyDTInterval` / `DivideDTInterval`: the interval's
/// microseconds times or over a number, rounded HALF_UP.
fn interval_scaling(
    symbol: &str,
    left: &Expr,
    lt: &DataType,
    right: &Expr,
    rt: &DataType,
) -> Option<Expr> {
    let (interval, number) = match symbol {
        "*" if day_time(lt) && rt.is_numeric() => (left, right),
        "*" if day_time(rt) && lt.is_numeric() => (right, left),
        "/" if day_time(lt) && rt.is_numeric() => (left, right),
        _ => return None,
    };
    let number = Expr::Cast(datafusion::logical_expr::Cast::new(
        Box::new(number.clone()),
        DataType::Float64,
    ));
    Some(interval_udf(
        IntervalFunction::scale(symbol == "/"),
        vec![interval.clone(), number],
    ))
}

/// `spark_dt_micros(interval)` (BIGINT) and `spark_dt_multiply/divide(
/// interval, number)` (day-time interval).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct IntervalFunction {
    name: &'static str,
    signature: datafusion::logical_expr::Signature,
}

impl IntervalFunction {
    pub(crate) fn micros() -> Self {
        Self::named("spark_dt_micros", 1)
    }

    pub(crate) fn scale(divide: bool) -> Self {
        Self::named(
            if divide {
                "spark_dt_divide"
            } else {
                "spark_dt_multiply"
            },
            2,
        )
    }

    fn named(name: &'static str, arity: usize) -> Self {
        Self {
            name,
            signature: datafusion::logical_expr::Signature::any(
                arity,
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }
}

fn interval_micros(array: &datafusion::arrow::array::ArrayRef) -> Result<Vec<Option<i64>>> {
    use datafusion::arrow::array::{Array, DurationMicrosecondArray, IntervalMonthDayNanoArray};
    if let Some(durations) = array.as_any().downcast_ref::<DurationMicrosecondArray>() {
        return Ok(durations.iter().collect());
    }
    let Some(intervals) = array.as_any().downcast_ref::<IntervalMonthDayNanoArray>() else {
        return Err(DataFusionError::Plan(format!(
            "expected a day-time interval, got {}",
            array.data_type()
        )));
    };
    Ok((0..intervals.len())
        .map(|row| {
            (!intervals.is_null(row)).then(|| {
                let value = intervals.value(row);
                i64::from(value.days) * 86_400_000_000 + value.nanoseconds / 1_000
            })
        })
        .collect())
}

impl datafusion::logical_expr::ScalarUDFImpl for IntervalFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(if self.name == "spark_dt_micros" {
            DataType::Int64
        } else {
            DataType::Duration(datafusion::arrow::datatypes::TimeUnit::Microsecond)
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, DurationMicrosecondArray, Float64Array, Int64Array};
        let rows = args.number_rows;
        let scalar = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let micros = interval_micros(&args.args[0].to_array(rows)?)?;
        let output: datafusion::arrow::array::ArrayRef = if self.name == "spark_dt_micros" {
            Arc::new(Int64Array::from(micros))
        } else {
            let numbers = args.args[1].to_array(rows)?;
            let numbers = numbers
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| DataFusionError::Plan("interval scale expects DOUBLE".into()))?;
            let divide = self.name == "spark_dt_divide";
            let mut values = Vec::with_capacity(rows);
            for (row, micros) in micros.into_iter().enumerate() {
                let (Some(micros), false) = (micros, numbers.is_null(row)) else {
                    values.push(None);
                    continue;
                };
                let number = numbers.value(row);
                if divide && number == 0.0 {
                    return Err(DataFusionError::Execution(
                        "[INTERVAL_DIVIDED_BY_ZERO] Division by zero. Use `try_divide` to tolerate divisor being 0 and return NULL instead. SQLSTATE: 22012".into(),
                    ));
                }
                let exact = if divide {
                    micros as f64 / number
                } else {
                    micros as f64 * number
                };
                let rounded = exact.round();
                if !rounded.is_finite() || rounded.abs() >= i64::MAX as f64 {
                    return Err(DataFusionError::Execution(
                        "[ARITHMETIC_OVERFLOW] Overflow. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error. SQLSTATE: 22003".into(),
                    ));
                }
                values.push(Some(rounded as i64));
            }
            Arc::new(DurationMicrosecondArray::from(values))
        };
        Ok(if scalar {
            ColumnarValue::Scalar(datafusion::common::ScalarValue::try_from_array(&output, 0)?)
        } else {
            ColumnarValue::Array(output)
        })
    }
}

/// `sum` over DECIMAL(p, s) as Spark computes it; DataFusion's wraps around
/// past 38 digits. Without GROUP BY Spark keeps the exact total and checks
/// it once against DECIMAL(min(38, p + 10), s); with GROUP BY every running
/// sum must fit (its buffer row holds that type). Overflow is NULL, or
/// Spark's error under ANSI.
fn decimal_sum(
    aggregate: &datafusion::logical_expr::expr::AggregateFunction,
    schema: &datafusion::common::DFSchema,
    ansi: bool,
    grouped: bool,
) -> Result<Option<Expr>> {
    let params = &aggregate.params;
    if aggregate.func.name() != "sum"
        || params.distinct
        || params.args.len() != 1
        || aggregate.func.inner().is::<DecimalSum>()
        || !matches!(params.args[0].get_type(schema)?, DataType::Decimal128(..))
    {
        return Ok(None);
    }
    let mut rewritten = aggregate.clone();
    rewritten.func = Arc::new(datafusion::logical_expr::AggregateUDF::new_from_impl(
        DecimalSum {
            ansi,
            grouped,
            signature: Signature::any(1, Volatility::Immutable),
        },
    ));
    Ok(Some(Expr::AggregateFunction(rewritten)))
}

fn decimal_window_sum(
    function: &datafusion::logical_expr::expr::WindowFunction,
    schema: &datafusion::common::DFSchema,
    ansi: bool,
) -> Result<Option<Expr>> {
    use datafusion::logical_expr::expr::WindowFunctionDefinition;
    let WindowFunctionDefinition::AggregateUDF(udaf) = &function.fun else {
        return Ok(None);
    };
    let params = &function.params;
    if udaf.name() != "sum"
        || params.distinct
        || params.args.len() != 1
        || udaf.inner().is::<DecimalSum>()
        || !matches!(params.args[0].get_type(schema)?, DataType::Decimal128(..))
    {
        return Ok(None);
    }
    let mut rewritten = function.clone();
    rewritten.fun = WindowFunctionDefinition::AggregateUDF(Arc::new(
        datafusion::logical_expr::AggregateUDF::new_from_impl(DecimalSum {
            ansi,
            grouped: false,
            signature: Signature::any(1, Volatility::Immutable),
        }),
    ));
    Ok(Some(Expr::WindowFunction(Box::new(rewritten))))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct DecimalSum {
    ansi: bool,
    grouped: bool,
    signature: Signature,
}

fn decimal_sum_type(input: &DataType) -> DataType {
    match input {
        DataType::Decimal128(precision, scale) => {
            DataType::Decimal128((precision + 10).min(38), *scale)
        }
        other => other.clone(),
    }
}

fn decimal_parts(data_type: &DataType) -> (u8, i8) {
    match data_type {
        DataType::Decimal128(precision, scale) => (*precision, *scale),
        _ => (38, 0),
    }
}

impl datafusion::logical_expr::AggregateUDFImpl for DecimalSum {
    fn name(&self) -> &str {
        "sum"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(args
            .first()
            .map_or(DataType::Decimal128(38, 0), decimal_sum_type))
    }
    fn accumulator(
        &self,
        args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> Result<Box<dyn datafusion::logical_expr::Accumulator>> {
        let (precision, scale) = decimal_parts(args.return_field.data_type());
        Ok(Box::new(DecimalSumAccumulator {
            precision,
            scale,
            ansi: self.ansi,
            grouped: self.grouped,
            sum: None,
            overflow: false,
            rows: 0,
        }))
    }
    fn state_fields(
        &self,
        args: datafusion::logical_expr::function::StateFieldsArgs,
    ) -> Result<Vec<datafusion::arrow::datatypes::FieldRef>> {
        let (_, scale) = decimal_parts(args.return_field.data_type());
        Ok(vec![
            Arc::new(datafusion::arrow::datatypes::Field::new(
                format!("{}[sum]", args.name),
                DataType::Decimal256(76, scale),
                true,
            )),
            Arc::new(datafusion::arrow::datatypes::Field::new(
                format!("{}[overflow]", args.name),
                DataType::Boolean,
                false,
            )),
        ])
    }
    fn groups_accumulator_supported(
        &self,
        _: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> bool {
        self.grouped
    }
    fn create_groups_accumulator(
        &self,
        args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> Result<Box<dyn datafusion::logical_expr::GroupsAccumulator>> {
        let (precision, scale) = decimal_parts(args.return_field.data_type());
        Ok(Box::new(DecimalSumGroups {
            precision,
            scale,
            ansi: self.ansi,
            sums: Vec::new(),
            seen: Vec::new(),
            overflow: Vec::new(),
        }))
    }
}

fn grouped_decimal_overflow() -> DataFusionError {
    DataFusionError::Execution(
        "[ARITHMETIC_OVERFLOW] Overflow in sum of decimals. Use 'try_sum' to tolerate overflow \
         and return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to \
         bypass this error. SQLSTATE: 22003"
            .into(),
    )
}

/// Spark's text of an unscaled decimal: `-12.50` for (-1250, 2).
fn decimal_text(unscaled: datafusion::arrow::datatypes::i256, scale: i8) -> String {
    let text = unscaled.to_string();
    let (sign, digits) = match text.strip_prefix('-') {
        Some(digits) => ("-", digits),
        None => ("", text.as_str()),
    };
    if scale <= 0 {
        return format!("{sign}{digits}");
    }
    let scale = scale as usize;
    let digits = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    format!("{sign}{whole}.{fraction}")
}

fn fits(value: i128, precision: u8) -> bool {
    value.unsigned_abs() < 10u128.pow(u32::from(precision))
}

#[derive(Debug)]
struct DecimalSumAccumulator {
    precision: u8,
    scale: i8,
    ansi: bool,
    grouped: bool,
    sum: Option<datafusion::arrow::datatypes::i256>,
    overflow: bool,
    /// Values in a sliding window frame (NULL once all are retracted).
    rows: i64,
}

impl DecimalSumAccumulator {
    fn add(&mut self, value: datafusion::arrow::datatypes::i256) {
        let sum = self
            .sum
            .unwrap_or(datafusion::arrow::datatypes::i256::ZERO)
            .checked_add(value);
        match sum {
            Some(sum) => {
                self.sum = Some(sum);
                if self.grouped && !sum.to_i128().is_some_and(|sum| fits(sum, self.precision)) {
                    self.overflow = true;
                }
            }
            None => self.overflow = true,
        }
    }
}

impl datafusion::logical_expr::Accumulator for DecimalSumAccumulator {
    fn update_batch(&mut self, values: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        use datafusion::arrow::array::AsArray;
        let values = values[0].as_primitive::<datafusion::arrow::datatypes::Decimal128Type>();
        for value in values.iter().flatten() {
            self.add(datafusion::arrow::datatypes::i256::from_i128(value));
            self.rows += 1;
        }
        Ok(())
    }
    fn merge_batch(&mut self, states: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        use datafusion::arrow::array::{Array, AsArray};
        let sums = states[0].as_primitive::<datafusion::arrow::datatypes::Decimal256Type>();
        let overflows = states[1].as_boolean();
        for row in 0..sums.len() {
            self.overflow |= overflows.value(row);
            if sums.is_valid(row) {
                self.add(sums.value(row));
                self.rows += 1;
            }
        }
        Ok(())
    }
    // Sliding window frames: exact in i256 (only an ungrouped sum, whose
    // overflow is checked when evaluated, is used over windows).
    fn retract_batch(&mut self, values: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        use datafusion::arrow::array::AsArray;
        let values = values[0].as_primitive::<datafusion::arrow::datatypes::Decimal128Type>();
        for value in values.iter().flatten() {
            self.add(datafusion::arrow::datatypes::i256::from_i128(value).wrapping_neg());
            self.rows -= 1;
        }
        if self.rows == 0 {
            self.sum = None;
        }
        Ok(())
    }
    fn supports_retract_batch(&self) -> bool {
        !self.grouped
    }
    fn state(&mut self) -> Result<Vec<datafusion::common::ScalarValue>> {
        Ok(vec![
            datafusion::common::ScalarValue::Decimal256(self.sum, 76, self.scale),
            datafusion::common::ScalarValue::Boolean(Some(self.overflow)),
        ])
    }
    fn evaluate(&mut self) -> Result<datafusion::common::ScalarValue> {
        let (precision, scale) = (self.precision, self.scale);
        let Some(sum) = self.sum else {
            return Ok(datafusion::common::ScalarValue::Decimal128(
                None, precision, scale,
            ));
        };
        let value = sum
            .to_i128()
            .filter(|value| !self.overflow && fits(*value, precision));
        if value.is_some() || !self.ansi {
            return Ok(datafusion::common::ScalarValue::Decimal128(
                value, precision, scale,
            ));
        }
        if self.grouped || self.overflow {
            return Err(grouped_decimal_overflow());
        }
        Err(DataFusionError::Execution(format!(
            "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION]  {} cannot be represented as \
             Decimal({precision}, {scale}). If necessary set \"spark.sql.ansi.enabled\" to \
             \"false\" to bypass this error, and return NULL instead. SQLSTATE: 22003",
            decimal_text(sum, scale)
        )))
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }
}

/// [`DecimalSumAccumulator`] with GROUP BY: per-row checked DECIMAL(38) sums.
#[derive(Debug)]
struct DecimalSumGroups {
    precision: u8,
    scale: i8,
    ansi: bool,
    sums: Vec<i128>,
    seen: Vec<bool>,
    overflow: Vec<bool>,
}

impl DecimalSumGroups {
    fn resize(&mut self, groups: usize) {
        self.sums.resize(groups, 0);
        self.seen.resize(groups, false);
        self.overflow.resize(groups, false);
    }

    fn add(&mut self, group: usize, value: Option<i128>) {
        self.seen[group] = true;
        match value.and_then(|value| self.sums[group].checked_add(value)) {
            Some(sum) if fits(sum, self.precision) => self.sums[group] = sum,
            _ => self.overflow[group] = true,
        }
    }

    fn state_arrays(
        &self,
        sums: impl Iterator<Item = Option<datafusion::arrow::datatypes::i256>>,
        overflow: Vec<bool>,
    ) -> Result<Vec<datafusion::arrow::array::ArrayRef>> {
        let sums = sums
            .collect::<datafusion::arrow::array::Decimal256Array>()
            .with_precision_and_scale(76, self.scale)?;
        Ok(vec![
            Arc::new(sums),
            Arc::new(datafusion::arrow::array::BooleanArray::from(overflow)),
        ])
    }
}

impl datafusion::logical_expr::GroupsAccumulator for DecimalSumGroups {
    fn update_batch(
        &mut self,
        values: &[datafusion::arrow::array::ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&datafusion::arrow::array::BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        use datafusion::arrow::array::{Array, AsArray};
        self.resize(total_num_groups);
        let values = values[0].as_primitive::<datafusion::arrow::datatypes::Decimal128Type>();
        for (row, &group) in group_indices.iter().enumerate() {
            if values.is_null(row) || opt_filter.is_some_and(|f| !f.is_valid(row) || !f.value(row))
            {
                continue;
            }
            self.add(group, Some(values.value(row)));
        }
        Ok(())
    }

    fn merge_batch(
        &mut self,
        states: &[datafusion::arrow::array::ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        use datafusion::arrow::array::{Array, AsArray};
        self.resize(total_num_groups);
        let sums = states[0].as_primitive::<datafusion::arrow::datatypes::Decimal256Type>();
        let overflows = states[1].as_boolean();
        for (row, &group) in group_indices.iter().enumerate() {
            if overflows.value(row) {
                self.seen[group] = true;
                self.overflow[group] = true;
            }
            if sums.is_valid(row) {
                self.add(group, sums.value(row).to_i128());
            }
        }
        Ok(())
    }

    fn convert_to_state(
        &self,
        values: &[datafusion::arrow::array::ArrayRef],
        opt_filter: Option<&datafusion::arrow::array::BooleanArray>,
    ) -> Result<Vec<datafusion::arrow::array::ArrayRef>> {
        use datafusion::arrow::array::{Array, AsArray};
        let values = values[0].as_primitive::<datafusion::arrow::datatypes::Decimal128Type>();
        let sums = (0..values.len()).map(|row| {
            (values.is_valid(row) && opt_filter.is_none_or(|f| f.is_valid(row) && f.value(row)))
                .then(|| datafusion::arrow::datatypes::i256::from_i128(values.value(row)))
        });
        self.state_arrays(sums, vec![false; values.len()])
    }

    fn evaluate(
        &mut self,
        emit_to: datafusion::logical_expr::EmitTo,
    ) -> Result<datafusion::arrow::array::ArrayRef> {
        let sums = emit_to.take_needed(&mut self.sums);
        let seen = emit_to.take_needed(&mut self.seen);
        let overflow = emit_to.take_needed(&mut self.overflow);
        if self.ansi
            && seen
                .iter()
                .zip(&overflow)
                .any(|(seen, overflow)| *seen && *overflow)
        {
            return Err(grouped_decimal_overflow());
        }
        let values = sums
            .into_iter()
            .zip(seen)
            .zip(overflow)
            .map(|((sum, seen), overflow)| (seen && !overflow).then_some(sum))
            .collect::<datafusion::arrow::array::Decimal128Array>()
            .with_precision_and_scale(self.precision, self.scale)?;
        Ok(Arc::new(values))
    }

    fn state(
        &mut self,
        emit_to: datafusion::logical_expr::EmitTo,
    ) -> Result<Vec<datafusion::arrow::array::ArrayRef>> {
        let sums = emit_to.take_needed(&mut self.sums);
        let seen = emit_to.take_needed(&mut self.seen);
        let overflow = emit_to.take_needed(&mut self.overflow);
        let sums = sums
            .into_iter()
            .zip(seen)
            .map(|(sum, seen)| seen.then(|| datafusion::arrow::datatypes::i256::from_i128(sum)));
        self.state_arrays(sums, overflow)
    }

    fn size(&self) -> usize {
        self.sums.capacity() * 16 + self.seen.capacity() * 2 + std::mem::size_of_val(self)
    }
}

#[cfg(test)]
mod decimal_sum_tests {
    use super::*;
    use datafusion::arrow::datatypes::i256;
    use datafusion::logical_expr::Accumulator;

    #[test]
    fn window_frames_retract_back_to_null() {
        use datafusion::arrow::array::{ArrayRef, Decimal128Array};
        use datafusion::common::ScalarValue;
        let max = 10i128.pow(38) - 1;
        let mut frame = DecimalSumAccumulator {
            precision: 38,
            scale: 0,
            ansi: false,
            grouped: false,
            sum: None,
            overflow: false,
            rows: 0,
        };
        let values: ArrayRef = Arc::new(
            Decimal128Array::from(vec![max, max])
                .with_precision_and_scale(38, 0)
                .unwrap(),
        );
        frame.update_batch(&[Arc::clone(&values)]).unwrap();
        // Over DECIMAL(38, 0) without ANSI: NULL, not a wrapped value.
        assert_eq!(
            frame.evaluate().unwrap(),
            ScalarValue::Decimal128(None, 38, 0)
        );
        frame.retract_batch(&[values.slice(0, 1)]).unwrap();
        assert_eq!(
            frame.evaluate().unwrap(),
            ScalarValue::Decimal128(Some(max), 38, 0)
        );
        frame.retract_batch(&[values.slice(1, 1)]).unwrap();
        assert_eq!(
            frame.evaluate().unwrap(),
            ScalarValue::Decimal128(None, 38, 0)
        );
    }

    #[test]
    fn decimal_sums_overflow_like_spark() {
        let max = i256::from_i128(10i128.pow(38) - 1);
        let mut total = DecimalSumAccumulator {
            precision: 38,
            scale: 0,
            ansi: true,
            grouped: false,
            sum: None,
            overflow: false,
            rows: 0,
        };
        total.add(max);
        total.add(max);
        let message = total.evaluate().unwrap_err().to_string();
        assert!(
            message.contains(
                " 199999999999999999999999999999999999998 cannot be represented as Decimal(38, 0)"
            ),
            "{message}"
        );
        total.add(-max);
        assert!(total.evaluate().is_ok());
        total.grouped = true;
        total.add(max);
        assert!(
            total
                .evaluate()
                .unwrap_err()
                .to_string()
                .contains("Overflow in sum of decimals")
        );
        assert_eq!(decimal_text(i256::from_i128(-1250), 2), "-12.50");
        assert_eq!(decimal_text(i256::from_i128(5), 3), "0.005");
    }

    #[test]
    fn checked_sum_groups_matches_ansi_semantics() {
        use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, Int64Array};
        use datafusion::logical_expr::{EmitTo, GroupsAccumulator};

        let mut acc = CheckedSumGroups::default();
        let values: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(10),
            Some(20),
            None,
            Some(5),
            Some(i64::MIN),
        ]));
        // Group 0: 10 + 5 = 15, Group 1: 20, Group 2: NULL only, Group 3: i64::MIN
        acc.update_batch(&[values], &[0, 1, 2, 0, 3], None, 4)
            .unwrap();

        let partial = acc.state(EmitTo::First(2)).unwrap();
        let partial_i64 = partial[0].as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(partial_i64.len(), 2);
        assert_eq!(partial_i64.value(0), 15);
        assert_eq!(partial_i64.value(1), 20);

        let rest = acc.evaluate(EmitTo::All).unwrap();
        let rest_i64 = rest.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(rest_i64.len(), 2);
        assert!(rest_i64.is_null(0));
        assert_eq!(rest_i64.value(1), i64::MIN);

        // Filtered update + convert_to_state + merge_batch
        let vals: ArrayRef = Arc::new(Int64Array::from(vec![Some(100), Some(200), Some(300)]));
        let filter = BooleanArray::from(vec![Some(true), Some(false), None]);
        let converted = acc.convert_to_state(&[Arc::clone(&vals)], Some(&filter)).unwrap();
        let mut merged = CheckedSumGroups::default();
        merged.merge_batch(&converted, &[0, 0, 1], 2).unwrap();
        let out = merged.evaluate(EmitTo::All).unwrap();
        let out_i64 = out.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(out_i64.value(0), 100);
        assert!(out_i64.is_null(1));

        // ANSI overflow on i64::MAX + 1
        let mut ov = CheckedSumGroups::default();
        let big: ArrayRef = Arc::new(Int64Array::from(vec![i64::MAX, 1]));
        let err = ov.update_batch(&[big], &[0, 0], None, 1).unwrap_err();
        assert!(err.to_string().contains("ARITHMETIC_OVERFLOW"), "{err}");
    }
}
