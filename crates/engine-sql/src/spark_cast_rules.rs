//! Spark (ANSI) rules for CAST and CASE that DataFusion handles differently:
//! - CAST BOOLEAN -> DECIMAL goes through INT, DECIMAL -> BOOLEAN is `<> 0`;
//! - CASE WHEN conditions must be BOOLEAN;
//! (Spark also rejects CAST DATE <-> numeric, but engine rewrites emit
//! such casts internally, so they stay accepted.)
//! - CASE mixing integral/floating branches with STRING branches types as
//!   BIGINT / DOUBLE (strings are cast), not STRING.

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, DFSchema, JoinType, NullEquality, Result, ScalarValue, plan_err};
use datafusion::logical_expr::expr::{BinaryExpr, Case, Cast, ScalarFunction, TryCast};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    Expr, ExprSchemable, Join, LogicalPlan, Operator, Projection, Union, lit,
};
use datafusion::optimizer::AnalyzerRule;

#[derive(Debug, Default)]
pub(crate) struct SparkCastRule;

impl AnalyzerRule for SparkCastRule {
    fn name(&self) -> &str {
        "spark_cast_rules"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        let ansi = config.execution.enable_ansi_mode;
        plan.transform_up_with_subqueries(|plan| {
            let plan = match plan {
                LogicalPlan::Union(union) => widen_union(union, ansi)?,
                LogicalPlan::Join(join) => widen_set_operation(join, ansi)?,
                plan => plan,
            };
            let schema = merge_schema(&plan.inputs());
            let names = NamePreserver::new(&plan);
            // Only output columns carry the nullability; grouping and join
            // keys are matched by their expression.
            let projection = matches!(plan, LogicalPlan::Projection(_));
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let rewritten = expr.transform_up(|expr| rewrite(expr, &schema, ansi))?.data;
                let marked = if projection {
                    mark_nullable_casts(rewritten, &schema, false)?
                } else {
                    rewritten
                };
                Ok(Transformed::yes(name.restore(marked)))
            })
        })
        .map(|transformed| transformed.data)
    }
}

/// Without ANSI, Spark's implicit string casts (`-'x'`, `abs('x')`,
/// `'1.5' = 1`) are legacy casts: malformed input gives NULL and integral
/// targets truncate. Runs after `TypeCoercion`, which inserts them.
#[derive(Debug, Default)]
pub(crate) struct SparkLegacyCoercionCastRule;

impl AnalyzerRule for SparkLegacyCoercionCastRule {
    fn name(&self) -> &str {
        "spark_legacy_coercion_casts"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        if config.execution.enable_ansi_mode {
            return Ok(plan);
        }
        plan.transform_up_with_subqueries(|plan| {
            let schema = merge_schema(&plan.inputs());
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let rewritten = expr.transform_up(|expr| match expr {
                    Expr::Cast(Cast { expr: inner, field }) => {
                        let legacy = inner
                            .get_type(&schema)
                            .ok()
                            .filter(is_string)
                            .and_then(|source| legacy_cast(&inner, &source, field.data_type()));
                        Ok(match legacy {
                            Some(legacy) => Transformed::yes(legacy),
                            None => Transformed::no(Expr::Cast(Cast { expr: inner, field })),
                        })
                    }
                    other => Ok(Transformed::no(other)),
                })?;
                Ok(rewritten.update_data(|expr| name.restore(expr)))
            })
        })
        .map(|transformed| transformed.data)
    }
}

fn is_string(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn type_name(data_type: &DataType) -> String {
    match data_type {
        DataType::Date32 | DataType::Date64 => "DATE".into(),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "BINARY".into(),
        DataType::Boolean => "BOOLEAN".into(),
        DataType::Int8 => "TINYINT".into(),
        DataType::Int16 => "SMALLINT".into(),
        DataType::Int32 => "INT".into(),
        DataType::Int64 => "BIGINT".into(),
        DataType::Float32 => "FLOAT".into(),
        DataType::Float64 => "DOUBLE".into(),
        DataType::Decimal128(p, s) => format!("DECIMAL({p},{s})"),
        DataType::Null => "VOID".into(),
        other => other.to_string(),
    }
}

fn rewrite(expr: Expr, schema: &DFSchema, ansi: bool) -> Result<Transformed<Expr>> {
    match expr {
        Expr::Cast(Cast { expr: inner, field }) => {
            rewrite_cast(*inner, field.data_type().clone(), false, schema, ansi)
        }
        Expr::TryCast(TryCast { expr: inner, field }) => {
            rewrite_cast(*inner, field.data_type().clone(), true, schema, ansi)
        }
        Expr::Case(case) => rewrite_case(case, schema, ansi),
        Expr::BinaryExpr(binary)
            if matches!(
                binary.op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::IsNotDistinctFrom
            ) =>
        {
            let (Ok(lt), Ok(rt)) = (binary.left.get_type(schema), binary.right.get_type(schema))
            else {
                return Ok(Transformed::no(Expr::BinaryExpr(binary)));
            };
            if let Some(error) =
                comparison_mismatch(&binary.left, &lt, binary.op, &binary.right, &rt, false)
            {
                return Err(error);
            }
            match crate::spark_wider_type::nested_comparison(
                &binary.left,
                &lt,
                binary.op,
                &binary.right,
                &rt,
                ansi,
            )? {
                Some((left, right)) => Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(left),
                    binary.op,
                    Box::new(right),
                )))),
                None => Ok(Transformed::no(Expr::BinaryExpr(binary))),
            }
        }
        Expr::BinaryExpr(binary) if matches!(binary.op, Operator::And | Operator::Or) => {
            rewrite_logical(binary, schema)
        }
        // `NOT 'true'`: Spark casts the text to BOOLEAN.
        Expr::Not(inner) if inner.get_type(schema).is_ok_and(|t| is_string(&t)) => Ok(
            Transformed::yes(Expr::Not(Box::new(cast_branch(*inner, &DataType::Boolean, schema)?))),
        ),
        // `arr LIKE '7'`: Spark refuses a nested operand.
        Expr::Like(like)
            if !like.case_insensitive && like.expr.get_type(schema).is_ok_and(|t| t.is_nested()) =>
        {
            plan_err!(
                "{}",
                crate::spark_implicit_casts::unexpected_input_type(
                    "like",
                    "first",
                    0,
                    "\"STRING\"",
                    &like.expr.get_type(schema)?
                )
            )
        }
        // `int_col LIKE '1%'`: Spark casts a non-string operand to STRING.
        Expr::Like(mut like)
            if like.expr.get_type(schema).is_ok_and(|t| {
                !is_string(&t)
                    && !matches!(
                        t,
                        DataType::Null | DataType::Binary | DataType::LargeBinary | DataType::BinaryView
                    )
            }) =>
        {
            like.expr = Box::new(cast_branch(*like.expr, &DataType::Utf8, schema)?);
            Ok(Transformed::yes(Expr::Like(like)))
        }
        Expr::Between(between) => rewrite_between(between, schema, ansi),
        Expr::InList(in_list) => rewrite_in_list(in_list, schema, ansi),
        Expr::ScalarFunction(function) => rewrite_branch_function(function, schema, ansi),
        // Spark's FILTER (WHERE ...) of an aggregate must be BOOLEAN.
        Expr::AggregateFunction(mut aggregate) => {
            // sum/avg read a TIMESTAMP as DOUBLE seconds since the epoch.
            let mut changed = false;
            if matches!(
                aggregate.func.name().to_ascii_lowercase().as_str(),
                "sum" | "avg" | "mean" | "try_sum" | "try_avg"
            ) {
                if let [arg] = aggregate.params.args.as_mut_slice() {
                    if let Ok(source @ DataType::Timestamp(..)) = arg.get_type(schema) {
                        if let Some(seconds) =
                            timestamp_seconds_cast(arg, &source, &DataType::Float64, false)
                        {
                            *arg = seconds;
                            changed = true;
                        }
                    }
                }
            }
            // Spark cannot order a MAP (nor a value holding one).
            let lower = aggregate.func.name().to_ascii_lowercase();
            if let ("min" | "max", [arg]) = (lower.as_str(), aggregate.params.args.as_slice()) {
                let data_type = arg.get_type(schema)?;
                if has_map(&data_type) {
                    return plan_err!(
                        "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] Cannot resolve \"{lower}({})\" due to data type mismatch: The `{lower}` does not support ordering on type \"{}\". SQLSTATE: 42K09",
                        crate::spark_overflow::spark_text(arg),
                        crate::spark_error_sql::type_sql(&data_type)
                    );
                }
            }
            if let Some(filter) = &aggregate.params.filter {
                let data_type = filter.get_type(schema).unwrap_or(DataType::Boolean);
                if !matches!(data_type, DataType::Boolean | DataType::Null) {
                    return plan_err!(
                        "[INVALID_AGGREGATE_FILTER.NOT_BOOLEAN] The FILTER expression \"{}\" in an aggregate function is invalid. Expected a FILTER expression of the BOOLEAN type. SQLSTATE: 42903",
                        crate::spark_overflow::spark_text(filter)
                    );
                }
            }
            Ok(Transformed::new_transformed(Expr::AggregateFunction(aggregate), changed))
        }
        other => Ok(Transformed::no(other)),
    }
}

/// BETWEEN compares as `expr >= low AND expr <= high`: each bound takes
/// Spark's comparison casts (`1 BETWEEN '2' AND 3` compares as BIGINT).
fn rewrite_between(
    between: datafusion::logical_expr::Between,
    schema: &DFSchema,
    ansi: bool,
) -> Result<Transformed<Expr>> {
    let types = (
        between.expr.get_type(schema),
        between.low.get_type(schema),
        between.high.get_type(schema),
    );
    let (Ok(t), Ok(lt), Ok(ht)) = types else {
        return Ok(Transformed::no(Expr::Between(between)));
    };
    // Spark compares through a common expression reference.
    let shared = Expr::Column(datafusion::common::Column::from_name("commonexpressionref()"));
    for (op, bound, bound_type) in [(Operator::GtEq, &between.low, &lt), (Operator::LtEq, &between.high, &ht)] {
        if let Some(error) = comparison_mismatch(&shared, &t, op, bound, bound_type, false) {
            return Err(error);
        }
    }
    let low = crate::spark_wider_type::comparison_operands(&between.expr, &t, &between.low, &lt, ansi);
    let high = crate::spark_wider_type::comparison_operands(&between.expr, &t, &between.high, &ht, ansi);
    // A bound the value cannot be compared with fails with its own types.
    let incomparable = |cast: &Option<(Expr, Expr)>, bound: &DataType| {
        cast.is_none()
            && datafusion::logical_expr::type_coercion::binary::comparison_coercion(&t, bound)
                .is_none()
    };
    if (low.is_none() && high.is_none()) || incomparable(&low, &lt) || incomparable(&high, &ht) {
        return Ok(Transformed::no(Expr::Between(between)));
    }
    let value = low
        .as_ref()
        .or(high.as_ref())
        .map(|(value, _)| value.clone())
        .unwrap_or_else(|| (*between.expr).clone());
    Ok(Transformed::yes(Expr::Between(datafusion::logical_expr::Between::new(
        Box::new(value),
        between.negated,
        Box::new(low.map_or(*between.low, |(_, low)| low)),
        Box::new(high.map_or(*between.high, |(_, high)| high)),
    ))))
}

/// `rewrite_logical` over an expression built outside SQL (the DataFrame
/// API's `&`/`|`), before its plan types it.
pub fn spark_logical_operands(expr: Expr, schema: &DFSchema) -> Result<Expr> {
    use datafusion::common::tree_node::TreeNode;
    expr.transform_up(|e| match e {
        Expr::BinaryExpr(binary) if matches!(binary.op, Operator::And | Operator::Or) => {
            rewrite_logical(binary, schema)
        }
        other => Ok(Transformed::no(other)),
    })
    .map(|t| t.data)
}

/// AND / OR: text beside a BOOLEAN is cast to it; other inputs fail as in
/// Spark (text with a number is promoted to the number's type first).
pub(crate) fn rewrite_logical(binary: BinaryExpr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let (Ok(lt), Ok(rt)) = (binary.left.get_type(schema), binary.right.get_type(schema)) else {
        return Ok(Transformed::no(Expr::BinaryExpr(binary)));
    };
    let boolean = |t: &DataType| matches!(t, DataType::Boolean | DataType::Null);
    if boolean(&lt) && boolean(&rt) {
        return Ok(Transformed::no(Expr::BinaryExpr(binary)));
    }
    if (boolean(&lt) || is_string(&lt)) && (boolean(&rt) || is_string(&rt)) {
        let cast = |expr: Expr, t: &DataType| {
            if is_string(t) {
                cast_branch(expr, &DataType::Boolean, schema)
            } else {
                Ok(expr)
            }
        };
        let BinaryExpr { left, op, right } = binary;
        return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
            Box::new(cast(*left, &lt)?),
            op,
            Box::new(cast(*right, &rt)?),
        ))));
    }
    let name = crate::spark_overflow::spark_text(&Expr::BinaryExpr(binary));
    let promoted = |t: &DataType| if t.is_integer() { DataType::Int64 } else { DataType::Float64 };
    let actual = if is_string(&lt) && rt.is_numeric() {
        Some(promoted(&rt))
    } else if is_string(&rt) && lt.is_numeric() {
        Some(promoted(&lt))
    } else if lt == rt {
        Some(rt.clone())
    } else {
        None
    };
    match actual {
        Some(t) => plan_err!(
            "[DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE] Cannot resolve \"{name}\" due to data type mismatch: the binary operator requires the input type \"BOOLEAN\", not \"{}\". SQLSTATE: 42K09",
            crate::spark_error_sql::type_sql(&t)
        ),
        None => plan_err!(
            "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"{name}\" due to data type mismatch: the left and right operands of the binary operator have incompatible types (\"{}\" and \"{}\"). SQLSTATE: 42K09",
            crate::spark_error_sql::type_sql(&lt),
            crate::spark_error_sql::type_sql(&rt)
        ),
    }
}

/// Spark's analysis error for a cast between atomic types its ANSI `Cast`
/// does not allow (`Cast.canAnsiCast`), worded as Spark words it.
fn refused_cast(
    inner: &Expr,
    source: &DataType,
    target: &DataType,
    try_cast: bool,
    ansi: bool,
) -> Option<datafusion::common::DataFusionError> {
    let date = |t: &DataType| matches!(t, DataType::Date32 | DataType::Date64);
    let timestamp = |t: &DataType| matches!(t, DataType::Timestamp(..));
    let binary = |t: &DataType| {
        matches!(t, DataType::Binary | DataType::LargeBinary | DataType::BinaryView)
    };
    let number = |t: &DataType| t.is_numeric();
    enum Kind {
        Function(&'static str),
        Conf,
        Without,
    }
    let kind = if number(source) && date(target) {
        Kind::Function("DATE_FROM_UNIX_DATE")
    } else if date(source) && number(target) {
        Kind::Function("UNIX_DATE")
    } else if source.is_integer() && binary(target)
        || (date(source) || timestamp(source)) && target == &DataType::Boolean
        || source == &DataType::Boolean && timestamp(target)
    {
        if !ansi {
            return None;
        }
        Kind::Conf
    } else if binary(source)
        && (number(target) || date(target) || timestamp(target) || target == &DataType::Boolean)
        || binary(target)
            && (number(source) || date(source) || timestamp(source) || source == &DataType::Boolean)
        || source == &DataType::Boolean && date(target)
    {
        Kind::Without
    } else {
        return None;
    };
    let (from, to) = (crate::spark_error_sql::type_sql(source), crate::spark_error_sql::type_sql(target));
    let head = format!(
        "Cannot resolve \"{}({} AS {to})\" due to data type mismatch: cannot cast \"{from}\" to \"{to}\"",
        if try_cast { "TRY_CAST" } else { "CAST" },
        crate::spark_overflow::spark_text(inner),
    );
    let message = match kind {
        Kind::Function(function) => format!(
            "[DATATYPE_MISMATCH.CAST_WITH_FUNC_SUGGESTION] {head}.\nTo convert values from \"{from}\" to \"{to}\", you can use the functions `{function}` instead. SQLSTATE: 42K09"
        ),
        Kind::Conf => format!(
            "[DATATYPE_MISMATCH.CAST_WITH_CONF_SUGGESTION] {head} with ANSI mode on.\nIf you have to cast \"{from}\" to \"{to}\", you can set \"spark.sql.ansi.enabled\" as 'false'. SQLSTATE: 42K09"
        ),
        Kind::Without => format!("[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] {head}. SQLSTATE: 42K09"),
    };
    Some(datafusion::common::DataFusionError::Plan(message))
}

fn rewrite_cast(
    inner: Expr,
    target: DataType,
    try_cast: bool,
    schema: &DFSchema,
    ansi: bool,
) -> Result<Transformed<Expr>> {
    let rebuild = |inner: Expr, target: DataType| {
        if try_cast {
            Expr::TryCast(TryCast::new(Box::new(inner), target))
        } else {
            Expr::Cast(Cast::new(Box::new(inner), target))
        }
    };
    let Ok(source) = inner.get_type(schema) else {
        return Ok(Transformed::no(rebuild(inner, target)));
    };
    // Casts Spark's ANSI `Cast` refuses at analysis.
    if let Some(error) = refused_cast(&inner, &source, &target, try_cast, ansi) {
        return Err(error);
    }
    // A scalar literal never casts to ARRAY/MAP/STRUCT (DataFusion wraps
    // it); internal rewrites cast computed values, so literals only.
    let complex = |data_type: &DataType| {
        matches!(
            data_type,
            DataType::List(_)
                | DataType::LargeList(_)
                | DataType::FixedSizeList(..)
                | DataType::Map(..)
                | DataType::Struct(_)
        ) && !crate::spark_variant::is_variant_type(data_type)
    };
    // Integer literals arrive narrowed, as CAST(Int64(1) AS Int32).
    let literal = match &inner {
        Expr::Cast(Cast { expr, .. }) => expr.as_ref(),
        other => other,
    };
    if crate::spark_geo::geo_type_info(&source).is_some()
        && crate::spark_geo::geo_type_info(&target).is_none()
    {
        return plan_err!(
            "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve \"CAST({} AS {})\" due to data type mismatch: cannot cast \"{}\" to \"{}\". SQLSTATE: 42K09",
            crate::spark_overflow::spark_text(&inner),
            crate::spark_error_sql::type_sql(&target),
            crate::spark_error_sql::type_sql(&source),
            crate::spark_error_sql::type_sql(&target)
        );
    }
    // Spark casts a STRUCT only to one with as many fields (the SQL error
    // translator words DataFusion's refusal as Spark's).
    if struct_shape_differs(&source, &target) {
        return Err(datafusion::common::DataFusionError::NotImplemented(format!(
            "Unsupported CAST from {source} to {target}"
        )));
    }
    if matches!(literal, Expr::Literal(value, _) if !value.is_null())
        && complex(&target)
        && !complex(&source)
        && source != DataType::Null
        && !crate::spark_variant::is_variant_type(&source)
    {
        return plan_err!(
            "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve \"{}\" due to data type mismatch: cannot cast \"{}\" to \"{}\". SQLSTATE: 42K09",
            crate::spark_overflow::spark_text(&inner),
            crate::spark_error_sql::type_sql(&source),
            crate::spark_error_sql::type_sql(&target)
        );
    }
    // ANSI TIMESTAMP -> DECIMAL: Spark's exact seconds (scale 6), which an
    // overflow names (`1709212272.000000`).
    if let (true, false, DataType::Timestamp(TimeUnit::Microsecond, _), DataType::Decimal128(p, s)) =
        (ansi, try_cast, &source, &target)
    {
        use datafusion::functions::core::expr_fn::arrow_cast;
        let micros = arrow_cast(arrow_cast(inner, lit("Int64")), lit("Decimal128(38, 0)"));
        let seconds = Expr::Cast(Cast::new(
            Box::new(micros * lit(datafusion::common::ScalarValue::Decimal128(Some(1), 6, 6))),
            DataType::Decimal128(38, 6),
        ));
        let function = datafusion::logical_expr::ScalarUDF::new_from_impl(DecimalCastFunction::new());
        return Ok(Transformed::yes(Expr::ScalarFunction(ScalarFunction::new_udf(
            std::sync::Arc::new(function),
            vec![seconds, lit(i64::from(*p)), lit(i64::from(*s))],
        ))));
    }
    if let Some(rewritten) = timestamp_seconds_cast(&inner, &source, &target, try_cast) {
        return Ok(Transformed::yes(rewritten));
    }
    if let (DataType::Float32 | DataType::Float64, DataType::Decimal128(p, s)) = (&source, &target)
    {
        return Ok(Transformed::yes(crate::spark_double_decimal::call(
            inner, *p, *s, try_cast,
        )));
    }
    if !ansi && !try_cast {
        if let Some(legacy) = legacy_cast(&inner, &source, &target) {
            return Ok(Transformed::yes(legacy));
        }
    }
    // A narrowing DECIMAL cast can overflow: Spark names the input value.
    if let (true, false, DataType::Decimal128(p1, s1), DataType::Decimal128(p2, s2)) =
        (ansi, try_cast, &source, &target)
    {
        if i16::from(*p2) - i16::from(*s2) < i16::from(*p1) - i16::from(*s1) || s2 < s1 {
            let function =
                datafusion::logical_expr::ScalarUDF::new_from_impl(DecimalCastFunction::new());
            return Ok(Transformed::yes(Expr::ScalarFunction(
                ScalarFunction::new_udf(
                    std::sync::Arc::new(function),
                    vec![inner, lit(i64::from(*p2)), lit(i64::from(*s2))],
                ),
            )));
        }
    }
    match (&source, &target) {
        (DataType::Boolean, DataType::Decimal128(..)) => Ok(Transformed::yes(rebuild(
            Expr::Cast(Cast::new(Box::new(inner), DataType::Int32)),
            target,
        ))),
        (DataType::Decimal128(..), DataType::Boolean) => {
            let zero = Expr::Cast(Cast::new(Box::new(lit(0_i32)), source.clone()));
            Ok(Transformed::yes(inner.not_eq(zero)))
        }
        _ => Ok(Transformed::no(rebuild(inner, target))),
    }
}

/// Spark's `SimplifyConditionals` (its schema is the optimized plan's):
/// FALSE/NULL branches go, a TRUE branch ends the CASE (its value is the
/// ELSE), and a CASE left with no branch is its ELSE (NULL without one).
fn simplify_case(expr: Expr, schema: &DFSchema) -> Result<Expr> {
    let Expr::Case(mut case) = expr else {
        return Ok(expr);
    };
    if case.expr.is_some() {
        return Ok(Expr::Case(case));
    }
    let literal = |expr: &Expr| match expr {
        Expr::Literal(ScalarValue::Boolean(value), _) => Some(*value),
        Expr::Literal(ScalarValue::Null, _) => Some(None),
        _ => None,
    };
    if !case
        .when_then_expr
        .iter()
        .any(|(when, _)| literal(when).is_some())
    {
        return Ok(Expr::Case(case));
    }
    let data_type = Expr::Case(case.clone()).get_type(schema)?;
    let mut branches = Vec::new();
    for (when, then) in std::mem::take(&mut case.when_then_expr) {
        match literal(&when) {
            Some(Some(false) | None) => {}
            Some(Some(true)) => {
                case.else_expr = Some(then);
                break;
            }
            _ => branches.push((when, then)),
        }
    }
    if !branches.is_empty() {
        case.when_then_expr = branches;
        return Ok(Expr::Case(case));
    }
    match case.else_expr {
        Some(value) => Ok(*value),
        None => Ok(Expr::Literal(ScalarValue::try_from(&data_type)?, None)),
    }
}

/// Spark's error for a comparison of types it has no common type for:
/// DATE with an integer (DataFusion compares them), and with `any` every
/// pair DataFusion cannot compare either.
pub(crate) fn comparison_mismatch(
    left: &Expr,
    lt: &DataType,
    op: Operator,
    right: &Expr,
    rt: &DataType,
    any: bool,
) -> Option<datafusion::common::DataFusionError> {
    let date_integer = |a: &DataType, b: &DataType| {
        matches!(a, DataType::Date32 | DataType::Date64) && b.is_integer()
    };
    let incompatible = date_integer(lt, rt)
        || date_integer(rt, lt)
        || any
            && !matches!(lt, DataType::Null)
            && !matches!(rt, DataType::Null)
            && datafusion::logical_expr::type_coercion::binary::comparison_coercion(lt, rt).is_none();
    incompatible.then(|| {
        let name = crate::spark_overflow::spark_text(&Expr::BinaryExpr(BinaryExpr::new(
            Box::new(left.clone()),
            op,
            Box::new(right.clone()),
        )));
        datafusion::common::DataFusionError::Plan(format!(
            "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"{name}\" due to data type mismatch: the left and right operands of the binary operator have incompatible types (\"{}\" and \"{}\"). SQLSTATE: 42K09",
            crate::spark_error_sql::type_sql(lt),
            crate::spark_error_sql::type_sql(rt)
        ))
    })
}

fn rewrite_case(case: Case, schema: &DFSchema, ansi: bool) -> Result<Transformed<Expr>> {
    let rewritten = rewrite_case_types(case, schema, ansi)?;
    let simplified = simplify_case(rewritten.data.clone(), schema)?;
    Ok(if simplified == rewritten.data {
        rewritten
    } else {
        Transformed::yes(simplified)
    })
}

fn rewrite_case_types(mut case: Case, schema: &DFSchema, ansi: bool) -> Result<Transformed<Expr>> {
    // Spark's `CASE x WHEN v ...` is `CASE WHEN x = v ...`: the keys
    // compare as `=` does (`CASE 'a' WHEN 1` as BIGINT under ANSI).
    if let Some(operand) = case.expr.take() {
        case.when_then_expr = case
            .when_then_expr
            .into_iter()
            .map(|(when, then)| {
                let (mut left, mut right) = (operand.as_ref().clone(), *when);
                // SparkOverflowRule's comparison types ran before.
                if let (Ok(lt), Ok(rt)) = (left.get_type(schema), right.get_type(schema)) {
                    if let Some((l, r)) =
                        crate::spark_wider_type::comparison_operands(&left, &lt, &right, &rt, ansi)
                    {
                        (left, right) = (l, r);
                    } else if let Some(error) =
                        comparison_mismatch(&left, &lt, Operator::Eq, &right, &rt, true)
                    {
                        return Err(error);
                    }
                }
                Ok((
                    Box::new(Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(left),
                        Operator::Eq,
                        Box::new(right),
                    ))),
                    then,
                ))
            })
            .collect::<Result<_>>()?;
    }
    if case.expr.is_none() {
        for (when, _) in &case.when_then_expr {
            let data_type = when.get_type(schema)?;
            if data_type != DataType::Boolean {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] CASE WHEN condition requires \
                     \"BOOLEAN\" type, however it has the type \"{}\"",
                    type_name(&data_type)
                );
            }
        }
    }
    let branches = case
        .when_then_expr
        .iter()
        .map(|(_, then)| then.as_ref())
        .chain(case.else_expr.as_deref())
        .map(|expr| expr.get_type(schema))
        .collect::<Result<Vec<_>>>()?;
    let Some(target) = branch_target(&branches, ansi) else {
        if no_common_type(&branches, ansi) {
            return plan_err!(
                "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"{}\" due to data type mismatch: Input to `casewhen` should all be the same type, but it's {}. SQLSTATE: 42K09",
                crate::spark_overflow::spark_text(&Expr::Case(case.clone())),
                shown_types(&branches, ", ", "[", "]")
            );
        }
        return Ok(Transformed::no(Expr::Case(case)));
    };
    let cast = |expr: Box<Expr>| -> Result<Box<Expr>> {
        Ok(Box::new(cast_branch(*expr, &target, schema)?))
    };
    case.when_then_expr = case
        .when_then_expr
        .into_iter()
        .map(|(when, then)| Ok((when, cast(then)?)))
        .collect::<Result<_>>()?;
    case.else_expr = case.else_expr.map(cast).transpose()?;
    Ok(Transformed::yes(Expr::Case(case)))
}

/// `x IN (...)` compares as the values' wider type (Spark's `InConversion`):
/// without ANSI, mixing STRING with numbers or dates compares as STRING.
fn rewrite_in_list(
    mut in_list: datafusion::logical_expr::expr::InList,
    schema: &DFSchema,
    ansi: bool,
) -> Result<Transformed<Expr>> {
    let types = std::iter::once(in_list.expr.as_ref())
        .chain(&in_list.list)
        .map(|expr| expr.get_type(schema))
        .collect::<Result<Vec<_>>>()?;
    if complex_mix(&types) {
        return plan_err!(
            "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"{}\" due to data type mismatch: Input to `in` should all be the same type, but it's {}. SQLSTATE: 42K09",
            crate::spark_overflow::spark_text(&Expr::InList(in_list.clone())),
            shown_types(&types, ", ", "[", "]")
        );
    }
    if crate::spark_wider_type::contains_map(&types[0]) {
        return plan_err!(
            "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] Cannot resolve \"{}\" due to data type mismatch: The `in` does not support ordering on type \"{}\". SQLSTATE: 42K09",
            crate::spark_overflow::spark_text(&Expr::InList(in_list.clone())),
            crate::spark_error_sql::type_sql(&types[0])
        );
    }
    let Some(target) = branch_target(&types, ansi) else {
        let typed = types.iter().filter(|t| !is_string(t)).cloned().collect::<Vec<_>>();
        if no_common_type(&typed, ansi) {
            return plan_err!(
                "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"{}\" due to data type mismatch: Input to `in` should all be the same type, but it's {}. SQLSTATE: 42K09",
                crate::spark_overflow::spark_text(&Expr::InList(in_list.clone())),
                shown_types(&types, ", ", "[", "]")
            );
        }
        return Ok(Transformed::no(Expr::InList(in_list)));
    };
    in_list.expr = Box::new(cast_branch(*in_list.expr, &target, schema)?);
    in_list.list = in_list
        .list
        .into_iter()
        .map(|expr| cast_branch(expr, &target, schema))
        .collect::<Result<_>>()?;
    Ok(Transformed::yes(Expr::InList(in_list)))
}

/// Result branches of `if`/`ifnull`/`nvl`/`nvl2`/`coalesce`, `array`
/// elements and `map` keys and values unify like CASE.
fn rewrite_branch_function(
    mut function: ScalarFunction,
    schema: &DFSchema,
    ansi: bool,
) -> Result<Transformed<Expr>> {
    check_input_types(&function, schema, ansi)?;
    if function.func.name() == "stack" {
        check_stack_types(&function.args, schema)?;
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    }
    let name = function.func.name().to_owned();
    if matches!(name.as_str(), "greatest" | "least") {
        return rewrite_extremum(function, schema, ansi);
    }
    if name == "map" && function.args.len() % 2 == 0 {
        let mut changed = false;
        for offset in 0..2 {
            let types = function.args.iter().skip(offset).step_by(2);
            let types = types
                .map(|arg| arg.get_type(schema))
                .collect::<Result<Vec<_>>>()?;
            let Some(target) = branch_target(&types, ansi) else {
                continue;
            };
            for arg in function.args.iter_mut().skip(offset).step_by(2) {
                *arg = cast_branch(arg.clone(), &target, schema)?;
            }
            changed = true;
        }
        return Ok(Transformed::new_transformed(
            Expr::ScalarFunction(function),
            changed,
        ));
    }
    let first = match name.as_str() {
        "if" | "nvl2" if function.args.len() == 3 => 1,
        "ifnull" | "nvl" | "coalesce" | "make_array" | "array" => 0,
        _ => return Ok(Transformed::no(Expr::ScalarFunction(function))),
    };
    let branches = function.args[first..]
        .iter()
        .map(|arg| arg.get_type(schema))
        .collect::<Result<Vec<_>>>()?;
    // `array` types its elements' nullability itself; a nullable marker on
    // an element would not survive constant folding (a type mismatch).
    let element_casts = matches!(name.as_str(), "make_array" | "array");
    // STRING with numbers under ANSI: `SparkArrayFunction::coerce_types`
    // promotes them (without ANSI they are STRING, below).
    if element_casts
        && ansi
        && branches.iter().any(is_string)
        && branches.iter().any(DataType::is_numeric)
    {
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    }
    let Some(target) = branch_target(&branches, ansi) else {
        if no_common_type(&branches, ansi) {
            let args = function.args.iter().map(crate::spark_overflow::spark_text).collect::<Vec<_>>();
            let (shown, text) = match name.as_str() {
                "if" => (shown_types(&branches, ", ", "[", "]"), format!("(IF({}))", args.join(", "))),
                "make_array" | "array" => {
                    (shown_types(&branches, " or ", "(", ")"), format!("array({})", args.join(", ")))
                }
                "ifnull" | "nvl" | "coalesce" => {
                    (shown_types(&branches, " or ", "(", ")"), format!("coalesce({})", args.join(", ")))
                }
                _ => return Ok(Transformed::no(Expr::ScalarFunction(function))),
            };
            let shown_name = match name.as_str() {
                "make_array" | "array" => "array",
                "if" => "if",
                _ => "coalesce",
            };
            return plan_err!(
                "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"{text}\" due to data type mismatch: Input to `{shown_name}` should all be the same type, but it's {shown}. SQLSTATE: 42K09"
            );
        }
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    };
    for arg in &mut function.args[first..] {
        *arg = match cast_branch(arg.clone(), &target, schema)? {
            Expr::ScalarFunction(marker)
                if element_casts && marker.func.name() == "spark_nullable" =>
            {
                marker.args.into_iter().next().expect("one argument")
            }
            cast => cast,
        };
    }
    Ok(Transformed::yes(Expr::ScalarFunction(function)))
}

/// Whether atomic, non-STRING types have no Spark common type (`DATE` with
/// `INT`): Spark's DATA_DIFF_TYPES, where DataFusion would unify them.
pub(crate) fn no_common_type(types: &[DataType], ansi: bool) -> bool {
    let atomic = |t: &DataType| {
        t.is_numeric()
            || matches!(
                t,
                DataType::Null
                    | DataType::Boolean
                    | DataType::Date32
                    | DataType::Timestamp(..)
                    | DataType::Binary
            )
    };
    complex_mix(types)
        || types.iter().all(atomic)
            && types.iter().any(|t| t != &DataType::Null)
            && crate::spark_wider_type::wider_common(types, ansi, true).is_none()
}

/// An ARRAY, MAP or STRUCT next to an atomic value: no common type.
fn complex_mix(types: &[DataType]) -> bool {
    types.iter().any(DataType::is_nested)
        && types.iter().any(|t| !t.is_nested() && t != &DataType::Null)
}

/// `["DATE", "INT"]` / `("DATE" or "INT")`: Spark's list of input types.
fn shown_types(types: &[DataType], separator: &str, open: &str, close: &str) -> String {
    let shown = types
        .iter()
        .map(|t| format!("\"{}\"", crate::spark_error_sql::type_sql(t)))
        .collect::<Vec<_>>()
        .join(separator);
    format!("{open}{shown}{close}")
}

/// Spark's common type of branches ([`crate::spark_wider_type`]), when
/// they differ. Without ANSI a STRING with numbers or datetimes is STRING
/// (Spark's legacy string promotion).
pub(crate) fn branch_target(branches: &[DataType], ansi: bool) -> Option<DataType> {
    if !ansi && branches.iter().any(is_string) {
        let promoted = |t: &DataType| {
            t.is_numeric() || matches!(t, DataType::Date32 | DataType::Timestamp(..))
        };
        let fits = branches
            .iter()
            .all(|t| is_string(t) || t == &DataType::Null || promoted(t));
        return (fits && branches.iter().any(promoted)).then_some(DataType::Utf8);
    }
    let first = branches.iter().find(|t| **t != DataType::Null)?;
    let same =
        |t: &DataType| t == first || *t == DataType::Null || (is_string(t) && is_string(first));
    if branches.iter().all(same) {
        return None;
    }
    crate::spark_wider_type::wider_common(branches, ansi, true)
}

/// `greatest`/`least` widen without promoting STRING (Spark's
/// `findWiderTypeWithoutStringPromotion`); no common type is an error.
fn rewrite_extremum(
    mut function: ScalarFunction,
    schema: &DFSchema,
    ansi: bool,
) -> Result<Transformed<Expr>> {
    let types = function
        .args
        .iter()
        .map(|arg| arg.get_type(schema))
        .collect::<Result<Vec<_>>>()?;
    let Some(first) = types.iter().find(|t| **t != DataType::Null) else {
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    };
    if types.iter().all(|t| t == first || *t == DataType::Null) {
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    }
    let Some(target) = crate::spark_wider_type::wider_common(&types, ansi, false) else {
        let atomic = |t: &DataType| {
            is_string(t)
                || t.is_numeric()
                || matches!(
                    t,
                    DataType::Null
                        | DataType::Boolean
                        | DataType::Date32
                        | DataType::Timestamp(..)
                        | DataType::Binary
                )
        };
        if !types.iter().all(atomic) && !complex_mix(&types) {
            return Ok(Transformed::no(Expr::ScalarFunction(function)));
        }
        let name = function.func.name();
        let text = |exprs: &[Expr]| {
            exprs
                .iter()
                .map(crate::spark_overflow::spark_text)
                .collect::<Vec<_>>()
                .join(", ")
        };
        let shown = types
            .iter()
            .map(|t| match t.is_nested() {
                true => format!("\"{}\"", crate::spark_error_sql::type_sql(t)),
                false => format!("\"{}\"", crate::spark_overflow::spark_type(t)),
            })
            .collect::<Vec<_>>()
            .join(", ");
        return plan_err!(
            "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"{name}({})\" due to data type mismatch: Input to `{name}` should all be the same type, but it's [{shown}]. SQLSTATE: 42K09",
            text(&function.args)
        );
    };
    for arg in &mut function.args {
        *arg = cast_branch(arg.clone(), &target, schema)?;
    }
    Ok(Transformed::yes(Expr::ScalarFunction(function)))
}

/// UNION columns take the wider type of their inputs: each input gets a
/// casting projection before DataFusion's coercion unifies them.
fn widen_union(union: Union, ansi: bool) -> Result<LogicalPlan> {
    let targets = (0..union.schema.fields().len())
        .map(|index| {
            let types = union
                .inputs
                .iter()
                .map(|input| input.schema().field(index).data_type().clone())
                .collect::<Vec<_>>();
            branch_target(&types, ansi)
        })
        .collect::<Vec<_>>();
    if targets.iter().all(Option::is_none) {
        return Ok(LogicalPlan::Union(union));
    }
    let inputs = union
        .inputs
        .into_iter()
        .map(|input| cast_input(input, &targets))
        .collect::<Result<Vec<_>>>()?;
    Ok(LogicalPlan::Union(Union::try_new_with_loose_types(inputs)?))
}

/// A projection casting `input`'s columns to their `targets`.
fn cast_input(
    input: std::sync::Arc<LogicalPlan>,
    targets: &[Option<DataType>],
) -> Result<std::sync::Arc<LogicalPlan>> {
    let schema = input.schema().clone();
    let exprs = schema
        .iter()
        .zip(targets)
        .map(|((qualifier, field), target)| {
            let column = Expr::Column(Column::from((qualifier, field)));
            let Some(target) = target else {
                return Ok(column);
            };
            let cast = cast_branch(column.clone(), target, &schema)?;
            if cast == column {
                return Ok(column);
            }
            Ok(mark_nullable_casts(cast, &schema, false)?
                .alias_qualified(qualifier.cloned(), field.name()))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(std::sync::Arc::new(LogicalPlan::Projection(
        Projection::try_new(exprs, input)?,
    )))
}

/// INTERSECT / EXCEPT (DataFusion's null-equal semi/anti join on every
/// column) take the wider type of both sides, as UNION does; DataFusion
/// keeps the left side's types.
fn widen_set_operation(join: Join, ansi: bool) -> Result<LogicalPlan> {
    let set_operation = matches!(join.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
        && join.null_equality == NullEquality::NullEqualsNull
        && join.filter.is_none()
        && join.on.len() == join.left.schema().fields().len()
        && join.on.len() == join.right.schema().fields().len();
    if !set_operation {
        return Ok(LogicalPlan::Join(join));
    }
    // Spark's check of the column types (DataFusion would fail comparing them).
    let pairs = join.left.schema().fields().iter().zip(join.right.schema().fields());
    for (index, (left, right)) in pairs.enumerate() {
        let (l, r) = (left.data_type(), right.data_type());
        if branch_target(&[l.clone(), r.clone()], ansi).is_none()
            && datafusion::logical_expr::type_coercion::binary::comparison_coercion(l, r).is_none()
        {
            let operator = if join.join_type == JoinType::LeftSemi { "INTERSECT" } else { "EXCEPT" };
            return plan_err!(
                "[INCOMPATIBLE_COLUMN_TYPE] {operator} can only be performed on tables with compatible column types. The {} column of the second table is \"{}\" type which is not compatible with \"{}\" at the same column of the first table.. SQLSTATE: 42825",
                crate::spark_error_sql::ordinal(index),
                crate::spark_error_sql::type_sql(r),
                crate::spark_error_sql::type_sql(l)
            );
        }
    }
    let targets = join
        .left
        .schema()
        .fields()
        .iter()
        .zip(join.right.schema().fields())
        .map(|(left, right)| {
            branch_target(&[left.data_type().clone(), right.data_type().clone()], ansi)
        })
        .collect::<Vec<_>>();
    if targets.iter().all(Option::is_none) {
        return Ok(LogicalPlan::Join(join));
    }
    let left = cast_input(join.left, &targets)?;
    let right = cast_input(join.right, &targets)?;
    let on = left
        .schema()
        .columns()
        .into_iter()
        .zip(right.schema().columns())
        .map(|(left, right)| (Expr::Column(left), Expr::Column(right)))
        .collect();
    Ok(LogicalPlan::Join(Join::try_new(
        left,
        right,
        on,
        None,
        join.join_type,
        join.join_constraint,
        join.null_equality,
        join.null_aware,
    )?))
}

pub(crate) fn cast_branch(expr: Expr, target: &DataType, schema: &DFSchema) -> Result<Expr> {
    let data_type = expr.get_type(schema)?;
    let needs_cast = match target {
        // A TIMESTAMP_NTZ reads as local time in a TIMESTAMP.
        DataType::Timestamp(_, zone) => match data_type {
            DataType::Date32 | DataType::Date64 => true,
            DataType::Timestamp(_, None) => zone.is_some(),
            ref t => is_string(t),
        },
        _ => &data_type != target,
    };
    if needs_cast
        && is_string(target)
        && (data_type.is_floating() || matches!(data_type, DataType::Timestamp(..)))
    {
        // Spark's text of a DOUBLE (`1.0E10`) or TIMESTAMP (session zone),
        // as `CAST(x AS STRING)`.
        return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
            std::sync::Arc::new(datafusion::logical_expr::ScalarUDF::new_from_impl(
                crate::spark_complex_string::ComplexToString::new(None),
            )),
            vec![expr],
        )));
    }
    if !needs_cast {
        return Ok(expr);
    }
    // Spark's cast of a literal STRING is nullable; to the projection's
    // marking a literal cast to DATE/TIMESTAMP reads as a typed literal.
    let literal = matches!(expr, Expr::Literal(..));
    // `coalesce(1, 'a')` under ANSI: a literal the cast rejects fails only
    // when evaluated (DataFusion fails a literal's cast at planning; Spark
    // short-circuits CASE / coalesce first).
    let rejected = match &expr {
        Expr::Literal(ScalarValue::Utf8(Some(text)), _)
            if (target.is_numeric() || target == &DataType::Boolean)
                && ScalarValue::Utf8(Some(text.clone()))
                    .cast_to(target)
                    .is_err() =>
        {
            Some(text.clone())
        }
        _ => None,
    };
    let cast = match rejected {
        Some(text) => Expr::ScalarFunction(ScalarFunction::new_udf(
            std::sync::Arc::new(datafusion::logical_expr::ScalarUDF::new_from_impl(
                SparkCastInvalid {
                    message: format!(
                        "[CAST_INVALID_INPUT] The value '{text}' of the type \"STRING\" cannot be cast to \"{}\" because it is malformed. Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed input and return NULL instead. SQLSTATE: 22018",
                        crate::spark_error_sql::type_sql(target)
                    ),
                    target: target.clone(),
                    signature: datafusion::logical_expr::Signature::nullary(
                        datafusion::logical_expr::Volatility::Immutable,
                    ),
                },
            )),
            vec![],
        )),
        None => Expr::Cast(Cast::new(Box::new(expr), target.clone())),
    };
    Ok(if literal && force_nullable(&data_type, target) {
        spark_nullable(cast)
    } else {
        cast
    })
}

fn units_per_second(unit: &TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    }
}

/// Spark counts seconds when casting between TIMESTAMP and numbers (Arrow
/// uses the raw unit). The raw steps use `arrow_cast` so they are not
/// rewritten again.
fn timestamp_seconds_cast(
    inner: &Expr,
    source: &DataType,
    target: &DataType,
    try_cast: bool,
) -> Option<Expr> {
    use datafusion::functions::core::expr_fn::arrow_cast;
    let finish = |expr: Expr, target: &DataType| {
        if try_cast {
            Expr::TryCast(TryCast::new(Box::new(expr), target.clone()))
        } else {
            Expr::Cast(Cast::new(Box::new(expr), target.clone()))
        }
    };
    let numeric =
        |t: &DataType| t.is_integer() || t.is_floating() || matches!(t, DataType::Decimal128(..));
    match (source, target) {
        (DataType::Timestamp(unit, _), target) if numeric(target) => {
            let factor = units_per_second(unit) as f64;
            let raw = arrow_cast(inner.clone(), lit("Int64"));
            let seconds = arrow_cast(raw, lit("Float64")) / lit(factor);
            // Spark floors to whole seconds for integral targets.
            let seconds = if target.is_integer() {
                datafusion::functions::math::expr_fn::floor(seconds)
            } else {
                seconds
            };
            Some(finish(seconds, target))
        }
        (source, DataType::Timestamp(unit, _)) if numeric(source) => {
            let factor = units_per_second(unit);
            let raw = if source.is_integer() {
                arrow_cast(inner.clone(), lit("Int64")) * lit(factor)
            } else {
                arrow_cast(
                    arrow_cast(inner.clone(), lit("Float64")) * lit(factor as f64),
                    lit("Int64"),
                )
            };
            Some(finish(raw, target))
        }
        _ => None,
    }
}

/// Spark requires every value of a `stack` column to share one type
/// (`DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES`); NULLs fit any column.
fn check_stack_types(args: &[Expr], schema: &DFSchema) -> Result<()> {
    let Some(Expr::Literal(rows, _)) = args.first() else {
        return Ok(());
    };
    let Ok(rows) = i64::try_from(rows.clone()).or_else(|_| {
        rows.cast_to(&DataType::Int64)
            .and_then(|value| i64::try_from(value))
    }) else {
        return Ok(());
    };
    let values = &args[1..];
    if rows <= 0 || values.is_empty() {
        return Ok(());
    }
    let columns = values.len().div_ceil(rows as usize);
    for column in 0..columns {
        let mut seen: Option<DataType> = None;
        for value in values.iter().skip(column).step_by(columns) {
            let data_type = value.get_type(schema)?;
            if data_type == DataType::Null {
                continue;
            }
            match &seen {
                Some(previous) if previous != &data_type => {
                    return plan_err!(
                        "[DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES] The data type of the \
                         column ({column}) do not have the same type: {} != {}",
                        type_name(previous),
                        type_name(&data_type)
                    );
                }
                _ => seen = Some(data_type),
            }
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Accepts {
    /// STRING (or untyped NULL).
    Text,
    /// STRING or BINARY (or untyped NULL).
    TextOrBinary,
    /// BINARY only; Spark rejects even an untyped NULL.
    BinaryOnly,
}

/// Inputs Spark rejects at analysis (`DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE`)
/// that DataFusion would cast or accept.
const INPUT_TYPES: &[(&str, &[usize], Accepts)] = &[
    ("to_time", &[0], Accepts::Text),
    ("try_to_time", &[0], Accepts::Text),
    ("schema_of_csv", &[0], Accepts::Text),
    ("schema_of_xml", &[0], Accepts::Text),
    ("hmac", &[0, 1], Accepts::TextOrBinary),
    ("aes_decrypt", &[0, 1], Accepts::TextOrBinary),
    ("try_aes_decrypt", &[0, 1], Accepts::TextOrBinary),
    ("bitmap_count", &[0], Accepts::BinaryOnly),
    ("collation", &[0], Accepts::Text),
    ("to_base32", &[0], Accepts::TextOrBinary),
];

fn nested(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(..)
            | DataType::Map(..)
            | DataType::Struct(_)
    )
}

/// Spark's input types Spark cannot implicitly cast to: (function, argument,
/// Spark's required types, accepted).
type Accept = fn(&DataType) -> bool;
// (`abs`, `array_contains` fail at SQL planning: spark_error_sql names them.)
const SPARK_INPUTS: &[(&str, usize, &str, Accept)] =
    &[("length", 0, "(\"STRING\" or \"BINARY\")", |t| !nested(t))];

fn check_input_types(function: &ScalarFunction, schema: &DFSchema, ansi: bool) -> Result<()> {
    let name = function.func.name();
    // The one-argument form converts a DATE; Spark rejects other inputs.
    if name == "try_make_timestamp"
        && function.args.len() == 1
        && !matches!(
            function.args[0].get_type(schema)?,
            DataType::Date32 | DataType::Date64 | DataType::Null
        )
    {
        return plan_err!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"make_timestamp\": \
             the single argument must be a DATE"
        );
    }
    // ANSI casts the text and fails with CAST_INVALID_INPUT instead.
    if !ansi && matches!(name, "date_add" | "date_sub") {
        if let Some(Expr::Literal(value, _)) = function.args.get(1) {
            if let Some(Some(text)) = value.try_as_str() {
                if text.trim().parse::<i32>().is_err() {
                    return plan_err!(
                        "[SECOND_FUNCTION_ARGUMENT_NOT_INTEGER] The second argument of {name} function needs to be an integer. SQLSTATE: 22023"
                    );
                }
            }
        }
    }
    if name == "sort_array" {
        if let Some(array) = function.args.first() {
            let data_type = array.get_type(schema)?;
            if !matches!(
                data_type,
                DataType::Null | DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _)
            ) {
                let text = crate::spark_overflow::spark_text(array);
                let ascending = function
                    .args
                    .get(1)
                    .map(crate::spark_overflow::spark_text)
                    .unwrap_or_else(|| "true".to_owned());
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"sort_array({text}, {ascending})\" due to data type mismatch: The first parameter requires the \"ARRAY\" type, however \"{text}\" has the type \"{}\". SQLSTATE: 42K09",
                    crate::spark_error_sql::type_sql(&data_type)
                );
            }
        }
    }
    if name == "spark_negate" || name == "spark_positive" {
        let data_type = function.args[0].get_type(schema)?;
        let accepted = data_type.is_numeric()
            || matches!(
                data_type,
                DataType::Null | DataType::Interval(_) | DataType::Duration(_)
            )
            || matches!(
                data_type,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            );
        if !accepted {
            let text = crate::spark_overflow::spark_text(&function.args[0]);
            let sign = if name == "spark_negate" { '-' } else { '+' };
            return plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"({sign} {text})\" due to data type mismatch: The first parameter requires the (\"NUMERIC\" or \"INTERVAL DAY TO SECOND\" or \"INTERVAL YEAR TO MONTH\" or \"INTERVAL\") type, however \"{text}\" has the type \"{}\". SQLSTATE: 42K09",
                crate::spark_overflow::spark_type(&data_type)
            );
        }
    }
    if let Some((_, position, required, accepts)) =
        SPARK_INPUTS.iter().find(|(n, ..)| *n == name)
    {
        if let Some(arg) = function.args.get(*position) {
            let data_type = arg.get_type(schema)?;
            if !accepts(&data_type) {
                let text = crate::spark_overflow::spark_text;
                let args: Vec<String> = function.args.iter().map(text).collect();
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{name}({})\" due to data type mismatch: The {} parameter requires the {required} type, however \"{}\" has the type \"{}\". SQLSTATE: 42K09",
                    args.join(", "),
                    crate::spark_error_sql::ordinal(*position),
                    text(arg),
                    crate::spark_error_sql::type_sql(&data_type)
                );
            }
        }
    }
    if name == "~" {
        let data_type = function.args[0].get_type(schema)?;
        if !data_type.is_integer() && data_type != DataType::Null {
            let text = crate::spark_overflow::spark_text(&function.args[0]);
            return plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"~{text}\" due to data type mismatch: The first parameter requires the \"INTEGRAL\" type, however \"{text}\" has the type \"{}\". SQLSTATE: 42K09",
                crate::spark_overflow::spark_type(&data_type)
            );
        }
    }
    let Some((_, positions, accepts)) = INPUT_TYPES.iter().find(|(n, ..)| *n == name) else {
        return Ok(());
    };
    for &position in *positions {
        let Some(arg) = function.args.get(position) else {
            continue;
        };
        let data_type = arg.get_type(schema)?;
        let binary = matches!(
            data_type,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView
        );
        let ok = match accepts {
            Accepts::Text => is_string(&data_type) || data_type == DataType::Null,
            Accepts::TextOrBinary => is_string(&data_type) || binary || data_type == DataType::Null,
            Accepts::BinaryOnly => binary,
        };
        if !ok {
            return plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{name}\": \
                 parameter {} has the type \"{}\"",
                position + 1,
                type_name(&data_type)
            );
        }
    }
    Ok(())
}

/// Spark's non-ANSI CAST: malformed strings become NULL (a string with a
/// fraction truncates to an integer), narrowing integers wrap around and
/// fractional numbers saturate at the integer bounds (NaN is 0).
fn legacy_cast(inner: &Expr, source: &DataType, target: &DataType) -> Option<Expr> {
    let try_cast = |expr: Expr, to: DataType| Expr::TryCast(TryCast::new(Box::new(expr), to));
    let cast = |expr: Expr, to: DataType| Expr::Cast(Cast::new(Box::new(expr), to));
    let bits = |data_type: &DataType| match data_type {
        DataType::Int8 => Some(8_u32),
        DataType::Int16 => Some(16),
        DataType::Int32 => Some(32),
        DataType::Int64 => Some(64),
        _ => None,
    };
    if is_string(source) {
        if target.is_integer() {
            let decimal = try_cast(inner.clone(), DataType::Decimal128(38, 10));
            let value = try_cast(decimal, target.clone());
            // Spark's integral parse has no exponent: '1e3' is NULL, not 1000.
            let null = Expr::Cast(datafusion::logical_expr::Cast::new(
                Box::new(datafusion::logical_expr::lit(
                    datafusion::common::ScalarValue::Null,
                )),
                target.clone(),
            ));
            return datafusion::logical_expr::when(
                inner.clone().ilike(datafusion::logical_expr::lit("%e%")),
                null,
            )
            .otherwise(value)
            .ok();
        }
        if target.is_numeric()
            || matches!(
                target,
                DataType::Date32 | DataType::Timestamp(..) | DataType::Boolean
            )
        {
            return Some(try_cast(inner.clone(), target.clone()));
        }
        return None;
    }
    // A decimal that cannot hold the value is NULL.
    if matches!(target, DataType::Decimal128(..))
        && source.is_numeric()
        && force_nullable(source, target)
    {
        return Some(try_cast(inner.clone(), target.clone()));
    }
    let target_bits = bits(target)?;
    if matches!(source, DataType::Decimal128(..) | DataType::Decimal256(..)) {
        // Spark's `Decimal.toLong`/`toInt`/`toShort`/`toByte`: Java's
        // `BigDecimal.toBigInteger().longValue()` wraps modulo 2^64 in non-ANSI
        // mode, then narrows via two's-complement wrap for smaller ints.
        let long = datafusion::logical_expr::ScalarUDF::new_from_impl(
            DecimalToInt64WrapFunction::new(),
        )
        .call(vec![inner.clone()]);
        if target_bits == 64 {
            return Some(long);
        }
        return Some(legacy_cast(&long, &DataType::Int64, target)?);
    }
    if let Some(source_bits) = bits(source) {
        if source_bits <= target_bits {
            return None;
        }
        // Two's-complement wrap computed in BIGINT. Bitwise, not `%`: the
        // result must keep the input's nullability (Spark's `Remainder`
        // is nullable).
        use datafusion::logical_expr::{Operator, binary_expr};
        let half = 1_i64 << (target_bits - 1);
        let low = binary_expr(
            cast(inner.clone(), DataType::Int64),
            Operator::BitwiseAnd,
            lit((1_i64 << target_bits) - 1),
        );
        let signed = binary_expr(low, Operator::BitwiseXor, lit(half)) - lit(half);
        return Some(cast(signed, target.clone()));
    }
    if matches!(source, DataType::Float32 | DataType::Float64) {
        // INT and BIGINT saturate at their bounds (NaN is 0); SMALLINT and
        // TINYINT go through INT and wrap, as Java's `(short) d`.
        let via = if target_bits < 32 {
            DataType::Int32
        } else {
            target.clone()
        };
        let (min, max) = if via == DataType::Int32 {
            (i64::from(i32::MIN), i64::from(i32::MAX))
        } else {
            (i64::MIN, i64::MAX)
        };
        let value = cast(inner.clone(), DataType::Float64);
        let bound = |bound: i64| cast(lit(bound), via.clone());
        let saturated = Expr::Case(Case::new(
            None,
            vec![
                (
                    Box::new(datafusion::functions::expr_fn::isnan(value.clone())),
                    Box::new(bound(0)),
                ),
                (
                    Box::new(value.clone().gt_eq(lit(max as f64))),
                    Box::new(bound(max)),
                ),
                (
                    Box::new(value.clone().lt_eq(lit(min as f64))),
                    Box::new(bound(min)),
                ),
            ],
            Some(Box::new(try_cast(value, via.clone()))),
        ));
        let result = if via == *target {
            saturated
        } else {
            legacy_cast(&saturated, &via, target)?
        };
        // Spark types the cast nullable.
        return Some(try_cast(result, target.clone()));
    }
    None
}

/// `spark_decimal_cast(x, precision, scale)`: ANSI DECIMAL -> DECIMAL that
/// rounds HALF_UP like Spark's `Decimal.changePrecision` and, out of range,
/// names the input value (Arrow's error shows it already rounded).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct DecimalToInt64WrapFunction {
    signature: datafusion::logical_expr::Signature,
}

impl DecimalToInt64WrapFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: datafusion::logical_expr::Signature::any(
                1,
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for DecimalToInt64WrapFunction {
    fn name(&self) -> &str {
        "spark_decimal_to_int64_wrap"
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<std::sync::Arc<datafusion::arrow::datatypes::Field>> {
        let nullable = args.arg_fields.first().is_none_or(|f| f.is_nullable());
        Ok(std::sync::Arc::new(
            datafusion::arrow::datatypes::Field::new(self.name(), DataType::Int64, nullable),
        ))
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::{Array, Decimal128Array, Decimal256Array, Int64Array};
        use datafusion::arrow::datatypes::i256;
        use datafusion::logical_expr::ColumnarValue;

        let input = args.args[0].to_array(args.number_rows)?;
        let out: Int64Array = match input.data_type() {
            DataType::Decimal128(_, scale) => {
                let scale = *scale;
                let arr = input
                    .as_any()
                    .downcast_ref::<Decimal128Array>()
                    .expect("Decimal128Array");
                (0..arr.len())
                    .map(|row| {
                        if arr.is_null(row) {
                            return None;
                        }
                        let mut v = arr.value(row);
                        if scale > 0 {
                            if scale >= 39 {
                                v = 0;
                            } else {
                                v /= 10_i128.pow(scale as u32);
                            }
                        } else if scale < 0 {
                            for _ in 0..(-scale) {
                                v = v.wrapping_mul(10);
                            }
                        }
                        Some(v as i64)
                    })
                    .collect()
            }
            DataType::Decimal256(_, scale) => {
                let scale = *scale;
                let arr = input
                    .as_any()
                    .downcast_ref::<Decimal256Array>()
                    .expect("Decimal256Array");
                let ten = i256::from_i128(10);
                (0..arr.len())
                    .map(|row| {
                        if arr.is_null(row) {
                            return None;
                        }
                        let mut v = arr.value(row);
                        if scale > 0 {
                            for _ in 0..scale {
                                v = v.wrapping_div(ten);
                            }
                        } else if scale < 0 {
                            for _ in 0..(-scale) {
                                v = v.wrapping_mul(ten);
                            }
                        }
                        let le = v.to_le_bytes();
                        Some(i64::from_le_bytes([
                            le[0], le[1], le[2], le[3], le[4], le[5], le[6], le[7],
                        ]))
                    })
                    .collect()
            }
            other => {
                return plan_err!("spark_decimal_to_int64_wrap expects DECIMAL, got {other}");
            }
        };
        Ok(ColumnarValue::Array(std::sync::Arc::new(out)))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct DecimalCastFunction {
    signature: datafusion::logical_expr::Signature,
}

impl DecimalCastFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: datafusion::logical_expr::Signature::any(
                3,
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }
}

fn decimal_target(args: &[Option<&datafusion::common::ScalarValue>]) -> Result<(u8, i8)> {
    use datafusion::common::ScalarValue;
    match args {
        [
            _,
            Some(ScalarValue::Int64(Some(p))),
            Some(ScalarValue::Int64(Some(s))),
        ] => Ok((*p as u8, *s as i8)),
        _ => plan_err!("spark_decimal_cast expects literal precision and scale"),
    }
}

/// Java's `BigDecimal.toString` for an unscaled value and scale >= 0.
fn decimal_text(value: i128, scale: i8) -> String {
    let digits = value.unsigned_abs().to_string();
    let sign = if value < 0 { "-" } else { "" };
    let scale = scale.max(0) as usize;
    if scale == 0 {
        return format!("{sign}{digits}");
    }
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = padded.split_at(padded.len() - scale);
    format!("{sign}{whole}.{fraction}")
}

impl datafusion::logical_expr::ScalarUDFImpl for DecimalCastFunction {
    fn name(&self) -> &str {
        "spark_decimal_cast"
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        plan_err!("spark_decimal_cast types from its arguments")
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<std::sync::Arc<datafusion::arrow::datatypes::Field>> {
        let (precision, scale) = decimal_target(args.scalar_arguments)?;
        Ok(std::sync::Arc::new(
            datafusion::arrow::datatypes::Field::new(
                self.name(),
                DataType::Decimal128(precision, scale),
                args.arg_fields[0].is_nullable(),
            ),
        ))
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::{Array, Decimal128Array};
        use datafusion::logical_expr::ColumnarValue;
        let DataType::Decimal128(precision, scale) = args.return_field.data_type().clone() else {
            return plan_err!("spark_decimal_cast returns a DECIMAL");
        };
        let input = args.args[0].to_array(args.number_rows)?;
        let DataType::Decimal128(_, from_scale) = input.data_type().clone() else {
            return plan_err!("spark_decimal_cast reads a DECIMAL");
        };
        let input = input
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("DECIMAL input");
        let bound = 10_i128.pow(u32::from(precision));
        let mut values = Vec::with_capacity(input.len());
        for row in 0..input.len() {
            if input.is_null(row) {
                values.push(None);
                continue;
            }
            let value = input.value(row);
            let shift = i32::from(scale) - i32::from(from_scale);
            let scaled = if shift >= 0 {
                value.checked_mul(10_i128.pow(shift as u32))
            } else {
                let divisor = 10_i128.pow((-shift) as u32);
                let (quotient, remainder) = (value / divisor, value % divisor);
                Some(if remainder.abs() * 2 >= divisor {
                    quotient + value.signum()
                } else {
                    quotient
                })
            };
            match scaled {
                Some(scaled) if scaled.abs() < bound => values.push(Some(scaled)),
                _ => {
                    return Err(datafusion::common::DataFusionError::Execution(format!(
                        "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION]  {} cannot be represented as Decimal({precision}, {scale}). If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error, and return NULL instead. SQLSTATE: 22003",
                        decimal_text(value, from_scale)
                    )));
                }
            }
        }
        let output = Decimal128Array::from(values).with_precision_and_scale(precision, scale)?;
        Ok(match &args.args[0] {
            ColumnarValue::Scalar(_) => {
                ColumnarValue::Scalar(datafusion::common::ScalarValue::try_from_array(&output, 0)?)
            }
            ColumnarValue::Array(_) => ColumnarValue::Array(std::sync::Arc::new(output)),
        })
    }
}

#[cfg(test)]
mod decimal_text_tests {
    #[test]
    fn decimal_text_matches_java() {
        assert_eq!(super::decimal_text(123456, 3), "123.456");
        assert_eq!(super::decimal_text(-5, 2), "-0.05");
        assert_eq!(super::decimal_text(12, 0), "12");
    }
}

/// Spark's `Cast.forceNullable`: casts that may produce NULL (or fail) on a
/// non-NULL input are nullable whatever their input.
pub(crate) fn force_nullable(from: &DataType, to: &DataType) -> bool {
    use DataType as T;
    let text = |t: &DataType| matches!(t, T::Utf8 | T::LargeUtf8 | T::Utf8View);
    let binary = |t: &DataType| matches!(t, T::Binary | T::LargeBinary | T::BinaryView);
    let ltz = |t: &DataType| matches!(t, T::Timestamp(_, Some(_)));
    let fractional = |t: &DataType| {
        matches!(
            t,
            T::Float16 | T::Float32 | T::Float64 | T::Decimal128(..) | T::Decimal256(..)
        )
    };
    // Integer digits a decimal must hold for a null-safe cast.
    let digits = |t: &DataType| -> Option<(i16, i16)> {
        Some(match t {
            T::Boolean => (1, 0),
            T::Int8 | T::UInt8 => (3, 0),
            T::Int16 | T::UInt16 => (5, 0),
            T::Int32 | T::UInt32 => (10, 0),
            T::Int64 | T::UInt64 => (20, 0),
            T::Decimal128(p, s) | T::Decimal256(p, s) => {
                (i16::from(*p) - i16::from(*s), i16::from(*s))
            }
            _ => return None,
        })
    };
    match (from, to) {
        (T::Null, _) => false,
        (f, t) if f == t || (text(f) && text(t)) || (binary(f) && binary(t)) => false,
        (f, t) if text(f) && binary(t) => false,
        (f, _) if text(f) => true,
        (_, t) if text(t) => false,
        (T::Float32 | T::Float64, t) if ltz(t) => true,
        (f, T::Date32) if ltz(f) => false,
        (_, T::Date32) => true,
        (T::Date32, T::Time32(_) | T::Time64(_)) => false,
        (T::Date32, t) if ltz(t) => false,
        (T::Date32, _) => true,
        (_, T::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano)) => true,
        (f, T::Decimal128(p, s) | T::Decimal256(p, s)) => match digits(f) {
            // Spark's `canNullSafeCastToDecimal`: a wider DECIMAL, or one
            // with more integral digits (rounding cannot overflow it).
            Some((whole, scale)) => {
                let integral = i16::from(*p) - i16::from(*s);
                let wider = whole <= integral && scale <= i16::from(*s);
                let decimal = matches!(f, T::Decimal128(..) | T::Decimal256(..));
                !(wider || (decimal && integral > whole))
            }
            None => true,
        },
        (f, t) if fractional(f) && t.is_integer() => true,
        _ => false,
    }
}

/// Wraps the casts Spark types as nullable in [`SparkNullable`]. A cast
/// directly under another is an engine rewrite step (e.g. a date through a
/// local timestamp) and stays as the outer cast types it.
pub(crate) fn mark_nullable_casts(expr: Expr, schema: &DFSchema, under_cast: bool) -> Result<Expr> {
    let is_cast = matches!(expr, Expr::Cast(_));
    let expr = expr
        .map_children(|child| mark_nullable_casts(child, schema, is_cast).map(Transformed::yes))?
        .data;
    // Spark's `Remainder` is always nullable.
    if matches!(&expr, Expr::BinaryExpr(binary) if binary.op == datafusion::logical_expr::Operator::Modulo)
    {
        return Ok(spark_nullable(expr));
    }
    let Expr::Cast(Cast { expr: inner, field }) = &expr else {
        return Ok(expr);
    };
    if under_cast {
        return Ok(expr);
    }
    // `DATE '...'`/`TIMESTAMP '...'` literals are planned as casts of text.
    // ponytail: an explicit `CAST('...' AS DATE)` of a literal also stays
    // non-nullable (Spark: nullable); telling them apart needs the SQL.
    if matches!(inner.as_ref(), Expr::Literal(..))
        && matches!(
            field.data_type(),
            DataType::Date32
                | DataType::Timestamp(..)
                | DataType::Time64(_)
                | DataType::Interval(_)
        )
    {
        return Ok(expr);
    }
    // Suffixed literals (`2.5D`, `1.5F`, `1.5BD`) are planned as casts of
    // their text: a number that parses cannot become NULL.
    // ponytail: an explicit `CAST('2.5' AS DOUBLE)` also stays non-nullable
    // (Spark: nullable), as for the DATE literals above.
    if let Expr::Literal(datafusion::common::ScalarValue::Utf8(Some(text)), _) = inner.as_ref() {
        if field.data_type().is_numeric() && text.trim().parse::<f64>().is_ok() {
            return Ok(expr);
        }
    }
    let Ok((_, inner_field)) = inner.to_field(schema) else {
        return Ok(expr);
    };
    if inner_field.is_nullable() || !force_nullable(inner_field.data_type(), field.data_type()) {
        return Ok(expr);
    }
    Ok(spark_nullable(expr))
}

pub(crate) fn spark_nullable(expr: Expr) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        std::sync::Arc::new(spark_nullable_udf()),
        vec![expr],
    ))
}

/// `spark_nullable(x)`: `x` typed as nullable (also used by SQL rewrites).
pub(crate) fn spark_nullable_udf() -> datafusion::logical_expr::ScalarUDF {
    datafusion::logical_expr::ScalarUDF::new_from_impl(SparkNullable {
        signature: datafusion::logical_expr::Signature::any(
            1,
            datafusion::logical_expr::Volatility::Immutable,
        ),
    })
}

/// A STRING literal's failed ANSI cast, raised when evaluated.
#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkCastInvalid {
    message: String,
    target: DataType,
    signature: datafusion::logical_expr::Signature,
}

impl datafusion::logical_expr::ScalarUDFImpl for SparkCastInvalid {
    fn name(&self) -> &str {
        "spark_cast_invalid"
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.target.clone())
    }

    fn invoke_with_args(
        &self,
        _: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        Err(datafusion::error::DataFusionError::Execution(
            self.message.clone(),
        ))
    }
}

/// Pass-through whose result is nullable.
#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkNullable {
    signature: datafusion::logical_expr::Signature,
}

impl datafusion::logical_expr::ScalarUDFImpl for SparkNullable {
    fn name(&self) -> &str {
        "spark_nullable"
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(types.first().cloned().unwrap_or(DataType::Null))
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<datafusion::arrow::datatypes::FieldRef> {
        let field = args.arg_fields.first().cloned();
        Ok(std::sync::Arc::new(match field {
            Some(field) => field.as_ref().clone().with_nullable(true),
            None => datafusion::arrow::datatypes::Field::new(self.name(), DataType::Null, true),
        }))
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        Ok(args.args.into_iter().next().expect("one argument"))
    }
}

/// A MAP, or a nested type holding one.
fn has_map(data_type: &DataType) -> bool {
    match data_type {
        DataType::Map(..) => true,
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            has_map(item.data_type())
        }
        DataType::Struct(fields) => fields.iter().any(|field| has_map(field.data_type())),
        _ => false,
    }
}

/// A STRUCT cast to one with another number of fields, at any depth.
fn struct_shape_differs(source: &DataType, target: &DataType) -> bool {
    let item = |t: &DataType| match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => Some(f.data_type().clone()),
        _ => None,
    };
    match (source, target) {
        (DataType::Struct(a), DataType::Struct(b)) => {
            a.len() != b.len() || a.iter().zip(b.iter()).any(|(x, y)| struct_shape_differs(x.data_type(), y.data_type()))
        }
        (DataType::Map(a, _), DataType::Map(b, _)) => struct_shape_differs(a.data_type(), b.data_type()),
        _ => match (item(source), item(target)) {
            (Some(a), Some(b)) => struct_shape_differs(&a, &b),
            _ => false,
        },
    }
}
