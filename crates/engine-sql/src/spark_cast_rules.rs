//! Spark (ANSI) rules for CAST and CASE that DataFusion handles differently:
//! - CAST BOOLEAN -> DECIMAL goes through INT, DECIMAL -> BOOLEAN is `<> 0`;
//! - CASE WHEN conditions must be BOOLEAN;
//! (Spark also rejects CAST DATE <-> numeric, but engine rewrites emit
//! such casts internally, so they stay accepted.)
//! - CASE mixing integral/floating branches with STRING branches types as
//!   BIGINT / DOUBLE (strings are cast), not STRING.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result, plan_err};
use datafusion::logical_expr::expr::{Case, Cast, TryCast};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan, lit};
use datafusion::optimizer::AnalyzerRule;

#[derive(Debug, Default)]
pub(crate) struct SparkCastRule;

impl AnalyzerRule for SparkCastRule {
    fn name(&self) -> &str {
        "spark_cast_rules"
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

fn rewrite(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    match expr {
        Expr::Cast(Cast { expr: inner, field }) => {
            rewrite_cast(*inner, field.data_type().clone(), false, schema)
        }
        Expr::TryCast(TryCast { expr: inner, field }) => {
            rewrite_cast(*inner, field.data_type().clone(), true, schema)
        }
        Expr::Case(case) => rewrite_case(case, schema),
        other => Ok(Transformed::no(other)),
    }
}

fn rewrite_cast(
    inner: Expr,
    target: DataType,
    try_cast: bool,
    schema: &DFSchema,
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

fn rewrite_case(mut case: Case, schema: &DFSchema) -> Result<Transformed<Expr>> {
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
    let has_string = branches.iter().any(is_string);
    let numeric = branches
        .iter()
        .filter(|t| t.is_integer() || t.is_floating())
        .collect::<Vec<_>>();
    let others = branches
        .iter()
        .any(|t| !(is_string(t) || t.is_integer() || t.is_floating() || t == &DataType::Null));
    if !has_string || numeric.is_empty() || others {
        return Ok(Transformed::no(Expr::Case(case)));
    }
    // Spark's ANSI coercion: STRING joins integral types as BIGINT and
    // floating types as DOUBLE.
    let target = if numeric.iter().any(|t| t.is_floating()) {
        DataType::Float64
    } else {
        DataType::Int64
    };
    let cast = |expr: Box<Expr>| -> Result<Box<Expr>> {
        Ok(match expr.get_type(schema)? {
            t if t == target => expr,
            _ => Box::new(Expr::Cast(Cast::new(expr, target.clone()))),
        })
    };
    case.when_then_expr = case
        .when_then_expr
        .into_iter()
        .map(|(when, then)| Ok((when, cast(then)?)))
        .collect::<Result<_>>()?;
    case.else_expr = case.else_expr.map(cast).transpose()?;
    Ok(Transformed::yes(Expr::Case(case)))
}
