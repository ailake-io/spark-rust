//! Spark `findWiderTypeForTwo`: DECIMAL meeting FLOAT/DOUBLE widens to
//! DOUBLE. DataFusion's coercion picks DECIMAL instead, which fails on NaN or
//! large doubles once fractional literals such as `1.5` are DECIMAL. This
//! analyzer rule runs before `TypeCoercion` and casts both sides to DOUBLE in
//! comparisons, `CASE`, `IN`, `BETWEEN` and common-type functions.
//!
//! `UNION` inputs get a casting projection before `TypeCoercion` unifies them,
//! and `VALUES` rows, already coerced by the plan builder, are rebuilt.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::{Case, InList, ScalarFunction};
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    Between, BinaryExpr, Cast, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Projection,
    Union, Values,
};
use datafusion::optimizer::AnalyzerRule;
use std::sync::Arc;

#[derive(Debug, Default)]
pub(crate) struct SparkDecimalDoubleRule;

impl AnalyzerRule for SparkDecimalDoubleRule {
    fn name(&self) -> &str {
        "spark_decimal_double_widening"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| {
            let plan = match plan {
                LogicalPlan::Union(union) => widen_union(union)?,
                LogicalPlan::Values(values) => widen_values(values)?,
                plan => plan,
            };
            let schema = merge_schema(&plan.inputs());
            plan.map_expressions(|expr| expr.transform_up(|expr| widen(expr, &schema)))
        })
        .map(|transformed| transformed.data)
    }
}

fn mixes_decimal_and_float(types: &[DataType]) -> bool {
    types.iter().any(DataType::is_floating) && types.iter().any(is_decimal)
}

/// Type of a UNION branch column before DataFusion's coercion casts: peel a
/// top-level CAST inserted by type unification (its target alone hides the
/// DECIMAL/FLOAT mix, e.g. `CAST(CAST('NaN' AS DOUBLE) AS DECIMAL(30,15))`).
fn source_type(expr: &Expr, below: &DFSchema) -> Option<DataType> {
    match expr {
        Expr::Cast(Cast { expr: inner, .. }) => source_type(inner, below),
        Expr::Column(column) => below
            .fields()
            .iter()
            .find(|field| field.name() == &column.name)
            .map(|field| field.data_type().clone()),
        Expr::Literal(value, _) => Some(value.data_type()),
        _ => None,
    }
}
fn branch_column_type(input: &LogicalPlan, index: usize) -> DataType {
    match input {
        LogicalPlan::Projection(projection) => {
            if let Expr::Cast(Cast { field, .. }) = &projection.expr[index] {
                if let Some(source) =
                    source_type(&projection.expr[index], projection.input.schema())
                {
                    // Only float/decimal sources reveal the hidden mix; an
                    // integer or string source (explicit CAST AS DOUBLE over
                    // an int literal, an unparsed numeric literal) must not
                    // mask the cast target type.
                    if source.is_floating() || is_decimal(&source) {
                        return source;
                    }
                }
                return field.data_type().clone();
            }
            input.schema().field(index).data_type().clone()
        }
        // DF keeps the coerced (DECIMAL) schema on nested UNIONs even after
        // inner branches were widened; look through to the leaf branches.
        LogicalPlan::Union(union) => {
            let types = union
                .inputs
                .iter()
                .map(|input| branch_column_type(input, index))
                .collect::<Vec<_>>();
            if mixes_decimal_and_float(&types) {
                DataType::Float64
            } else {
                types
                    .into_iter()
                    .next()
                    .unwrap_or_else(|| input.schema().field(index).data_type().clone())
            }
        }
        _ => input.schema().field(index).data_type().clone(),
    }
}

fn widen_union(union: Union) -> Result<LogicalPlan> {
    let columns = union.schema.fields().len();
    let widened = (0..columns)
        .map(|index| {
            let types = union
                .inputs
                .iter()
                .map(|input| branch_column_type(input, index))
                .collect::<Vec<_>>();
            mixes_decimal_and_float(&types)
        })
        .collect::<Vec<_>>();
    if !widened.contains(&true) {
        return Ok(LogicalPlan::Union(union));
    }
    let inputs = union
        .inputs
        .into_iter()
        .map(|input| {
            if let LogicalPlan::Projection(projection_ref) = &*input {
                let mut projection = projection_ref.clone();
                // Retarget/wrap in place: wrapping another CAST above a
                // DF-inserted CAST(.. AS DECIMAL) would still fold the
                // inner cast first (and overflow on NaN).
                for (index, expr) in projection.expr.iter_mut().enumerate() {
                    if !widened[index] {
                        continue;
                    }
                    let field_name = projection
                        .schema
                        .fields()
                        .iter()
                        .nth(index)
                        .map(|field| field.name().clone())
                        .unwrap_or_default();
                    *expr = match &*expr {
                        Expr::Cast(Cast { expr: inner, field })
                            if is_decimal(field.data_type())
                                || matches!(
                                    field.data_type(),
                                    DataType::Float32 | DataType::Float16
                                ) =>
                        {
                            Expr::Cast(Cast::new(Box::new((**inner).clone()), DataType::Float64))
                                .alias(field_name)
                        }
                        Expr::Cast { .. } => expr.clone(),
                        _ => Expr::Cast(Cast::new(Box::new(expr.clone()), DataType::Float64))
                            .alias(field_name),
                    };
                }
                let exprs = std::mem::take(&mut projection.expr);
                return Ok(Arc::new(LogicalPlan::Projection(Projection::try_new(
                    exprs,
                    projection.input.clone(),
                )?)));
            }
            let exprs = input
                .schema()
                .iter()
                .zip(&widened)
                .map(|((qualifier, field), widen)| {
                    let column = Expr::Column(Column::from((qualifier, field)));
                    if *widen && field.data_type() != &DataType::Float64 {
                        Expr::Cast(Cast::new(Box::new(column), DataType::Float64))
                            .alias(field.name())
                    } else {
                        column
                    }
                })
                .collect();
            Ok(Arc::new(LogicalPlan::Projection(Projection::try_new(
                exprs, input,
            )?)))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(LogicalPlan::Union(Union::try_new_with_loose_types(inputs)?))
}

/// The builder already cast every row to its common (DECIMAL) type, so peel
/// that cast off FLOAT/DECIMAL values before deciding.
fn widen_values(values: Values) -> Result<LogicalPlan> {
    let empty = DFSchema::empty();
    let mut rows = values.values.clone();
    let mut changed = false;
    for (index, field) in values.schema.fields().iter().enumerate() {
        let mut types = Vec::with_capacity(rows.len());
        for row in &mut rows {
            if let Expr::Cast(Cast {
                expr,
                field: target,
            }) = &row[index]
            {
                let inner_type = expr.get_type(&empty)?;
                if target.data_type() == field.data_type()
                    && (inner_type.is_floating() || is_decimal(&inner_type))
                {
                    row[index] = (**expr).clone();
                }
            }
            types.push(row[index].get_type(&empty)?);
        }
        if mixes_decimal_and_float(&types) {
            changed = true;
            for row in &mut rows {
                let value =
                    std::mem::replace(&mut row[index], Expr::Literal(ScalarValue::Null, None));
                row[index] = Expr::Cast(Cast::new(Box::new(value), DataType::Float64));
            }
        }
    }
    if !changed {
        return Ok(LogicalPlan::Values(values));
    }
    LogicalPlanBuilder::values(rows)?.build()
}

fn is_decimal(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Decimal128(..) | DataType::Decimal256(..)
    )
}

/// Casts every DECIMAL/FLOAT operand to DOUBLE when both kinds are present.
fn widen_all(exprs: &mut [&mut Expr], schema: &DFSchema) -> bool {
    let Ok(types) = exprs
        .iter()
        .map(|expr| expr.get_type(schema))
        .collect::<Result<Vec<_>>>()
    else {
        return false;
    };
    if !mixes_decimal_and_float(&types) {
        return false;
    }
    for (expr, data_type) in exprs.iter_mut().zip(types) {
        if is_decimal(&data_type)
            || data_type == DataType::Float32
            || data_type == DataType::Float16
        {
            let inner = std::mem::replace(&mut **expr, Expr::Literal(ScalarValue::Null, None));
            **expr = Expr::Cast(Cast::new(Box::new(inner), DataType::Float64));
        }
    }
    true
}

/// Functions whose arguments (or the listed argument positions) share one
/// result type in Spark.
fn common_type_positions(name: &str, len: usize) -> Vec<Vec<usize>> {
    match name {
        "coalesce" | "nvl" | "ifnull" | "greatest" | "least" | "nullif" | "make_array" => {
            vec![(0..len).collect()]
        }
        "if" | "nvl2" => vec![(1..len).collect()],
        "map" => vec![(0..len).step_by(2).collect(), (1..len).step_by(2).collect()],
        _ => vec![],
    }
}

fn widen(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let mut expr = expr;
    let changed = match &mut expr {
        Expr::BinaryExpr(BinaryExpr { left, right, .. }) => {
            widen_all(&mut [left.as_mut(), right.as_mut()], schema)
        }
        Expr::Between(Between {
            expr, low, high, ..
        }) => widen_all(&mut [expr.as_mut(), low.as_mut(), high.as_mut()], schema),
        Expr::InList(InList { expr, list, .. }) => {
            let mut all = vec![expr.as_mut()];
            all.extend(list.iter_mut());
            widen_all(&mut all, schema)
        }
        Expr::Case(Case {
            expr: base,
            when_then_expr,
            else_expr,
        }) => {
            let mut results = Vec::new();
            let mut whens = Vec::new();
            for (when, then) in when_then_expr.iter_mut() {
                whens.push(when.as_mut());
                results.push(then.as_mut());
            }
            if let Some(else_expr) = else_expr {
                results.push(else_expr.as_mut());
            }
            let mut changed = widen_all(&mut results, schema);
            if let Some(base) = base {
                whens.insert(0, base.as_mut());
                changed |= widen_all(&mut whens, schema);
            }
            changed
        }
        Expr::ScalarFunction(ScalarFunction { func, args }) => {
            let groups = common_type_positions(func.name(), args.len());
            let mut changed = false;
            for group in groups {
                let mut selected = args
                    .iter_mut()
                    .enumerate()
                    .filter(|(index, _)| group.contains(index))
                    .map(|(_, arg)| arg)
                    .collect::<Vec<_>>();
                changed |= widen_all(&mut selected, schema);
            }
            changed
        }
        _ => false,
    };
    Ok(if changed {
        Transformed::yes(expr)
    } else {
        Transformed::no(expr)
    })
}
