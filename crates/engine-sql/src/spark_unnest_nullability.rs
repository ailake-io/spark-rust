//! `explode(arr)` of an array without NULL elements is non-nullable in
//! Spark; DataFusion's UNNEST output is always nullable (several lists of
//! different lengths pad with NULLs). Lists of one length, without
//! `preserve_nulls` (`explode`, not `explode_outer`), yield only their
//! elements.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result};
use datafusion::logical_expr::LogicalPlan;
use datafusion::optimizer::{AnalyzerRule, OptimizerConfig, OptimizerRule};
use std::sync::Arc;

#[derive(Debug)]
pub(crate) struct SparkUnnestNullability;

impl AnalyzerRule for SparkUnnestNullability {
    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        Ok(non_null_unnests(plan)?.data)
    }

    fn name(&self) -> &str {
        "spark_unnest_nullability"
    }
}

/// Also last among the optimizer rules: some rebuild UNNEST (nullable again)
/// under parents that kept the non-null schema.
impl OptimizerRule for SparkUnnestNullability {
    fn name(&self) -> &str {
        "spark_unnest_nullability"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        non_null_unnests(plan)
    }
}

fn non_null_unnests(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    {
        let mut changed = false;
        let plan = plan.transform_up_with_subqueries(|plan| match plan {
            LogicalPlan::Unnest(mut unnest) => {
                if unnest.options.preserve_nulls()
                    || unnest
                        .list_type_columns
                        .iter()
                        .any(|(_, list)| list.depth != 1)
                    || !same_lengths(&unnest)
                {
                    return Ok(Transformed::no(LogicalPlan::Unnest(unnest)));
                }
                let input_schema = unnest.input.schema();
                let non_null: Vec<String> = unnest
                    .list_type_columns
                    .iter()
                    .filter(|(input, _)| {
                        // Map keys are never NULL (`map_keys` still types
                        // its elements nullable, as Spark does).
                        map_part(&unnest, *input).unwrap_or_else(|| {
                            match input_schema.field(*input).data_type() {
                                DataType::List(element)
                                | DataType::LargeList(element)
                                | DataType::FixedSizeList(element, _) => !element.is_nullable(),
                                _ => false,
                            }
                        })
                    })
                    .map(|(_, list)| list.output_column.name.clone())
                    .collect();
                if !unnest
                    .schema
                    .fields()
                    .iter()
                    .any(|field| field.is_nullable() && non_null.contains(field.name()))
                {
                    return Ok(Transformed::no(LogicalPlan::Unnest(unnest)));
                }
                let fields = unnest
                    .schema
                    .iter()
                    .map(|(qualifier, field)| {
                        let field = match non_null.contains(field.name()) {
                            true => Arc::new(field.as_ref().clone().with_nullable(false)),
                            false => Arc::clone(field),
                        };
                        (qualifier.cloned(), field)
                    })
                    .collect();
                let schema = DFSchema::new_with_metadata(fields, unnest.schema.metadata().clone())?
                    .with_functional_dependencies(
                        unnest.schema.functional_dependencies().clone(),
                    )?;
                unnest.schema = Arc::new(schema);
                changed = true;
                Ok(Transformed::yes(LogicalPlan::Unnest(unnest)))
            }
            // Ancestors of a changed UNNEST take its nullability.
            other if changed => other.recompute_schema().map(Transformed::yes),
            other => Ok(Transformed::no(other)),
        })?;
        Ok(Transformed::new_transformed(plan.data, changed))
    }
}

/// One list, or lists of one source: `map_keys(m)` / `map_values(m)` /
/// positions of either (`posexplode`, `explode` of a map).
fn same_lengths(unnest: &datafusion::logical_expr::Unnest) -> bool {
    let [(first, _), rest @ ..] = unnest.list_type_columns.as_slice() else {
        return false;
    };
    if rest.is_empty() {
        return true;
    }
    let LogicalPlan::Projection(projection) = unnest.input.as_ref() else {
        return false;
    };
    let source = |index: usize| {
        projection
            .expr
            .get(index)
            .map(|expr| source(expr.clone().unalias()))
    };
    let first = source(*first);
    first.is_some() && rest.iter().all(|(index, _)| source(*index) == first)
}

fn source(expr: datafusion::logical_expr::Expr) -> datafusion::logical_expr::Expr {
    match expr {
        datafusion::logical_expr::Expr::ScalarFunction(function)
            if function.args.len() == 1
                && matches!(
                    function.func.name(),
                    "map_keys" | "map_values" | "__spark_rust_array_indices"
                ) =>
        {
            source(function.args.into_iter().next().expect("one argument"))
        }
        other => other,
    }
}

/// Whether an UNNEST input of `map_keys(m)` / `map_values(m)` is never
/// NULL: keys never are, values when the map's `valueContainsNull` is false
/// (both extractors type their elements nullable, as Spark does).
fn map_part(unnest: &datafusion::logical_expr::Unnest, index: usize) -> Option<bool> {
    use datafusion::logical_expr::ExprSchemable;
    let LogicalPlan::Projection(projection) = unnest.input.as_ref() else {
        return None;
    };
    let datafusion::logical_expr::Expr::ScalarFunction(function) =
        projection.expr.get(index)?.clone().unalias()
    else {
        return None;
    };
    match function.func.name() {
        "map_keys" => Some(true),
        "map_values" => {
            let map = function
                .args
                .first()?
                .get_type(projection.input.schema())
                .ok()?;
            let DataType::Map(entries, _) = map else {
                return None;
            };
            let DataType::Struct(fields) = entries.data_type() else {
                return None;
            };
            Some(!fields.get(1)?.is_nullable())
        }
        _ => None,
    }
}
