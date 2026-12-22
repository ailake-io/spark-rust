//! DataFrame `groupBy(window(time, duration, slide[, start]))` with
//! `slide != duration`: each row belongs to several windows. The window is a
//! placeholder `spark_sliding_window(...)`; an analyzer rule unnests
//! `spark_window_array(...)` below the Aggregate and groups by its element,
//! like Spark's TimeWindowing (Expand + filter, null times form no window).

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Fields, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Result, UnnestOptions, exec_err};
use datafusion::logical_expr::{
    Aggregate, ColumnarValue, Expr, LogicalPlan, LogicalPlanBuilder, ScalarFunctionArgs,
    ScalarUDFImpl, Signature, TypeSignature, Volatility, col,
};
use datafusion::optimizer::AnalyzerRule;

const LIST_COLUMN: &str = "__spark_sliding_window";

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SlidingWindowFunction {
    signature: Signature,
    windows: crate::spark_time_window::SparkWindowArrayFunction,
}

impl SlidingWindowFunction {
    pub(crate) fn new(session_timezone: Option<String>) -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(3), TypeSignature::Any(4)],
                Volatility::Immutable,
            ),
            windows: crate::spark_time_window::SparkWindowArrayFunction::new(session_timezone),
        }
    }
}

impl ScalarUDFImpl for SlidingWindowFunction {
    fn name(&self) -> &str {
        "spark_sliding_window"
    }

    fn with_updated_config(
        &self,
        config: &ConfigOptions,
    ) -> Option<datafusion::logical_expr::ScalarUDF> {
        Some(datafusion::logical_expr::ScalarUDF::new_from_impl(Self::new(
            config.execution.time_zone.as_ref().map(|zone| zone.as_str().to_owned()),
        )))
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        // Never fail here: an error would break planning of other functions.
        match self.windows.return_type(types) {
            Ok(DataType::List(item)) => Ok(item.data_type().clone()),
            _ => {
                let time = DataType::Timestamp(TimeUnit::Microsecond, None);
                Ok(DataType::Struct(Fields::from(vec![
                    Field::new("start", time.clone(), true),
                    Field::new("end", time, true),
                ])))
            }
        }
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("sliding window() is only supported as a GROUP BY expression")
    }
}

#[derive(Debug, Default)]
pub(crate) struct SlidingWindowRule;

impl AnalyzerRule for SlidingWindowRule {
    fn name(&self) -> &str {
        "spark_sliding_window"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        let zone = config.execution.time_zone.as_ref().map(|zone| zone.as_str().to_owned());
        plan.transform_up_with_subqueries(|plan| match &plan {
            LogicalPlan::Aggregate(aggregate) => match rewrite(aggregate, zone.clone())? {
                Some(rewritten) => Ok(Transformed::yes(rewritten)),
                None => Ok(Transformed::no(plan)),
            },
            _ => Ok(Transformed::no(plan)),
        })
        .map(|t| t.data)
    }
}

fn sliding_call(expr: &Expr) -> Option<&[Expr]> {
    match expr {
        Expr::Alias(alias) => sliding_call(&alias.expr),
        Expr::ScalarFunction(f) if f.func.name() == "spark_sliding_window" => Some(&f.args),
        _ => None,
    }
}

fn rewrite(aggregate: &Aggregate, zone: Option<String>) -> Result<Option<LogicalPlan>> {
    let Some(position) = aggregate
        .group_expr
        .iter()
        .position(|e| sliding_call(e).is_some())
    else {
        return Ok(None);
    };
    let original = &aggregate.group_expr[position];
    let args = sliding_call(original).expect("found above").to_vec();
    let windows = Expr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(
        Arc::new(datafusion::logical_expr::ScalarUDF::new_from_impl(
            crate::spark_time_window::SparkWindowArrayFunction::new(zone),
        )),
        args,
    ));
    let input = aggregate.input.as_ref();
    let columns = input.schema().columns().into_iter().map(Expr::Column);
    let unnested = LogicalPlanBuilder::from(input.clone())
        .project(columns.chain([windows.alias(LIST_COLUMN)]).collect::<Vec<_>>())?
        .unnest_column_with_options(LIST_COLUMN, UnnestOptions::new().with_preserve_nulls(false))?
        .build()?;
    let name = original.schema_name().to_string();
    let replace = |expr: Expr| {
        expr.transform_up(|e| match &e {
            Expr::ScalarFunction(f) if f.func.name() == "spark_sliding_window" => {
                Ok(Transformed::yes(col(LIST_COLUMN)))
            }
            _ => Ok(Transformed::no(e)),
        })
        .map(|t| t.data)
    };
    let mut group = aggregate.group_expr.clone();
    group[position] = match replace(original.clone())? {
        aliased @ Expr::Alias(_) => aliased,
        other => other.alias(name),
    };
    LogicalPlanBuilder::from(unnested)
        .aggregate(group, aggregate.aggr_expr.clone())?
        .build()
        .map(Some)
}
