//! Spark's `session_window(time, gap)` in GROUP BY: rows of one group whose
//! times are closer than `gap` share a session `{start: min, end: max + gap}`.
//! `session_window` is a placeholder function; an analyzer rule rewrites the
//! Aggregate into lag + running sum (session id) + aggregate per session.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Fields};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, Result, ScalarValue, exec_err};
use datafusion::functions::core::expr_fn::named_struct;
use datafusion::functions_aggregate::expr_fn::{max, min};
use datafusion::logical_expr::{
    Aggregate, ColumnarValue, Expr, ExprFunctionExt, ExprSchemable, LogicalPlan,
    LogicalPlanBuilder, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility, WindowFrame, col,
    lit, when,
};
use datafusion::optimizer::AnalyzerRule;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SessionWindowFunction {
    signature: Signature,
}

impl SessionWindowFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

/// A string time is read as a timestamp (in the session time zone).
fn time_output_type(time: &DataType) -> DataType {
    match time {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => DataType::Timestamp(
            datafusion::arrow::datatypes::TimeUnit::Microsecond,
            Some("UTC".into()),
        ),
        other => other.clone(),
    }
}

fn window_type(time: &DataType) -> DataType {
    let time = &time_output_type(time);
    DataType::Struct(Fields::from(vec![
        Field::new("start", time.clone(), true),
        Field::new("end", time.clone(), true),
    ]))
}

impl ScalarUDFImpl for SessionWindowFunction {
    fn name(&self) -> &str {
        "session_window"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(window_type(args.first().unwrap_or(&DataType::Null)))
    }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("session_window is only supported as a GROUP BY expression")
    }
}

#[derive(Debug, Default)]
pub(crate) struct SessionWindowRule;

impl AnalyzerRule for SessionWindowRule {
    fn name(&self) -> &str {
        "spark_session_window"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        let zone = config.execution.time_zone.as_ref().map(|zone| zone.as_str().into());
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

/// `(time, gap)` of a `session_window(time, gap)` call.
fn session_call(expr: &Expr) -> Option<(Expr, Expr)> {
    match expr {
        Expr::Alias(alias) => session_call(&alias.expr),
        Expr::ScalarFunction(f) if f.func.name() == "session_window" && f.args.len() == 2 => {
            Some((f.args[0].clone(), f.args[1].clone()))
        }
        _ => None,
    }
}

fn rewrite(aggregate: &Aggregate, zone: Option<Arc<str>>) -> Result<Option<LogicalPlan>> {
    let Some(position) = aggregate
        .group_expr
        .iter()
        .position(|e| session_call(e).is_some())
    else {
        return Ok(None);
    };
    let (time, gap) = session_call(&aggregate.group_expr[position]).expect("found above");
    let input = aggregate.input.as_ref();
    let input_type = time.get_type(input.schema())?;
    let time_type = time_output_type(&input_type);
    let time = if input_type == time_type {
        time
    } else {
        time.cast_to(
            &DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, zone),
            input.schema(),
        )?
    };
    // A string gap (also per row, `CASE ... THEN '5 minutes'`) is an interval.
    let gap = match gap.get_type(input.schema())? {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => gap.cast_to(
            &DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano),
            input.schema(),
        )?,
        _ => gap,
    };
    // Each event reaches `time + gap`; an event opens a session when it
    // starts after every earlier event's reach (equal merges, as Spark).
    let reach = time.clone() + gap.clone();
    let keys: Vec<Expr> = aggregate
        .group_expr
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != position)
        .map(|(_, e)| e.clone().unalias())
        .collect();
    let order = vec![time.clone().sort(true, false)];
    let previous = Expr::from(datafusion::logical_expr::expr::WindowFunction::new(
        datafusion::functions_aggregate::min_max::max_udaf(),
        vec![reach.clone()],
    ))
    .partition_by(keys.clone())
    .order_by(order.clone())
    .window_frame(WindowFrame::new_bounds(
        datafusion::logical_expr::WindowFrameUnits::Rows,
        datafusion::logical_expr::WindowFrameBound::Preceding(ScalarValue::UInt64(None)),
        datafusion::logical_expr::WindowFrameBound::Preceding(ScalarValue::UInt64(Some(1))),
    ))
    .build()?;
    let opens = when(
        col("__sw_prev").is_null().or(time.clone().gt(col("__sw_prev"))),
        lit(1i64),
    )
    .otherwise(lit(0i64))?;
    let session_id = Expr::from(datafusion::logical_expr::expr::WindowFunction::new(
        datafusion::functions_aggregate::sum::sum_udaf(),
        vec![col("__sw_open")],
    ))
    .partition_by(keys.clone())
        .order_by(order)
        .window_frame(WindowFrame::new(Some(true)))
        .build()?;
    let mut group = keys.clone();
    group.push(col("__sw_id"));
    let mut aggregates = aggregate.aggr_expr.clone();
    aggregates.push(min(time.clone()).alias("__sw_start"));
    aggregates.push(max(reach).alias("__sw_end"));
    let grouped = LogicalPlanBuilder::from(input.clone())
        .filter(time.clone().is_not_null())?
        .window(vec![previous.alias("__sw_prev")])?
        .project(
            input
                .schema()
                .columns()
                .into_iter()
                .map(Expr::Column)
                .chain([col("__sw_prev"), opens.alias("__sw_open")])
                .collect::<Vec<_>>(),
        )?
        .window(vec![session_id.alias("__sw_id")])?
        .aggregate(group, aggregates)?
        .build()?;
    // Back to the original Aggregate's columns and names.
    let names = (0..aggregate.schema.fields().len()).map(|i| {
        let (qualifier, field) = aggregate.schema.qualified_field(i);
        (qualifier.cloned(), field.name().clone())
    });
    let grouped_schema = grouped.schema().clone();
    let mut output = Vec::new();
    let mut key_index = 0;
    for (index, name) in names.enumerate() {
        let value = if index == position {
            named_struct(vec![
                lit("start"),
                col("__sw_start").cast_to(&time_type, &grouped_schema)?,
                lit("end"),
                col("__sw_end").cast_to(&time_type, &grouped_schema)?,
            ])
        } else if index < aggregate.group_expr.len() {
            let column = Expr::Column(Column::from(grouped_schema.qualified_field(key_index)));
            key_index += 1;
            column
        } else {
            let agg_index = index - aggregate.group_expr.len();
            // Aggregates follow the keys and the session id in `grouped`.
            Expr::Column(Column::from(
                grouped_schema.qualified_field(keys.len() + 1 + agg_index),
            ))
        };
        output.push(value.alias_qualified(name.0, name.1));
    }
    Ok(Some(
        LogicalPlanBuilder::from(grouped).project(output)?.build()?,
    ))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::util::pretty::pretty_format_batches;

    #[tokio::test]
    async fn sessions_merge_within_gap() {
        let session = crate::NativeSession::new();
        let batches = session
            .sql(
                "SELECT session_window(t, '5 minutes') AS w, count(*) AS c FROM VALUES \
                 (timestamp'2024-01-01 10:00:00'), (timestamp'2024-01-01 10:03:00'), \
                 (timestamp'2024-01-01 10:20:00') AS v(t) GROUP BY 1 ORDER BY 1",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let text = pretty_format_batches(&batches).unwrap().to_string();
        assert!(text.contains("10:08:00") && text.contains("| 2 "), "{text}");
    }
}
