//! Spark 4.3 rejects the TIME type unless `spark.sql.timeType.enabled`:
//! analysis (schema requests too) refuses the TIME functions, TIME
//! arithmetic and explicit casts to TIME, and a result holding TIME values
//! fails analysis. A typed TIME literal can still be used in expressions
//! whose result is not TIME.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, plan_err};
use datafusion::logical_expr::expr::{Cast, TryCast};
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan, Operator};
use datafusion::optimizer::AnalyzerRule;

#[derive(Debug)]
pub struct TimeTypeGateRule(pub Arc<AtomicBool>);

fn is_time(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Time32(_) | DataType::Time64(_))
}

fn has_time(data_type: &DataType) -> bool {
    match data_type {
        DataType::Time32(_) | DataType::Time64(_) => true,
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            has_time(f.data_type())
        }
        DataType::Map(f, _) => has_time(f.data_type()),
        DataType::Struct(fields) => fields.iter().any(|f| has_time(f.data_type())),
        _ => false,
    }
}

/// Whether `plan` uses what Spark's analysis refuses without the flag:
/// a function returning TIME (`make_time`, `to_time`, `coalesce` of TIME..)
/// but `current_time`, `hour`/`minute`/`second` of a TIME, TIME
/// arithmetic, or a CAST to TIME.
pub(crate) fn uses_time_functions(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        let schema = merge_schema(&node.inputs());
        let time = |e: &Expr| e.get_type(&schema).is_ok_and(|t| is_time(&t));
        for expr in node.expressions() {
            expr.apply(|e| {
                found = match e {
                    Expr::ScalarFunction(f) => match f.name() {
                        // The precision wrapper of TIME literals and casts;
                        // its argument is checked on its own.
                        "current_time" | "localtime" => false,
                        // The identity wrapper marks explicit CAST/TRY_CAST
                        // while a typed TIME literal uses no such wrapper.
                        "spark_explicit_time_cast" => true,
                        "spark_time_microsecond" => false,
                        "hour" | "minute" | "second" | "date_part" | "time_diff"
                        | "time_to_micros" | "time_to_millis" | "time_to_seconds" => {
                            f.args.iter().any(|a| time(a))
                        }
                        _ => time(e),
                    },
                    Expr::BinaryExpr(b) => {
                        matches!(b.op, Operator::Plus | Operator::Minus) && time(e)
                    }
                    // TIME typed literals lower to casts from text too, so
                    // those are allowed here. Explicit casts carry the
                    // spark_explicit_time_cast marker checked above.
                    Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) => {
                        has_time(field.data_type())
                            && !matches!(expr.as_ref(), Expr::Literal(value, _) if value.data_type().is_string() || value.is_null())
                            && !expr.get_type(&schema).is_ok_and(|t| has_time(&t))
                    }
                    _ => false,
                };
                Ok(if found {
                    TreeNodeRecursion::Stop
                } else {
                    TreeNodeRecursion::Continue
                })
            })?;
            if found {
                break;
            }
        }
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(found)
}

impl AnalyzerRule for TimeTypeGateRule {
    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        if self.0.load(Ordering::Relaxed) {
            return Ok(plan);
        }
        let output = plan
            .schema()
            .fields()
            .iter()
            .any(|f| has_time(f.data_type()));
        if output || uses_time_functions(&plan)? {
            return plan_err!(
                "[UNSUPPORTED_TIME_TYPE] The data type TIME is not supported. SQLSTATE: 0A000"
            );
        }
        Ok(plan)
    }

    fn name(&self) -> &str {
        "spark_time_type_gate"
    }
}
