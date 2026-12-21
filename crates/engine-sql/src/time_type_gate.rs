//! Spark 4.3 rejects the TIME type unless `spark.sql.timeType.enabled`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, ScalarValue, plan_err};
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::optimizer::AnalyzerRule;

#[derive(Debug)]
pub struct TimeTypeGateRule(pub Arc<AtomicBool>);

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

impl AnalyzerRule for TimeTypeGateRule {
    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        if self.0.load(Ordering::Relaxed) {
            return Ok(plan);
        }
        let mut found = false;
        plan.apply_with_subqueries(|node| {
            found = node
                .schema()
                .fields()
                .iter()
                .any(|f| has_time(f.data_type()));
            if !found {
                for expr in node.expressions() {
                    expr.apply(|e| {
                        // Spark takes TIME inputs here without the flag.
                        if let Expr::ScalarFunction(f) = e {
                            if matches!(
                                f.name(),
                                "date_format"
                                    | "make_timestamp"
                                    | "make_timestamp_ltz"
                                    | "make_timestamp_ntz"
                                    | "try_make_timestamp"
                                    | "try_make_timestamp_ltz"
                                    | "try_make_timestamp_ntz"
                            ) {
                                return Ok(TreeNodeRecursion::Jump);
                            }
                        }
                        found = match e {
                            Expr::Literal(
                                ScalarValue::Time32Second(_)
                                | ScalarValue::Time32Millisecond(_)
                                | ScalarValue::Time64Microsecond(_)
                                | ScalarValue::Time64Nanosecond(_),
                                _,
                            ) => true,
                            Expr::Cast(c) => has_time(c.field.data_type()),
                            Expr::TryCast(c) => has_time(c.field.data_type()),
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
            }
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
        if found {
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
