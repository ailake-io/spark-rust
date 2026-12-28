//! Spark runs client-sent rows (`LocalRelation`: `createDataFrame`, inline
//! `VALUES`) as a `LocalTableScan` of `min(rows, defaultParallelism)`
//! partitions, sliced as `parallelize` does, after `ConvertToLocalRelation`
//! folded the projections, filters and limits right above it on the driver
//! (so `spark_partition_id()` there is 0 and seeded `rand` one stream).
//!
//! [`SparkLocalTable`] marks those rows; an analyzer rule wraps each such
//! foldable chain in [`Node`], whose physical plan evaluates the chain in
//! one partition at planning time and deals its rows into Spark's slices.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchemaRef, DataFusionError, Result};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::{MemTable, TableType};
use datafusion::logical_expr::logical_plan::{Extension, LogicalPlan};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr, UserDefinedLogicalNodeCore};
use datafusion::optimizer::AnalyzerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};

/// Rows sent by the client (a Connect `LocalRelation`).
#[derive(Debug)]
pub struct SparkLocalTable(pub MemTable);

#[async_trait]
impl TableProvider for SparkLocalTable {
    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.0.scan(state, projection, filters, limit).await
    }
}

fn is_local_leaf(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Values(_) => true,
        LogicalPlan::TableScan(scan) => datafusion::datasource::source_as_provider(&scan.source)
            .is_ok_and(|provider| provider.downcast_ref::<SparkLocalTable>().is_some()),
        LogicalPlan::Extension(extension) => extension.node.as_any().downcast_ref::<Node>().is_some(),
        _ => false,
    }
}

/// Projections, filters and limits (no subqueries) down to client rows.
fn foldable(plan: &LogicalPlan) -> bool {
    let link = match plan {
        LogicalPlan::Projection(_) | LogicalPlan::Filter(_) | LogicalPlan::Limit(_) | LogicalPlan::SubqueryAlias(_) => {
            !plan.expressions().iter().any(|expr| {
                expr.exists(|e| {
                    Ok(matches!(
                        e,
                        Expr::ScalarSubquery(_)
                            | Expr::Exists(_)
                            | Expr::InSubquery(_)
                            | Expr::OuterReferenceColumn(..)
                    ))
                })
                .unwrap_or(true)
            })
        }
        LogicalPlan::Extension(extension) => crate::spark_partition_id::is_logical_extension(extension),
        _ => false,
    };
    link && plan.inputs().len() == 1 && (is_local_leaf(plan.inputs()[0]) || foldable(plan.inputs()[0]))
}

#[derive(Debug, Default)]
pub(crate) struct SparkLocalScanRule;

impl AnalyzerRule for SparkLocalScanRule {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        wrap(plan, true).map(|transformed| transformed.data)
    }

    fn name(&self) -> &str {
        "spark_local_scan"
    }
}

/// Wraps each foldable chain over client rows. `split` holds while every
/// operator above keeps partitions apart (Spark's slices are only observable
/// there) or an aggregate merges them in order; under a join, sort or window
/// the rows stay in one partition so merges keep the rows' order.
fn wrap(plan: LogicalPlan, split: bool) -> Result<Transformed<LogicalPlan>> {
    if let LogicalPlan::Extension(extension) = &plan {
        if extension.node.as_any().downcast_ref::<Node>().is_some() {
            return Ok(Transformed::no(plan));
        }
    }
    if foldable(&plan) || matches!(plan, LogicalPlan::Values(_) | LogicalPlan::TableScan(_)) && is_local_leaf(&plan) {
        let schema = Arc::clone(plan.schema());
        return Ok(Transformed::yes(LogicalPlan::Extension(Extension {
            node: Arc::new(Node { input: plan, schema, split }),
        })));
    }
    // Spark's partial aggregates run per slice; the final merge reads
    // them in slice order (`spark_ordered_merge`), whatever is above.
    // (`SELECT DISTINCT` is an aggregate once optimized.)
    if matches!(
        plan,
        LogicalPlan::Aggregate(_) | LogicalPlan::Distinct(datafusion::logical_expr::Distinct::All(_))
    ) {
        return plan.map_children(|child| wrap(child, true));
    }
    let keeps = split
        && matches!(
            plan,
            LogicalPlan::Projection(_)
                | LogicalPlan::Filter(_)
                | LogicalPlan::SubqueryAlias(_)
                | LogicalPlan::Union(_)
                | LogicalPlan::Copy(_)
                | LogicalPlan::Dml(_)
                | LogicalPlan::Extension(_)
        );
    // Subquery plans stay as they are: decorrelation needs to see them.
    plan.map_children(|child| wrap(child, keeps))
}

/// A folded chain over client rows, scanned as Spark's `LocalTableScan`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Node {
    input: LogicalPlan,
    schema: DFSchemaRef,
    split: bool,
}

/// If `extension` is a `SparkLocalScan` logical node, return its `split` flag.
pub fn local_scan_split(extension: &Extension) -> Option<bool> {
    extension
        .node
        .as_any()
        .downcast_ref::<Node>()
        .map(|n| n.split)
}

/// Construct a `SparkLocalScan` logical extension node (for cluster codecs).
pub fn make_local_scan_extension(input: LogicalPlan, split: bool) -> Extension {
    let schema = Arc::clone(input.schema());
    Extension {
        node: Arc::new(Node {
            input,
            schema,
            split,
        }),
    }
}

impl PartialOrd for Node {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        self.input.partial_cmp(&other.input)
    }
}

impl UserDefinedLogicalNodeCore for Node {
    fn name(&self) -> &str {
        "SparkLocalScan"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SparkLocalScan")
    }

    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, mut inputs: Vec<LogicalPlan>) -> Result<Self> {
        if inputs.len() != 1 {
            return Err(DataFusionError::Plan("SparkLocalScan requires exactly one input".into()));
        }
        let input = inputs.remove(0);
        Ok(Self { schema: Arc::clone(input.schema()), input, split: self.split })
    }
}

pub(crate) struct Planner;

#[async_trait]
impl ExtensionPlanner for Planner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn datafusion::logical_expr::UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(node) = node.as_any().downcast_ref::<Node>() else {
            return Ok(None);
        };
        let [input] = physical_inputs else {
            return Err(DataFusionError::Plan("SparkLocalScan requires exactly one physical input".into()));
        };
        // The optimizer may push a column-free predicate (say an
        // uncorrelated scalar subquery) in here; those run with the plan.
        let has_subquery = node
            .input
            .exists(|plan| {
                Ok(plan.expressions().iter().any(|expr| {
                    expr.exists(|e| Ok(matches!(e, Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_))))
                        .unwrap_or(true)
                }))
            })
            .unwrap_or(true);
        if has_subquery {
            return Ok(Some(Arc::clone(input)));
        }
        let schema = input.schema();
        // The driver-side fold: client rows are small (sent in the plan).
        let batches = datafusion::physical_plan::collect_partitioned(Arc::clone(input), session.task_ctx())
            .await?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        let rows = concat_batches(&schema, &batches)?;
        let total = rows.num_rows();
        let slices = if node.split {
            total.clamp(1, crate::spark_range::default_parallelism().max(1))
        } else {
            1
        };
        let partitions = (0..slices)
            .map(|index| {
                let start = index * total / slices;
                let end = (index + 1) * total / slices;
                vec![rows.slice(start, end - start)]
            })
            .collect::<Vec<_>>();
        Ok(Some(MemorySourceConfig::try_new_exec(&partitions, schema, None)? as Arc<dyn ExecutionPlan>))
    }
}
