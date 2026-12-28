//! Lazy physical planning for Spark Connect's non-global `Sort` relation.

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::{DFSchemaRef, DataFusionError, Result};
use datafusion::execution::{SessionStateBuilder, context::QueryPlanner};
use datafusion::logical_expr::logical_plan::{Extension, LogicalPlan};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr, SortExpr, UserDefinedLogicalNodeCore};
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner};
use std::fmt;
use std::hash::Hash;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct Node {
    input: LogicalPlan,
    order: Vec<SortExpr>,
}

impl Node {
    pub(crate) fn into_plan(input: LogicalPlan, order: Vec<SortExpr>) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(Self { input, order }),
        })
    }
}

/// If `extension` is a `SortWithinPartitions` logical node, return its sort order.
pub fn sort_within_partitions_order(extension: &Extension) -> Option<&[SortExpr]> {
    extension
        .node
        .as_any()
        .downcast_ref::<Node>()
        .map(|n| n.order.as_slice())
}

/// Construct a `SortWithinPartitions` logical extension node (for cluster codecs).
pub fn make_sort_within_partitions_extension(
    input: LogicalPlan,
    order: Vec<SortExpr>,
) -> Extension {
    Extension {
        node: Arc::new(Node { input, order }),
    }
}

impl UserDefinedLogicalNodeCore for Node {
    fn name(&self) -> &str {
        "SortWithinPartitions"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        self.order.iter().map(|sort| sort.expr.clone()).collect()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SortWithinPartitions: {:?}", self.order)
    }

    fn with_exprs_and_inputs(
        &self,
        expressions: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if inputs.len() != 1 {
            return Err(DataFusionError::Plan(
                "SortWithinPartitions requires exactly one input".into(),
            ));
        }
        if expressions.len() != self.order.len() {
            return Err(DataFusionError::Plan(
                "SortWithinPartitions sort expression count changed unexpectedly".into(),
            ));
        }
        let order = self
            .order
            .iter()
            .zip(expressions)
            .map(|(sort, expression)| SortExpr {
                expr: expression,
                asc: sort.asc,
                nulls_first: sort.nulls_first,
            })
            .collect();
        Ok(Self {
            input: inputs.remove(0),
            order,
        })
    }
}

static EXTRA_EXTENSION_PLANNERS: std::sync::RwLock<
    Vec<Arc<dyn ExtensionPlanner + Send + Sync>>,
> = std::sync::RwLock::new(Vec::new());

/// Register an additional DataFusion [`ExtensionPlanner`] used by every
/// [`crate::NativeSession`] (both local sessions and cluster schedulers).
pub fn register_extension_planner(planner: Arc<dyn ExtensionPlanner + Send + Sync>) {
    EXTRA_EXTENSION_PLANNERS
        .write()
        .expect("extension planners lock")
        .push(planner);
}

fn build_physical_planner() -> (DefaultPhysicalPlanner, usize) {
    let extras = EXTRA_EXTENSION_PLANNERS
        .read()
        .expect("extension planners lock")
        .clone();
    let count = extras.len();
    let mut planners: Vec<Arc<dyn ExtensionPlanner + Send + Sync>> = vec![
        Arc::new(Planner),
        Arc::new(crate::spark_partition_id::Planner),
        Arc::new(crate::spark_local_scan::Planner),
        Arc::new(crate::spark_stable_sort::KeptSortPlanner),
    ];
    planners.extend(extras);
    (DefaultPhysicalPlanner::with_extension_planners(planners), count)
}

pub(crate) fn configure_query_planner(builder: SessionStateBuilder) -> SessionStateBuilder {
    let (physical, extra_count) = build_physical_planner();
    builder.with_query_planner(Arc::new(NativeQueryPlanner {
        physical,
        extra_count,
    }))
}

struct NativeQueryPlanner {
    physical: DefaultPhysicalPlanner,
    extra_count: usize,
}

impl fmt::Debug for NativeQueryPlanner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("NativeQueryPlanner")
    }
}

#[async_trait]
impl QueryPlanner for NativeQueryPlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let current = EXTRA_EXTENSION_PLANNERS
            .read()
            .expect("extension planners lock")
            .len();
        if current != self.extra_count {
            let (physical, _) = build_physical_planner();
            return physical.create_physical_plan(logical_plan, session).await;
        }
        self.physical
            .create_physical_plan(logical_plan, session)
            .await
    }
}

pub(crate) struct Planner;

#[async_trait]
impl ExtensionPlanner for Planner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn datafusion::logical_expr::UserDefinedLogicalNode,
        logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(node) = node.as_any().downcast_ref::<Node>() else {
            return Ok(None);
        };
        let [input] = physical_inputs else {
            return Err(DataFusionError::Plan(
                "SortWithinPartitions requires exactly one physical input".into(),
            ));
        };
        let [logical_input] = logical_inputs else {
            return Err(DataFusionError::Plan(
                "SortWithinPartitions requires exactly one logical input".into(),
            ));
        };

        let mut physical_order = Vec::with_capacity(node.order.len());
        for sort in &node.order {
            let expression = planner.create_physical_expr(
                &sort.expr,
                logical_input.schema().as_ref(),
                session,
                planning_ctx,
            )?;
            let options = datafusion::arrow::compute::SortOptions::new(!sort.asc, sort.nulls_first);
            physical_order.push(PhysicalSortExpr::new(expression, options));
        }
        let ordering = LexOrdering::new(physical_order).ok_or_else(|| {
            DataFusionError::Plan("SortWithinPartitions requires a sort expression".into())
        })?;
        Ok(Some(Arc::new(
            SortExec::new(ordering, Arc::clone(input)).with_preserve_partitioning(true),
        )))
    }
}
