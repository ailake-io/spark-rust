//! Spark's `CollectLimit` takes the first rows in partition order. DataFusion
//! pushes a limit into `CoalescePartitionsExec { fetch }`, which returns
//! whichever partitions finish first, so `df.filter(..).limit(n)` changes
//! from run to run. This rule swaps it for [`OrderedLimitExec`], which reads
//! the partitions one after another and stops once it has `fetch` rows.

use std::fmt;
use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};
use futures::StreamExt;

#[derive(Debug, Default)]
pub struct OrderedLimitRule;

impl PhysicalOptimizerRule for OrderedLimitRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let Some(coalesce) = plan.downcast_ref::<CoalescePartitionsExec>() else {
                return Ok(Transformed::no(plan));
            };
            let Some(fetch) = coalesce.fetch() else {
                return Ok(Transformed::no(plan));
            };
            Ok(Transformed::yes(Arc::new(OrderedLimitExec::new(
                Arc::clone(coalesce.input()),
                fetch,
            )) as Arc<dyn ExecutionPlan>))
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &str {
        "ordered_limit"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[derive(Debug)]
pub struct OrderedLimitExec {
    input: Arc<dyn ExecutionPlan>,
    fetch: usize,
    properties: Arc<PlanProperties>,
}

impl OrderedLimitExec {
    fn new(input: Arc<dyn ExecutionPlan>, fetch: usize) -> Self {
        let properties = Arc::new(
            input
                .properties()
                .as_ref()
                .clone()
                .with_partitioning(Partitioning::UnknownPartitioning(1)),
        );
        Self {
            input,
            fetch,
            properties,
        }
    }
}

impl DisplayAs for OrderedLimitExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "OrderedLimitExec: fetch={}", self.fetch)
    }
}

impl ExecutionPlan for OrderedLimitExec {
    fn name(&self) -> &str {
        "OrderedLimitExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match (children.pop(), children.is_empty()) {
            (Some(input), true) => Ok(Arc::new(Self::new(input, self.fetch))),
            _ => Err(DataFusionError::Internal(
                "OrderedLimitExec takes one child".into(),
            )),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "OrderedLimitExec has one partition, asked for {partition}"
            )));
        }
        let input = Arc::clone(&self.input);
        let partitions = input.properties().partitioning.partition_count();
        let schema = self.schema();
        // ponytail: partitions are read one at a time, as Spark's first
        // CollectLimit attempt does; scale up like limitScaleUpFactor if
        // sparse filters make this slow.
        let batches = futures::stream::iter(0..partitions)
            .map(move |index| match input.execute(index, Arc::clone(&context)) {
                Ok(stream) => stream.left_stream(),
                Err(error) => futures::stream::once(async { Err(error) }).right_stream(),
            })
            .flatten();
        // Stops without polling further partitions once `fetch` rows came.
        let limited = futures::stream::unfold(
            (Box::pin(batches), self.fetch),
            |(mut batches, left)| async move {
                if left == 0 {
                    return None;
                }
                match batches.next().await? {
                    Ok(batch) => {
                        let rows = batch.num_rows().min(left);
                        Some((Ok(batch.slice(0, rows)), (batches, left - rows)))
                    }
                    Err(error) => Some((Err(error), (batches, 0))),
                }
            },
        );
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, limited)))
    }
}

/// Spark lists every file of a scan before taking a limit's first rows;
/// DataFusion's `ListingTable` given a pushed-down `fetch` stops listing once
/// file statistics cover it, so a different file would be read first. The
/// limit node above stays, and `OrderedLimitExec` still stops reading early.
#[derive(Debug, Default)]
pub struct ListingScanFullListingRule;

impl datafusion::optimizer::OptimizerRule for ListingScanFullListingRule {
    fn name(&self) -> &str {
        "listing_scan_full_listing"
    }

    fn apply_order(&self) -> Option<datafusion::optimizer::ApplyOrder> {
        Some(datafusion::optimizer::ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: datafusion::logical_expr::LogicalPlan,
        _config: &dyn datafusion::optimizer::OptimizerConfig,
    ) -> Result<Transformed<datafusion::logical_expr::LogicalPlan>> {
        let datafusion::logical_expr::LogicalPlan::TableScan(mut scan) = plan else {
            return Ok(Transformed::no(plan));
        };
        let listing = scan.fetch.is_some()
            && datafusion::datasource::source_as_provider(&scan.source)
                .map(|provider| {
                    provider
                        .downcast_ref::<datafusion::datasource::listing::ListingTable>()
                        .is_some()
                })
                .unwrap_or(false);
        if !listing {
            return Ok(Transformed::no(
                datafusion::logical_expr::LogicalPlan::TableScan(scan),
            ));
        }
        scan.fetch = None;
        Ok(Transformed::yes(
            datafusion::logical_expr::LogicalPlan::TableScan(scan),
        ))
    }
}
