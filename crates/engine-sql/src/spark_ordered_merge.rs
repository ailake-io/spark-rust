//! Spark merges partial aggregates in map-partition order: the reducer reads
//! shuffle blocks partition 0 first, so `collect_list`, `first`, `string_agg`…
//! over a multi-partition input see the rows in partition order. DataFusion's
//! `RepartitionExec`/`CoalescePartitionsExec` hand partials on in arrival
//! order. [`SparkOrderedMergeRule`] swaps that exchange, under an aggregate
//! whose result depends on input order, for [`OrderedMergeExec`].

use std::fmt;
use std::sync::Arc;

use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::execution::TaskContext;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_batches::CoalesceBatchesExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::Time;
use datafusion::physical_plan::repartition::{BatchPartitioner, RepartitionExec};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};
use futures::StreamExt;

/// Aggregates whose result depends on the order rows reach them.
pub(crate) const ORDER_SENSITIVE: &[&str] = &[
    "any_value",
    "array_agg",
    "collect_list",
    "collect_set",
    "first",
    "first_value",
    "hll_sketch_agg",
    "hll_union_agg",
    "last",
    "last_value",
    "listagg",
    "max_by",
    "min_by",
    "mode",
    "string_agg",
    // Floating-point partials: the merge order changes the last digit.
    "corr",
    "regr_r2",
    "regr_sxx",
    "regr_sxy",
    "regr_syy",
    "std",
    "stddev",
    "stddev_pop",
    "stddev_samp",
    "var",
    "var_pop",
    "var_samp",
    "variance",
];

fn order_sensitive(aggregate: &AggregateExec) -> bool {
    aggregate.aggr_expr().iter().any(|expr| {
        let name = expr.fun().name().to_ascii_lowercase();
        ORDER_SENSITIVE.contains(&name.as_str())
    })
}

/// Partials over in-memory rows (Spark's `LocalTableScan` slices): small,
/// and any floating-point merge must follow slice order to match Spark.
fn reads_local_rows(plan: &Arc<dyn ExecutionPlan>) -> bool {
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::source::DataSourceExec;
    plan.exists(|plan| {
        Ok(plan.downcast_ref::<DataSourceExec>().is_some_and(|scan| {
            scan.data_source()
                .downcast_ref::<MemorySourceConfig>()
                .is_some()
        }))
    })
    .unwrap_or(false)
}

#[derive(Debug, Default)]
pub(crate) struct SparkOrderedMergeRule;

impl PhysicalOptimizerRule for SparkOrderedMergeRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let Some(aggregate) = plan.downcast_ref::<AggregateExec>() else {
                return Ok(Transformed::no(plan));
            };
            if !matches!(
                aggregate.mode(),
                AggregateMode::Final | AggregateMode::FinalPartitioned
            ) || !(order_sensitive(aggregate) || reads_local_rows(aggregate.input()))
            {
                return Ok(Transformed::no(plan));
            }
            let Some(input) = ordered_exchange(aggregate.input()) else {
                return Ok(Transformed::no(plan));
            };
            Ok(Transformed::yes(
                Arc::clone(&plan).with_new_children(vec![input])?,
            ))
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &str {
        "spark_ordered_merge"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The exchange under a final aggregate, rebuilt to keep partition order.
fn ordered_exchange(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    if let Some(coalesce) = plan.downcast_ref::<CoalesceBatchesExec>() {
        let input = ordered_exchange(coalesce.input())?;
        return Some(Arc::new(CoalesceBatchesExec::new(
            input,
            coalesce.target_batch_size(),
        )));
    }
    if let Some(repartition) = plan.downcast_ref::<RepartitionExec>() {
        let partitioning = repartition.partitioning();
        if !matches!(partitioning, Partitioning::Hash(..)) || repartition.preserve_order() {
            return None;
        }
        return Some(Arc::new(OrderedMergeExec::new(
            Arc::clone(repartition.input()),
            partitioning.clone(),
        )));
    }
    if let Some(coalesce) = plan.downcast_ref::<CoalescePartitionsExec>() {
        return Some(Arc::new(OrderedMergeExec::new(
            Arc::clone(coalesce.input()),
            Partitioning::UnknownPartitioning(1),
        )));
    }
    None
}

/// Runs every input partition, then deals their batches to the output
/// partitions in input-partition order.
// ponytail: buffers the partial aggregates (one row per group and input
// partition) before the final merge; stream per partition if that grows.
pub struct OrderedMergeExec {
    input: Arc<dyn ExecutionPlan>,
    partitioning: Partitioning,
    properties: Arc<PlanProperties>,
    output: Arc<tokio::sync::OnceCell<Vec<Vec<RecordBatch>>>>,
}

impl OrderedMergeExec {
    fn new(input: Arc<dyn ExecutionPlan>, partitioning: Partitioning) -> Self {
        let properties = PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(input.schema()),
            partitioning.clone(),
            EmissionType::Final,
            Boundedness::Bounded,
        );
        Self {
            input,
            partitioning,
            properties: Arc::new(properties),
            output: Arc::default(),
        }
    }
}

impl fmt::Debug for OrderedMergeExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "OrderedMergeExec({:?})", self.partitioning)
    }
}

impl DisplayAs for OrderedMergeExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "OrderedMergeExec: partitioning={}", self.partitioning)
    }
}

impl ExecutionPlan for OrderedMergeExec {
    fn name(&self) -> &str {
        "OrderedMergeExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(
            children.remove(0),
            self.partitioning.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = Arc::clone(&self.input);
        let partitioning = self.partitioning.clone();
        let output = Arc::clone(&self.output);
        let schema = self.input.schema();
        let batches = futures::stream::once(async move {
            let buckets = output
                .get_or_try_init(|| async move {
                    let partitions =
                        datafusion::physical_plan::collect_partitioned(input, context).await?;
                    let count = partitions.len();
                    let mut buckets = vec![Vec::new(); partitioning.partition_count()];
                    for (index, batches) in partitions.into_iter().enumerate() {
                        if buckets.len() == 1 {
                            buckets[0].extend(batches);
                            continue;
                        }
                        let mut partitioner = BatchPartitioner::try_new(
                            partitioning.clone(),
                            Time::new(),
                            index,
                            count,
                        )?;
                        for batch in batches {
                            partitioner.partition(batch, |target, batch| {
                                buckets[target].push(batch);
                                Ok(())
                            })?;
                        }
                    }
                    Ok::<_, datafusion::common::DataFusionError>(buckets)
                })
                .await?;
            Ok::<_, datafusion::common::DataFusionError>(buckets[partition].clone())
        })
        .flat_map(|result| match result {
            Ok(batches) => futures::stream::iter(batches.into_iter().map(Ok)).left_stream(),
            Err(error) => futures::stream::once(async move { Err(error) }).right_stream(),
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, batches)))
    }
}
