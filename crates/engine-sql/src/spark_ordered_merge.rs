//! Spark merges partial aggregates in map-partition order: the reducer reads
//! shuffle blocks partition 0 first, so `collect_list`, `first`, `string_agg`…
//! over a multi-partition input see the rows in partition order. DataFusion's
//! `RepartitionExec`/`CoalescePartitionsExec` hand partials on in arrival
//! order. [`SparkOrderedMergeRule`] swaps that exchange, under an aggregate
//! whose result depends on input order, for [`OrderedMergeExec`].

#![allow(deprecated)]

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
    // DataSketches hash map: merge order decides slot collisions.
    "approx_top_k",
    "approx_top_k_accumulate",
    "approx_top_k_combine",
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

/// Aggregates Spark runs as `ObjectHashAggregate` (typed imperative).
const OBJECT_AGGREGATES: &[&str] = &[
    "array_agg",
    "collect_list",
    "collect_set",
    "count_min_sketch",
    "histogram_numeric",
    "hll_sketch_agg",
    "hll_union_agg",
    "listagg",
    "median",
    "mode",
    "percentile",
    "percentile_approx",
    "approx_percentile",
    "percentile_cont",
    "percentile_disc",
    "string_agg",
];

/// Aggregates whose buffer holds an input value.
const VALUE_BUFFERS: &[&str] = &[
    "any_value",
    "first",
    "first_value",
    "last",
    "last_value",
    "max",
    "max_by",
    "min",
    "min_by",
];

/// Spark plans a `SortAggregate` when a buffer is not a mutable
/// (fixed-width) type and no aggregate is object-hash: both sides sort by
/// the group key, whose NULLs move records in `UnsafeInMemorySorter`. With
/// one nullable radix key this returns its index among the group columns.
fn sort_aggregate_key(aggregate: &AggregateExec) -> Option<usize> {
    use datafusion::arrow::datatypes::DataType;
    let names = aggregate
        .aggr_expr()
        .iter()
        .map(|expr| expr.fun().name().to_ascii_lowercase())
        .collect::<Vec<_>>();
    if names
        .iter()
        .any(|name| OBJECT_AGGREGATES.contains(&name.as_str()))
    {
        return None;
    }
    let schema = aggregate.input_schema();
    let fixed = |data_type: &DataType| {
        data_type.is_primitive() || matches!(data_type, DataType::Boolean | DataType::Null)
    };
    let unsafe_buffer = aggregate
        .aggr_expr()
        .iter()
        .zip(&names)
        .any(|(expr, name)| {
            VALUE_BUFFERS.contains(&name.as_str())
                && expr
                    .expressions()
                    .iter()
                    .any(|arg| arg.data_type(&schema).is_ok_and(|t| !fixed(&t)))
        });
    let group = aggregate.group_expr();
    let [(key, _)] = group.expr() else {
        return None;
    };
    let key_type = key.data_type(&schema).ok()?;
    (unsafe_buffer
        && group.is_single()
        && key.nullable(&schema).unwrap_or(true)
        && crate::spark_stable_sort::radix_key(&key_type))
    .then_some(0)
}

/// `plan` without the round-robin repartitions DataFusion adds for
/// parallelism, which deal a partition's batches out of order.
fn without_round_robin(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::projection::ProjectionExec;
    if let Some(repartition) = plan.downcast_ref::<RepartitionExec>() {
        if matches!(repartition.partitioning(), Partitioning::RoundRobinBatch(_)) {
            return without_round_robin(repartition.input());
        }
        return Arc::clone(plan);
    }
    let passes = plan.downcast_ref::<ProjectionExec>().is_some()
        || plan.downcast_ref::<FilterExec>().is_some()
        || plan.downcast_ref::<CoalesceBatchesExec>().is_some();
    if !passes {
        return Arc::clone(plan);
    }
    let child = without_round_robin(plan.children()[0]);
    Arc::clone(plan)
        .with_new_children(vec![child])
        .unwrap_or_else(|_| Arc::clone(plan))
}

/// The partial aggregate under an exchange, reading its input in partition
/// order and, with `sort`, stably sorted by its key like Spark's partial
/// `SortAggregate`.
fn ordered_partial(plan: &Arc<dyn ExecutionPlan>, sort: bool) -> Option<Arc<dyn ExecutionPlan>> {
    if let Some(coalesce) = plan.downcast_ref::<CoalesceBatchesExec>() {
        let input = ordered_partial(coalesce.input(), sort)?;
        return Some(Arc::new(CoalesceBatchesExec::new(
            input,
            coalesce.target_batch_size(),
        )));
    }
    let partial = plan.downcast_ref::<AggregateExec>()?;
    if partial.mode() != &AggregateMode::Partial {
        return None;
    }
    let mut input = without_round_robin(partial.input());
    if sort {
        let [(key, _)] = partial.group_expr().expr() else {
            return None;
        };
        let order = datafusion::physical_expr::PhysicalSortExpr::new(
            Arc::clone(key),
            datafusion::arrow::compute::SortOptions::new(false, true),
        );
        input = crate::spark_stable_sort::stable_sort(input, vec![order], true, true).ok()?;
    }
    Arc::clone(plan).with_new_children(vec![input]).ok()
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
            let Some(input) = ordered_exchange(aggregate.input(), sort_aggregate_key(aggregate))
            else {
                return Ok(Transformed::no(plan));
            };
            Ok(Transformed::yes(
                Arc::clone(&plan).with_new_children(vec![input])?,
            ))
        })
        .map(|transformed| transformed.data)
        .and_then(output_aggregate)
    }

    fn name(&self) -> &str {
        "spark_ordered_merge"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The exchange under a final aggregate, rebuilt to keep partition order.
fn ordered_exchange(
    plan: &Arc<dyn ExecutionPlan>,
    sort_key: Option<usize>,
) -> Option<Arc<dyn ExecutionPlan>> {
    let partials = |input: &Arc<dyn ExecutionPlan>| {
        if let Some(sorted) = sort_key.and_then(|_| ordered_partial(input, true)) {
            return (sorted, sort_key);
        }
        (
            ordered_partial(input, false).unwrap_or_else(|| Arc::clone(input)),
            None,
        )
    };
    if let Some(coalesce) = plan.downcast_ref::<CoalesceBatchesExec>() {
        let input = ordered_exchange(coalesce.input(), sort_key)?;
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
        let (input, sort_key) = partials(repartition.input());
        return Some(Arc::new(OrderedMergeExec::new(
            input,
            partitioning.clone(),
            sort_key,
            None,
        )));
    }
    if let Some(coalesce) = plan.downcast_ref::<CoalescePartitionsExec>() {
        let (input, sort_key) = partials(coalesce.input());
        return Some(Arc::new(OrderedMergeExec::new(
            input,
            Partitioning::UnknownPartitioning(1),
            sort_key,
            None,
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
    /// Group column the partials are re-sorted by, as Spark's final
    /// `SortAggregate` does over one coalesced reduce partition.
    sort_key: Option<usize>,
    /// Group columns of a final aggregate whose output is the query's: its
    /// groups come out in Spark's `HashAggregate` order (see
    /// [`spark_output_order`]), and whether NULL-key groups come last.
    spark_order: Option<(usize, bool)>,
    properties: Arc<PlanProperties>,
    output: Arc<tokio::sync::OnceCell<Vec<Vec<RecordBatch>>>>,
}

impl OrderedMergeExec {
    fn new(
        input: Arc<dyn ExecutionPlan>,
        partitioning: Partitioning,
        sort_key: Option<usize>,
        spark_order: Option<(usize, bool)>,
    ) -> Self {
        let properties = PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(input.schema()),
            partitioning.clone(),
            EmissionType::Final,
            Boundedness::Bounded,
        );
        Self {
            input,
            partitioning,
            sort_key,
            spark_order,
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
            self.sort_key,
            self.spark_order,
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
        let sort_key = self.sort_key;
        let spark_order = self.spark_order;
        let batches = futures::stream::once(async move {
            let buckets = output
                .get_or_try_init(|| async move {
                    let mut partitions =
                        datafusion::physical_plan::collect_partitioned(input, context).await?;
                    let rows: usize = partitions.iter().flatten().map(|b| b.num_rows()).sum();
                    // ponytail: past this many partials the final merge
                    // stays parallel and the group order is DataFusion's.
                    let spark_order = spark_order.filter(|_| rows <= 1 << 20);
                    if let Some(key) = sort_key {
                        partitions = vec![sort_partials(partitions, key)?];
                    } else if let Some((columns, null_keys_last)) = spark_order {
                        partitions = vec![spark_output_order(partitions, columns, null_keys_last)?];
                    }
                    let count = partitions.len();
                    let mut buckets = vec![Vec::new(); partitioning.partition_count()];
                    for (index, batches) in partitions.into_iter().enumerate() {
                        // Nothing above relies on the partitioning: one
                        // partition keeps Spark's order.
                        if buckets.len() == 1 || spark_order.is_some() {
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

/// All partials in partition order, stably sorted by `key` (NULLs first)
/// after Spark's NULL-prefix moves.
fn sort_partials(partitions: Vec<Vec<RecordBatch>>, key: usize) -> Result<Vec<RecordBatch>> {
    use datafusion::arrow::array::{Array, UInt64Array};
    use datafusion::arrow::compute::{
        SortColumn, SortOptions, concat_batches, lexsort_to_indices, take_record_batch,
    };
    // Each map writes its partials by shuffle partition, `pmod(hash(key),
    // 200)`, and the coalesced reduce partition reads map after map.
    // ponytail: 200 is spark.sql.shuffle.partitions' default; thread the
    // session value through if it is ever set for results.
    let mut maps = Vec::new();
    for batches in partitions {
        let Some(first) = batches.first() else {
            continue;
        };
        let batch = concat_batches(&first.schema(), &batches)?;
        let keys = batch.column(key);
        let mut shuffle = Vec::with_capacity(keys.len());
        for row in 0..keys.len() {
            let value = datafusion::common::ScalarValue::try_from_array(keys, row)?;
            let hash = crate::spark_hash::hash_value(&value, 42)? as i32;
            shuffle.push(hash.rem_euclid(200) as u64);
        }
        let order = lexsort_to_indices(
            &[
                SortColumn {
                    values: Arc::new(UInt64Array::from(shuffle)),
                    options: None,
                },
                SortColumn {
                    values: Arc::new(UInt64Array::from_iter_values(0..keys.len() as u64)),
                    options: None,
                },
            ],
            None,
        )?;
        maps.push(take_record_batch(&batch, &order)?);
    }
    let Some(first) = maps.first() else {
        return Ok(maps);
    };
    let batch = concat_batches(&first.schema(), &maps)?;
    let keys = Arc::clone(batch.column(key));
    let nulls = (0..keys.len())
        .map(|row| keys.is_null(row))
        .collect::<Vec<_>>();
    let positions: Arc<dyn Array> = Arc::new(UInt64Array::from(
        crate::spark_stable_sort::null_moves(&nulls),
    ));
    let indices = lexsort_to_indices(
        &[
            SortColumn {
                values: keys,
                options: Some(SortOptions::new(false, true)),
            },
            SortColumn {
                values: positions,
                options: None,
            },
        ],
        None,
    )?;
    Ok(vec![take_record_batch(&batch, &indices)?])
}

/// The final aggregate whose rows are the query's output (only projections,
/// filters, limits and coalesces above it) gets Spark's group order.
fn output_aggregate(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
    use datafusion::physical_plan::projection::ProjectionExec;
    let passes = plan.downcast_ref::<ProjectionExec>().is_some()
        || plan.downcast_ref::<FilterExec>().is_some()
        || plan.downcast_ref::<GlobalLimitExec>().is_some()
        || plan.downcast_ref::<LocalLimitExec>().is_some()
        || plan.downcast_ref::<CoalescePartitionsExec>().is_some()
        || plan.downcast_ref::<CoalesceBatchesExec>().is_some();
    if passes && plan.children().len() == 1 {
        let child = output_aggregate(Arc::clone(plan.children()[0]))?;
        return plan.with_new_children(vec![child]);
    }
    // A broadcast semi or anti join streams its right side in order.
    if let Some(join) = plan.downcast_ref::<datafusion::physical_plan::joins::HashJoinExec>() {
        use datafusion::common::JoinType;
        use datafusion::physical_plan::joins::PartitionMode;
        if join.mode == PartitionMode::CollectLeft
            && matches!(join.join_type, JoinType::RightSemi | JoinType::RightAnti)
        {
            let right = output_aggregate(Arc::clone(&join.right))?;
            let left = Arc::clone(&join.left);
            return Arc::clone(&plan).with_new_children(vec![left, right]);
        }
    }
    if let Some(sorted) = spark_window_order(&plan)? {
        return Ok(sorted);
    }
    let Some(aggregate) = plan.downcast_ref::<AggregateExec>() else {
        return Ok(plan);
    };
    let columns = aggregate.group_expr().expr().len();
    if columns == 0
        || !matches!(
            aggregate.mode(),
            AggregateMode::Final | AggregateMode::FinalPartitioned
        )
    {
        return Ok(plan);
    }
    if let Some(sorted) = range_key_order(&plan, aggregate)? {
        return Ok(sorted);
    }
    // Without aggregate functions Spark's final aggregate keeps groups with
    // no NULL key in its fast hash map and the others in the regular map,
    // emitted after.
    let null_keys_last = aggregate.aggr_expr().is_empty();
    let Some(input) = spark_ordered(aggregate.input(), (columns, null_keys_last)) else {
        return Ok(plan);
    };
    plan.with_new_children(vec![input])
}

/// The exchange under an output aggregate as an [`OrderedMergeExec`] in
/// Spark order; `None` when its maps are not Spark's (a shuffle below).
fn spark_ordered(
    plan: &Arc<dyn ExecutionPlan>,
    columns: (usize, bool),
) -> Option<Arc<dyn ExecutionPlan>> {
    if let Some(coalesce) = plan.downcast_ref::<CoalesceBatchesExec>() {
        let input = spark_ordered(coalesce.input(), columns)?;
        return Some(Arc::new(CoalesceBatchesExec::new(
            input,
            coalesce.target_batch_size(),
        )));
    }
    let leaf_maps = |partial: &Arc<dyn ExecutionPlan>| {
        let Some(aggregate) = partial.downcast_ref::<AggregateExec>() else {
            return false;
        };
        !aggregate
            .input()
            .exists(|p| {
                Ok(p.downcast_ref::<RepartitionExec>()
                    .is_some_and(|r| !matches!(r.partitioning(), Partitioning::RoundRobinBatch(_)))
                    || p.downcast_ref::<AggregateExec>().is_some()
                    || p.downcast_ref::<OrderedMergeExec>().is_some())
            })
            .unwrap_or(true)
    };
    if let Some(merge) = plan.downcast_ref::<OrderedMergeExec>() {
        if merge.spark_order.is_some() || !leaf_maps(&merge.input) {
            return None;
        }
        return Some(Arc::new(OrderedMergeExec::new(
            Arc::clone(&merge.input),
            merge.partitioning.clone(),
            merge.sort_key,
            Some(columns),
        )));
    }
    let (input, partitioning) = if let Some(r) = plan.downcast_ref::<RepartitionExec>() {
        if !matches!(r.partitioning(), Partitioning::Hash(..)) || r.preserve_order() {
            return None;
        }
        (r.input(), r.partitioning().clone())
    } else if let Some(c) = plan.downcast_ref::<CoalescePartitionsExec>() {
        (c.input(), Partitioning::UnknownPartitioning(1))
    } else {
        return None;
    };
    let input = ordered_partial(input, false).unwrap_or_else(|| Arc::clone(input));
    let input = if leaf_maps(&input) {
        input
    } else {
        // `count(DISTINCT x) GROUP BY k`: the partials read another final
        // aggregate, as in Spark; in Spark order it is one map here.
        let partial = input.downcast_ref::<AggregateExec>()?;
        if partial.mode() != &AggregateMode::Partial {
            return None;
        }
        let child = output_aggregate(Arc::clone(partial.input())).ok()?;
        let ordered = child
            .exists(|p| {
                Ok(p.downcast_ref::<OrderedMergeExec>()
                    .is_some_and(|m| m.spark_order.is_some()))
            })
            .unwrap_or(false);
        if !ordered {
            return None;
        }
        Arc::clone(&input).with_new_children(vec![child]).ok()?
    };
    Some(Arc::new(OrderedMergeExec::new(
        input,
        partitioning,
        None,
        Some(columns),
    )))
}

/// Spark's `HashAggregate` output order over one coalesced reduce
/// partition: each map's partials stably sorted by shuffle partition
/// (`pmod(murmur3(keys, 42), 200)`), maps one after another; the final
/// aggregate then emits groups first-seen, as `BytesToBytesMap` iterates.
fn spark_output_order(
    partitions: Vec<Vec<RecordBatch>>,
    columns: usize,
    null_keys_last: bool,
) -> Result<Vec<RecordBatch>> {
    use datafusion::arrow::array::UInt64Array;
    use datafusion::arrow::compute::{
        SortColumn, concat_batches, lexsort_to_indices, take_record_batch,
    };
    let mut maps = Vec::new();
    for batches in partitions {
        let Some(first) = batches.first() else {
            continue;
        };
        let batch = concat_batches(&first.schema(), &batches)?;
        let hashes = crate::spark_hash::hash_rows(&batch.columns()[..columns])?;
        let shuffle = hashes.iter().map(|&h| (h as i32).rem_euclid(200) as u64);
        let order = lexsort_to_indices(
            &[
                SortColumn {
                    values: Arc::new(UInt64Array::from_iter_values(shuffle)),
                    options: None,
                },
                SortColumn {
                    values: Arc::new(UInt64Array::from_iter_values(0..batch.num_rows() as u64)),
                    options: None,
                },
            ],
            None,
        )?;
        maps.push(take_record_batch(&batch, &order)?);
    }
    if null_keys_last {
        if let Some(first) = maps.first() {
            let batch = concat_batches(&first.schema(), &maps)?;
            let null_key = |row: usize| batch.columns()[..columns].iter().any(|c| c.is_null(row));
            let rows = 0..batch.num_rows();
            let order: UInt64Array = rows
                .clone()
                .filter(|&row| !null_key(row))
                .chain(rows.filter(|&row| null_key(row)))
                .map(|row| row as u64)
                .collect();
            return Ok(vec![take_record_batch(&batch, &order)?]);
        }
    }
    Ok(maps)
}

/// A partitioned window's output in Spark's order: AQE coalesces the small
/// shuffle into one reduce partition, whose sort orders every row by the
/// partition keys (NULLs first), then the window order. Ties keep window
/// order (the stable sort rule runs later).
// ponytail: past spark.sql.adaptive.advisoryPartitionSizeInBytes Spark
// keeps several sorted partitions; this sorts everything into one.
fn spark_window_order(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    use datafusion::arrow::compute::SortOptions;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
    let window_spec = |plan: &Arc<dyn ExecutionPlan>| {
        if let Some(window) = plan.downcast_ref::<BoundedWindowAggExec>() {
            Some((
                window.partition_keys(),
                window.window_expr().to_vec(),
                Arc::clone(window.input()),
            ))
        } else if let Some(window) = plan.downcast_ref::<WindowAggExec>() {
            Some((
                window.partition_keys(),
                window.window_expr().to_vec(),
                Arc::clone(window.input()),
            ))
        } else {
            None
        }
    };
    let Some((keys, exprs, mut input)) = window_spec(plan) else {
        return Ok(None);
    };
    if keys.is_empty() {
        return Ok(None);
    }
    let first = SortOptions {
        descending: false,
        nulls_first: true,
    };
    let mut ordering: Vec<PhysicalSortExpr> = keys
        .into_iter()
        .map(|key| PhysicalSortExpr::new(key, first))
        .collect();
    ordering.extend(exprs[0].order_by().iter().cloned());
    // Each window below sorted its single coalesced partition the same
    // way, and the exchanges above it keep that order: ties of a window
    // follow the window beneath (columns keep their indexes: a window only
    // appends its results).
    loop {
        if input.downcast_ref::<SortExec>().is_some()
            || input.downcast_ref::<RepartitionExec>().is_some()
            || input.downcast_ref::<CoalesceBatchesExec>().is_some()
            || input.downcast_ref::<CoalescePartitionsExec>().is_some()
            || input.name() == "CooperativeExec"
        {
            input = Arc::clone(input.children()[0]);
            continue;
        }
        let Some((keys, exprs, below)) = window_spec(&input) else {
            break;
        };
        ordering.extend(
            keys.into_iter()
                .map(|key| PhysicalSortExpr::new(key, first)),
        );
        ordering.extend(exprs[0].order_by().iter().cloned());
        input = below;
    }
    let Some(ordering) = LexOrdering::new(ordering) else {
        return Ok(None);
    };
    let input: Arc<dyn ExecutionPlan> = if plan.properties().partitioning.partition_count() > 1 {
        Arc::new(CoalescePartitionsExec::new(Arc::clone(plan)))
    } else {
        Arc::clone(plan)
    };
    Ok(Some(Arc::new(SortExec::new(ordering, input))))
}

/// Grouped by a `range`'s `id`, Spark needs no exchange (its range
/// partitioning clusters the keys) and each task emits its groups in input
/// order, so the output follows the range.
fn range_key_order(
    plan: &Arc<dyn ExecutionPlan>,
    aggregate: &AggregateExec,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    use datafusion::arrow::compute::SortOptions;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::sorts::sort::SortExec;
    if !aggregate.group_expr().is_single() {
        return Ok(None);
    }
    // The partial aggregate's grouping columns, over its input.
    let mut partial = Arc::clone(aggregate.input());
    loop {
        if let Some(coalesce) = partial.downcast_ref::<CoalesceBatchesExec>() {
            partial = Arc::clone(coalesce.input());
        } else if let Some(exchange) = partial.downcast_ref::<RepartitionExec>() {
            partial = Arc::clone(exchange.input());
        } else {
            break;
        }
    }
    let Some(partial) = partial.downcast_ref::<AggregateExec>() else {
        return Ok(None);
    };
    if partial.mode() != &AggregateMode::Partial {
        return Ok(None);
    }
    let found = partial
        .group_expr()
        .expr()
        .iter()
        .enumerate()
        .find_map(|(index, (expr, _))| {
            let column = expr.downcast_ref::<Column>()?;
            range_id(partial.input(), column.index()).map(|ascending| (index, ascending))
        });
    let Some((index, ascending)) = found else {
        return Ok(None);
    };
    let name = aggregate.schema().field(index).name().clone();
    let Some(ordering) = LexOrdering::new([PhysicalSortExpr::new(
        Arc::new(Column::new(&name, index)),
        SortOptions {
            descending: !ascending,
            nulls_first: true,
        },
    )]) else {
        return Ok(None);
    };
    let input: Arc<dyn ExecutionPlan> = if plan.properties().partitioning.partition_count() > 1 {
        Arc::new(CoalescePartitionsExec::new(Arc::clone(plan)))
    } else {
        Arc::clone(plan)
    };
    Ok(Some(Arc::new(SortExec::new(ordering, input))))
}

/// Whether column `index` of `plan` is a `range`'s `id`, unchanged and
/// still unique: `Some(ascending)` with the range's direction.
fn range_id(plan: &Arc<dyn ExecutionPlan>, index: usize) -> Option<bool> {
    use datafusion::common::JoinType;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::joins::HashJoinExec;
    use datafusion::physical_plan::projection::ProjectionExec;
    if let Some(range) = plan.downcast_ref::<crate::spark_range::SparkRangeExec>() {
        return (range.with_id && index == 0).then_some(range.range.step > 0);
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let column = projection
            .expr()
            .get(index)?
            .expr
            .downcast_ref::<Column>()?;
        return range_id(projection.input(), column.index());
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        let index = match filter.projection() {
            Some(p) => *p.get(index)?,
            None => index,
        };
        return range_id(filter.input(), index);
    }
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        let index = match &join.projection {
            Some(p) => *p.get(index)?,
            None => index,
        };
        return match join.join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => range_id(&join.left, index),
            JoinType::RightSemi | JoinType::RightAnti => range_id(&join.right, index),
            _ => None,
        };
    }
    let passes = plan.downcast_ref::<CoalesceBatchesExec>().is_some()
        || plan.downcast_ref::<RepartitionExec>().is_some()
        || plan.name() == "CooperativeExec";
    match plan.children()[..] {
        [child] if passes => range_id(child, index),
        _ => None,
    }
}
