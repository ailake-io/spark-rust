//! Spark sorts keep the input order of equal keys: a sort task reads its
//! shuffle blocks in map-partition order and sorts them with a stable sort.
//! Arrow's sort is unstable, so `ORDER BY k` (and window sorts) scrambled
//! ties. [`SparkStableSortRule`] gives every unlimited `SortExec` a last key,
//! the row's (partition, position), and drops it again above the sort.
//!
//! With one sort key that Spark sorts by its radix prefix (integral, date,
//! timestamp, float, decimal up to 18 digits), Spark's
//! `UnsafeInMemorySorter` stores each NULL key at the front by moving the
//! first non-NULL record to the end of its buffer, which permutes the ties.
//! [`PositionExec`] replays those moves for a single-partition input that
//! fits in one sort task.

use std::fmt;
use std::sync::Arc;

use datafusion::arrow::array::{Array, RecordBatch, UInt64Array};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::DFSchemaRef;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::logical_plan::Extension;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{
    Expr, LogicalPlan, SortExpr, UserDefinedLogicalNode, UserDefinedLogicalNodeCore,
};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::physical_expr::OrderingRequirements;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::Distribution;
use datafusion::physical_plan::Partitioning;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use futures::StreamExt;

const POSITION: &str = "__spark_sort_position";

/// Rows replayed through Spark's NULL moves; a larger input is several
/// Spark sort tasks, whose split this does not model.
const SWAP_ROWS: usize = 1 << 20;

#[derive(Debug, Default)]
pub(crate) struct SparkStableSortRule;

/// Key types Spark's sort orders by the radix prefix alone.
pub(crate) fn radix_key(data_type: &DataType) -> bool {
    match data_type {
        DataType::Decimal128(precision, _) => *precision <= 18,
        t => {
            t.is_integer()
                || t.is_floating()
                || matches!(
                    t,
                    DataType::Boolean
                        | DataType::Date32
                        | DataType::Date64
                        | DataType::Timestamp(..)
                )
        }
    }
}

impl PhysicalOptimizerRule for SparkStableSortRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            if let Some(merge) = plan.downcast_ref::<SortPreservingMergeExec>() {
                return Ok(
                    merge_by_position(merge)?.map_or(Transformed::no(plan), Transformed::yes)
                );
            }
            if let Some(repartition) = plan.downcast_ref::<RepartitionExec>() {
                // A round robin would deal a kept order out across partitions.
                if matches!(repartition.partitioning(), Partitioning::RoundRobinBatch(_))
                    && reads_kept_order(repartition.input())
                {
                    return Ok(Transformed::yes(Arc::clone(repartition.input())));
                }
                return Ok(Transformed::no(plan));
            }
            let Some(sort) = plan.downcast_ref::<SortExec>() else {
                return Ok(Transformed::no(plan));
            };
            if sort.fetch().is_some() || positioned(sort.input()) {
                return Ok(Transformed::no(plan));
            }
            let input = Arc::clone(sort.input());
            let schema = input.schema();
            let swap = input.properties().partitioning.partition_count() == 1;
            let keys: Vec<PhysicalSortExpr> = sort.expr().iter().cloned().collect();
            let swap = swap
                && matches!(keys.as_slice(), [key]
                    if key.expr.nullable(&schema).unwrap_or(true)
                        && key.expr.data_type(&schema).is_ok_and(|t| radix_key(&t)));
            Ok(Transformed::yes(stable_sort(
                input,
                keys,
                sort.preserve_partitioning(),
                swap,
            )?))
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &str {
        "spark_stable_sort"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// `input` sorted by `keys`, ties in input order. With `swap`, the single
/// key's NULLs move records like Spark's `UnsafeInMemorySorter` (per
/// partition, as each Spark sort task does).
pub(crate) fn stable_sort(
    input: Arc<dyn ExecutionPlan>,
    mut keys: Vec<PhysicalSortExpr>,
    preserve_partitioning: bool,
    swap: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = input.schema();
    let width = schema.fields().len();
    let swap_key = swap.then(|| Arc::clone(&keys[0].expr));
    // Behind a hash exchange the position is the map-side one, as Spark's
    // sort task reads its shuffle blocks in map order.
    let positioned: Arc<dyn ExecutionPlan> = match input.downcast_ref::<RepartitionExec>() {
        Some(exchange)
            if swap_key.is_none()
                && matches!(exchange.partitioning(), Partitioning::Hash(..))
                && !exchange.preserve_order() =>
        {
            let maps: Arc<dyn ExecutionPlan> =
                Arc::new(PositionExec::new(Arc::clone(exchange.input()), None));
            #[allow(deprecated)]
            {
                Arc::clone(&input).with_new_children(vec![maps])?
            }
        }
        _ => Arc::new(PositionExec::new(input, swap_key)),
    };
    keys.push(PhysicalSortExpr::new(
        Arc::new(Column::new(POSITION, width)),
        SortOptions::default(),
    ));
    let ordering = LexOrdering::new(keys)
        .ok_or_else(|| DataFusionError::Internal("stable sort without keys".into()))?;
    let sorted =
        SortExec::new(ordering, positioned).with_preserve_partitioning(preserve_partitioning);
    let columns = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            (
                Arc::new(Column::new(field.name(), index)) as Arc<dyn PhysicalExpr>,
                field.name().clone(),
            )
        })
        .collect::<Vec<_>>();
    Ok(Arc::new(ProjectionExec::try_new(
        columns,
        Arc::new(sorted),
    )?))
}

/// A [`PositionExec`], directly or behind the exchange it numbers.
fn positioned(plan: &Arc<dyn ExecutionPlan>) -> bool {
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    let input = plan
        .downcast_ref::<RepartitionExec>()
        .map(|exchange| exchange.input())
        .or_else(|| {
            plan.downcast_ref::<CoalescePartitionsExec>()
                .map(|coalesce| coalesce.input())
        })
        .unwrap_or(plan);
    input.downcast_ref::<PositionExec>().is_some()
}

/// `input` plus its rows' positions (`partition << 40 | row`, ascending in
/// each partition) as the last column.
pub(crate) fn with_position(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    Arc::new(PositionExec::new(input, None))
}

fn reads_kept_order(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if plan.downcast_ref::<KeepOrderExec>().is_some() {
        return true;
    }
    plan.downcast_ref::<ProjectionExec>()
        .is_some_and(|projection| reads_kept_order(projection.input()))
}

/// `SortPreservingMergeExec` over a positioned sort merges by the position
/// too, so ties across partitions come in partition order like Spark's.
fn merge_by_position(merge: &SortPreservingMergeExec) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(projection) = merge.input().downcast_ref::<ProjectionExec>() else {
        return Ok(None);
    };
    let Some(sort) = projection.input().downcast_ref::<SortExec>() else {
        return Ok(None);
    };
    if !positioned(sort.input()) {
        return Ok(None);
    }
    let merged = SortPreservingMergeExec::new(sort.expr().clone(), Arc::clone(projection.input()))
        .with_fetch(merge.fetch());
    Ok(Some(Arc::new(ProjectionExec::try_new(
        projection.expr().to_vec(),
        Arc::new(merged),
    )?)))
}

/// The input plus each row's position: `partition << 40 | row`.
#[derive(Debug)]
pub(crate) struct PositionExec {
    input: Arc<dyn ExecutionPlan>,
    /// The sort key whose NULLs Spark's sorter moves to the front.
    swap_key: Option<Arc<dyn PhysicalExpr>>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl PositionExec {
    fn new(input: Arc<dyn ExecutionPlan>, swap_key: Option<Arc<dyn PhysicalExpr>>) -> Self {
        let mut fields = input.schema().fields().iter().cloned().collect::<Vec<_>>();
        fields.push(Arc::new(Field::new(POSITION, DataType::UInt64, false)));
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            input.schema().metadata().clone(),
        ));
        // Without NULL moves the position ascends in each partition.
        let ordering = swap_key.is_none().then(|| {
            vec![PhysicalSortExpr::new(
                Arc::new(Column::new(POSITION, schema.fields().len() - 1)),
                SortOptions::default(),
            )]
        });
        let properties = Arc::new(PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new_with_orderings(
                Arc::clone(&schema),
                ordering,
            ),
            input.properties().partitioning.clone(),
            input.properties().emission_type,
            input.properties().boundedness,
        ));
        Self {
            input,
            swap_key,
            schema,
            properties,
        }
    }
}

impl DisplayAs for PositionExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "SparkSortPositionExec: null_moves={}",
            self.swap_key.is_some()
        )
    }
}

fn with_positions(
    schema: &SchemaRef,
    batch: &RecordBatch,
    positions: UInt64Array,
) -> Result<RecordBatch> {
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(positions));
    Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
}

/// Final buffer slot of each record after Spark's NULL-prefix inserts.
pub(crate) fn null_moves(nulls: &[bool]) -> Vec<u64> {
    let mut slots: Vec<usize> = Vec::with_capacity(nulls.len());
    let mut boundary = 0;
    for (record, &null) in nulls.iter().enumerate() {
        if null {
            // The first non-NULL record moves to the end; the NULL takes its slot.
            slots.push(record);
            let last = slots.len() - 1;
            slots.swap(boundary, last);
            boundary += 1;
        } else {
            slots.push(record);
        }
    }
    let mut position = vec![0; nulls.len()];
    for (slot, record) in slots.into_iter().enumerate() {
        position[record] = slot as u64;
    }
    position
}

impl ExecutionPlan for PositionExec {
    fn name(&self) -> &str {
        "SparkSortPositionExec"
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
            (Some(input), true) => Ok(Arc::new(Self::new(input, self.swap_key.clone()))),
            _ => Err(DataFusionError::Internal(
                "SparkSortPositionExec takes one child".into(),
            )),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        let schema = Arc::clone(&self.schema);
        let base = (partition as u64) << 40;
        let Some(key) = self.swap_key.clone() else {
            let out_schema = Arc::clone(&schema);
            let stream = input.scan(base, move |next, batch| {
                let result = batch.and_then(|batch| {
                    let rows = batch.num_rows() as u64;
                    let positions = UInt64Array::from_iter_values(*next..*next + rows);
                    *next += rows;
                    with_positions(&out_schema, &batch, positions)
                });
                futures::future::ready(Some(result))
            });
            return Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)));
        };
        let out_schema = Arc::clone(&schema);
        let stream = futures::stream::once(async move {
            let mut input = input;
            let mut batches = Vec::new();
            let mut rows = 0;
            while rows <= SWAP_ROWS {
                match input.next().await {
                    Some(batch) => {
                        let batch = batch?;
                        rows += batch.num_rows();
                        batches.push(batch);
                    }
                    None => break,
                }
            }
            let positions: Vec<u64> = if rows <= SWAP_ROWS {
                let mut nulls = Vec::with_capacity(rows);
                for batch in &batches {
                    let values = key.evaluate(batch)?.into_array(batch.num_rows())?;
                    nulls.extend((0..values.len()).map(|row| values.is_null(row)));
                }
                null_moves(&nulls)
            } else {
                (0..rows as u64).collect()
            };
            let mut offset = 0;
            let mut out = Vec::with_capacity(batches.len());
            for batch in &batches {
                let count = batch.num_rows();
                let slice = UInt64Array::from(positions[offset..offset + count].to_vec());
                offset += count;
                out.push(with_positions(&out_schema, batch, slice));
            }
            let mut next = rows as u64;
            let rest_schema = Arc::clone(&out_schema);
            let rest = input.map(move |batch| {
                batch.and_then(|batch| {
                    let count = batch.num_rows() as u64;
                    let positions = UInt64Array::from_iter_values(next..next + count);
                    next += count;
                    with_positions(&rest_schema, &batch, positions)
                })
            });
            Ok::<_, DataFusionError>(futures::stream::iter(out).chain(rest))
        })
        .map(|result| match result {
            Ok(stream) => stream.left_stream(),
            Err(error) => futures::stream::once(async { Err(error) }).right_stream(),
        })
        .flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

/// Spark keeps a `Sort` below an order-sensitive aggregate (`first`,
/// `collect_list`, ...): their result follows it. DataFusion's
/// `EnforceSorting` drops a sort no parent requires, so this rule turns
/// such a sort into [`KeptSort`], planned with a parent that requires it.
#[derive(Debug, Default)]
pub(crate) struct KeepSortUnderAggregateRule;

fn keep_sort(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    match plan {
        LogicalPlan::Sort(sort) if sort.fetch.is_none() => {
            Ok(Transformed::yes(LogicalPlan::Extension(Extension {
                node: Arc::new(KeptSort {
                    input: Arc::unwrap_or_clone(sort.input),
                    order: sort.expr,
                }),
            })))
        }
        LogicalPlan::Projection(_) | LogicalPlan::Filter(_) | LogicalPlan::SubqueryAlias(_) => {
            plan.map_children(keep_sort)
        }
        other => Ok(Transformed::no(other)),
    }
}

impl OptimizerRule for KeepSortUnderAggregateRule {
    fn name(&self) -> &str {
        "keep_sort_under_aggregate"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Aggregate(aggregate) = &plan else {
            return Ok(Transformed::no(plan));
        };
        let sensitive = aggregate.aggr_expr.iter().any(|expr| {
            expr.exists(|expr| {
                Ok(matches!(expr, Expr::AggregateFunction(function)
                    if crate::spark_ordered_merge::ORDER_SENSITIVE
                        .contains(&function.func.name().to_ascii_lowercase().as_str())))
            })
            .unwrap_or(false)
        });
        if !sensitive {
            return Ok(Transformed::no(plan));
        }
        plan.map_children(keep_sort)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct KeptSort {
    input: LogicalPlan,
    order: Vec<SortExpr>,
}

/// If `extension` is a `KeptSort` logical node, return its sort order.
pub fn kept_sort_order(extension: &Extension) -> Option<&[SortExpr]> {
    extension
        .node
        .as_any()
        .downcast_ref::<KeptSort>()
        .map(|n| n.order.as_slice())
}

/// Construct a `KeptSort` logical extension node (for cluster codecs).
pub fn make_kept_sort_extension(input: LogicalPlan, order: Vec<SortExpr>) -> Extension {
    Extension {
        node: Arc::new(KeptSort { input, order }),
    }
}

impl UserDefinedLogicalNodeCore for KeptSort {
    fn name(&self) -> &str {
        "KeptSort"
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
        write!(f, "KeptSort: {:?}", self.order)
    }

    fn with_exprs_and_inputs(
        &self,
        expressions: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        let (Some(input), true) = (inputs.pop(), inputs.is_empty()) else {
            return Err(DataFusionError::Plan("KeptSort takes one input".into()));
        };
        let order = self
            .order
            .iter()
            .zip(expressions)
            .map(|(sort, expr)| SortExpr {
                expr,
                ..sort.clone()
            })
            .collect();
        Ok(Self { input, order })
    }
}

pub(crate) struct KeptSortPlanner;

#[async_trait::async_trait]
impl ExtensionPlanner for KeptSortPlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(node) = node.as_any().downcast_ref::<KeptSort>() else {
            return Ok(None);
        };
        let ([input], [logical]) = (physical_inputs, logical_inputs) else {
            return Err(DataFusionError::Plan("KeptSort takes one input".into()));
        };
        let mut keys = Vec::with_capacity(node.order.len());
        for sort in &node.order {
            let expr = planner.create_physical_expr(
                &sort.expr,
                logical.schema().as_ref(),
                session,
                planning_ctx,
            )?;
            keys.push(PhysicalSortExpr::new(
                expr,
                SortOptions::new(!sort.asc, sort.nulls_first),
            ));
        }
        let Some(ordering) = LexOrdering::new(keys) else {
            return Ok(Some(Arc::clone(input)));
        };
        let sort = Arc::new(SortExec::new(ordering.clone(), Arc::clone(input)));
        Ok(Some(Arc::new(KeepOrderExec::new(sort, ordering))))
    }
}

/// Passes its input through, requiring it sorted in one partition.
#[derive(Debug)]
pub(crate) struct KeepOrderExec {
    input: Arc<dyn ExecutionPlan>,
    ordering: LexOrdering,
    properties: Arc<PlanProperties>,
}

impl KeepOrderExec {
    fn new(input: Arc<dyn ExecutionPlan>, ordering: LexOrdering) -> Self {
        let properties = Arc::new(input.properties().as_ref().clone());
        Self {
            input,
            ordering,
            properties,
        }
    }
}

impl DisplayAs for KeepOrderExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "KeepOrderExec: [{}]", self.ordering)
    }
}

impl ExecutionPlan for KeepOrderExec {
    fn name(&self) -> &str {
        "KeepOrderExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![Some(OrderingRequirements::from(self.ordering.clone()))]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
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
            (Some(input), true) => Ok(Arc::new(Self::new(input, self.ordering.clone()))),
            _ => Err(DataFusionError::Internal(
                "KeepOrderExec takes one child".into(),
            )),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }
}

#[cfg(test)]
mod tests {
    use super::null_moves;

    #[test]
    fn null_keys_move_the_first_record_like_spark() {
        // (1,a) (1,c) (NULL,d) (1,f): Spark sorts `d, c, a, f`.
        assert_eq!(null_moves(&[false, false, true, false]), vec![2, 1, 0, 3]);
        // No NULLs: input order.
        assert_eq!(null_moves(&[false, false]), vec![0, 1]);
    }
}
