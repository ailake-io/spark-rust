//! Spark broadcasts the smaller side of an equi-join when its estimated
//! size is under `spark.sql.autoBroadcastJoinThreshold` (10 MB) and streams
//! the other side, so the output keeps the streamed side's order (and a
//! streamed row's matches come newest first, as Spark's hashed relations
//! chain them). [`SparkBroadcastJoinRule`] turns such hash joins into
//! `CollectLeft` joins that build the side Spark broadcasts and probe the
//! other side's partitions in place.
//!
//! Sizes follow Spark's statistics without CBO: `range` is 8 bytes a row, a
//! local relation `(8 + Σ defaultSize)` a row, a projection scales its
//! child by the row sizes, a filter keeps it, a join multiplies its sides.

#![allow(deprecated)]

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{JoinType, Result};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::Partitioning;
use datafusion::physical_plan::coalesce_batches::CoalesceBatchesExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PartitionMode,
};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;

/// `spark.sql.autoBroadcastJoinThreshold`'s default.
const BROADCAST_BYTES: u128 = 10 * 1024 * 1024;

/// Rows of a nested loop's broadcast side kept in one batch.
const BUILD_ROWS: usize = 1 << 17;

#[derive(Debug, Default)]
pub(crate) struct SparkBroadcastJoinRule;

impl PhysicalOptimizerRule for SparkBroadcastJoinRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let joined = if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
                broadcast(join)?
            } else if let Some(join) = plan.downcast_ref::<CrossJoinExec>() {
                nested_loop(join.left(), join.right(), None, None)?
            } else if let Some(join) = plan.downcast_ref::<NestedLoopJoinExec>() {
                if *join.join_type() != JoinType::Inner {
                    return Ok(Transformed::no(plan));
                }
                nested_loop(
                    join.left(),
                    join.right(),
                    join.filter(),
                    join.projection().as_deref(),
                )?
            } else {
                None
            };
            Ok(joined.map_or(Transformed::no(plan), Transformed::yes))
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &str {
        "spark_broadcast_join"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The join building the side Spark broadcasts, or `None` when Spark would
/// shuffle both sides (or the join is not one Spark broadcasts).
fn broadcast(join: &HashJoinExec) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if join.null_aware {
        return Ok(None);
    }
    let small = |plan: &Arc<dyn ExecutionPlan>| spark_size(plan).filter(|&s| s <= BROADCAST_BYTES);
    let (left, right) = (small(&join.left), small(&join.right));
    // Which side Spark builds, in this join's terms (`true`: the left).
    let build_left = match join.join_type {
        JoinType::Inner => match (left, right) {
            (Some(l), Some(r)) => r > l,
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => return Ok(None),
        },
        JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti if right.is_some() => false,
        JoinType::Right | JoinType::RightSemi | JoinType::RightAnti if left.is_some() => true,
        JoinType::Full => return merge_ordered(join),
        _ => return Ok(None),
    };
    let (l_width, r_width) = (
        join.left.schema().fields().len(),
        join.right.schema().fields().len(),
    );
    // The original output columns as (from the left?, index).
    let columns: Vec<(bool, usize)> = match join.join_type {
        JoinType::LeftSemi | JoinType::LeftAnti => (0..l_width).map(|i| (true, i)).collect(),
        JoinType::RightSemi | JoinType::RightAnti => (0..r_width).map(|i| (false, i)).collect(),
        _ => (0..l_width)
            .map(|i| (true, i))
            .chain((0..r_width).map(|i| (false, i)))
            .collect(),
    };
    let (build, probe, on, filter, join_type) = if build_left {
        (
            &join.left,
            &join.right,
            join.on.clone(),
            join.filter.clone(),
            join.join_type,
        )
    } else {
        (
            &join.right,
            &join.left,
            join.on
                .iter()
                .map(|(l, r)| (Arc::clone(r), Arc::clone(l)))
                .collect(),
            join.filter.as_ref().map(|f| f.swap()),
            join.join_type.swap(),
        )
    };
    let build_width = build.schema().fields().len();
    let build_in_output = matches!(join_type, JoinType::Inner | JoinType::Right);
    let mapped: Vec<usize> = columns
        .into_iter()
        .map(|(from_left, index)| {
            if from_left == build_left {
                index
            } else if build_in_output {
                build_width + index
            } else {
                index
            }
        })
        .collect();
    let projection = match &join.projection {
        Some(p) => p.iter().map(|&k| mapped[k]).collect(),
        None => mapped,
    };
    let mut probe = place(probe)?;
    // An ordered probe side makes a right join emit unmatched rows in place.
    if join_type == JoinType::Right {
        probe = crate::spark_stable_sort::with_position(probe);
    }
    let fresh = HashJoinExec::try_new(
        in_one(place(build)?, true)?,
        probe,
        on,
        filter,
        &join_type,
        Some(projection),
        PartitionMode::CollectLeft,
        join.null_equality,
        false,
    )?;
    let joined: Arc<dyn ExecutionPlan> = Arc::new(fresh);
    // A parent may need the one partition the original join had.
    if join.properties().partitioning.partition_count() == 1
        && joined.properties().partitioning.partition_count() > 1
    {
        return in_one(joined, false).map(Some);
    }
    Ok(Some(joined))
}

/// An inner nested loop join as Spark's `BroadcastNestedLoopJoin`: for
/// each streamed row, the broadcast rows in order. DataFusion's loop runs
/// the buffered left side per right batch, so the streamed side goes left
/// and the broadcast side right, in one batch.
// ponytail: only when both sides are small (the streamed side is buffered),
// and a broadcast side past BUILD_ROWS interleaves per batch.
fn nested_loop(
    left: &Arc<dyn ExecutionPlan>,
    right: &Arc<dyn ExecutionPlan>,
    filter: Option<&JoinFilter>,
    projection: Option<&[usize]>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let small = |plan: &Arc<dyn ExecutionPlan>| spark_size(plan).filter(|&s| s <= BROADCAST_BYTES);
    let (Some(l), Some(r)) = (small(left), small(right)) else {
        return Ok(None);
    };
    let (l_width, r_width) = (left.schema().fields().len(), right.schema().fields().len());
    // Spark broadcasts the right side unless the left is smaller.
    let stream_left = r <= l;
    let (stream, build, filter, mapped): (_, _, _, Vec<usize>) = if stream_left {
        (
            left,
            right,
            filter.cloned(),
            (0..l_width + r_width).collect(),
        )
    } else {
        (
            right,
            left,
            filter.map(|f| f.swap()),
            (0..l_width)
                .map(|i| r_width + i)
                .chain(0..r_width)
                .collect(),
        )
    };
    let projection = match projection {
        Some(p) => p.iter().map(|&k| mapped[k]).collect(),
        None => mapped,
    };
    let build = Arc::new(CoalesceBatchesExec::new(
        in_one(Arc::clone(build), false)?,
        BUILD_ROWS,
    ));
    Ok(Some(Arc::new(NestedLoopJoinExec::try_new(
        in_one(Arc::clone(stream), false)?,
        build,
        filter,
        &JoinType::Inner,
        Some(projection),
    )?)))
}

/// A full outer join as Spark's `SortMergeJoin` over one coalesced
/// partition: rows by key, the left one or else the right one, NULLs first.
fn merge_ordered(join: &HashJoinExec) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    use datafusion::arrow::compute::SortOptions;
    use datafusion::physical_expr::expressions::{CaseExpr, Column, IsNullExpr};
    use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
    use datafusion::physical_plan::sorts::sort::SortExec;
    let l_width = join.left.schema().fields().len();
    let mut keys = Vec::new();
    for (l, r) in &join.on {
        let (Some(l), Some(r)) = (l.downcast_ref::<Column>(), r.downcast_ref::<Column>()) else {
            return Ok(None);
        };
        let l: Arc<dyn PhysicalExpr> = Arc::new(l.clone());
        let r: Arc<dyn PhysicalExpr> = Arc::new(Column::new(r.name(), l_width + r.index()));
        let key = CaseExpr::try_new(
            None,
            vec![(Arc::new(IsNullExpr::new(Arc::clone(&l))) as _, r)],
            Some(l),
        )?;
        keys.push(PhysicalSortExpr::new(
            Arc::new(key),
            SortOptions {
                descending: false,
                nulls_first: true,
            },
        ));
    }
    let Some(ordering) = LexOrdering::new(keys) else {
        return Ok(None);
    };
    let joined: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
        Arc::clone(&join.left),
        Arc::clone(&join.right),
        join.on.clone(),
        join.filter.clone(),
        &JoinType::Full,
        None,
        join.mode,
        join.null_equality,
        false,
    )?);
    let joined: Arc<dyn ExecutionPlan> = if joined.properties().partitioning.partition_count() > 1 {
        Arc::new(CoalescePartitionsExec::new(joined))
    } else {
        joined
    };
    let sorted: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(ordering, joined));
    let schema = sorted.schema();
    let columns: Vec<usize> = match &join.projection {
        Some(p) => p.to_vec(),
        None => (0..schema.fields().len()).collect(),
    };
    let columns = columns
        .into_iter()
        .map(|i| {
            let name = schema.field(i).name().clone();
            (
                Arc::new(Column::new(&name, i)) as Arc<dyn PhysicalExpr>,
                name,
            )
        })
        .collect::<Vec<_>>();
    Ok(Some(Arc::new(ProjectionExec::try_new(columns, sorted)?)))
}

/// `plan` without a `CoalescePartitionsExec` below its row-wise operators.
fn uncoalesced(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    if let Some(coalesce) = plan.downcast_ref::<CoalescePartitionsExec>() {
        return Ok(Arc::clone(coalesce.input()));
    }
    let row_wise = plan.downcast_ref::<ProjectionExec>().is_some()
        || plan.downcast_ref::<FilterExec>().is_some()
        || plan.downcast_ref::<CoalesceBatchesExec>().is_some();
    match plan.children()[..] {
        [child] if row_wise => {
            let child = uncoalesced(Arc::clone(child))?;
            plan.with_new_children(vec![child])
        }
        _ => Ok(plan),
    }
}

/// A join input without its hash exchange or coalesce.
fn place(plan: &Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let mut input = Arc::clone(plan);
    if let Some(coalesce) = input.downcast_ref::<CoalesceBatchesExec>() {
        input = Arc::clone(coalesce.input());
    }
    if let Some(exchange) = input.downcast_ref::<RepartitionExec>() {
        if matches!(exchange.partitioning(), Partitioning::Hash(..)) {
            input = Arc::clone(exchange.input());
        }
    }
    // A coalesce would deal the probe side's rows out as they come.
    uncoalesced(input)
}

/// `input` in one partition, its partitions one after another (`reverse`:
/// rows last to first, as a hash join's build side emits a key's matches
/// in build order and Spark's hashed relations newest first).
fn in_one(input: Arc<dyn ExecutionPlan>, reverse: bool) -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::arrow::compute::SortOptions;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
    use datafusion::physical_plan::sorts::sort::SortExec;
    // Number the rows before any coalesce, which deals them out as they come.
    let input = uncoalesced(input)?;
    let schema = input.schema();
    let width = schema.fields().len();
    let mut positioned = crate::spark_stable_sort::with_position(input);
    if positioned.properties().partitioning.partition_count() > 1 {
        positioned = Arc::new(CoalescePartitionsExec::new(positioned));
    }
    let position = positioned.schema().field(width).name().clone();
    let ordering = LexOrdering::new([PhysicalSortExpr::new(
        Arc::new(Column::new(&position, width)),
        SortOptions {
            descending: reverse,
            nulls_first: false,
        },
    )])
    .expect("one key");
    let sorted = Arc::new(SortExec::new(ordering, positioned));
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
    Ok(Arc::new(ProjectionExec::try_new(columns, sorted)?))
}

/// Spark's `sizeInBytes` estimate of the plan's logical counterpart.
fn spark_size(plan: &Arc<dyn ExecutionPlan>) -> Option<u128> {
    if let Some(range) = plan.downcast_ref::<crate::spark_range::SparkRangeExec>() {
        return Some(8 * u128::from(range.range.count()));
    }
    if let Some(scan) = plan.downcast_ref::<DataSourceExec>() {
        if let Some(files) = scan.data_source().downcast_ref::<FileScanConfig>() {
            // A file relation is its files' total size; the pruned columns
            // scale it like the projection Spark keeps above the relation.
            let mut seen = std::collections::HashSet::new();
            let bytes: u128 = files
                .file_groups
                .iter()
                .flat_map(|group| group.files())
                .filter(|file| seen.insert(file.object_meta.location.clone()))
                .map(|file| u128::from(file.object_meta.size))
                .sum();
            let size = bytes * row_size(&plan.schema())
                / row_size(files.file_source().table_schema().table_schema());
            return Some(size.max(1));
        }
        let memory = scan.data_source().downcast_ref::<MemorySourceConfig>()?;
        let rows: usize = memory
            .partitions()
            .iter()
            .flatten()
            .map(|b| b.num_rows())
            .sum();
        return Some(rows as u128 * row_size(&plan.schema()));
    }
    if plan.downcast_ref::<CrossJoinExec>().is_some()
        || plan.downcast_ref::<NestedLoopJoinExec>().is_some()
    {
        let [left, right] = plan.children()[..] else {
            return None;
        };
        return spark_size(left)?.checked_mul(spark_size(right)?);
    }
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        let (left, right) = (spark_size(&join.left)?, spark_size(&join.right)?);
        return Some(match join.join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => left,
            JoinType::RightSemi | JoinType::RightAnti => right,
            _ => left.saturating_mul(right),
        });
    }
    let passes = plan.downcast_ref::<ProjectionExec>().is_some()
        || plan.downcast_ref::<FilterExec>().is_some()
        || plan.downcast_ref::<CoalesceBatchesExec>().is_some()
        || plan.downcast_ref::<CoalescePartitionsExec>().is_some()
        || plan.downcast_ref::<RepartitionExec>().is_some()
        || plan.name() == "CooperativeExec";
    let [child] = plan.children()[..] else {
        return None;
    };
    if !passes {
        return None;
    }
    let size = spark_size(child)? * row_size(&plan.schema()) / row_size(&child.schema());
    Some(size.max(1))
}

/// `EstimationUtils.getSizePerRow`: 8 plus each column's `defaultSize`.
fn row_size(schema: &Schema) -> u128 {
    8 + schema
        .fields()
        .iter()
        .map(|f| default_size(f.data_type()))
        .sum::<u128>()
}

/// Spark's `DataType.defaultSize`.
fn default_size(data_type: &DataType) -> u128 {
    match data_type {
        DataType::Null | DataType::Boolean | DataType::Int8 | DataType::UInt8 => 1,
        DataType::Int16 | DataType::UInt16 => 2,
        DataType::Int32 | DataType::UInt32 | DataType::Float32 | DataType::Date32 => 4,
        DataType::Decimal128(precision, _) if *precision <= 18 => 8,
        DataType::Decimal128(..) | DataType::Decimal256(..) => 16,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => 20,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => 100,
        DataType::Interval(_) => 16,
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            default_size(f.data_type())
        }
        DataType::Map(f, _) => default_size(f.data_type()),
        DataType::Struct(fields) => fields.iter().map(|f| default_size(f.data_type())).sum(),
        DataType::Dictionary(_, value) => default_size(value),
        _ => 8,
    }
}
