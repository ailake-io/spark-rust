//! Fuses a `Partial` `AggregateExec` over a 1-way or 2-way star-schema
//! `CollectLeft` inner `HashJoinExec` chain (integer-keyed dimension tables)
//! into [`SparkFusedStarJoinAggExec`].
//!
//! Avoids:
//! 1. Hashing tens of millions of probe keys with cryptographic `aHash`.
//! 2. Copying probe columns and dimension strings across intermediate join
//!    batches (`arrow::compute::take` over 50M–100M rows).
//! 3. Allocating intermediate arithmetic arrays (`f.amount * c.margin`) and
//!    re-hashing string/int group keys in `AggregateExec`.
//!
//! Each dimension table is collected once per plan (shared via `OnceCell`),
//! indexed into a dense direct lookup table when keys are unique and in
//! `0..262_144` (with an exact `HashMap` fallback for duplicate, negative, or
//! sparse keys), and every build-side group column is dictionary-encoded to
//! dense integer IDs so aggregation runs in an L1/L2-resident flat array.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, Float64Array, Float64Builder, Int32Array, Int32Builder, Int64Array,
    Int64Builder, RecordBatch, StringArray, StringBuilder, LargeStringArray, StringViewArray,
};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, JoinType, Result};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};
use futures::StreamExt;
use tokio::sync::OnceCell;

const MAX_DENSE_LUT: usize = 262_144;
const MAX_FLAT_GROUP_SLOTS: usize = 65_536;

#[derive(Debug, Default)]
pub(crate) struct SparkFusedStarJoinAggRule;

impl PhysicalOptimizerRule for SparkFusedStarJoinAggRule {
    fn name(&self) -> &str {
        "spark_fused_star_join_agg"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let Some(agg) = plan.downcast_ref::<AggregateExec>() else {
                return Ok(Transformed::no(plan));
            };
            let Some(fused) = try_fuse_star_join_agg(agg)? else {
                return Ok(Transformed::no(plan));
            };
            Ok(Transformed::yes(Arc::new(fused) as Arc<dyn ExecutionPlan>))
        })
        .map(|transformed| transformed.data)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IntKeyKind {
    Int32,
    Int64,
}

#[derive(Clone, Copy, Debug)]
enum ColSource {
    Probe(usize),
    Build { join_idx: usize, col_idx: usize },
}

#[derive(Clone, Debug)]
struct JoinSpec {
    build_plan: Arc<dyn ExecutionPlan>,
    build_key_col: usize,
    probe_key_col: usize,
    key_kind: IntKeyKind,
}

#[derive(Clone, Copy, Debug)]
enum GroupColSpec {
    Build { join_idx: usize, col_idx: usize },
}

#[derive(Clone, Copy, Debug)]
enum ArithOp {
    Mul,
    Add,
    Sub,
}

#[derive(Clone, Copy, Debug)]
enum AggSpec {
    CountStar,
    SumProbe {
        probe_col: usize,
    },
    SumProbeBuild {
        probe_col: usize,
        build_join_idx: usize,
        build_col: usize,
        op: ArithOp,
        /// When `op == Sub`, `true` means `probe - build`, `false` means `build - probe`.
        probe_first: bool,
    },
}

fn int_key_kind(dt: &DataType) -> Option<IntKeyKind> {
    match dt {
        DataType::Int32 => Some(IntKeyKind::Int32),
        DataType::Int64 => Some(IntKeyKind::Int64),
        _ => None,
    }
}

fn supported_group_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int32 | DataType::Int64 | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

/// Unwraps a chain of 1 or 2 `CollectLeft` `Inner` `HashJoinExec` nodes (allowing
/// transparent `RoundRobinBatch` `RepartitionExec` between joins) and returns:
/// `(probe_plan, joins_in_probe_to_top_order, output_col_lineage)`.
///
/// The returned `probe_plan` preserves the exact output partitioning of the
/// top `HashJoinExec` (re-attaching any unwrapped `RoundRobinBatch` directly
/// above the probe scan if needed).
fn extract_star_join_chain(
    root: &Arc<dyn ExecutionPlan>,
) -> Result<Option<(Arc<dyn ExecutionPlan>, Vec<JoinSpec>, Vec<ColSource>)>> {
    // Collect joins from top down.
    struct RawJoin {
        build_plan: Arc<dyn ExecutionPlan>,
        build_key_col: usize,
        right_key_col: usize,
        key_kind: IntKeyKind,
        left_width: usize,
        projection: Option<Vec<usize>>,
    }

    let mut raw_joins: Vec<RawJoin> = Vec::new();
    let mut cur = Arc::clone(root);
    let mut rr_repartition_count: Option<usize> = None;

    while raw_joins.len() < 2 {
        if let Some(repart) = cur.downcast_ref::<RepartitionExec>() {
            if let Partitioning::RoundRobinBatch(n) = repart.partitioning() {
                if !raw_joins.is_empty() && rr_repartition_count.is_none() {
                    rr_repartition_count = Some(*n);
                    cur = Arc::clone(repart.input());
                    continue;
                }
            }
            break;
        }
        let Some(join) = cur.downcast_ref::<HashJoinExec>() else {
            break;
        };
        if *join.partition_mode() != PartitionMode::CollectLeft
            || *join.join_type() != JoinType::Inner
            || join.filter().is_some()
            || join.on().len() != 1
        {
            return Ok(None);
        }
        let (left_expr, right_expr) = &join.on()[0];
        let (Some(left_col), Some(right_col)) = (
            left_expr.downcast_ref::<Column>(),
            right_expr.downcast_ref::<Column>(),
        ) else {
            return Ok(None);
        };
        let left_schema = join.left().schema();
        let right_schema = join.right().schema();
        let left_dt = left_schema.field(left_col.index()).data_type();
        let right_dt = right_schema.field(right_col.index()).data_type();
        if left_dt != right_dt {
            return Ok(None);
        }
        let Some(key_kind) = int_key_kind(left_dt) else {
            return Ok(None);
        };
        // Build side must be a single partition (CollectLeft guarantees it).
        if join.left().properties().partitioning.partition_count() != 1 {
            return Ok(None);
        }
        raw_joins.push(RawJoin {
            build_plan: Arc::clone(join.left()),
            build_key_col: left_col.index(),
            right_key_col: right_col.index(),
            key_kind,
            left_width: left_schema.fields().len(),
            projection: join.projection.as_ref().map(|p| p.to_vec()),
        });
        cur = Arc::clone(join.right());
    }

    if raw_joins.is_empty() {
        return Ok(None);
    }

    // Reverse so index 0 is the innermost join (closest to probe).
    raw_joins.reverse();
    let probe_width = cur.schema().fields().len();
    let mut cur_lineage: Vec<ColSource> = (0..probe_width).map(ColSource::Probe).collect();
    let mut specs = Vec::with_capacity(raw_joins.len());

    for (join_idx, rj) in raw_joins.into_iter().enumerate() {
        // Right key MUST come from the probe table (star schema, not snowflake).
        let Some(&ColSource::Probe(probe_key_col)) = cur_lineage.get(rj.right_key_col) else {
            return Ok(None);
        };
        specs.push(JoinSpec {
            build_plan: rj.build_plan,
            build_key_col: rj.build_key_col,
            probe_key_col,
            key_kind: rj.key_kind,
        });
        let mut combined: Vec<ColSource> = Vec::with_capacity(rj.left_width + cur_lineage.len());
        for col_idx in 0..rj.left_width {
            combined.push(ColSource::Build { join_idx, col_idx });
        }
        combined.extend_from_slice(&cur_lineage);
        cur_lineage = match rj.projection {
            Some(proj) => proj.into_iter().map(|i| combined[i]).collect(),
            None => combined,
        };
    }

    let probe_plan: Arc<dyn ExecutionPlan> = if let Some(n) = rr_repartition_count {
        if cur.properties().partitioning.partition_count() != n {
            Arc::new(RepartitionExec::try_new(cur, Partitioning::RoundRobinBatch(n))?)
        } else {
            cur
        }
    } else {
        cur
    };

    Ok(Some((probe_plan, specs, cur_lineage)))
}

fn try_fuse_star_join_agg(agg: &AggregateExec) -> Result<Option<SparkFusedStarJoinAggExec>> {
    if *agg.mode() != AggregateMode::Partial || agg.fetch().is_some() {
        return Ok(None);
    }
    if agg.filter_expr().iter().any(|f| f.is_some()) {
        return Ok(None);
    }
    let group_by = agg.group_expr();
    if !group_by.is_single() || group_by.expr().len() > 2 {
        return Ok(None);
    }
    let aggr_exprs = agg.aggr_expr();
    if aggr_exprs.is_empty() || aggr_exprs.len() > 2 {
        return Ok(None);
    }

    let Some((probe_plan, joins, lineage)) = extract_star_join_chain(agg.input())? else {
        return Ok(None);
    };
    if probe_plan.properties().partitioning.partition_count()
        != agg.properties().partitioning.partition_count()
    {
        return Ok(None);
    }

    let agg_input_schema = agg.input().schema();
    let mut group_cols = Vec::with_capacity(group_by.expr().len());
    for (expr, _) in group_by.expr() {
        let Some(col) = expr.downcast_ref::<Column>() else {
            return Ok(None);
        };
        let dt = agg_input_schema.field(col.index()).data_type();
        if !supported_group_type(dt) {
            return Ok(None);
        }
        match lineage.get(col.index()).copied() {
            Some(ColSource::Build { join_idx, col_idx }) => {
                group_cols.push(GroupColSpec::Build { join_idx, col_idx });
            }
            _ => return Ok(None),
        }
    }

    let mut agg_specs = Vec::with_capacity(aggr_exprs.len());
    for aggr in aggr_exprs {
        if aggr.is_distinct() || !aggr.order_bys().is_empty() {
            return Ok(None);
        }
        let state_fields = aggr.state_fields()?;
        if state_fields.len() != 1 {
            return Ok(None);
        }
        match aggr.fun().name() {
            "count" => {
                if state_fields[0].data_type() != &DataType::Int64 {
                    return Ok(None);
                }
                let exprs = aggr.expressions();
                if exprs.len() != 1 {
                    return Ok(None);
                }
                let Some(lit) = exprs[0].downcast_ref::<Literal>() else {
                    return Ok(None);
                };
                if lit.value().is_null() {
                    return Ok(None);
                }
                agg_specs.push(AggSpec::CountStar);
            }
            "sum" => {
                if state_fields[0].data_type() != &DataType::Float64 {
                    return Ok(None);
                }
                let exprs = aggr.expressions();
                if exprs.len() != 1 {
                    return Ok(None);
                }
                let arg = &exprs[0];
                if let Some(col) = arg.downcast_ref::<Column>() {
                    if agg_input_schema.field(col.index()).data_type() != &DataType::Float64 {
                        return Ok(None);
                    }
                    let Some(ColSource::Probe(probe_col)) = lineage.get(col.index()).copied() else {
                        return Ok(None);
                    };
                    agg_specs.push(AggSpec::SumProbe { probe_col });
                } else if let Some(bin) = arg.downcast_ref::<BinaryExpr>() {
                    let op = match bin.op() {
                        Operator::Multiply => ArithOp::Mul,
                        Operator::Plus => ArithOp::Add,
                        Operator::Minus => ArithOp::Sub,
                        _ => return Ok(None),
                    };
                    let (Some(lc), Some(rc)) = (
                        bin.left().downcast_ref::<Column>(),
                        bin.right().downcast_ref::<Column>(),
                    ) else {
                        return Ok(None);
                    };
                    if agg_input_schema.field(lc.index()).data_type() != &DataType::Float64
                        || agg_input_schema.field(rc.index()).data_type() != &DataType::Float64
                    {
                        return Ok(None);
                    }
                    let ls = lineage.get(lc.index()).copied();
                    let rs = lineage.get(rc.index()).copied();
                    match (ls, rs) {
                        (
                            Some(ColSource::Probe(probe_col)),
                            Some(ColSource::Build {
                                join_idx: build_join_idx,
                                col_idx: build_col,
                            }),
                        ) => agg_specs.push(AggSpec::SumProbeBuild {
                            probe_col,
                            build_join_idx,
                            build_col,
                            op,
                            probe_first: true,
                        }),
                        (
                            Some(ColSource::Build {
                                join_idx: build_join_idx,
                                col_idx: build_col,
                            }),
                            Some(ColSource::Probe(probe_col)),
                        ) => agg_specs.push(AggSpec::SumProbeBuild {
                            probe_col,
                            build_join_idx,
                            build_col,
                            op,
                            probe_first: false,
                        }),
                        _ => return Ok(None),
                    }
                } else {
                    return Ok(None);
                }
            }
            _ => return Ok(None),
        }
    }

    Ok(Some(SparkFusedStarJoinAggExec {
        probe: probe_plan,
        joins,
        group_cols,
        agg_specs,
        schema: agg.schema(),
        properties: Arc::clone(agg.properties()),
        built: Arc::new(OnceCell::new()),
    }))
}

#[derive(Debug)]
struct SparkFusedStarJoinAggExec {
    probe: Arc<dyn ExecutionPlan>,
    joins: Vec<JoinSpec>,
    group_cols: Vec<GroupColSpec>,
    agg_specs: Vec<AggSpec>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    built: Arc<OnceCell<Arc<BuiltStarTables>>>,
}

impl DisplayAs for SparkFusedStarJoinAggExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "SparkFusedStarJoinAggExec: joins={}, gby_cols={}, aggrs={}",
            self.joins.len(),
            self.group_cols.len(),
            self.agg_specs.len()
        )
    }
}

impl ExecutionPlan for SparkFusedStarJoinAggExec {
    fn name(&self) -> &str {
        "SparkFusedStarJoinAggExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        let mut out = Vec::with_capacity(1 + self.joins.len());
        out.push(&self.probe);
        for j in &self.joins {
            out.push(&j.build_plan);
        }
        out
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 + self.joins.len() {
            return Err(DataFusionError::Internal(
                "SparkFusedStarJoinAggExec received wrong number of children".into(),
            ));
        }
        let mut iter = children.into_iter();
        let probe = iter.next().unwrap();
        let joins = self
            .joins
            .iter()
            .zip(iter)
            .map(|(j, build_plan)| JoinSpec {
                build_plan,
                build_key_col: j.build_key_col,
                probe_key_col: j.probe_key_col,
                key_kind: j.key_kind,
            })
            .collect();
        Ok(Arc::new(Self {
            probe,
            joins,
            group_cols: self.group_cols.clone(),
            agg_specs: self.agg_specs.clone(),
            schema: Arc::clone(&self.schema),
            properties: Arc::clone(&self.properties),
            built: Arc::new(OnceCell::new()),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let probe_stream = self.probe.execute(partition, Arc::clone(&context))?;
        let joins = self.joins.clone();
        let group_cols = self.group_cols.clone();
        let agg_specs = self.agg_specs.clone();
        let schema = Arc::clone(&self.schema);
        let built_cell = Arc::clone(&self.built);

        let out = futures::stream::once(async move {
            let built = built_cell
                .get_or_try_init(|| async {
                    let tables = build_star_tables(&joins, &group_cols, &agg_specs, context).await?;
                    Ok::<Arc<BuiltStarTables>, DataFusionError>(Arc::new(tables))
                })
                .await?;
            run_partition(
                probe_stream,
                &joins,
                &group_cols,
                &agg_specs,
                built.as_ref(),
                &schema,
            )
            .await
        })
        .filter_map(|res| async move {
            match res {
                Ok(Some(batch)) => Some(Ok(batch)),
                Ok(None) => None,
                Err(err) => Some(Err(err)),
            }
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            out,
        )))
    }
}

// ---------------------------------------------------------------------------
// Build-side lookup tables & dictionary-encoded group columns
// ---------------------------------------------------------------------------

#[derive(Debug)]
enum KeyLookup {
    /// Dense unique keys in `0..lut.len()`; `-1` means absent, `>= 0` is row idx.
    DenseUnique(Vec<i32>),
    /// General exact fallback supporting negative, huge, or duplicate keys.
    HashMulti(HashMap<i64, Vec<u32>>),
}

#[derive(Debug)]
enum GroupDictValues {
    Int32(Vec<Option<i32>>),
    Int64(Vec<Option<i64>>),
    Utf8(Vec<Option<String>>),
}

impl GroupDictValues {
    fn len(&self) -> usize {
        match self {
            Self::Int32(v) => v.len(),
            Self::Int64(v) => v.len(),
            Self::Utf8(v) => v.len(),
        }
    }

    fn build_array(&self, ids: &[u32], target_type: &DataType) -> Result<ArrayRef> {
        match (self, target_type) {
            (Self::Int32(dict), DataType::Int32) => {
                let mut b = Int32Builder::with_capacity(ids.len());
                for &id in ids {
                    b.append_option(dict[id as usize]);
                }
                Ok(Arc::new(b.finish()))
            }
            (Self::Int64(dict), DataType::Int64) => {
                let mut b = Int64Builder::with_capacity(ids.len());
                for &id in ids {
                    b.append_option(dict[id as usize]);
                }
                Ok(Arc::new(b.finish()))
            }
            (Self::Utf8(dict), DataType::Utf8) => {
                let mut b = StringBuilder::with_capacity(ids.len(), ids.len() * 12);
                for &id in ids {
                    b.append_option(dict[id as usize].as_deref());
                }
                Ok(Arc::new(b.finish()))
            }
            (Self::Utf8(dict), DataType::LargeUtf8 | DataType::Utf8View) => {
                let mut b = StringBuilder::with_capacity(ids.len(), ids.len() * 12);
                for &id in ids {
                    b.append_option(dict[id as usize].as_deref());
                }
                let arr: ArrayRef = Arc::new(b.finish());
                Ok(datafusion::arrow::compute::cast(&arr, target_type)?)
            }
            _ => Err(DataFusionError::Internal(
                "group dictionary type mismatch in SparkFusedStarJoinAggExec".into(),
            )),
        }
    }
}

#[derive(Debug)]
struct BuiltGroupCol {
    /// Dense dictionary ID for each row of the owning build table.
    row_to_id: Vec<u32>,
    dict: GroupDictValues,
}

#[derive(Debug)]
struct BuiltJoinTable {
    lookup: KeyLookup,
    /// Optional f64 payload column indexed by build row (if an aggregate uses it).
    f64_vals: Vec<(usize, Vec<f64>, Option<Vec<bool>>)>,
}

impl BuiltJoinTable {
    fn f64_col(&self, col_idx: usize) -> Option<(&[f64], Option<&[bool]>)> {
        self.f64_vals
            .iter()
            .find(|(c, _, _)| *c == col_idx)
            .map(|(_, vals, valid)| (vals.as_slice(), valid.as_deref()))
    }
}

#[derive(Debug)]
struct BuiltStarTables {
    tables: Vec<BuiltJoinTable>,
    group_cols: Vec<BuiltGroupCol>,
    all_dense_unique: bool,
}

async fn collect_single_partition(
    plan: &Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
) -> Result<Vec<RecordBatch>> {
    let mut stream = plan.execute(0, context)?;
    let mut batches = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        if batch.num_rows() > 0 {
            batches.push(batch);
        }
    }
    Ok(batches)
}

fn build_group_dict(batches: &[RecordBatch], col_idx: usize, dt: &DataType) -> Result<BuiltGroupCol> {
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    let mut row_to_id = Vec::with_capacity(total_rows);
    match dt {
        DataType::Int32 => {
            let mut map: HashMap<Option<i32>, u32> = HashMap::new();
            let mut dict: Vec<Option<i32>> = Vec::new();
            for b in batches {
                let arr = b
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| DataFusionError::Internal("expected Int32 build group".into()))?;
                for i in 0..b.num_rows() {
                    let v = arr.is_valid(i).then(|| arr.value(i));
                    let id = *map.entry(v).or_insert_with(|| {
                        let next = dict.len() as u32;
                        dict.push(v);
                        next
                    });
                    row_to_id.push(id);
                }
            }
            Ok(BuiltGroupCol {
                row_to_id,
                dict: GroupDictValues::Int32(dict),
            })
        }
        DataType::Int64 => {
            let mut map: HashMap<Option<i64>, u32> = HashMap::new();
            let mut dict: Vec<Option<i64>> = Vec::new();
            for b in batches {
                let arr = b
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| DataFusionError::Internal("expected Int64 build group".into()))?;
                for i in 0..b.num_rows() {
                    let v = arr.is_valid(i).then(|| arr.value(i));
                    let id = *map.entry(v).or_insert_with(|| {
                        let next = dict.len() as u32;
                        dict.push(v);
                        next
                    });
                    row_to_id.push(id);
                }
            }
            Ok(BuiltGroupCol {
                row_to_id,
                dict: GroupDictValues::Int64(dict),
            })
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let mut map: HashMap<Option<String>, u32> = HashMap::new();
            let mut dict: Vec<Option<String>> = Vec::new();
            for b in batches {
                let col = b.column(col_idx);
                for i in 0..b.num_rows() {
                    let v = if !col.is_valid(i) {
                        None
                    } else {
                        match dt {
                            DataType::Utf8 => Some(
                                col.as_any()
                                    .downcast_ref::<StringArray>()
                                    .unwrap()
                                    .value(i)
                                    .to_owned(),
                            ),
                            DataType::LargeUtf8 => Some(
                                col.as_any()
                                    .downcast_ref::<LargeStringArray>()
                                    .unwrap()
                                    .value(i)
                                    .to_owned(),
                            ),
                            DataType::Utf8View => Some(
                                col.as_any()
                                    .downcast_ref::<StringViewArray>()
                                    .unwrap()
                                    .value(i)
                                    .to_owned(),
                            ),
                            _ => unreachable!(),
                        }
                    };
                    let id = *map.entry(v.clone()).or_insert_with(|| {
                        let next = dict.len() as u32;
                        dict.push(v);
                        next
                    });
                    row_to_id.push(id);
                }
            }
            Ok(BuiltGroupCol {
                row_to_id,
                dict: GroupDictValues::Utf8(dict),
            })
        }
        other => Err(DataFusionError::Internal(format!(
            "unsupported build group type {other}"
        ))),
    }
}

async fn build_star_tables(
    joins: &[JoinSpec],
    group_cols: &[GroupColSpec],
    agg_specs: &[AggSpec],
    context: Arc<TaskContext>,
) -> Result<BuiltStarTables> {
    let mut raw_batches_per_join = Vec::with_capacity(joins.len());
    for j in joins {
        let batches = collect_single_partition(&j.build_plan, Arc::clone(&context)).await?;
        raw_batches_per_join.push(batches);
    }

    let mut tables = Vec::with_capacity(joins.len());
    let mut all_dense_unique = true;

    for (join_idx, (j, batches)) in joins.iter().zip(raw_batches_per_join.iter()).enumerate() {
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        let mut keys: Vec<Option<i64>> = Vec::with_capacity(total_rows);
        let mut min_k = i64::MAX;
        let mut max_k = i64::MIN;
        let mut non_null_count = 0usize;

        for b in batches {
            match j.key_kind {
                IntKeyKind::Int32 => {
                    let arr = b
                        .column(j.build_key_col)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .ok_or_else(|| DataFusionError::Internal("expected Int32 build key".into()))?;
                    for i in 0..b.num_rows() {
                        if arr.is_valid(i) {
                            let k = i64::from(arr.value(i));
                            min_k = min_k.min(k);
                            max_k = max_k.max(k);
                            non_null_count += 1;
                            keys.push(Some(k));
                        } else {
                            keys.push(None);
                        }
                    }
                }
                IntKeyKind::Int64 => {
                    let arr = b
                        .column(j.build_key_col)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or_else(|| DataFusionError::Internal("expected Int64 build key".into()))?;
                    for i in 0..b.num_rows() {
                        if arr.is_valid(i) {
                            let k = arr.value(i);
                            min_k = min_k.min(k);
                            max_k = max_k.max(k);
                            non_null_count += 1;
                            keys.push(Some(k));
                        } else {
                            keys.push(None);
                        }
                    }
                }
            }
        }

        let lookup = if non_null_count == 0 {
            KeyLookup::DenseUnique(Vec::new())
        } else if min_k >= 0 && (max_k as usize) < MAX_DENSE_LUT {
            let mut lut = vec![-1_i32; max_k as usize + 1];
            let mut unique = true;
            for (row_idx, key) in keys.iter().enumerate() {
                if let Some(k) = key {
                    let slot = &mut lut[*k as usize];
                    if *slot != -1 {
                        unique = false;
                        break;
                    }
                    *slot = row_idx as i32;
                }
            }
            if unique {
                KeyLookup::DenseUnique(lut)
            } else {
                all_dense_unique = false;
                let mut map: HashMap<i64, Vec<u32>> = HashMap::with_capacity(non_null_count);
                for (row_idx, key) in keys.iter().enumerate() {
                    if let Some(k) = key {
                        map.entry(*k).or_default().push(row_idx as u32);
                    }
                }
                KeyLookup::HashMulti(map)
            }
        } else {
            all_dense_unique = false;
            let mut map: HashMap<i64, Vec<u32>> = HashMap::with_capacity(non_null_count);
            for (row_idx, key) in keys.iter().enumerate() {
                if let Some(k) = key {
                    map.entry(*k).or_default().push(row_idx as u32);
                }
            }
            KeyLookup::HashMulti(map)
        };

        // Collect any f64 payload columns needed from this build table.
        let mut needed_f64_cols: Vec<usize> = Vec::new();
        for spec in agg_specs {
            if let AggSpec::SumProbeBuild {
                build_join_idx,
                build_col,
                ..
            } = spec
            {
                if *build_join_idx == join_idx && !needed_f64_cols.contains(build_col) {
                    needed_f64_cols.push(*build_col);
                }
            }
        }
        let mut f64_vals = Vec::with_capacity(needed_f64_cols.len());
        for col_idx in needed_f64_cols {
            let mut vals = Vec::with_capacity(total_rows);
            let mut has_null = false;
            let mut valid = Vec::new();
            for b in batches {
                let arr = b
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| DataFusionError::Internal("expected Float64 build col".into()))?;
                if arr.null_count() > 0 && !has_null {
                    has_null = true;
                    valid.resize(vals.len(), true);
                }
                if has_null {
                    for i in 0..b.num_rows() {
                        if arr.is_valid(i) {
                            vals.push(arr.value(i));
                            valid.push(true);
                        } else {
                            vals.push(0.0);
                            valid.push(false);
                        }
                    }
                } else {
                    vals.extend_from_slice(&arr.values()[..b.num_rows()]);
                }
            }
            f64_vals.push((col_idx, vals, has_null.then_some(valid)));
        }

        tables.push(BuiltJoinTable { lookup, f64_vals });
    }

    let mut built_groups = Vec::with_capacity(group_cols.len());
    for gc in group_cols {
        let GroupColSpec::Build { join_idx, col_idx } = *gc;
        let dt = joins[join_idx]
            .build_plan
            .schema()
            .field(col_idx)
            .data_type()
            .clone();
        built_groups.push(build_group_dict(
            &raw_batches_per_join[join_idx],
            col_idx,
            &dt,
        )?);
    }

    Ok(BuiltStarTables {
        tables,
        group_cols: built_groups,
        all_dense_unique,
    })
}

// ---------------------------------------------------------------------------
// Streaming partition execution
// ---------------------------------------------------------------------------

#[inline(always)]
fn eval_arith(p: f64, b: f64, op: ArithOp, probe_first: bool) -> f64 {
    match op {
        ArithOp::Mul => p * b,
        ArithOp::Add => p + b,
        ArithOp::Sub => {
            if probe_first {
                p - b
            } else {
                b - p
            }
        }
    }
}

#[derive(Clone, Copy, Default)]
struct AccState {
    count: i64,
    sum: f64,
    has_sum: bool,
}

enum GroupStore {
    Global {
        seen: bool,
        aggs: [AccState; 2],
    },
    Flat {
        g1_card: usize,
        seen: Vec<u8>,
        aggs: Vec<[AccState; 2]>,
        touched: Vec<u32>,
    },
    Sparse {
        map: HashMap<(u32, u32), [AccState; 2]>,
    },
}

impl GroupStore {
    fn new(built_groups: &[BuiltGroupCol]) -> Self {
        match built_groups.len() {
            0 => Self::Global {
                seen: false,
                aggs: [AccState::default(); 2],
            },
            1 => {
                let c0 = built_groups[0].dict.len();
                if c0 <= MAX_FLAT_GROUP_SLOTS {
                    Self::Flat {
                        g1_card: 1,
                        seen: vec![0; c0],
                        aggs: vec![[AccState::default(); 2]; c0],
                        touched: Vec::with_capacity(c0.min(1024)),
                    }
                } else {
                    Self::Sparse {
                        map: HashMap::new(),
                    }
                }
            }
            2 => {
                let c0 = built_groups[0].dict.len();
                let c1 = built_groups[1].dict.len();
                if let Some(total) = c0.checked_mul(c1) {
                    if total <= MAX_FLAT_GROUP_SLOTS {
                        return Self::Flat {
                            g1_card: c1,
                            seen: vec![0; total],
                            aggs: vec![[AccState::default(); 2]; total],
                            touched: Vec::with_capacity(total.min(1024)),
                        };
                    }
                }
                Self::Sparse {
                    map: HashMap::new(),
                }
            }
            _ => unreachable!(),
        }
    }

    #[inline(always)]
    fn slot_mut(&mut self, g0: u32, g1: u32) -> &mut [AccState; 2] {
        match self {
            Self::Global { seen, aggs } => {
                *seen = true;
                aggs
            }
            Self::Flat {
                g1_card,
                seen,
                aggs,
                touched,
            } => {
                let idx = (g0 as usize) * (*g1_card) + (g1 as usize);
                if seen[idx] == 0 {
                    seen[idx] = 1;
                    touched.push(idx as u32);
                }
                &mut aggs[idx]
            }
            Self::Sparse { map } => map.entry((g0, g1)).or_insert([AccState::default(); 2]),
        }
    }

    fn into_batch(
        self,
        built_groups: &[BuiltGroupCol],
        agg_specs: &[AggSpec],
        schema: &SchemaRef,
    ) -> Result<Option<RecordBatch>> {
        let mut g0_ids: Vec<u32> = Vec::new();
        let mut g1_ids: Vec<u32> = Vec::new();
        let mut accs: Vec<[AccState; 2]> = Vec::new();

        match self {
            Self::Global { seen, aggs } => {
                if !seen {
                    return Ok(None);
                }
                accs.push(aggs);
            }
            Self::Flat {
                g1_card,
                aggs,
                touched,
                ..
            } => {
                if touched.is_empty() {
                    return Ok(None);
                }
                g0_ids.reserve(touched.len());
                if built_groups.len() == 2 {
                    g1_ids.reserve(touched.len());
                }
                accs.reserve(touched.len());
                for idx in touched {
                    let i = idx as usize;
                    if built_groups.len() == 1 {
                        g0_ids.push(idx);
                    } else {
                        g0_ids.push((i / g1_card) as u32);
                        g1_ids.push((i % g1_card) as u32);
                    }
                    accs.push(aggs[i]);
                }
            }
            Self::Sparse { map } => {
                if map.is_empty() {
                    return Ok(None);
                }
                g0_ids.reserve(map.len());
                if built_groups.len() == 2 {
                    g1_ids.reserve(map.len());
                }
                accs.reserve(map.len());
                for ((g0, g1), st) in map {
                    g0_ids.push(g0);
                    if built_groups.len() == 2 {
                        g1_ids.push(g1);
                    }
                    accs.push(st);
                }
            }
        }

        let mut cols: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
        if !built_groups.is_empty() {
            cols.push(built_groups[0].dict.build_array(&g0_ids, schema.field(0).data_type())?);
        }
        if built_groups.len() == 2 {
            cols.push(built_groups[1].dict.build_array(&g1_ids, schema.field(1).data_type())?);
        }
        for (a_idx, spec) in agg_specs.iter().enumerate() {
            match spec {
                AggSpec::CountStar => {
                    let mut b = Int64Builder::with_capacity(accs.len());
                    for st in &accs {
                        b.append_value(st[a_idx].count);
                    }
                    cols.push(Arc::new(b.finish()));
                }
                AggSpec::SumProbe { .. } | AggSpec::SumProbeBuild { .. } => {
                    let mut b = Float64Builder::with_capacity(accs.len());
                    for st in &accs {
                        if st[a_idx].has_sum {
                            b.append_value(st[a_idx].sum);
                        } else {
                            b.append_null();
                        }
                    }
                    cols.push(Arc::new(b.finish()));
                }
            }
        }
        Ok(Some(RecordBatch::try_new(Arc::clone(schema), cols)?))
    }
}

async fn run_partition(
    mut probe_stream: SendableRecordBatchStream,
    joins: &[JoinSpec],
    group_cols: &[GroupColSpec],
    agg_specs: &[AggSpec],
    built: &BuiltStarTables,
    schema: &SchemaRef,
) -> Result<Option<RecordBatch>> {
    // Fast-exit when any dimension table is completely empty (inner join = 0 rows).
    let any_empty_dim = built.tables.iter().any(|t| match &t.lookup {
        KeyLookup::DenseUnique(v) => v.is_empty(),
        KeyLookup::HashMulti(m) => m.is_empty(),
    });
    if any_empty_dim {
        // Drain probe stream cleanly and return None.
        while let Some(batch) = probe_stream.next().await {
            let _ = batch?;
        }
        return Ok(None);
    }

    let mut store = GroupStore::new(&built.group_cols);

    while let Some(batch) = probe_stream.next().await {
        let batch = batch?;
        if batch.num_rows() == 0 {
            continue;
        }
        if built.all_dense_unique && try_accumulate_fast(&mut store, &batch, joins, group_cols, agg_specs, built) {
            continue;
        }
        accumulate_general(&mut store, &batch, joins, group_cols, agg_specs, built)?;
    }

    store.into_batch(&built.group_cols, agg_specs, schema)
}

/// Ultra-hot specialized loops for the common 1-join and 2-join star-schema
/// patterns with dense unique keys, non-null probe inputs, and flat group slots.
fn try_accumulate_fast(
    store: &mut GroupStore,
    batch: &RecordBatch,
    joins: &[JoinSpec],
    group_cols: &[GroupColSpec],
    agg_specs: &[AggSpec],
    built: &BuiltStarTables,
) -> bool {
    let len = batch.num_rows();

    // Case 1: 2-join star schema with 2 Int32 join keys, 2 build group cols,
    // and 1 SumProbeBuild aggregate (e.g. bd02_star_join_50m).
    if joins.len() == 2
        && group_cols.len() == 2
        && agg_specs.len() == 1
        && joins[0].key_kind == IntKeyKind::Int32
        && joins[1].key_kind == IntKeyKind::Int32
    {
        if let (
            AggSpec::SumProbeBuild {
                probe_col,
                build_join_idx,
                build_col,
                op,
                probe_first,
            },
            KeyLookup::DenseUnique(lut0),
            KeyLookup::DenseUnique(lut1),
            GroupStore::Flat {
                g1_card,
                seen,
                aggs,
                touched,
            },
        ) = (
            agg_specs[0],
            &built.tables[0].lookup,
            &built.tables[1].lookup,
            &mut *store,
        ) {
            let Some((b_vals, None)) = built.tables[build_join_idx].f64_col(build_col) else {
                return false;
            };
            let k0_arr = batch.column(joins[0].probe_key_col).as_any().downcast_ref::<Int32Array>();
            let k1_arr = batch.column(joins[1].probe_key_col).as_any().downcast_ref::<Int32Array>();
            let p_arr = batch.column(probe_col).as_any().downcast_ref::<Float64Array>();
            let (Some(k0_arr), Some(k1_arr), Some(p_arr)) = (k0_arr, k1_arr, p_arr) else {
                return false;
            };
            if k0_arr.null_count() != 0 || k1_arr.null_count() != 0 || p_arr.null_count() != 0 {
                return false;
            }
            let GroupColSpec::Build { join_idx: g0_j, .. } = group_cols[0];
            let GroupColSpec::Build { join_idx: g1_j, .. } = group_cols[1];
            let g0_map = &built.group_cols[0].row_to_id;
            let g1_map = &built.group_cols[1].row_to_id;
            let k0s = &k0_arr.values()[..len];
            let k1s = &k1_arr.values()[..len];
            let ps = &p_arr.values()[..len];
            let lut0_len = lut0.len();
            let lut1_len = lut1.len();
            let g1_stride = *g1_card;

            for i in 0..len {
                let k0 = k0s[i] as usize;
                if k0 >= lut0_len {
                    continue;
                }
                let r0 = lut0[k0];
                if r0 < 0 {
                    continue;
                }
                let k1 = k1s[i] as usize;
                if k1 >= lut1_len {
                    continue;
                }
                let r1 = lut1[k1];
                if r1 < 0 {
                    continue;
                }
                let rows = [r0 as usize, r1 as usize];
                let g0 = g0_map[rows[g0_j]] as usize;
                let g1 = g1_map[rows[g1_j]] as usize;
                let slot = g0 * g1_stride + g1;
                let val = eval_arith(ps[i], b_vals[rows[build_join_idx]], op, probe_first);
                if seen[slot] == 0 {
                    seen[slot] = 1;
                    touched.push(slot as u32);
                    aggs[slot][0].has_sum = true;
                    aggs[slot][0].sum = val;
                } else {
                    aggs[slot][0].sum += val;
                }
            }
            return true;
        }
    }

    // Case 2: 1-join star schema with global count(*) + sum(probe op build)
    // (e.g. p02_pq_join_5m_100k).
    if joins.len() == 1 && group_cols.is_empty() && agg_specs.len() == 2 {
        if let (
            AggSpec::CountStar,
            AggSpec::SumProbeBuild {
                probe_col,
                build_join_idx: 0,
                build_col,
                op,
                probe_first,
            },
            KeyLookup::DenseUnique(lut0),
            GroupStore::Global { seen, aggs },
        ) = (agg_specs[0], agg_specs[1], &built.tables[0].lookup, &mut *store)
        {
            let Some((b_vals, None)) = built.tables[0].f64_col(build_col) else {
                return false;
            };
            let Some(p_arr) = batch.column(probe_col).as_any().downcast_ref::<Float64Array>() else {
                return false;
            };
            if p_arr.null_count() != 0 {
                return false;
            }
            let ps = &p_arr.values()[..len];
            let lut_len = lut0.len();
            let mut local_cnt: i64 = 0;
            let mut local_sum: f64 = 0.0;

            match joins[0].key_kind {
                IntKeyKind::Int64 => {
                    let Some(k_arr) = batch
                        .column(joins[0].probe_key_col)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                    else {
                        return false;
                    };
                    if k_arr.null_count() != 0 {
                        return false;
                    }
                    let ks = &k_arr.values()[..len];
                    for i in 0..len {
                        let k = ks[i] as u64;
                        if k < lut_len as u64 {
                            let r = lut0[k as usize];
                            if r >= 0 {
                                local_cnt += 1;
                                local_sum += eval_arith(ps[i], b_vals[r as usize], op, probe_first);
                            }
                        }
                    }
                }
                IntKeyKind::Int32 => {
                    let Some(k_arr) = batch
                        .column(joins[0].probe_key_col)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                    else {
                        return false;
                    };
                    if k_arr.null_count() != 0 {
                        return false;
                    }
                    let ks = &k_arr.values()[..len];
                    for i in 0..len {
                        let k = ks[i] as u32 as usize;
                        if k < lut_len {
                            let r = lut0[k];
                            if r >= 0 {
                                local_cnt += 1;
                                local_sum += eval_arith(ps[i], b_vals[r as usize], op, probe_first);
                            }
                        }
                    }
                }
            }
            if local_cnt > 0 {
                *seen = true;
                aggs[0].count += local_cnt;
                if aggs[1].has_sum {
                    aggs[1].sum += local_sum;
                } else {
                    aggs[1].has_sum = true;
                    aggs[1].sum = local_sum;
                }
            }
            return true;
        }
    }

    false
}

fn lookup_matches<'a>(lookup: &'a KeyLookup, key: i64, single_buf: &'a mut [u32; 1]) -> &'a [u32] {
    match lookup {
        KeyLookup::DenseUnique(lut) => {
            if key >= 0 && (key as usize) < lut.len() {
                let r = lut[key as usize];
                if r >= 0 {
                    single_buf[0] = r as u32;
                    return &single_buf[..];
                }
            }
            &[]
        }
        KeyLookup::HashMulti(map) => map.get(&key).map(Vec::as_slice).unwrap_or(&[]),
    }
}

fn probe_key_at(batch: &RecordBatch, col_idx: usize, kind: IntKeyKind, row: usize) -> Result<Option<i64>> {
    match kind {
        IntKeyKind::Int32 => {
            let arr = batch
                .column(col_idx)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| DataFusionError::Internal("expected Int32 probe key".into()))?;
            Ok(arr.is_valid(row).then(|| i64::from(arr.value(row))))
        }
        IntKeyKind::Int64 => {
            let arr = batch
                .column(col_idx)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| DataFusionError::Internal("expected Int64 probe key".into()))?;
            Ok(arr.is_valid(row).then(|| arr.value(row)))
        }
    }
}

fn accumulate_general(
    store: &mut GroupStore,
    batch: &RecordBatch,
    joins: &[JoinSpec],
    group_cols: &[GroupColSpec],
    agg_specs: &[AggSpec],
    built: &BuiltStarTables,
) -> Result<()> {
    let mut emit_match = |probe_row: usize, build_rows: &[usize]| -> Result<()> {
        let g0 = if let Some(GroupColSpec::Build { join_idx, .. }) = group_cols.first() {
            built.group_cols[0].row_to_id[build_rows[*join_idx]]
        } else {
            0
        };
        let g1 = if let Some(GroupColSpec::Build { join_idx, .. }) = group_cols.get(1) {
            built.group_cols[1].row_to_id[build_rows[*join_idx]]
        } else {
            0
        };
        let slot = store.slot_mut(g0, g1);
        for (a_idx, spec) in agg_specs.iter().enumerate() {
            match *spec {
                AggSpec::CountStar => {
                    slot[a_idx].count += 1;
                }
                AggSpec::SumProbe { probe_col } => {
                    let p_arr = batch
                        .column(probe_col)
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .ok_or_else(|| DataFusionError::Internal("expected Float64 probe col".into()))?;
                    if p_arr.is_valid(probe_row) {
                        let v = p_arr.value(probe_row);
                        if slot[a_idx].has_sum {
                            slot[a_idx].sum += v;
                        } else {
                            slot[a_idx].has_sum = true;
                            slot[a_idx].sum = v;
                        }
                    }
                }
                AggSpec::SumProbeBuild {
                    probe_col,
                    build_join_idx,
                    build_col,
                    op,
                    probe_first,
                } => {
                    let p_arr = batch
                        .column(probe_col)
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .ok_or_else(|| DataFusionError::Internal("expected Float64 probe col".into()))?;
                    if p_arr.is_valid(probe_row) {
                        let (b_vals, b_valid) = built.tables[build_join_idx]
                            .f64_col(build_col)
                            .ok_or_else(|| DataFusionError::Internal("missing build f64 col".into()))?;
                        let b_row = build_rows[build_join_idx];
                        if b_valid.is_none_or(|v| v[b_row]) {
                            let v = eval_arith(p_arr.value(probe_row), b_vals[b_row], op, probe_first);
                            if slot[a_idx].has_sum {
                                slot[a_idx].sum += v;
                            } else {
                                slot[a_idx].has_sum = true;
                                slot[a_idx].sum = v;
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    };

    for row in 0..batch.num_rows() {
        let Some(k0) = probe_key_at(batch, joins[0].probe_key_col, joins[0].key_kind, row)? else {
            continue;
        };
        let mut buf0 = [0u32; 1];
        let m0 = lookup_matches(&built.tables[0].lookup, k0, &mut buf0);
        if m0.is_empty() {
            continue;
        }
        if joins.len() == 1 {
            for &r0 in m0 {
                emit_match(row, &[r0 as usize])?;
            }
        } else {
            let Some(k1) = probe_key_at(batch, joins[1].probe_key_col, joins[1].key_kind, row)? else {
                continue;
            };
            let mut buf1 = [0u32; 1];
            let m1 = lookup_matches(&built.tables[1].lookup, k1, &mut buf1);
            if m1.is_empty() {
                continue;
            }
            for &r0 in m0 {
                for &r1 in m1 {
                    emit_match(row, &[r0 as usize, r1 as usize])?;
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Float64Array, Int32Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;

    use crate::NativeSession;

    #[tokio::test]
    async fn fuses_two_way_star_join_and_partial_aggregate_with_nulls_and_duplicates() {
        let session = NativeSession::new();

        let fact_schema = Arc::new(Schema::new(vec![
            Field::new("region_id", DataType::Int32, true),
            Field::new("category_id", DataType::Int32, true),
            Field::new("amount", DataType::Float64, true),
        ]));
        let fact_batch = RecordBatch::try_new(
            Arc::clone(&fact_schema),
            vec![
                Arc::new(Int32Array::from(vec![Some(0), Some(1), Some(0), None, Some(99)])),
                Arc::new(Int32Array::from(vec![Some(10), Some(10), Some(20), Some(10), Some(10)])),
                Arc::new(Float64Array::from(vec![Some(100.0), Some(50.0), Some(200.0), Some(999.0), Some(999.0)])),
            ],
        )
        .unwrap();
        session
            .register_batches("big_fact", fact_schema, vec![vec![fact_batch]])
            .unwrap();

        let cat_schema = Arc::new(Schema::new(vec![
            Field::new("category_id", DataType::Int32, false),
            Field::new("dept_id", DataType::Int32, false),
            Field::new("margin", DataType::Float64, false),
        ]));
        let cat_batch = RecordBatch::try_new(
            Arc::clone(&cat_schema),
            vec![
                Arc::new(Int32Array::from(vec![10, 20])),
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Float64Array::from(vec![0.1, 0.25])),
            ],
        )
        .unwrap();
        session
            .register_batches("big_cat", cat_schema, vec![vec![cat_batch]])
            .unwrap();

        let reg_schema = Arc::new(Schema::new(vec![
            Field::new("region_id", DataType::Int32, false),
            Field::new("region_name", DataType::Utf8, false),
        ]));
        let reg_batch = RecordBatch::try_new(
            Arc::clone(&reg_schema),
            vec![
                Arc::new(Int32Array::from(vec![0, 1])),
                Arc::new(StringArray::from(vec!["region_0", "region_1"])),
            ],
        )
        .unwrap();
        session
            .register_batches("big_reg", reg_schema, vec![vec![reg_batch]])
            .unwrap();

        let q = "SELECT count(*), sum(rev) FROM (SELECT r.region_name, c.dept_id, sum(f.amount * c.margin) AS rev FROM big_fact f JOIN big_cat c ON f.category_id = c.category_id JOIN big_reg r ON f.region_id = r.region_id GROUP BY r.region_name, c.dept_id)";
        let explain = format!("{:?}", session.sql(&format!("EXPLAIN {q}")).await.unwrap().collect().await.unwrap());
        assert!(
            explain.contains("SparkFusedStarJoinAggExec"),
            "expected SparkFusedStarJoinAggExec in plan:\n{explain}"
        );

        let batches = session.sql(q).await.unwrap().collect().await.unwrap();
        let cnt = batches[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
        let rev = batches[0].column(1).as_any().downcast_ref::<Float64Array>().unwrap().value(0);
        // (0,10): 100*0.1=10; (1,10): 50*0.1=5; (0,20): 200*0.25=50 => 3 groups, sum=65.0
        assert_eq!(cnt, 3);
        assert!((rev - 65.0).abs() < 1e-9, "rev={rev}");
    }
}
