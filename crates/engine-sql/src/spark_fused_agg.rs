//! Fuses a `Partial` `AggregateExec` (single `Int64` group key + `sum(Float64)`)
//! with an optional child `FilterExec` into [`SparkFusedPartialAggExec`].
//!
//! Eliminates:
//! 1. `FilterExec`'s intermediate `Int64Array`/`BooleanArray` allocations and
//!    `filter_record_batch` copies (2.5M+ rows copied per filtered scan).
//! 2. Cryptographic `aHash` + `group_indices` allocation on every batch for
//!    low-cardinality non-negative `Int64` keys via an L2-resident direct
//!    array (`0..16_384`), with a fast open-addressed hash table for any keys
//!    outside that range.
//!
//! Exact IEEE-754 `f64` and SQL `NULL` semantics are preserved (including
//! `NULL` group keys, all-`NULL` groups, `NaN`, `-0.0`, and empty inputs).

use std::fmt;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, BooleanArray, Float64Array, Float64Builder, Int64Array, Int64Builder, RecordBatch,
};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{ColumnarValue, Operator};
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use futures::StreamExt;

const DIRECT_CAP: usize = 16_384;

#[derive(Debug, Default)]
pub(crate) struct SparkFusedPartialAggRule;

impl PhysicalOptimizerRule for SparkFusedPartialAggRule {
    fn name(&self) -> &str {
        "spark_fused_partial_agg"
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
            let Some(fused) = try_fuse_aggregate(agg)? else {
                return Ok(Transformed::no(plan));
            };
            Ok(Transformed::yes(Arc::new(fused) as Arc<dyn ExecutionPlan>))
        })
        .map(|transformed| transformed.data)
    }
}

fn try_fuse_aggregate(agg: &AggregateExec) -> Result<Option<SparkFusedPartialAggExec>> {
    if *agg.mode() != AggregateMode::Partial {
        return Ok(None);
    }
    if agg.fetch().is_some() {
        return Ok(None);
    }
    let group_by = agg.group_expr();
    if !group_by.is_single() || group_by.expr().len() != 1 {
        return Ok(None);
    }
    let aggr_exprs = agg.aggr_expr();
    if aggr_exprs.len() != 1 || agg.filter_expr().iter().any(|f| f.is_some()) {
        return Ok(None);
    }
    let aggr = &aggr_exprs[0];
    if aggr.is_distinct() || !aggr.order_bys().is_empty() || aggr.fun().name() != "sum" {
        return Ok(None);
    }
    let state_fields = aggr.state_fields()?;
    if state_fields.len() != 1 || state_fields[0].data_type() != &DataType::Float64 {
        return Ok(None);
    }
    let out_schema = agg.schema();
    if out_schema.fields().len() != 2
        || out_schema.field(0).data_type() != &DataType::Int64
        || out_schema.field(1).data_type() != &DataType::Float64
    {
        return Ok(None);
    }

    let Some(group_col) = group_by.expr()[0].0.downcast_ref::<Column>() else {
        return Ok(None);
    };
    let aggr_args = aggr.expressions();
    if aggr_args.len() != 1 {
        return Ok(None);
    }
    let Some(val_col) = aggr_args[0].downcast_ref::<Column>() else {
        return Ok(None);
    };

    let agg_input = agg.input();
    let agg_input_schema = agg_input.schema();
    if agg_input_schema.field(group_col.index()).data_type() != &DataType::Int64
        || agg_input_schema.field(val_col.index()).data_type() != &DataType::Float64
    {
        return Ok(None);
    }

    let (input, key_col, val_col, filter) =
        if let Some(filter_exec) = agg_input.downcast_ref::<FilterExec>() {
            let child = Arc::clone(filter_exec.input());
            if child.properties().partitioning.partition_count()
                != agg.properties().partitioning.partition_count()
            {
                return Ok(None);
            }
            let map_col = |idx: usize| -> usize {
                match filter_exec.projection() {
                    Some(proj) => proj[idx],
                    None => idx,
                }
            };
            let k_idx = map_col(group_col.index());
            let v_idx = map_col(val_col.index());
            let child_schema = child.schema();
            if child_schema.field(k_idx).data_type() != &DataType::Int64
                || child_schema.field(v_idx).data_type() != &DataType::Float64
            {
                return Ok(None);
            }
            let pred = filter_exec.predicate();
            let fused_filter = match extract_int64_bitand_zero(pred.as_ref(), &child_schema) {
                Some((col, mask, eq_zero)) => FusedFilter::Int64BitAndZero { col, mask, eq_zero },
                None => FusedFilter::General(Arc::clone(pred)),
            };
            (child, k_idx, v_idx, fused_filter)
        } else {
            (
                Arc::clone(agg_input),
                group_col.index(),
                val_col.index(),
                FusedFilter::None,
            )
        };

    Ok(Some(SparkFusedPartialAggExec {
        input,
        key_col,
        val_col,
        filter,
        schema: out_schema,
        properties: Arc::clone(agg.properties()),
    }))
}

fn extract_int64_bitand_zero(
    expr: &dyn PhysicalExpr,
    schema: &SchemaRef,
) -> Option<(usize, i64, bool)> {
    let bin = expr.downcast_ref::<BinaryExpr>()?;
    let eq_zero = match bin.op() {
        Operator::Eq => true,
        Operator::NotEq => false,
        _ => return None,
    };
    try_match_bitand_zero(bin.left().as_ref(), bin.right().as_ref(), schema)
        .or_else(|| try_match_bitand_zero(bin.right().as_ref(), bin.left().as_ref(), schema))
        .map(|(col, mask)| (col, mask, eq_zero))
}

fn try_match_bitand_zero(
    bitand_side: &dyn PhysicalExpr,
    zero_side: &dyn PhysicalExpr,
    schema: &SchemaRef,
) -> Option<(usize, i64)> {
    let zero_lit = zero_side.downcast_ref::<Literal>()?;
    if !matches!(zero_lit.value(), ScalarValue::Int64(Some(0))) {
        return None;
    }
    let inner = bitand_side.downcast_ref::<BinaryExpr>()?;
    if *inner.op() != Operator::BitwiseAnd {
        return None;
    }
    let (col_expr, mask_expr) = if let Some(c) = inner.left().downcast_ref::<Column>() {
        (c, inner.right().as_ref())
    } else if let Some(c) = inner.right().downcast_ref::<Column>() {
        (c, inner.left().as_ref())
    } else {
        return None;
    };
    let mask_lit = mask_expr.downcast_ref::<Literal>()?;
    let ScalarValue::Int64(Some(mask)) = mask_lit.value() else {
        return None;
    };
    if schema.field(col_expr.index()).data_type() != &DataType::Int64 {
        return None;
    }
    Some((col_expr.index(), *mask))
}

#[derive(Debug, Clone)]
enum FusedFilter {
    None,
    Int64BitAndZero {
        col: usize,
        mask: i64,
        eq_zero: bool,
    },
    General(Arc<dyn PhysicalExpr>),
}

#[derive(Debug)]
pub(crate) struct SparkFusedPartialAggExec {
    input: Arc<dyn ExecutionPlan>,
    key_col: usize,
    val_col: usize,
    filter: FusedFilter,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for SparkFusedPartialAggExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        match &self.filter {
            FusedFilter::None => write!(
                f,
                "SparkFusedPartialAggExec: gby=[@{}], aggr=[sum(@{})]",
                self.key_col, self.val_col
            ),
            FusedFilter::Int64BitAndZero { col, mask, eq_zero } => write!(
                f,
                "SparkFusedPartialAggExec: filter=(@{} & {} {} 0), gby=[@{}], aggr=[sum(@{})]",
                col,
                mask,
                if *eq_zero { "=" } else { "!=" },
                self.key_col,
                self.val_col
            ),
            FusedFilter::General(pred) => write!(
                f,
                "SparkFusedPartialAggExec: filter=({pred}), gby=[@{}], aggr=[sum(@{})]",
                self.key_col, self.val_col
            ),
        }
    }
}

impl ExecutionPlan for SparkFusedPartialAggExec {
    fn name(&self) -> &str {
        "SparkFusedPartialAggExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        if let FusedFilter::General(pred) = &self.filter {
            return f(pred);
        }
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match (children.pop(), children.is_empty()) {
            (Some(input), true) => Ok(Arc::new(Self {
                input,
                key_col: self.key_col,
                val_col: self.val_col,
                filter: self.filter.clone(),
                schema: Arc::clone(&self.schema),
                properties: Arc::clone(&self.properties),
            })),
            _ => Err(DataFusionError::Internal(
                "SparkFusedPartialAggExec takes one child".into(),
            )),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let mut input_stream = self.input.execute(partition, context)?;
        let key_col = self.key_col;
        let val_col = self.val_col;
        let filter = self.filter.clone();
        let schema = Arc::clone(&self.schema);

        let out = futures::stream::once(async move {
            let mut table = FusedInt64SumTable::new();
            while let Some(batch) = input_stream.next().await {
                let batch = batch?;
                if batch.num_rows() == 0 {
                    continue;
                }
                accumulate_batch(&mut table, &batch, key_col, val_col, &filter)?;
            }
            table.into_batch(&schema)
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

/// Fast open-addressed hash table for `Int64 -> Option<f64>` keys outside
/// `0..DIRECT_CAP`.
struct OverflowMap {
    keys: Vec<i64>,
    states: Vec<u8>, // 0 = empty, 1 = seen (all-null sum), 2 = seen (has f64 sum)
    sums: Vec<f64>,
    len: usize,
}

impl OverflowMap {
    fn new() -> Self {
        Self::with_capacity(64)
    }

    fn with_capacity(cap: usize) -> Self {
        let cap = cap.next_power_of_two().max(64);
        Self {
            keys: vec![0; cap],
            states: vec![0; cap],
            sums: vec![0.0; cap],
            len: 0,
        }
    }

    #[inline(always)]
    fn hash(key: i64) -> usize {
        ((key as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32) as usize
    }

    fn grow(&mut self) {
        let new_cap = self.keys.len() * 2;
        let mut next = Self::with_capacity(new_cap);
        for i in 0..self.keys.len() {
            let st = self.states[i];
            if st != 0 {
                let k = self.keys[i];
                let mask = new_cap - 1;
                let mut slot = Self::hash(k) & mask;
                while next.states[slot] != 0 {
                    slot = (slot + 1) & mask;
                }
                next.keys[slot] = k;
                next.states[slot] = st;
                next.sums[slot] = self.sums[i];
                next.len += 1;
            }
        }
        *self = next;
    }

    #[inline]
    fn add(&mut self, key: i64, val: Option<f64>) {
        if (self.len + 1) * 10 >= self.keys.len() * 7 {
            self.grow();
        }
        let mask = self.keys.len() - 1;
        let mut slot = Self::hash(key) & mask;
        loop {
            let st = self.states[slot];
            if st == 0 {
                self.keys[slot] = key;
                self.len += 1;
                if let Some(v) = val {
                    self.states[slot] = 2;
                    self.sums[slot] = v;
                } else {
                    self.states[slot] = 1;
                }
                return;
            }
            if self.keys[slot] == key {
                if let Some(v) = val {
                    if st == 2 {
                        self.sums[slot] += v;
                    } else {
                        self.states[slot] = 2;
                        self.sums[slot] = v;
                    }
                }
                return;
            }
            slot = (slot + 1) & mask;
        }
    }
}

struct FusedInt64SumTable {
    direct_sums: Vec<f64>,
    direct_states: Vec<u8>,
    direct_keys: Vec<u16>,
    overflow: Option<OverflowMap>,
    null_key: Option<Option<f64>>,
}

impl FusedInt64SumTable {
    fn new() -> Self {
        Self {
            direct_sums: Vec::new(),
            direct_states: Vec::new(),
            direct_keys: Vec::new(),
            overflow: None,
            null_key: None,
        }
    }

    #[inline]
    fn ensure_direct(&mut self) {
        if self.direct_states.is_empty() {
            self.direct_sums = vec![0.0; DIRECT_CAP];
            self.direct_states = vec![0; DIRECT_CAP];
            self.direct_keys = Vec::with_capacity(1024);
        }
    }

    #[inline(always)]
    fn add_non_null(&mut self, key: i64, val: f64) {
        if (key as u64) < (DIRECT_CAP as u64) {
            let idx = key as usize;
            let st = &mut self.direct_states[idx];
            if *st == 2 {
                self.direct_sums[idx] += val;
            } else {
                if *st == 0 {
                    self.direct_keys.push(idx as u16);
                }
                *st = 2;
                self.direct_sums[idx] = val;
            }
        } else {
            self.overflow
                .get_or_insert_with(OverflowMap::new)
                .add(key, Some(val));
        }
    }

    #[inline]
    fn add_opt(&mut self, key: Option<i64>, val: Option<f64>) {
        let Some(key) = key else {
            match (&mut self.null_key, val) {
                (None, v) => self.null_key = Some(v),
                (Some(Some(acc)), Some(v)) => *acc += v,
                (Some(slot @ None), Some(v)) => *slot = Some(v),
                (Some(_), None) => {}
            }
            return;
        };
        if (key as u64) < (DIRECT_CAP as u64) {
            let idx = key as usize;
            let st = &mut self.direct_states[idx];
            if *st == 0 {
                self.direct_keys.push(idx as u16);
                if let Some(v) = val {
                    *st = 2;
                    self.direct_sums[idx] = v;
                } else {
                    *st = 1;
                }
            } else if let Some(v) = val {
                if *st == 2 {
                    self.direct_sums[idx] += v;
                } else {
                    *st = 2;
                    self.direct_sums[idx] = v;
                }
            }
        } else {
            self.overflow
                .get_or_insert_with(OverflowMap::new)
                .add(key, val);
        }
    }

    fn into_batch(self, schema: &SchemaRef) -> Result<Option<RecordBatch>> {
        let overflow_len = self.overflow.as_ref().map_or(0, |m| m.len);
        let total = self.direct_keys.len() + overflow_len + usize::from(self.null_key.is_some());
        if total == 0 {
            return Ok(None);
        }
        let mut key_builder = Int64Builder::with_capacity(total);
        let mut sum_builder = Float64Builder::with_capacity(total);

        for &idx in &self.direct_keys {
            let i = idx as usize;
            key_builder.append_value(i as i64);
            if self.direct_states[i] == 2 {
                sum_builder.append_value(self.direct_sums[i]);
            } else {
                sum_builder.append_null();
            }
        }
        if let Some(ov) = self.overflow {
            for i in 0..ov.keys.len() {
                let st = ov.states[i];
                if st != 0 {
                    key_builder.append_value(ov.keys[i]);
                    if st == 2 {
                        sum_builder.append_value(ov.sums[i]);
                    } else {
                        sum_builder.append_null();
                    }
                }
            }
        }
        if let Some(null_sum) = self.null_key {
            key_builder.append_null();
            match null_sum {
                Some(v) => sum_builder.append_value(v),
                None => sum_builder.append_null(),
            }
        }

        let batch = RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(key_builder.finish()),
                Arc::new(sum_builder.finish()),
            ],
        )?;
        Ok(Some(batch))
    }
}

fn accumulate_batch(
    table: &mut FusedInt64SumTable,
    batch: &RecordBatch,
    key_col: usize,
    val_col: usize,
    filter: &FusedFilter,
) -> Result<()> {
    table.ensure_direct();
    let len = batch.num_rows();
    let k_arr = batch
        .column(key_col)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| DataFusionError::Internal("expected Int64 group key".into()))?;
    let v_arr = batch
        .column(val_col)
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| DataFusionError::Internal("expected Float64 sum input".into()))?;
    let no_kv_nulls = k_arr.null_count() == 0 && v_arr.null_count() == 0;

    match filter {
        FusedFilter::None => {
            if no_kv_nulls {
                let ks = &k_arr.values()[..len];
                let vs = &v_arr.values()[..len];
                for (&k, &v) in ks.iter().zip(vs.iter()) {
                    table.add_non_null(k, v);
                }
            } else {
                for i in 0..len {
                    let k = k_arr.is_valid(i).then(|| k_arr.value(i));
                    let v = v_arr.is_valid(i).then(|| v_arr.value(i));
                    table.add_opt(k, v);
                }
            }
        }
        FusedFilter::Int64BitAndZero { col, mask, eq_zero } => {
            let f_arr = batch
                .column(*col)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| DataFusionError::Internal("expected Int64 filter column".into()))?;
            let mask = *mask;
            let eq_zero = *eq_zero;
            if no_kv_nulls && f_arr.null_count() == 0 {
                let fs = &f_arr.values()[..len];
                let ks = &k_arr.values()[..len];
                let vs = &v_arr.values()[..len];
                if eq_zero {
                    for ((&f, &k), &v) in fs.iter().zip(ks.iter()).zip(vs.iter()) {
                        if (f & mask) == 0 {
                            table.add_non_null(k, v);
                        }
                    }
                } else {
                    for ((&f, &k), &v) in fs.iter().zip(ks.iter()).zip(vs.iter()) {
                        if (f & mask) != 0 {
                            table.add_non_null(k, v);
                        }
                    }
                }
            } else {
                for i in 0..len {
                    if f_arr.is_valid(i) && (((f_arr.value(i) & mask) == 0) == eq_zero) {
                        let k = k_arr.is_valid(i).then(|| k_arr.value(i));
                        let v = v_arr.is_valid(i).then(|| v_arr.value(i));
                        table.add_opt(k, v);
                    }
                }
            }
        }
        FusedFilter::General(pred) => match pred.evaluate(batch)? {
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))) => {
                if no_kv_nulls {
                    let ks = &k_arr.values()[..len];
                    let vs = &v_arr.values()[..len];
                    for (&k, &v) in ks.iter().zip(vs.iter()) {
                        table.add_non_null(k, v);
                    }
                } else {
                    for i in 0..len {
                        let k = k_arr.is_valid(i).then(|| k_arr.value(i));
                        let v = v_arr.is_valid(i).then(|| v_arr.value(i));
                        table.add_opt(k, v);
                    }
                }
            }
            ColumnarValue::Scalar(_) => {}
            ColumnarValue::Array(arr) => {
                let bools = arr
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("filter predicate did not evaluate to Boolean".into())
                    })?;
                if no_kv_nulls {
                    let ks = &k_arr.values()[..len];
                    let vs = &v_arr.values()[..len];
                    if bools.null_count() == 0 {
                        for i in bools.values().set_indices() {
                            table.add_non_null(ks[i], vs[i]);
                        }
                    } else {
                        for i in 0..len {
                            if bools.is_valid(i) && bools.value(i) {
                                table.add_non_null(ks[i], vs[i]);
                            }
                        }
                    }
                } else {
                    for i in 0..len {
                        if bools.is_valid(i) && bools.value(i) {
                            let k = k_arr.is_valid(i).then(|| k_arr.value(i));
                            let v = v_arr.is_valid(i).then(|| v_arr.value(i));
                            table.add_opt(k, v);
                        }
                    }
                }
            }
        },
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Array, Float64Array, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;

    use crate::NativeSession;

    #[tokio::test]
    async fn fuses_filter_and_partial_aggregate_with_exact_null_and_overflow_semantics() {
        let session = NativeSession::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("k", DataType::Int64, true),
            Field::new("val", DataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![
                    Some(0),
                    Some(1),
                    Some(2),
                    Some(4),
                    Some(6),
                    Some(8),
                    Some(10),
                    Some(12),
                    Some(14),
                    None,
                ])),
                Arc::new(Int64Array::from(vec![
                    Some(5),
                    Some(5),
                    Some(5),
                    Some(7),       // all-NULL sum group
                    Some(-100),    // negative key -> overflow map
                    Some(50_000),  // >= DIRECT_CAP -> overflow map
                    Some(50_000),  // second entry in overflow map
                    None,          // NULL group key with non-null val
                    None,          // NULL group key with null val
                    Some(5),       // filtered out because id IS NULL
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(1.5),
                    Some(999.0),   // filtered out because id=1 is odd
                    Some(2.5),
                    None,
                    Some(10.0),
                    Some(3.25),
                    Some(4.75),
                    Some(7.0),
                    None,
                    Some(100.0),
                ])),
            ],
        )
        .expect("batch");
        session
            .register_batches("fact", schema, vec![vec![batch]])
            .expect("register");

        let q = "SELECT k, sum(val) AS s FROM fact WHERE id % 2 = 0 GROUP BY k ORDER BY k NULLS LAST";
        let explain = session
            .sql(&format!("EXPLAIN {q}"))
            .await
            .expect("explain")
            .collect()
            .await
            .expect("collect explain");
        let explain_str = format!("{explain:?}");
        assert!(
            explain_str.contains("SparkFusedPartialAggExec"),
            "expected SparkFusedPartialAggExec in plan:\n{explain_str}"
        );

        let batches = session.sql(q).await.expect("sql").collect().await.expect("collect");
        let mut rows: Vec<(Option<i64>, Option<f64>)> = Vec::new();
        for b in batches {
            let ks = b.column(0).as_any().downcast_ref::<Int64Array>().expect("k");
            let ss = b.column(1).as_any().downcast_ref::<Float64Array>().expect("s");
            for i in 0..b.num_rows() {
                rows.push((
                    ks.is_valid(i).then(|| ks.value(i)),
                    ss.is_valid(i).then(|| ss.value(i)),
                ));
            }
        }
        assert_eq!(
            rows,
            vec![
                (Some(-100), Some(10.0)),
                (Some(5), Some(4.0)),
                (Some(7), None),
                (Some(50_000), Some(8.0)),
                (None, Some(7.0)),
            ]
        );
    }

    #[tokio::test]
    async fn fuses_high_cardinality_overflow_keys_above_direct_cap() {
        let session = NativeSession::new();
        let n = 50_000_i64;
        let ids: Vec<i64> = (0..n * 2).collect();
        // 50,000 distinct keys spanning both direct (0..16384) and overflow (>= 16384 + negatives).
        let ks: Vec<i64> = ids.iter().map(|&i| (i / 2) - 5_000).collect();
        let vals: Vec<f64> = ids.iter().map(|&i| if i % 2 == 0 { 1.25 } else { 999.0 }).collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("k", DataType::Int64, false),
            Field::new("val", DataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Int64Array::from(ks)),
                Arc::new(Float64Array::from(vals)),
            ],
        )
        .expect("batch");
        session
            .register_batches("big_fact", schema, vec![vec![batch]])
            .expect("register");

        let batches = session
            .sql("SELECT count(*), sum(s) FROM (SELECT k, sum(val) AS s FROM big_fact WHERE id % 2 = 0 GROUP BY k)")
            .await
            .expect("sql")
            .collect()
            .await
            .expect("collect");
        let cnt = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("cnt")
            .value(0);
        let total = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("sum")
            .value(0);
        assert_eq!(cnt, n);
        assert!((total - (n as f64) * 1.25).abs() < 1e-6, "total={total}");
    }
}
