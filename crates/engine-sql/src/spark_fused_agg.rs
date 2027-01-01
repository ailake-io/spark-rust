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
    Array, ArrayRef, BooleanArray, Float64Array, Float64Builder, Int32Array, Int32Builder,
    Int64Array, Int64Builder, RecordBatch,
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
            if let Some(fused) = try_fuse_aggregate(agg)? {
                return Ok(Transformed::yes(Arc::new(fused) as Arc<dyn ExecutionPlan>));
            }
            if let Some(fused) = try_fuse_int32_pair_aggregate(agg)? {
                return Ok(Transformed::yes(Arc::new(fused) as Arc<dyn ExecutionPlan>));
            }
            Ok(Transformed::no(plan))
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
                let d_sums = &mut table.direct_sums[..DIRECT_CAP];
                let d_states = &mut table.direct_states[..DIRECT_CAP];
                let d_keys = &mut table.direct_keys;
                let overflow = &mut table.overflow;
                if eq_zero {
                    for i in 0..len {
                        if (fs[i] & mask) == 0 {
                            let k = ks[i];
                            let v = vs[i];
                            if (k as u64) < (DIRECT_CAP as u64) {
                                let idx = k as usize;
                                let st = &mut d_states[idx];
                                if *st == 2 {
                                    d_sums[idx] += v;
                                } else {
                                    if *st == 0 {
                                        d_keys.push(idx as u16);
                                    }
                                    *st = 2;
                                    d_sums[idx] = v;
                                }
                            } else {
                                overflow.get_or_insert_with(OverflowMap::new).add(k, Some(v));
                            }
                        }
                    }
                } else {
                    for i in 0..len {
                        if (fs[i] & mask) != 0 {
                            let k = ks[i];
                            let v = vs[i];
                            if (k as u64) < (DIRECT_CAP as u64) {
                                let idx = k as usize;
                                let st = &mut d_states[idx];
                                if *st == 2 {
                                    d_sums[idx] += v;
                                } else {
                                    if *st == 0 {
                                        d_keys.push(idx as u16);
                                    }
                                    *st = 2;
                                    d_sums[idx] = v;
                                }
                            } else {
                                overflow.get_or_insert_with(OverflowMap::new).add(k, Some(v));
                            }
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

// ---------------------------------------------------------------------------
// Multi-key Int32 fused partial aggregate (sum/min/max/count + Int32 filter)
// ---------------------------------------------------------------------------

const PAIR_K0_CAP: usize = 16;
const PAIR_K1_CAP: usize = 1024;
const PAIR_DIRECT_CAP: usize = PAIR_K0_CAP * PAIR_K1_CAP; // 16,384 slots (~278 KB L2-resident)

#[derive(Clone, Copy, Debug)]
enum CmpOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl CmpOp {
    fn flip(self) -> Self {
        match self {
            Self::Eq => Self::Eq,
            Self::NotEq => Self::NotEq,
            Self::Lt => Self::Gt,
            Self::LtEq => Self::GtEq,
            Self::Gt => Self::Lt,
            Self::GtEq => Self::LtEq,
        }
    }

    #[inline(always)]
    fn eval_i32(self, lhs: i32, rhs: i32) -> bool {
        match self {
            Self::Eq => lhs == rhs,
            Self::NotEq => lhs != rhs,
            Self::Lt => lhs < rhs,
            Self::LtEq => lhs <= rhs,
            Self::Gt => lhs > rhs,
            Self::GtEq => lhs >= rhs,
        }
    }
}

#[derive(Clone, Debug)]
enum PairFusedFilter {
    None,
    Int32Cmp { col: usize, op: CmpOp, rhs: i32 },
    General(Arc<dyn PhysicalExpr>),
}

#[derive(Clone, Copy, Debug)]
enum PairAggOp {
    CountStar,
    SumF64(usize),
    MinF64(usize),
    MaxF64(usize),
}

fn extract_int32_cmp(expr: &dyn PhysicalExpr, schema: &SchemaRef) -> Option<(usize, CmpOp, i32)> {
    let bin = expr.downcast_ref::<BinaryExpr>()?;
    let op = match bin.op() {
        Operator::Eq => CmpOp::Eq,
        Operator::NotEq => CmpOp::NotEq,
        Operator::Lt => CmpOp::Lt,
        Operator::LtEq => CmpOp::LtEq,
        Operator::Gt => CmpOp::Gt,
        Operator::GtEq => CmpOp::GtEq,
        _ => return None,
    };
    if let (Some(c), Some(lit)) = (
        bin.left().downcast_ref::<Column>(),
        bin.right().downcast_ref::<Literal>(),
    ) {
        if schema.field(c.index()).data_type() == &DataType::Int32 {
            if let ScalarValue::Int32(Some(rhs)) = lit.value() {
                return Some((c.index(), op, *rhs));
            }
        }
    }
    if let (Some(lit), Some(c)) = (
        bin.left().downcast_ref::<Literal>(),
        bin.right().downcast_ref::<Column>(),
    ) {
        if schema.field(c.index()).data_type() == &DataType::Int32 {
            if let ScalarValue::Int32(Some(rhs)) = lit.value() {
                return Some((c.index(), op.flip(), *rhs));
            }
        }
    }
    None
}

fn try_fuse_int32_pair_aggregate(
    agg: &AggregateExec,
) -> Result<Option<SparkFusedInt32PairAggExec>> {
    if *agg.mode() != AggregateMode::Partial || agg.fetch().is_some() {
        return Ok(None);
    }
    if agg.filter_expr().iter().any(|f| f.is_some()) {
        return Ok(None);
    }
    let group_by = agg.group_expr();
    if !group_by.is_single() || group_by.expr().len() != 2 {
        return Ok(None);
    }
    let aggr_exprs = agg.aggr_expr();
    if aggr_exprs.is_empty() || aggr_exprs.len() > 3 {
        return Ok(None);
    }
    let (Some(g0), Some(g1)) = (
        group_by.expr()[0].0.downcast_ref::<Column>(),
        group_by.expr()[1].0.downcast_ref::<Column>(),
    ) else {
        return Ok(None);
    };
    let agg_in_schema = agg.input().schema();
    if agg_in_schema.field(g0.index()).data_type() != &DataType::Int32
        || agg_in_schema.field(g1.index()).data_type() != &DataType::Int32
    {
        return Ok(None);
    }
    let out_schema = agg.schema();
    if out_schema.fields().len() != 2 + aggr_exprs.len()
        || out_schema.field(0).data_type() != &DataType::Int32
        || out_schema.field(1).data_type() != &DataType::Int32
    {
        return Ok(None);
    }

    let mut raw_ops = Vec::with_capacity(aggr_exprs.len());
    for aggr in aggr_exprs {
        if aggr.is_distinct() || !aggr.order_bys().is_empty() {
            return Ok(None);
        }
        let state_fields = aggr.state_fields()?;
        if state_fields.len() != 1 {
            return Ok(None);
        }
        let args = aggr.expressions();
        if args.len() != 1 {
            return Ok(None);
        }
        match aggr.fun().name() {
            "count" if state_fields[0].data_type() == &DataType::Int64 => {
                let Some(lit) = args[0].downcast_ref::<Literal>() else {
                    return Ok(None);
                };
                if lit.value().is_null() {
                    return Ok(None);
                }
                raw_ops.push(PairAggOp::CountStar);
            }
            "sum" | "min" | "max" if state_fields[0].data_type() == &DataType::Float64 => {
                let Some(col) = args[0].downcast_ref::<Column>() else {
                    return Ok(None);
                };
                if agg_in_schema.field(col.index()).data_type() != &DataType::Float64 {
                    return Ok(None);
                }
                raw_ops.push(match aggr.fun().name() {
                    "sum" => PairAggOp::SumF64(col.index()),
                    "min" => PairAggOp::MinF64(col.index()),
                    _ => PairAggOp::MaxF64(col.index()),
                });
            }
            _ => return Ok(None),
        }
    }

    let agg_input = agg.input();
    let (input, k0_col, k1_col, ops, filter) =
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
            let k0 = map_col(g0.index());
            let k1 = map_col(g1.index());
            let child_schema = child.schema();
            if child_schema.field(k0).data_type() != &DataType::Int32
                || child_schema.field(k1).data_type() != &DataType::Int32
            {
                return Ok(None);
            }
            let mapped_ops = raw_ops
                .into_iter()
                .map(|op| match op {
                    PairAggOp::CountStar => PairAggOp::CountStar,
                    PairAggOp::SumF64(c) => PairAggOp::SumF64(map_col(c)),
                    PairAggOp::MinF64(c) => PairAggOp::MinF64(map_col(c)),
                    PairAggOp::MaxF64(c) => PairAggOp::MaxF64(map_col(c)),
                })
                .collect::<Vec<_>>();
            let pred = filter_exec.predicate();
            let f = match extract_int32_cmp(pred.as_ref(), &child_schema) {
                Some((col, op, rhs)) => PairFusedFilter::Int32Cmp { col, op, rhs },
                None => PairFusedFilter::General(Arc::clone(pred)),
            };
            (child, k0, k1, mapped_ops, f)
        } else {
            (
                Arc::clone(agg_input),
                g0.index(),
                g1.index(),
                raw_ops,
                PairFusedFilter::None,
            )
        };

    Ok(Some(SparkFusedInt32PairAggExec {
        input,
        k0_col,
        k1_col,
        ops,
        filter,
        schema: out_schema,
        properties: Arc::clone(agg.properties()),
    }))
}

#[derive(Debug)]
struct SparkFusedInt32PairAggExec {
    input: Arc<dyn ExecutionPlan>,
    k0_col: usize,
    k1_col: usize,
    ops: Vec<PairAggOp>,
    filter: PairFusedFilter,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for SparkFusedInt32PairAggExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "SparkFusedInt32PairAggExec: gby=[@{}, @{}], aggrs={}",
            self.k0_col,
            self.k1_col,
            self.ops.len()
        )
    }
}

impl ExecutionPlan for SparkFusedInt32PairAggExec {
    fn name(&self) -> &str {
        "SparkFusedInt32PairAggExec"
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
        if let PairFusedFilter::General(pred) = &self.filter {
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
                k0_col: self.k0_col,
                k1_col: self.k1_col,
                ops: self.ops.clone(),
                filter: self.filter.clone(),
                schema: Arc::clone(&self.schema),
                properties: Arc::clone(&self.properties),
            })),
            _ => Err(DataFusionError::Internal(
                "SparkFusedInt32PairAggExec takes one child".into(),
            )),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let mut input_stream = self.input.execute(partition, context)?;
        let k0_col = self.k0_col;
        let k1_col = self.k1_col;
        let ops = self.ops.clone();
        let filter = self.filter.clone();
        let schema = Arc::clone(&self.schema);

        let out = futures::stream::once(async move {
            let mut table = PairAggTable::new();
            while let Some(batch) = input_stream.next().await {
                let batch = batch?;
                if batch.num_rows() == 0 {
                    continue;
                }
                accumulate_pair_batch(&mut table, &batch, k0_col, k1_col, &ops, &filter)?;
            }
            table.into_batch(&ops, &schema)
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

#[derive(Clone, Copy, Default)]
struct PairSlot {
    vals: [f64; 3],
    counts: [i64; 3],
    has_val: u8, // bitmask for aggs 0..3
}

struct PairAggTable {
    direct_seen: Vec<u8>,
    direct_slots: Vec<PairSlot>,
    direct_keys: Vec<u16>,
    overflow: std::collections::HashMap<(Option<i32>, Option<i32>), PairSlot>,
}

impl PairAggTable {
    fn new() -> Self {
        Self {
            direct_seen: Vec::new(),
            direct_slots: Vec::new(),
            direct_keys: Vec::new(),
            overflow: std::collections::HashMap::new(),
        }
    }

    #[inline]
    fn ensure_direct(&mut self) {
        if self.direct_seen.is_empty() {
            self.direct_seen = vec![0; PAIR_DIRECT_CAP];
            self.direct_slots = vec![PairSlot::default(); PAIR_DIRECT_CAP];
            self.direct_keys = Vec::with_capacity(4096);
        }
    }

    #[inline(always)]
    fn slot_mut(&mut self, k0: Option<i32>, k1: Option<i32>) -> &mut PairSlot {
        if let (Some(a), Some(b)) = (k0, k1) {
            if (a as u32) < (PAIR_K0_CAP as u32) && (b as u32) < (PAIR_K1_CAP as u32) {
                let idx = ((a as usize) << 10) | (b as usize);
                if self.direct_seen[idx] == 0 {
                    self.direct_seen[idx] = 1;
                    self.direct_keys.push(idx as u16);
                }
                return &mut self.direct_slots[idx];
            }
        }
        self.overflow.entry((k0, k1)).or_default()
    }

    fn into_batch(self, ops: &[PairAggOp], schema: &SchemaRef) -> Result<Option<RecordBatch>> {
        let total = self.direct_keys.len() + self.overflow.len();
        if total == 0 {
            return Ok(None);
        }
        let mut k0_b = Int32Builder::with_capacity(total);
        let mut k1_b = Int32Builder::with_capacity(total);
        let mut slots = Vec::with_capacity(total);

        for &idx in &self.direct_keys {
            let i = idx as usize;
            k0_b.append_value((i >> 10) as i32);
            k1_b.append_value((i & 1023) as i32);
            slots.push(self.direct_slots[i]);
        }
        for ((k0, k1), slot) in self.overflow {
            k0_b.append_option(k0);
            k1_b.append_option(k1);
            slots.push(slot);
        }

        let mut cols: Vec<ArrayRef> = Vec::with_capacity(2 + ops.len());
        cols.push(Arc::new(k0_b.finish()));
        cols.push(Arc::new(k1_b.finish()));
        for (a_idx, op) in ops.iter().enumerate() {
            match op {
                PairAggOp::CountStar => {
                    let mut b = Int64Builder::with_capacity(slots.len());
                    for s in &slots {
                        b.append_value(s.counts[a_idx]);
                    }
                    cols.push(Arc::new(b.finish()));
                }
                PairAggOp::SumF64(_) | PairAggOp::MinF64(_) | PairAggOp::MaxF64(_) => {
                    let mut b = Float64Builder::with_capacity(slots.len());
                    let bit = 1u8 << a_idx;
                    for s in &slots {
                        if (s.has_val & bit) != 0 {
                            b.append_value(s.vals[a_idx]);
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

#[inline(always)]
fn update_pair_slot_val(slot: &mut PairSlot, a_idx: usize, op: PairAggOp, val: Option<f64>) {
    match op {
        PairAggOp::CountStar => slot.counts[a_idx] += 1,
        PairAggOp::SumF64(_) => {
            if let Some(v) = val {
                let bit = 1u8 << a_idx;
                if (slot.has_val & bit) != 0 {
                    slot.vals[a_idx] += v;
                } else {
                    slot.has_val |= bit;
                    slot.vals[a_idx] = v;
                }
            }
        }
        PairAggOp::MinF64(_) => {
            if let Some(v) = val {
                let bit = 1u8 << a_idx;
                if (slot.has_val & bit) != 0 {
                    let cur = slot.vals[a_idx];
                    if v.total_cmp(&cur).is_lt() {
                        slot.vals[a_idx] = v;
                    }
                } else {
                    slot.has_val |= bit;
                    slot.vals[a_idx] = v;
                }
            }
        }
        PairAggOp::MaxF64(_) => {
            if let Some(v) = val {
                let bit = 1u8 << a_idx;
                if (slot.has_val & bit) != 0 {
                    let cur = slot.vals[a_idx];
                    if v.total_cmp(&cur).is_gt() {
                        slot.vals[a_idx] = v;
                    }
                } else {
                    slot.has_val |= bit;
                    slot.vals[a_idx] = v;
                }
            }
        }
    }
}

fn accumulate_pair_batch(
    table: &mut PairAggTable,
    batch: &RecordBatch,
    k0_col: usize,
    k1_col: usize,
    ops: &[PairAggOp],
    filter: &PairFusedFilter,
) -> Result<()> {
    table.ensure_direct();
    let len = batch.num_rows();
    let k0_arr = batch
        .column(k0_col)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| DataFusionError::Internal("expected Int32 group key 0".into()))?;
    let k1_arr = batch
        .column(k1_col)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| DataFusionError::Internal("expected Int32 group key 1".into()))?;

    // Ultra-fast specialized path for `[SumF64(v), MaxF64(v)]` (same column) + Int32Cmp filter
    // with non-null inputs (e.g. bd01_scan_gb_50m).
    if let (
        [PairAggOp::SumF64(vc0), PairAggOp::MaxF64(vc1)],
        PairFusedFilter::Int32Cmp { col, op, rhs },
    ) = (ops, filter)
    {
        if vc0 == vc1 {
            let f_arr = batch
                .column(*col)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| DataFusionError::Internal("expected Int32 filter col".into()))?;
            let v_arr = batch
                .column(*vc0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| DataFusionError::Internal("expected Float64 agg col".into()))?;
            if k0_arr.null_count() == 0
                && k1_arr.null_count() == 0
                && f_arr.null_count() == 0
                && v_arr.null_count() == 0
            {
                let fs = &f_arr.values()[..len];
                let k0s = &k0_arr.values()[..len];
                let k1s = &k1_arr.values()[..len];
                let vs = &v_arr.values()[..len];
                let seen = &mut table.direct_seen[..PAIR_DIRECT_CAP];
                let slots = &mut table.direct_slots[..PAIR_DIRECT_CAP];
                let keys = &mut table.direct_keys;
                let overflow = &mut table.overflow;
                let cmp_op = *op;
                let cmp_rhs = *rhs;

                for i in 0..len {
                    if !cmp_op.eval_i32(fs[i], cmp_rhs) {
                        continue;
                    }
                    let a = k0s[i];
                    let b = k1s[i];
                    let v = vs[i];
                    if (a as u32) < (PAIR_K0_CAP as u32) && (b as u32) < (PAIR_K1_CAP as u32) {
                        let idx = ((a as usize) << 10) | (b as usize);
                        let slot = &mut slots[idx];
                        if seen[idx] == 0 {
                            seen[idx] = 1;
                            keys.push(idx as u16);
                            slot.has_val = 0b11;
                            slot.vals[0] = v;
                            slot.vals[1] = v;
                        } else {
                            slot.vals[0] += v;
                            if v > slot.vals[1] || v.is_nan() {
                                slot.vals[1] = v;
                            }
                        }
                    } else {
                        let slot = overflow.entry((Some(a), Some(b))).or_default();
                        update_pair_slot_val(slot, 0, PairAggOp::SumF64(*vc0), Some(v));
                        update_pair_slot_val(slot, 1, PairAggOp::MaxF64(*vc1), Some(v));
                    }
                }
                return Ok(());
            }
        }
    }

    // General exact path for all other filter / null / agg combinations.
    let agg_arrays: Vec<Option<&Float64Array>> = ops
        .iter()
        .map(|op| match *op {
            PairAggOp::CountStar => Ok(None),
            PairAggOp::SumF64(c) | PairAggOp::MinF64(c) | PairAggOp::MaxF64(c) => {
                let arr = batch
                    .column(c)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| DataFusionError::Internal("expected Float64 agg col".into()))?;
                Ok(Some(arr))
            }
        })
        .collect::<Result<_>>()?;

    let mut feed_row = |i: usize| {
        let k0 = k0_arr.is_valid(i).then(|| k0_arr.value(i));
        let k1 = k1_arr.is_valid(i).then(|| k1_arr.value(i));
        let slot = table.slot_mut(k0, k1);
        for (a_idx, (&op, arr)) in ops.iter().zip(agg_arrays.iter()).enumerate() {
            let v = arr.and_then(|a| a.is_valid(i).then(|| a.value(i)));
            update_pair_slot_val(slot, a_idx, op, v);
        }
    };

    match filter {
        PairFusedFilter::None => {
            for i in 0..len {
                feed_row(i);
            }
        }
        PairFusedFilter::Int32Cmp { col, op, rhs } => {
            let f_arr = batch
                .column(*col)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| DataFusionError::Internal("expected Int32 filter col".into()))?;
            for i in 0..len {
                if f_arr.is_valid(i) && op.eval_i32(f_arr.value(i), *rhs) {
                    feed_row(i);
                }
            }
        }
        PairFusedFilter::General(pred) => match pred.evaluate(batch)? {
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))) => {
                for i in 0..len {
                    feed_row(i);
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
                for i in 0..len {
                    if bools.is_valid(i) && bools.value(i) {
                        feed_row(i);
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
