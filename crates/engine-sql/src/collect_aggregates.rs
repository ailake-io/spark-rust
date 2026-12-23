//! Bounded native Spark SQL `collect_list` and `collect_set` aggregates.
//!
//! Both aggregates ignore top-level NULL values. `collect_list` preserves
//! repeated values in input order; `collect_set` retains the first
//! occurrence of each value. Grouped aggregation reuses DataFusion's
//! `array_agg` groups accumulators (stable arrival order), with empty groups
//! returned as `[]` like Spark. Spark has no item limit; since the session
//! runs without a bounded memory pool, the live state of all collect_* and
//! listagg(DISTINCT) accumulators together is bounded by
//! `SPARK_RUST_COLLECT_MAX_BYTES` (default 1 GiB, Spark local mode's default
//! driver memory).

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, ListArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::functions_aggregate::array_agg::ArrayAgg;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature, TypeSignature, Volatility,
};
use datafusion::common::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

/// Byte budget shared by every live collect/listagg accumulator.
fn max_state_bytes() -> usize {
    static LIMIT: OnceLock<usize> = OnceLock::new();
    *LIMIT.get_or_init(|| {
        std::env::var("SPARK_RUST_COLLECT_MAX_BYTES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(1 << 30)
    })
}

static STATE_BYTES: AtomicUsize = AtomicUsize::new(0);

/// One accumulator's share of the shared state budget, released on drop.
#[derive(Debug, Default)]
pub(crate) struct Budget(usize);

impl Budget {
    /// Records that the accumulator now holds `bytes`.
    pub(crate) fn set(&mut self, bytes: usize, name: &str) -> Result<()> {
        if bytes > self.0 {
            let delta = bytes - self.0;
            if STATE_BYTES.fetch_add(delta, Ordering::Relaxed) + delta > max_state_bytes() {
                STATE_BYTES.fetch_sub(delta, Ordering::Relaxed);
                return Err(DataFusionError::ResourcesExhausted(format!(
                    "{name} state exceeds {} bytes (SPARK_RUST_COLLECT_MAX_BYTES)",
                    max_state_bytes()
                )));
            }
        } else {
            STATE_BYTES.fetch_sub(self.0 - bytes, Ordering::Relaxed);
        }
        self.0 = bytes;
        Ok(())
    }

    /// `set` once `bytes` outgrew the charge by 64 KiB: lets per-value loops
    /// stop early without an atomic per value.
    pub(crate) fn grow(&mut self, bytes: usize, name: &str) -> Result<()> {
        if bytes > self.0.saturating_add(64 << 10) {
            self.set(bytes, name)?;
        }
        Ok(())
    }
}

impl Drop for Budget {
    fn drop(&mut self) {
        STATE_BYTES.fetch_sub(self.0, Ordering::Relaxed);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum CollectKind {
    List,
    Set,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct CollectAggregateFunction {
    kind: CollectKind,
    signature: Signature,
}

impl CollectAggregateFunction {
    pub(crate) fn list() -> Self {
        Self::new(CollectKind::List)
    }

    pub(crate) fn set() -> Self {
        Self::new(CollectKind::Set)
    }

    fn new(kind: CollectKind) -> Self {
        Self {
            kind,
            signature: Signature::new(TypeSignature::Any(1), Volatility::Immutable),
        }
    }

    fn name_for(&self) -> &'static str {
        match self.kind {
            CollectKind::List => "collect_list",
            CollectKind::Set => "collect_set",
        }
    }
}

impl AggregateUDFImpl for CollectAggregateFunction {
    fn name(&self) -> &str {
        self.name_for()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        let [element_type] = argument_types else {
            return Err(DataFusionError::Plan(format!(
                "{} expects one argument, got {}",
                self.name(),
                argument_types.len()
            )));
        };
        Ok(DataType::List(Arc::new(Field::new(
            "item",
            element_type.clone(),
            true,
        ))))
    }

    fn return_field(&self, arguments: &[FieldRef]) -> Result<FieldRef> {
        let [input] = arguments else {
            return Err(DataFusionError::Plan(format!(
                "{} expects one argument, got {}",
                self.name(),
                arguments.len()
            )));
        };
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(&[input.data_type().clone()])?,
            false,
        )))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let DataType::List(item_field) = args.return_field.data_type() else {
            return Err(DataFusionError::Internal(format!(
                "{} return type was not a list",
                self.name()
            )));
        };
        Ok(vec![Arc::new(Field::new(
            format!("{}_state", args.name),
            DataType::List(Arc::clone(item_field)),
            true,
        ))])
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        args.order_bys.is_empty() && !(self.kind == CollectKind::List && args.is_distinct)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        let args = AccumulatorArgs {
            ignore_nulls: true,
            is_distinct: self.kind == CollectKind::Set,
            ..args
        };
        Ok(Box::new(EmptyAsEmptyList {
            inner: ArrayAgg::default().create_groups_accumulator(args)?,
            name: self.name_for(),
            bytes: 0,
            groups: 0,
            budget: Budget::default(),
        }))
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let DataType::List(item_field) = args.return_field.data_type() else {
            return Err(DataFusionError::Internal(format!(
                "{} return type was not a list",
                self.name()
            )));
        };
        Ok(Box::new(CollectAccumulator {
            element_type: item_field.data_type().clone(),
            values: Vec::new(),
            start: 0,
            seen: (self.kind == CollectKind::Set).then(HashMap::new),
            bytes: 0,
            budget: Budget::default(),
        }))
    }
}

#[derive(Debug)]
struct CollectAccumulator {
    element_type: DataType,
    values: Vec<ScalarValue>,
    /// Values before `start` left a sliding window frame (collect_list).
    start: usize,
    /// collect_set: occurrences of each value in the frame.
    seen: Option<HashMap<ScalarValue, usize>>,
    bytes: usize,
    budget: Budget,
}

impl CollectAccumulator {
    fn add(&mut self, value: ScalarValue) -> Result<()> {
        if value.is_null() {
            return Ok(());
        }
        if let Some(seen) = &mut self.seen {
            let count = seen.entry(value.clone()).or_insert(0);
            *count += 1;
            if *count > 1 {
                return Ok(());
            }
        }
        if self.values.len() >= i32::MAX as usize {
            return Err(DataFusionError::Execution(
                "collect aggregate exceeds the array length limit".into(),
            ));
        }
        self.bytes = self.bytes.saturating_add(value.size());
        self.budget.grow(self.bytes, "collect aggregate")?;
        self.values.push(value);
        Ok(())
    }

    fn output(&self) -> ScalarValue {
        ScalarValue::List(ScalarValue::new_list(
            &self.values[self.start..],
            &self.element_type,
            true,
        ))
    }

    fn charge(&mut self) -> Result<()> {
        let bytes = self.size();
        self.budget.set(bytes, "collect aggregate")
    }
}

impl Accumulator for CollectAccumulator {
    fn update_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let [values] = arrays else {
            return Err(DataFusionError::Internal(format!(
                "collect aggregate expects one input array, got {}",
                arrays.len()
            )));
        };
        for row in 0..values.len() {
            self.add(ScalarValue::try_from_array(values, row)?)?;
        }
        self.charge()
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(self.output())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    /// Window frames retract their oldest rows first, so collect_list drops
    /// values from the front.
    fn retract_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let [values] = arrays else {
            return Err(DataFusionError::Internal(
                "collect aggregate retract expects one input array".into(),
            ));
        };
        for row in 0..values.len() {
            if values.is_null(row) {
                continue;
            }
            if let Some(seen) = &mut self.seen {
                let value = ScalarValue::try_from_array(values, row)?;
                let Some(count) = seen.get_mut(&value) else {
                    continue;
                };
                *count -= 1;
                if *count == 0 {
                    seen.remove(&value);
                    if let Some(index) = self.values.iter().position(|v| v == &value) {
                        self.bytes = self.bytes.saturating_sub(value.size());
                        self.values.remove(index);
                    }
                }
                continue;
            }
            if let Some(slot) = self.values.get_mut(self.start) {
                // Free the payload now; the slot goes with the next drain.
                let value = std::mem::replace(slot, ScalarValue::Null);
                self.bytes = self.bytes.saturating_sub(value.size());
                self.start += 1;
            }
        }
        // Reclaim the retracted prefix once it dominates.
        if self.start > 1024 && self.start * 2 > self.values.len() {
            self.values.drain(..self.start);
            self.start = 0;
        }
        self.charge()
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self.bytes
            + self.values.len() * std::mem::size_of::<ScalarValue>()
            + self.seen.as_ref().map_or(0, |seen| {
                seen.len() * std::mem::size_of::<ScalarValue>() + self.bytes
            })
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.output()])
    }

    fn merge_batch(&mut self, states: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let [states] = states else {
            return Err(DataFusionError::Internal(format!(
                "collect aggregate merge expects one state array, got {}",
                states.len()
            )));
        };
        let states = states
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| DataFusionError::Internal("collect state was not a list".into()))?;
        for row in 0..states.len() {
            if states.is_null(row) {
                continue;
            }
            let values = states.value(row);
            for index in 0..values.len() {
                self.add(ScalarValue::try_from_array(&values, index)?)?;
            }
        }
        self.charge()
    }
}

/// array_agg yields NULL for a group with no values; Spark's collect_* yield
/// `[]`. Empty groups have equal offsets, so dropping the null buffer is
/// enough. State keeps its nulls (convert_to_state marks skipped rows null).
///
/// The inner accumulator keeps each input array alive, so the budget charges
/// whole arrays (`get_array_memory_size` counts view data buffers, which the
/// inner `size()` misses) plus an (group, row) entry per row.
struct EmptyAsEmptyList {
    inner: Box<dyn GroupsAccumulator>,
    name: &'static str,
    bytes: usize,
    groups: usize,
    budget: Budget,
}

impl EmptyAsEmptyList {
    fn charge(&mut self, array: &ArrayRef, total_num_groups: usize) -> Result<()> {
        self.groups = self.groups.max(total_num_groups);
        self.bytes = self
            .bytes
            .saturating_add(array.get_array_memory_size())
            .saturating_add(array.len() * 8);
        self.budget.set(self.bytes, self.name)
    }

    fn emitted(&mut self, emit_to: EmitTo) -> Result<()> {
        match emit_to {
            EmitTo::All => (self.bytes, self.groups) = (0, 0),
            EmitTo::First(n) => {
                let left = self.groups.saturating_sub(n);
                self.bytes =
                    (self.bytes as u128 * left as u128 / self.groups.max(1) as u128) as usize;
                self.groups = left;
            }
        }
        self.budget.set(self.bytes, self.name)
    }
}

impl GroupsAccumulator for EmptyAsEmptyList {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.charge(&values[0], total_num_groups)?;
        self.inner
            .update_batch(values, group_indices, opt_filter, total_num_groups)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let (field, offsets, values, _) = self
            .inner
            .evaluate(emit_to)?
            .as_list::<i32>()
            .clone()
            .into_parts();
        self.emitted(emit_to)?;
        Ok(Arc::new(ListArray::new(field, offsets, values, None)))
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let state = self.inner.state(emit_to)?;
        self.emitted(emit_to)?;
        Ok(state)
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        self.charge(&values[0], total_num_groups)?;
        self.inner
            .merge_batch(values, group_indices, total_num_groups)
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        self.inner.convert_to_state(values, opt_filter)
    }

    fn size(&self) -> usize {
        self.inner.size()
    }
}
