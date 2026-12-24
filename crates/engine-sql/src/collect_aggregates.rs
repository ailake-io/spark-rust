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

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, ListArray, UInt32Array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::common::{HashMap, HashSet};
use datafusion::functions_aggregate::array_agg::ArrayAgg;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature, TypeSignature, Volatility,
};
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
        // Spark's `containsNull = false`: NULL inputs are skipped.
        Ok(DataType::List(Arc::new(Field::new(
            "item",
            element_type.clone(),
            false,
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
            DataType::List(Arc::new(item_field.as_ref().clone().with_nullable(true))),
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
            partials: Vec::new(),
        }))
    }

    /// Whole-input aggregates and growing window frames: keep input arrays
    /// (collect_set: only first occurrences, found by Arrow row bytes).
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let DataType::List(item_field) = args.return_field.data_type() else {
            return Err(DataFusionError::Internal(format!(
                "{} return type was not a list",
                self.name()
            )));
        };
        let element_type = item_field.data_type().clone();
        let set = self.kind == CollectKind::Set;
        let empty = datafusion::arrow::array::new_empty_array(&element_type);
        let fixed = set && fixed_width_key(empty.as_ref()).is_some();
        let seen = match self.kind {
            CollectKind::Set if !fixed => {
                match RowConverter::new(vec![SortField::new(element_type.clone())]) {
                    Ok(converter) => Some((converter, HashSet::new())),
                    Err(_) => return self.create_sliding_accumulator(args),
                }
            }
            _ => None,
        };
        Ok(Box::new(ArrayCollect {
            element_type,
            arrays: Vec::new(),
            set,
            fixed: fixed.then(HashSet::new),
            seen,
            bytes: 0,
            budget: Budget::default(),
            partial: 0,
        }))
    }

    /// Sliding window frames retract from the front.
    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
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
            partial: 0,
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
    /// Largest partial set merged (0: none).
    partial: usize,
}

impl CollectAccumulator {
    fn add(&mut self, value: ScalarValue) -> Result<()> {
        if value.is_null() {
            return Ok(());
        }
        let value = match (&self.seen, value) {
            (Some(_), ScalarValue::Float64(Some(v))) => {
                ScalarValue::Float64(Some(f64::from_bits(double_bits(v) as u64)))
            }
            (Some(_), ScalarValue::Float32(Some(v))) => {
                ScalarValue::Float32(Some(f32::from_bits(float_bits(v) as u32)))
            }
            (_, value) => value,
        };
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
        match self.output() {
            ScalarValue::List(list) if self.seen.is_some() => Ok(ScalarValue::List(Arc::new(
                non_null_items(spark_set_lists(list.as_ref().clone(), &[self.partial])?)?,
            ))),
            output => non_null_scalar(output),
        }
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
            self.partial = self.partial.max(values.len());
            for index in 0..values.len() {
                self.add(ScalarValue::try_from_array(&values, index)?)?;
            }
        }
        self.charge()
    }
}

struct ArrayCollect {
    element_type: DataType,
    /// Kept values, in arrival order, without NULLs.
    arrays: Vec<ArrayRef>,
    set: bool,
    /// collect_set of a fixed-width type: the values kept so far, as bits.
    fixed: Option<HashSet<i64>>,
    /// collect_set of other types: row encoder and the encoded values.
    seen: Option<(RowConverter, HashSet<Box<[u8]>>)>,
    bytes: usize,
    budget: Budget,
    /// Largest partial set merged (0: none).
    partial: usize,
}

impl std::fmt::Debug for ArrayCollect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArrayCollect")
            .field("element_type", &self.element_type)
            .finish()
    }
}

impl ArrayCollect {
    fn add(&mut self, values: &ArrayRef) -> Result<()> {
        let mut keep: Option<Vec<u32>> = None;
        let normalized;
        let values = if self.set {
            normalized = normalize_floats(values);
            &normalized
        } else {
            values
        };
        if let Some(seen) = &mut self.fixed {
            let keys = fixed_width_key(values.as_ref()).expect("fixed-width collect_set input");
            seen.reserve(keys.len());
            let mut kept = Vec::new();
            for (index, key) in keys.into_iter().enumerate() {
                if values.is_valid(index) && seen.insert(key) {
                    kept.push(index as u32);
                }
            }
            self.bytes = self.bytes.saturating_add(kept.len() * 16);
            keep = Some(kept);
        } else if let Some((converter, seen)) = &mut self.seen {
            let rows = converter.convert_columns(std::slice::from_ref(values))?;
            let mut kept = Vec::new();
            for index in 0..values.len() {
                if values.is_valid(index) {
                    let row = rows.row(index);
                    if !seen.contains(row.as_ref()) {
                        seen.insert(row.as_ref().into());
                        self.bytes = self.bytes.saturating_add(row.as_ref().len() + 16);
                        kept.push(index as u32);
                    }
                }
            }
            keep = Some(kept);
        } else if values.null_count() > 0 {
            keep = Some(
                (0..values.len() as u32)
                    .filter(|&i| values.is_valid(i as usize))
                    .collect(),
            );
        }
        let kept = match keep {
            Some(indices) if indices.len() < values.len() => datafusion::arrow::compute::take(
                values.as_ref(),
                &UInt32Array::from(indices),
                None,
            )?,
            _ => Arc::clone(values),
        };
        if kept.is_empty() {
            return Ok(());
        }
        self.bytes = self.bytes.saturating_add(kept.get_array_memory_size());
        self.arrays.push(kept);
        self.budget.set(self.bytes, "collect aggregate")
    }

    fn output(&self) -> Result<ScalarValue> {
        let values = if self.arrays.is_empty() {
            datafusion::arrow::array::new_empty_array(&self.element_type)
        } else {
            let arrays: Vec<&dyn Array> = self.arrays.iter().map(|a| a.as_ref()).collect();
            datafusion::arrow::compute::concat(&arrays)?
        };
        if values.len() > i32::MAX as usize {
            return Err(DataFusionError::Execution(
                "collect aggregate exceeds the array length limit".into(),
            ));
        }
        let field = Arc::new(Field::new("item", self.element_type.clone(), true));
        let offsets = datafusion::arrow::buffer::OffsetBuffer::from_lengths([values.len()]);
        Ok(ScalarValue::List(Arc::new(ListArray::new(
            field, offsets, values, None,
        ))))
    }
}

impl Accumulator for ArrayCollect {
    fn update_batch(&mut self, arrays: &[ArrayRef]) -> Result<()> {
        let [values] = arrays else {
            return Err(DataFusionError::Internal(format!(
                "collect aggregate expects one input array, got {}",
                arrays.len()
            )));
        };
        self.add(values)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        match self.output()? {
            ScalarValue::List(list) if self.set => Ok(ScalarValue::List(Arc::new(
                non_null_items(spark_set_lists(list.as_ref().clone(), &[self.partial])?)?,
            ))),
            output => non_null_scalar(output),
        }
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.bytes
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.output()?])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let [states] = states else {
            return Err(DataFusionError::Internal(format!(
                "collect aggregate merge expects one state array, got {}",
                states.len()
            )));
        };
        let states = states.as_list::<i32>();
        for row in 0..states.len() {
            if states.is_valid(row) {
                let values = states.value(row);
                self.partial = self.partial.max(values.len());
                self.add(&values)?;
            }
        }
        Ok(())
    }
}

/// `list` typed with non-null items, as the aggregate declares (its values
/// never hold NULLs: the accumulators skip them).
fn non_null_items(list: ListArray) -> Result<ListArray> {
    let (field, offsets, values, nulls) = list.into_parts();
    let field = Arc::new(field.as_ref().clone().with_nullable(false));
    Ok(ListArray::try_new(field, offsets, values, nulls)?)
}

fn non_null_scalar(value: ScalarValue) -> Result<ScalarValue> {
    Ok(match value {
        ScalarValue::List(list) => {
            ScalarValue::List(Arc::new(non_null_items(list.as_ref().clone())?))
        }
        other => other,
    })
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
    /// collect_set: per group, the largest partial set merged (0: none).
    partials: Vec<usize>,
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
            EmitTo::All => {
                (self.bytes, self.groups) = (0, 0);
                self.partials = Vec::new();
            }
            EmitTo::First(n) => {
                self.partials.drain(..n.min(self.partials.len()));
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
        if self.name == "collect_set" {
            let values = [normalize_floats(&values[0])];
            return self
                .inner
                .update_batch(&values, group_indices, opt_filter, total_num_groups);
        }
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
        let lists = ListArray::new(field, offsets, values, None);
        let lists = if self.name == "collect_set" {
            spark_set_lists(lists, &self.partials)?
        } else {
            lists
        };
        self.emitted(emit_to)?;
        Ok(Arc::new(non_null_items(lists)?))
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
        if self.name == "collect_set" {
            self.partials
                .resize(self.partials.len().max(total_num_groups), 0);
            let lists = values[0].as_list::<i32>();
            for (row, &group) in group_indices.iter().enumerate() {
                if lists.is_valid(row) {
                    let size = lists.value_length(row) as usize;
                    self.partials[group] = self.partials[group].max(size);
                }
            }
        }
        self.inner
            .merge_batch(values, group_indices, total_num_groups)
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        if self.name == "collect_set" {
            let values = [normalize_floats(&values[0])];
            return self.inner.convert_to_state(&values, opt_filter);
        }
        self.inner.convert_to_state(values, opt_filter)
    }

    fn size(&self) -> usize {
        self.inner.size()
    }
}

/// Spark's collect_set buffer is a Scala 2.13 `mutable.HashSet`: elements
/// come out by bucket (`improveHash(x.##) & (capacity - 1)`), then by hash
/// within a bucket (signed), then insertion order. Capacity starts at 16 and
/// doubles once the size reaches 0.75 of it. Doubles/floats are normalized
/// (-0.0 → 0.0, one NaN) and stored as their bits. `None`: an element type
/// whose JVM hash this does not reproduce (structs, arrays, intervals…);
/// those keep first-occurrence order.
fn spark_set_hashes(values: &dyn Array) -> Option<Vec<i32>> {
    use datafusion::arrow::datatypes as T;
    fn from_long(v: i64) -> i32 {
        // BoxesRunTime.hashFromLong
        if v as i32 as i64 == v {
            v as i32
        } else {
            (v ^ ((v as u64) >> 32) as i64) as i32
        }
    }
    let n = values.len();
    let hashes: Vec<i32> = match values.data_type() {
        DataType::Int8 => values
            .as_primitive::<T::Int8Type>()
            .values()
            .iter()
            .map(|&v| v as i32)
            .collect(),
        DataType::Int16 => values
            .as_primitive::<T::Int16Type>()
            .values()
            .iter()
            .map(|&v| v as i32)
            .collect(),
        DataType::Int32 => values.as_primitive::<T::Int32Type>().values().to_vec(),
        DataType::Date32 => values.as_primitive::<T::Date32Type>().values().to_vec(),
        DataType::Int64 => values
            .as_primitive::<T::Int64Type>()
            .values()
            .iter()
            .map(|&v| from_long(v))
            .collect(),
        DataType::Timestamp(T::TimeUnit::Microsecond, _) => values
            .as_primitive::<T::TimestampMicrosecondType>()
            .values()
            .iter()
            .map(|&v| from_long(v))
            .collect(),
        DataType::Float64 => values
            .as_primitive::<T::Float64Type>()
            .values()
            .iter()
            .map(|&v| from_long(double_bits(v)))
            .collect(),
        DataType::Float32 => values
            .as_primitive::<T::Float32Type>()
            .values()
            .iter()
            .map(|&v| float_bits(v))
            .collect(),
        DataType::Boolean => {
            let b = values.as_boolean();
            (0..n)
                .map(|i| if b.value(i) { 1231 } else { 1237 })
                .collect()
        }
        DataType::Decimal128(_, scale) => values
            .as_primitive::<T::Decimal128Type>()
            .values()
            .iter()
            .map(|&v| decimal_hash(v, *scale))
            .collect(),
        DataType::Utf8 => values
            .as_string::<i32>()
            .iter()
            .map(|v| murmur(v?.as_bytes()))
            .collect::<Option<_>>()?,
        DataType::LargeUtf8 => values
            .as_string::<i64>()
            .iter()
            .map(|v| murmur(v?.as_bytes()))
            .collect::<Option<_>>()?,
        DataType::Utf8View => values
            .as_string_view()
            .iter()
            .map(|v| murmur(v?.as_bytes()))
            .collect::<Option<_>>()?,
        DataType::Binary => values
            .as_binary::<i32>()
            .iter()
            .map(|v| Some(byte_array_hash(v?)))
            .collect::<Option<_>>()?,
        DataType::LargeBinary => values
            .as_binary::<i64>()
            .iter()
            .map(|v| Some(byte_array_hash(v?)))
            .collect::<Option<_>>()?,
        DataType::BinaryView => values
            .as_binary_view()
            .iter()
            .map(|v| Some(byte_array_hash(v?)))
            .collect::<Option<_>>()?,
        DataType::Struct(_) | DataType::List(_) => (0..n)
            .map(|i| unsafe_bytes(values, i).map(|b| murmur(&b).unwrap_or(0)))
            .collect::<Option<_>>()?,
        _ => return None,
    };
    Some(hashes)
}

/// Bytes per element of an `UnsafeArrayData` (8: offset and size of a
/// variable-length value).
fn unsafe_width(data_type: &DataType) -> usize {
    match data_type {
        DataType::Boolean | DataType::Int8 => 1,
        DataType::Int16 => 2,
        DataType::Int32 | DataType::Date32 | DataType::Float32 => 4,
        _ => 8,
    }
}

/// A struct as Spark's `UnsafeRow`, an array as `UnsafeArrayData`: their
/// `hashCode` is Murmur3 (seed 42) of these bytes. `None` for a type this
/// does not encode (maps, wide decimals, non-microsecond timestamps…).
fn unsafe_bytes(array: &dyn Array, row: usize) -> Option<Vec<u8>> {
    let (children, rows, header): (Vec<&dyn Array>, Vec<usize>, Vec<u8>) = match array.data_type() {
        DataType::Struct(_) => {
            let s = array.as_struct();
            let columns = s.columns().iter().map(|c| c.as_ref()).collect::<Vec<_>>();
            let n = columns.len();
            (columns, vec![row; n], Vec::new())
        }
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let (start, end) = (list.value_offsets()[row], list.value_offsets()[row + 1]);
            let n = (end - start) as usize;
            let values = list.values().as_ref();
            (
                vec![values; n],
                (start as usize..end as usize).collect(),
                (n as i64).to_le_bytes().to_vec(),
            )
        }
        _ => return None,
    };
    let n = children.len();
    let width = match array.data_type() {
        DataType::List(field) => unsafe_width(field.data_type()),
        _ => 8,
    };
    let bits = header.len() + n.div_ceil(64) * 8;
    let mut out = header;
    out.resize(bits + (n * width).div_ceil(8) * 8, 0);
    for (i, (child, &r)) in children.iter().zip(&rows).enumerate() {
        if child.is_null(r) {
            out[bits - n.div_ceil(64) * 8 + i / 8] |= 1 << (i % 8);
            continue;
        }
        let slot = bits + i * width;
        let fixed: Option<Vec<u8>> = {
            use datafusion::arrow::datatypes as T;
            match child.data_type() {
                DataType::Boolean => Some(vec![u8::from(child.as_boolean().value(r))]),
                DataType::Int8 => Some(
                    child
                        .as_primitive::<T::Int8Type>()
                        .value(r)
                        .to_le_bytes()
                        .to_vec(),
                ),
                DataType::Int16 => Some(
                    child
                        .as_primitive::<T::Int16Type>()
                        .value(r)
                        .to_le_bytes()
                        .to_vec(),
                ),
                DataType::Int32 => Some(
                    child
                        .as_primitive::<T::Int32Type>()
                        .value(r)
                        .to_le_bytes()
                        .to_vec(),
                ),
                DataType::Date32 => Some(
                    child
                        .as_primitive::<T::Date32Type>()
                        .value(r)
                        .to_le_bytes()
                        .to_vec(),
                ),
                DataType::Float32 => Some(
                    child
                        .as_primitive::<T::Float32Type>()
                        .value(r)
                        .to_le_bytes()
                        .to_vec(),
                ),
                DataType::Int64 => Some(
                    child
                        .as_primitive::<T::Int64Type>()
                        .value(r)
                        .to_le_bytes()
                        .to_vec(),
                ),
                DataType::Float64 => Some(
                    child
                        .as_primitive::<T::Float64Type>()
                        .value(r)
                        .to_le_bytes()
                        .to_vec(),
                ),
                DataType::Timestamp(T::TimeUnit::Microsecond, _) => Some(
                    child
                        .as_primitive::<T::TimestampMicrosecondType>()
                        .value(r)
                        .to_le_bytes()
                        .to_vec(),
                ),
                DataType::Decimal128(precision, _) if *precision <= 18 => Some(
                    (child.as_primitive::<T::Decimal128Type>().value(r) as i64)
                        .to_le_bytes()
                        .to_vec(),
                ),
                _ => None,
            }
        };
        let bytes = match fixed {
            Some(bytes) => {
                out[slot..slot + bytes.len()].copy_from_slice(&bytes);
                continue;
            }
            None => match child.data_type() {
                DataType::Utf8 => child.as_string::<i32>().value(r).as_bytes().to_vec(),
                DataType::LargeUtf8 => child.as_string::<i64>().value(r).as_bytes().to_vec(),
                DataType::Utf8View => child.as_string_view().value(r).as_bytes().to_vec(),
                DataType::Binary => child.as_binary::<i32>().value(r).to_vec(),
                DataType::BinaryView => child.as_binary_view().value(r).to_vec(),
                _ => unsafe_bytes(*child, r)?,
            },
        };
        let offset_and_size = ((out.len() as u64) << 32) | bytes.len() as u64;
        out[slot..slot + 8].copy_from_slice(&offset_and_size.to_le_bytes());
        out.extend_from_slice(&bytes);
        out.resize(out.len().div_ceil(8) * 8, 0);
    }
    Some(out)
}

/// Fixed-width values as 64-bit keys (floats by their bits, already
/// normalized); `None` for other types.
fn fixed_width_key(values: &dyn Array) -> Option<Vec<i64>> {
    use datafusion::arrow::datatypes as T;
    Some(match values.data_type() {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::Date32
        | DataType::Date64
        | DataType::Timestamp(..) => {
            let cast = datafusion::arrow::compute::cast(values, &DataType::Int64).ok()?;
            cast.as_primitive::<T::Int64Type>().values().to_vec()
        }
        DataType::Float64 => values
            .as_primitive::<T::Float64Type>()
            .values()
            .iter()
            .map(|v| v.to_bits() as i64)
            .collect(),
        DataType::Float32 => values
            .as_primitive::<T::Float32Type>()
            .values()
            .iter()
            .map(|v| v.to_bits() as i64)
            .collect(),
        DataType::Boolean => {
            let b = values.as_boolean();
            (0..values.len()).map(|i| b.value(i) as i64).collect()
        }
        _ => return None,
    })
}

/// `BoxesRunTime.hashFromLong`.
fn long_hash(v: i64) -> i32 {
    if v as i32 as i64 == v {
        v as i32
    } else {
        (v ^ ((v as u64) >> 32) as i64) as i32
    }
}

/// Scala `BigInt.hashCode`: the long hash when it fits, else Java's
/// `BigInteger.hashCode` (31-polynomial over big-endian 32-bit words).
fn big_int_hash(v: i128) -> i32 {
    if let Ok(v) = i64::try_from(v) {
        return long_hash(v);
    }
    let magnitude = v.unsigned_abs();
    let mut hash = 0i32;
    let mut started = false;
    for shift in [96, 64, 32, 0] {
        let word = (magnitude >> shift) as u32;
        started |= word != 0;
        if started {
            hash = hash.wrapping_mul(31).wrapping_add(word as i32);
        }
    }
    if v < 0 { hash.wrapping_neg() } else { hash }
}

/// `BoxesRunTime.hashFromDouble` (Scala's `##` on a Double).
fn double_hash(d: f64) -> i32 {
    let int = d as i32;
    if f64::from(int) == d {
        return int;
    }
    let long = d as i64;
    if long as f64 == d {
        return long_hash(long);
    }
    let float = d as f32;
    if f64::from(float) == d {
        return float.to_bits() as i32;
    }
    let bits = d.to_bits();
    (bits ^ (bits >> 32)) as i32
}

/// Spark `Decimal.hashCode`, i.e. Scala `BigDecimal.hashCode`: whole
/// values hash as BigInt; values a double holds exactly (by its shortest
/// text) hash as that double; others mix the stripped unscaled value's hash
/// with the scale.
fn decimal_hash(value: i128, scale: i8) -> i32 {
    if value == 0 {
        return 0;
    }
    let (mut unscaled, mut scale) = (value, i32::from(scale));
    while unscaled % 10 == 0 {
        unscaled /= 10;
        scale -= 1;
    }
    if scale <= 0 {
        let whole = 10i128
            .checked_pow((-scale) as u32)
            .and_then(|power| unscaled.checked_mul(power));
        return whole.map_or(0, big_int_hash);
    }
    let Ok(d) = format!("{unscaled}e-{scale}").parse::<f64>() else {
        return 0;
    };
    // Shortest digits of d, as (unscaled, scale) with trailing zeros stripped.
    let shortest = || -> Option<(i128, i32)> {
        let text = format!("{d:e}");
        let (mantissa, exponent) = text.split_once('e')?;
        let exponent: i32 = exponent.parse().ok()?;
        let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        let mut digits: i128 = format!("{whole}{fraction}").parse().ok()?;
        let mut scale = fraction.len() as i32 - exponent;
        while digits != 0 && digits % 10 == 0 {
            digits /= 10;
            scale -= 1;
        }
        Some((digits, scale))
    };
    if d.is_finite() && shortest() == Some((unscaled, scale)) {
        return double_hash(d);
    }
    // MurmurHash3.mixLast(unscaled.hashCode, scale)
    let k = scale
        .wrapping_mul(0xcc9e2d51u32 as i32)
        .rotate_left(15)
        .wrapping_mul(0x1b873593);
    big_int_hash(unscaled) ^ k
}

fn murmur(bytes: &[u8]) -> Option<i32> {
    Some(crate::spark_hash::hash_bytes(bytes, 42) as i32)
}

/// `UnsafeArrayData.fromPrimitiveArray(bytes).hashCode`: Murmur3 over
/// [numElements: i64][null bits][bytes padded to 8].
fn byte_array_hash(bytes: &[u8]) -> i32 {
    let n = bytes.len();
    let mut data = Vec::with_capacity(16 + n.div_ceil(64) * 8 + n.div_ceil(8) * 8);
    data.extend_from_slice(&(n as i64).to_le_bytes());
    data.resize(8 + n.div_ceil(64) * 8, 0);
    data.extend_from_slice(bytes);
    data.resize(data.len() + (8 - n % 8) % 8, 0);
    crate::spark_hash::hash_bytes(&data, 42) as i32
}

fn double_bits(v: f64) -> i64 {
    // NormalizeFloatingNumbers, then doubleToLongBits (one NaN).
    if v.is_nan() {
        0x7ff8_0000_0000_0000
    } else if v == 0.0 {
        0
    } else {
        v.to_bits() as i64
    }
}

fn float_bits(v: f32) -> i32 {
    if v.is_nan() {
        0x7fc0_0000
    } else if v == 0.0 {
        0
    } else {
        v.to_bits() as i32
    }
}

/// Spark's normalized value for collect_set input (-0.0 → 0.0, one NaN).
fn normalize_floats(values: &ArrayRef) -> ArrayRef {
    use datafusion::arrow::datatypes as T;
    match values.data_type() {
        DataType::Float64 => Arc::new(
            values
                .as_primitive::<T::Float64Type>()
                .unary::<_, T::Float64Type>(|v| f64::from_bits(double_bits(v) as u64)),
        ),
        DataType::Float32 => Arc::new(
            values
                .as_primitive::<T::Float32Type>()
                .unary::<_, T::Float32Type>(|v| f32::from_bits(float_bits(v) as u32)),
        ),
        _ => Arc::clone(values),
    }
}

/// Table size of Spark's final collect_set buffer. Merging a partial set
/// only calls `sizeHint(partial.size)` (`addAll` inserts without growing),
/// so the largest partial decides; a set built row by row (one partial, a
/// window frame) grows to the same size for its own count.
fn spark_set_capacity(largest_partial: usize) -> usize {
    // tableSizeFor(((size + 1) / loadFactor).toInt), at least the initial 16.
    let wanted = ((largest_partial + 1) as f64 / 0.75) as usize;
    let size_for = (wanted.saturating_sub(1).max(4).ilog2() + 1).min(30);
    (1usize << size_for).max(16)
}

/// Positions of `hashes` in Spark's HashSet iteration order.
fn spark_set_order(hashes: &[i32], capacity: usize) -> Vec<u32> {
    // One key per element: bucket, then signed hash (sign bit flipped),
    // then position for insertion order.
    let mut keyed: Vec<(u64, u32)> = hashes
        .iter()
        .enumerate()
        .map(|(i, &h)| {
            let h = h ^ ((h as u32) >> 16) as i32;
            let bucket = (h as u32 as u64) & (capacity as u64 - 1);
            ((bucket << 32) | (h as u32 ^ 0x8000_0000) as u64, i as u32)
        })
        .collect();
    keyed.sort_unstable();
    keyed.into_iter().map(|(_, i)| i).collect()
}

/// Each list of `lists` in Spark's collect_set order; `partials[i]`: the
/// largest partial set merged into list `i` (0: none, use its own size).
fn spark_set_lists(lists: ListArray, partials: &[usize]) -> Result<ListArray> {
    let values = lists.values();
    let Some(hashes) = spark_set_hashes(values.as_ref()) else {
        return Ok(lists);
    };
    let offsets = lists.offsets();
    let mut indices = Vec::with_capacity(values.len());
    for (list, window) in offsets.windows(2).enumerate() {
        let (start, end) = (window[0] as usize, window[1] as usize);
        let largest = match partials.get(list) {
            Some(&m) if m > 0 => m,
            _ => end - start,
        };
        let order = spark_set_order(&hashes[start..end], spark_set_capacity(largest));
        indices.extend(order.into_iter().map(|i| start as u32 + i));
    }
    if indices
        .iter()
        .enumerate()
        .all(|(position, &i)| position == i as usize)
    {
        return Ok(lists);
    }
    let (field, offsets, values, nulls) = lists.into_parts();
    let first = offsets[0] as usize;
    let values = if first == 0 && indices.len() == values.len() {
        datafusion::arrow::compute::take(values.as_ref(), &UInt32Array::from(indices), None)?
    } else {
        // Sliced input: rebuild offsets from zero.
        let taken =
            datafusion::arrow::compute::take(values.as_ref(), &UInt32Array::from(indices), None)?;
        let lengths: Vec<usize> = offsets.windows(2).map(|w| (w[1] - w[0]) as usize).collect();
        return Ok(ListArray::new(
            field,
            datafusion::arrow::buffer::OffsetBuffer::from_lengths(lengths),
            taken,
            nulls,
        ));
    };
    Ok(ListArray::new(field, offsets, values, nulls))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn follows_scala_hash_set_order() {
        // Spark 4.3: collect_set over (0.0), (-0.0), (NaN), (NaN), (1.5).
        let values: ArrayRef = Arc::new(datafusion::arrow::array::Float64Array::from(vec![
            0.0,
            1.5,
            f64::NAN,
        ]));
        let hashes = spark_set_hashes(values.as_ref()).unwrap();
        assert_eq!(spark_set_order(&hashes, 16), vec![0, 1, 2]);
        // Spark 4.3: collect_set over ('a'), ('a'), ('b'), ('c') gives [a, c, b].
        let values: ArrayRef = Arc::new(datafusion::arrow::array::StringArray::from(vec![
            "a", "b", "c",
        ]));
        let hashes = spark_set_hashes(values.as_ref()).unwrap();
        assert_eq!(spark_set_order(&hashes, 16), vec![0, 2, 1]);
        // Spark 4.3: collect_set(struct(v)) over 1, 2, 3, 17, 40 and over
        // 'x', 'y', 'w', 'a', 'q' (UnsafeRow hash).
        let ints: ArrayRef = Arc::new(datafusion::arrow::array::Int32Array::from(vec![
            1, 2, 3, 17, 40,
        ]));
        let strings: ArrayRef = Arc::new(datafusion::arrow::array::StringArray::from(vec![
            "x", "y", "w", "a", "q",
        ]));
        for (column, expected) in [(ints, [2, 1, 3, 0, 4]), (strings, [1, 0, 4, 2, 3])] {
            let field = Arc::new(datafusion::arrow::datatypes::Field::new(
                "v",
                column.data_type().clone(),
                false,
            ));
            let structs = datafusion::arrow::array::StructArray::from(vec![(field, column)]);
            let hashes = spark_set_hashes(&structs).unwrap();
            assert_eq!(spark_set_order(&hashes, 16), expected);
        }
        // Spark: range(12) → 16; 8 partials of 13 → 32; of 125 → 256.
        assert_eq!(spark_set_capacity(11), 16);
        assert_eq!(spark_set_capacity(12), 32);
        assert_eq!(spark_set_capacity(2), 16);
        assert_eq!(spark_set_capacity(13), 32);
        assert_eq!(spark_set_capacity(125), 256);
    }

    #[test]
    fn decimals_follow_scala_big_decimal_hash() {
        // Spark 4.3: collect_set over DECIMAL(10,2) 2.25, -2.50, 1.00, 100.99,
        // 2.00 gives [-2.50, 2.25, 1.00, 2.00, 100.99].
        let values: ArrayRef = Arc::new(
            datafusion::arrow::array::Decimal128Array::from(vec![225, -250, 100, 10099, 200])
                .with_precision_and_scale(10, 2)
                .unwrap(),
        );
        let hashes = spark_set_hashes(values.as_ref()).unwrap();
        assert_eq!(spark_set_order(&hashes, 16), vec![1, 0, 2, 4, 3]);
        // DECIMAL(38,1) 123456789012345678901234.5, -7.0, 0.1,
        // 99999999999999999999.0 → [0.1, 99999999999999999999.0, -7.0, 1234…].
        let values: ArrayRef = Arc::new(
            datafusion::arrow::array::Decimal128Array::from(vec![
                1234567890123456789012345,
                -70,
                1,
                999999999999999999990,
            ])
            .with_precision_and_scale(38, 1)
            .unwrap(),
        );
        let hashes = spark_set_hashes(values.as_ref()).unwrap();
        assert_eq!(spark_set_order(&hashes, 16), vec![2, 3, 1, 0]);
    }
}
