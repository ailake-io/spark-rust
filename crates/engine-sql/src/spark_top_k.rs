//! Spark's `approx_top_k`, `approx_top_k_accumulate`, `approx_top_k_combine`
//! and `approx_top_k_estimate`.
//!
//! Counts are exact while at most `maxItemsTracked` distinct items are seen;
//! past that the least frequent tracked item is evicted (space-saving style).
//! The sketch is an Arrow `Struct<items: List<T>, counts: List<Int64>,
//! max_items: Int64>`, so the item type travels with it. Ties come out in
//! the order of DataSketches' `ReversePurgeItemHashMap` (Java `hashCode`,
//! linear probing, golden-ratio iteration), as in Spark. ponytail: sketches
//! do not interoperate with real Spark's binary ones.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, StructArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion::common::{Result, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};

const DEFAULT_K: i64 = 5;
const DEFAULT_MAX_ITEMS: i64 = 10_000;
const MAX_ITEMS_LIMIT: i64 = 1_000_000;

fn sketch_fields(item: &DataType) -> Fields {
    Fields::from(vec![
        Field::new(
            "items",
            DataType::List(Arc::new(Field::new("item", item.clone(), true))),
            false,
        ),
        Field::new(
            "counts",
            DataType::List(Arc::new(Field::new("item", DataType::Int64, false))),
            false,
        ),
        Field::new("max_items", DataType::Int64, false),
    ])
}

fn sketch_item_type(data_type: &DataType) -> Option<&DataType> {
    let DataType::Struct(fields) = data_type else {
        return None;
    };
    if fields.len() != 3 || fields[0].name() != "items" || fields[2].name() != "max_items" {
        return None;
    }
    match fields[0].data_type() {
        DataType::List(item) => Some(item.data_type()),
        _ => None,
    }
}

fn result_type(item: &DataType) -> DataType {
    DataType::List(Arc::new(Field::new(
        "item",
        DataType::Struct(Fields::from(vec![
            Field::new("item", item.clone(), true),
            Field::new("count", DataType::Int64, false),
        ])),
        true,
    )))
}

#[derive(Clone, Debug)]
struct Counter {
    item: DataType,
    max_items: i64,
    counts: HashMap<ScalarValue, i64>,
    /// Insertion order, from which the DataSketches hash map is rebuilt.
    order: Vec<ScalarValue>,
    /// Hash map size a deserialized sketch starts with.
    min_size: usize,
}

impl Counter {
    fn new(item: DataType, max_items: i64) -> Result<Self> {
        if !(1..=MAX_ITEMS_LIMIT).contains(&max_items) {
            return exec_err!(
                "[APPROX_TOP_K_MAX_ITEMS_TRACKED_OUT_OF_RANGE] maxItemsTracked must be between 1 and {MAX_ITEMS_LIMIT}, got {max_items}"
            );
        }
        Ok(Self {
            item,
            max_items,
            counts: HashMap::new(),
            order: Vec::new(),
            min_size: 8,
        })
    }

    fn add(&mut self, value: ScalarValue, count: i64) {
        if let Some(existing) = self.counts.get_mut(&value) {
            *existing += count;
            return;
        }
        if self.counts.len() as i64 >= self.max_items {
            // Space-saving: the newcomer inherits the evicted minimum count.
            if let Some((evicted, min)) = self
                .counts
                .iter()
                .min_by_key(|(_, count)| **count)
                .map(|(value, count)| (value.clone(), *count))
            {
                self.counts.remove(&evicted);
                self.order.retain(|item| *item != evicted);
                self.counts.insert(value.clone(), min + count);
                self.order.push(value);
            }
            return;
        }
        self.counts.insert(value.clone(), count);
        self.order.push(value);
    }

    fn merge(&mut self, other: &Self) {
        for index in other.iteration() {
            let value = &other.order[index];
            self.add(value.clone(), other.counts[value]);
        }
    }

    fn top(&self, k: i64) -> Result<Vec<(ScalarValue, i64)>> {
        if k <= 0 {
            return exec_err!("[APPROX_TOP_K_NON_POSITIVE_ARG] k must be positive, got {k}");
        }
        let mut items = self
            .iteration()
            .into_iter()
            .enumerate()
            .map(|(index, item)| {
                (
                    index,
                    self.order[item].clone(),
                    self.counts[&self.order[item]],
                )
            })
            .collect::<Vec<_>>();
        items.sort_by(|left, right| right.2.cmp(&left.2).then(left.0.cmp(&right.0)));
        Ok(items
            .into_iter()
            .take(k as usize)
            .map(|(_, value, count)| (value, count))
            .collect())
    }

    /// The DataSketches hash map: slot -> index into `order`. `None` when an
    /// item has no reproduced Java hash (insertion order is used then).
    fn slots(&self) -> Option<Vec<Option<usize>>> {
        let hashes = self
            .order
            .iter()
            .map(java_hash)
            .collect::<Option<Vec<i32>>>()?;
        fn put(slots: &mut [Option<usize>], hashes: &[i32], item: usize) {
            let mask = slots.len() - 1;
            let mut probe = sketch_hash(hashes[item]) as usize & mask;
            while slots[probe].is_some() {
                probe = (probe + 1) & mask;
            }
            slots[probe] = Some(item);
        }
        let mut slots = vec![None; self.min_size];
        for item in 0..hashes.len() {
            put(&mut slots, &hashes, item);
            if item + 1 > slots.len() * 3 / 4 {
                let size = 2 * slots.len();
                let old = std::mem::replace(&mut slots, vec![None; size]);
                for item in old.into_iter().flatten() {
                    put(&mut slots, &hashes, item);
                }
            }
        }
        Some(slots)
    }

    /// `ReversePurgeItemHashMap.Iterator` order (golden-ratio stride).
    fn iteration(&self) -> Vec<usize> {
        let Some(slots) = self.slots() else {
            return (0..self.order.len()).collect();
        };
        let mask = slots.len() - 1;
        let stride = ((slots.len() as f64 * 0.618_033_988_749_894_9) as usize) | 1;
        let mut index = 0;
        let mut items = Vec::with_capacity(self.order.len());
        while items.len() < self.order.len() {
            if let Some(item) = slots[index] {
                items.push(item);
            }
            index = (index + stride) & mask;
        }
        items
    }

    fn to_scalar(&self) -> Result<ScalarValue> {
        // Serialized like `ItemsSketch.toByteArray`: by slot.
        let ordered = match self.slots() {
            Some(slots) => slots
                .into_iter()
                .flatten()
                .map(|i| self.order[i].clone())
                .collect(),
            None => self.order.clone(),
        };
        let items = ScalarValue::new_list_nullable(&ordered, &self.item);
        let counts = ordered
            .iter()
            .map(|value| ScalarValue::Int64(Some(self.counts[value])))
            .collect::<Vec<_>>();
        let counts = ScalarValue::new_list(&counts, &DataType::Int64, false);
        let array = StructArray::new(
            sketch_fields(&self.item),
            vec![
                items,
                counts,
                Arc::new(Int64Array::from(vec![self.max_items])),
            ],
            None,
        );
        Ok(ScalarValue::Struct(Arc::new(array)))
    }

    fn from_row(sketch: &StructArray, row: usize) -> Result<Option<Self>> {
        if sketch.is_null(row) {
            return Ok(None);
        }
        let item = sketch_item_type(sketch.data_type())
            .cloned()
            .unwrap_or(DataType::Null);
        let max_items = sketch
            .column(2)
            .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
            .value(row);
        let mut counter = Self::new(item, max_items)?;
        let items = sketch.column(0).as_list::<i32>().value(row);
        // `ItemsSketch.getInstance` starts at the serialized map size.
        while items.len() > counter.min_size * 3 / 4 {
            counter.min_size *= 2;
        }
        let counts = sketch.column(1).as_list::<i32>().value(row);
        let counts = counts.as_primitive::<datafusion::arrow::datatypes::Int64Type>();
        for index in 0..items.len() {
            counter.add(
                ScalarValue::try_from_array(&items, index)?,
                counts.value(index),
            );
        }
        Ok(Some(counter))
    }

    fn result(&self, k: i64) -> Result<ScalarValue> {
        let entries = self
            .top(k)?
            .into_iter()
            .map(|(value, count)| {
                let array = StructArray::new(
                    Fields::from(vec![
                        Field::new("item", self.item.clone(), true),
                        Field::new("count", DataType::Int64, false),
                    ]),
                    vec![value.to_array()?, Arc::new(Int64Array::from(vec![count]))],
                    None,
                );
                Ok(ScalarValue::Struct(Arc::new(array)))
            })
            .collect::<Result<Vec<_>>>()?;
        let DataType::List(field) = result_type(&self.item) else {
            unreachable!()
        };
        Ok(ScalarValue::List(ScalarValue::new_list(
            &entries,
            field.data_type(),
            true,
        )))
    }
}

fn constant_i64(values: &[ArrayRef], index: usize, default: i64) -> Result<i64> {
    match values.get(index).filter(|array| !array.is_empty()) {
        None => Ok(default),
        Some(array) => match ScalarValue::try_from_array(array, 0)?.cast_to(&DataType::Int64)? {
            ScalarValue::Int64(Some(value)) => Ok(value),
            _ => Ok(default),
        },
    }
}

// ---------------------------------------------------------------------------
// Aggregates
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum TopKAgg {
    /// approx_top_k(expr[, k[, maxItemsTracked]])
    TopK,
    /// approx_top_k_accumulate(expr[, maxItemsTracked])
    Accumulate,
    /// approx_top_k_combine(sketch[, maxItemsTracked])
    Combine,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct TopKAggFunction {
    kind: TopKAgg,
    signature: Signature,
}

impl TopKAggFunction {
    pub(crate) fn new(kind: TopKAgg) -> Self {
        Self {
            kind,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    fn item_type(&self, input: &DataType) -> Result<DataType> {
        if self.kind == TopKAgg::Combine {
            return sketch_item_type(input).cloned().map_or_else(
                || plan_err!("approx_top_k_combine expects an approx_top_k sketch"),
                Ok,
            );
        }
        Ok(input.clone())
    }
}

impl AggregateUDFImpl for TopKAggFunction {
    fn name(&self) -> &str {
        match self.kind {
            TopKAgg::TopK => "approx_top_k",
            TopKAgg::Accumulate => "approx_top_k_accumulate",
            TopKAgg::Combine => "approx_top_k_combine",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        // Must not error: an Err here breaks planning of unrelated functions.
        let item = args
            .first()
            .and_then(|input| self.item_type(input).ok())
            .unwrap_or(DataType::Null);
        Ok(match self.kind {
            TopKAgg::TopK => result_type(&item),
            _ => DataType::Struct(sketch_fields(&item)),
        })
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let item = self.item_type(args.input_fields[0].data_type())?;
        Ok(vec![Arc::new(Field::new(
            format!("{}_sketch", args.name),
            DataType::Struct(sketch_fields(&item)),
            true,
        ))])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let item = self.item_type(args.expr_fields[0].data_type())?;
        // The final merge never sees the arguments: take `k` from the plan.
        let k = match self.kind {
            TopKAgg::TopK => args
                .exprs
                .get(1)
                .and_then(|expr| {
                    expr.downcast_ref::<datafusion::physical_expr::expressions::Literal>()
                })
                .and_then(|literal| literal.value().cast_to(&DataType::Int64).ok())
                .and_then(|value| match value {
                    ScalarValue::Int64(Some(k)) => Some(k),
                    _ => None,
                })
                .unwrap_or(DEFAULT_K),
            _ => DEFAULT_K,
        };
        Ok(Box::new(TopKAccumulator {
            kind: self.kind,
            item,
            counter: None,
            k,
        }))
    }
}

#[derive(Debug)]
struct TopKAccumulator {
    kind: TopKAgg,
    item: DataType,
    counter: Option<Counter>,
    k: i64,
}

impl TopKAccumulator {
    fn absorb_sketches(&mut self, array: &ArrayRef) -> Result<()> {
        let Some(sketches) = array.as_struct_opt() else {
            return Ok(());
        };
        for row in 0..sketches.len() {
            if let Some(other) = Counter::from_row(sketches, row)? {
                // Spark merges every sketch into a fresh one.
                let counter = match self.counter.as_mut() {
                    Some(counter) => counter,
                    None => self
                        .counter
                        .insert(Counter::new(other.item.clone(), other.max_items)?),
                };
                counter.merge(&other);
            }
        }
        Ok(())
    }
}

impl Accumulator for TopKAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if self.kind == TopKAgg::Combine {
            let max_items = constant_i64(values, 1, -1)?;
            self.absorb_sketches(&values[0])?;
            if let (Some(counter), true) = (self.counter.as_mut(), max_items > 0) {
                counter.max_items = max_items;
            }
            return Ok(());
        }
        let (k, max_items) = match self.kind {
            TopKAgg::TopK => (
                constant_i64(values, 1, DEFAULT_K)?,
                constant_i64(values, 2, DEFAULT_MAX_ITEMS)?,
            ),
            _ => (DEFAULT_K, constant_i64(values, 1, DEFAULT_MAX_ITEMS)?),
        };
        if self.kind == TopKAgg::TopK && k > max_items {
            return exec_err!(
                "[APPROX_TOP_K_MAX_ITEMS_TRACKED_LESS_THAN_K] maxItemsTracked ({max_items}) must be at least k ({k})"
            );
        }
        self.k = k;
        if self.counter.is_none() {
            self.counter = Some(Counter::new(self.item.clone(), max_items)?);
        }
        let counter = self.counter.as_mut().expect("initialised above");
        for row in 0..values[0].len() {
            let value = ScalarValue::try_from_array(&values[0], row)?;
            if !value.is_null() {
                counter.add(value, 1);
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.absorb_sketches(&states[0])
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![match &self.counter {
            Some(counter) => counter.to_scalar()?,
            None => ScalarValue::try_from(DataType::Struct(sketch_fields(&self.item)))?,
        }])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let counter = match &self.counter {
            Some(counter) => counter.clone(),
            None => Counter::new(self.item.clone(), DEFAULT_MAX_ITEMS)?,
        };
        match self.kind {
            TopKAgg::TopK => counter.result(self.k),
            _ => counter.to_scalar(),
        }
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.counter.as_ref().map_or(0, |c| c.counts.len() * 96)
    }
}

// ---------------------------------------------------------------------------
// approx_top_k_estimate(sketch[, k])
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct TopKEstimateFunction {
    signature: Signature,
}

impl TopKEstimateFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for TopKEstimateFunction {
    fn name(&self) -> &str {
        "approx_top_k_estimate"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(args
            .first()
            .and_then(sketch_item_type)
            .map_or_else(|| result_type(&DataType::Null), result_type))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let k = constant_i64(&arrays, 1, DEFAULT_K)?;
        let Some(sketches) = arrays[0].as_struct_opt() else {
            return exec_err!("approx_top_k_estimate expects an approx_top_k sketch");
        };
        let rows = (0..sketches.len())
            .map(|row| match Counter::from_row(sketches, row)? {
                Some(counter) => counter.result(k),
                None => ScalarValue::try_from(args.return_field.data_type()),
            })
            .collect::<Result<Vec<_>>>()?;
        let array = if rows.is_empty() {
            datafusion::arrow::array::new_empty_array(args.return_field.data_type())
        } else {
            ScalarValue::iter_to_array(rows)?
        };
        let scalar = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        Ok(if scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&array, 0)?)
        } else {
            ColumnarValue::Array(array)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_counts_and_eviction() {
        let mut counter = Counter::new(DataType::Int32, 10).unwrap();
        for value in [2, 1, 2, 0, 2, 1] {
            counter.add(ScalarValue::Int32(Some(value)), 1);
        }
        let top = counter.top(3).unwrap();
        assert_eq!(
            top,
            vec![
                (ScalarValue::Int32(Some(2)), 3),
                (ScalarValue::Int32(Some(1)), 2),
                (ScalarValue::Int32(Some(0)), 1)
            ]
        );
        let mut small = Counter::new(DataType::Int32, 1).unwrap();
        small.add(ScalarValue::Int32(Some(1)), 1);
        small.add(ScalarValue::Int32(Some(2)), 1);
        assert_eq!(
            small.top(1).unwrap(),
            vec![(ScalarValue::Int32(Some(2)), 2)]
        );
    }
}

/// `ReversePurgeItemHashMap.hash` of a Java `hashCode`.
fn sketch_hash(hash: i32) -> i32 {
    let mut key = i64::from(hash) as u64;
    key ^= key >> 33;
    key = key.wrapping_mul(0xff51_afd7_ed55_8ccd);
    key ^= key >> 33;
    key = key.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    key ^= key >> 33;
    key as i32
}

fn long_hash(value: i64) -> i32 {
    (value ^ ((value as u64) >> 32) as i64) as i32
}

fn float_hash(value: f32) -> i32 {
    if value.is_nan() {
        0x7fc0_0000
    } else {
        value.to_bits() as i32
    }
}

fn double_hash(value: f64) -> i32 {
    if value.is_nan() {
        long_hash(0x7ff8_0000_0000_0000)
    } else {
        long_hash(value.to_bits() as i64)
    }
}

/// Scala's `Statics.doubleHash` (a number's `##`).
fn scala_double_hash(value: f64) -> i32 {
    if (value as i32) as f64 == value {
        value as i32
    } else if (value as i64) as f64 == value {
        long_hash(value as i64)
    } else if (value as f32) as f64 == value {
        float_hash(value as f32)
    } else {
        double_hash(value)
    }
}

/// Spark's `Decimal.hashCode`: Scala `BigDecimal.hashCode` (whole: the
/// integer's hash; exactly a double: the double's `##`).
fn decimal_hash(unscaled: i128, scale: i8) -> Option<i32> {
    let power = 10_i128.checked_pow(u32::try_from(scale).ok()?)?;
    if unscaled % power == 0 {
        let whole = i64::try_from(unscaled / power).ok()?;
        return Some(if whole as i32 as i64 == whole {
            whole as i32
        } else {
            long_hash(whole)
        });
    }
    let value = format!("{unscaled}e-{scale}").parse::<f64>().ok()?;
    // `isDecimalDouble`: the double's decimal text is this value.
    let text = format!("{value:e}");
    let (mantissa, exponent) = text.split_once('e')?;
    let digits = mantissa.replace(['.', '-'], "");
    let fraction = mantissa.split_once('.').map_or(0, |(_, f)| f.len() as i32);
    let shift = i32::from(scale) - (fraction - exponent.parse::<i32>().ok()?);
    let mut back = digits.parse::<i128>().ok()?;
    if shift < 0 {
        return None;
    }
    back = back.checked_mul(10_i128.checked_pow(shift as u32)?)?;
    (back == unscaled.abs()).then(|| scala_double_hash(value))
}

/// The Java `hashCode` of the object Spark gives the sketch for a value.
fn java_hash(value: &ScalarValue) -> Option<i32> {
    use ScalarValue as S;
    Some(match value {
        S::Boolean(Some(b)) => {
            if *b {
                1231
            } else {
                1237
            }
        }
        S::Int8(Some(v)) => i32::from(*v),
        S::Int16(Some(v)) => i32::from(*v),
        S::Int32(Some(v)) | S::Date32(Some(v)) => *v,
        S::Int64(Some(v)) | S::TimestampMicrosecond(Some(v), _) => long_hash(*v),
        S::Float32(Some(v)) => float_hash(*v),
        S::Float64(Some(v)) => double_hash(*v),
        S::Utf8(Some(v)) | S::LargeUtf8(Some(v)) | S::Utf8View(Some(v)) => {
            v.encode_utf16().fold(0_i32, |hash, unit| {
                hash.wrapping_mul(31).wrapping_add(i32::from(unit))
            })
        }
        S::Decimal128(Some(v), _, scale) => decimal_hash(*v, *scale)?,
        _ => return None,
    })
}

#[cfg(test)]
mod datasketches_tests {
    use super::*;

    fn ties(values: Vec<ScalarValue>) -> Vec<ScalarValue> {
        let mut counter = Counter::new(values[0].data_type(), 10_000).unwrap();
        for value in values {
            counter.add(value, 1);
        }
        counter
            .top(100)
            .unwrap()
            .into_iter()
            .map(|(v, _)| v)
            .collect()
    }

    #[test]
    fn ties_follow_datasketches_order() {
        // Spark 4.3, one partition.
        let longs = ties((0..20).map(|v| ScalarValue::Int64(Some(v))).collect());
        let expected = [
            0, 6, 16, 17, 1, 13, 12, 11, 9, 7, 4, 14, 15, 5, 8, 3, 18, 2, 19, 10,
        ];
        assert_eq!(longs, expected.map(|v| ScalarValue::Int64(Some(v))));
        let strings = ties(
            ["a", "b", "c", "d", "e", "f"]
                .map(|v| ScalarValue::from(v))
                .to_vec(),
        );
        assert_eq!(
            strings,
            ["c", "e", "d", "a", "b", "f"].map(ScalarValue::from)
        );
        let decimals = ties(
            [150, 225, 10, 700, 330]
                .map(|v| ScalarValue::Decimal128(Some(v), 3, 2))
                .to_vec(),
        );
        assert_eq!(
            decimals,
            [10, 700, 150, 225, 330].map(|v| ScalarValue::Decimal128(Some(v), 3, 2))
        );
        let bytes = ties([1, 5, -3].map(|v| ScalarValue::Int8(Some(v))).to_vec());
        assert_eq!(bytes, [5, -3, 1].map(|v| ScalarValue::Int8(Some(v))));
    }
}
