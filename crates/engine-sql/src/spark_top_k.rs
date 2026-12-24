//! Spark's `approx_top_k`, `approx_top_k_accumulate`, `approx_top_k_combine`
//! and `approx_top_k_estimate`.
//!
//! Counts are exact while at most `maxItemsTracked` distinct items are seen;
//! past that the least frequent tracked item is evicted (space-saving style).
//! The sketch is an Arrow `Struct<items: List<T>, counts: List<Int64>,
//! max_items: Int64>`, so the item type travels with it. ponytail: not
//! DataSketches' ItemsSketch, so ties may order differently from Spark and
//! sketches do not interoperate with real Spark.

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
    /// First-seen order, used to break count ties deterministically.
    order: Vec<ScalarValue>,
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
        for value in &other.order {
            self.add(value.clone(), other.counts[value]);
        }
    }

    fn top(&self, k: i64) -> Result<Vec<(ScalarValue, i64)>> {
        if k <= 0 {
            return exec_err!("[APPROX_TOP_K_NON_POSITIVE_ARG] k must be positive, got {k}");
        }
        let mut items = self
            .order
            .iter()
            .enumerate()
            .map(|(index, value)| (index, value.clone(), self.counts[value]))
            .collect::<Vec<_>>();
        items.sort_by(|left, right| right.2.cmp(&left.2).then(left.0.cmp(&right.0)));
        Ok(items
            .into_iter()
            .take(k as usize)
            .map(|(_, value, count)| (value, count))
            .collect())
    }

    fn to_scalar(&self) -> Result<ScalarValue> {
        let items = ScalarValue::new_list_nullable(&self.order, &self.item);
        let counts = self
            .order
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
                match self.counter.as_mut() {
                    Some(counter) => counter.merge(&other),
                    None => self.counter = Some(other),
                }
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
