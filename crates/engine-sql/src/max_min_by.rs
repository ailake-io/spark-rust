//! Spark `max_by`/`min_by`, with and without the `k` argument.
//!
//! Two arguments mirror Catalyst's `MaxMinBy`: the kept value is replaced
//! unless its ordering is strictly better, so the last row wins ties. With
//! `k` they mirror `MaxMinByK`: a bounded binary heap whose root is the worst
//! kept ordering, replaced only by a strictly better one, then sorted with a
//! stable sort, so tie order follows Spark's heap slots.

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, ListArray, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{Result, ScalarValue, exec_err, not_impl_err, plan_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, Signature, Volatility,
};

const MAX_K: i64 = 100_000;

#[derive(Debug, PartialEq, Eq, Hash)]
struct MaxMinByFunction {
    max: bool,
    signature: Signature,
}

pub(crate) fn max_by() -> AggregateUDF {
    AggregateUDF::new_from_impl(MaxMinByFunction {
        max: true,
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

pub(crate) fn min_by() -> AggregateUDF {
    AggregateUDF::new_from_impl(MaxMinByFunction {
        max: false,
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

impl AggregateUDFImpl for MaxMinByFunction {
    fn name(&self) -> &str {
        if self.max { "max_by" } else { "min_by" }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [value, ordering] => Ok(vec![value.clone(), ordering.clone()]),
            [value, ordering, k] if k.is_integer() || k.is_null() => {
                Ok(vec![value.clone(), ordering.clone(), DataType::Int32])
            }
            _ => plan_err!("{} expects (x, y) or (x, y, k)", self.name()),
        }
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(match arg_types {
            [value, _, _] => DataType::List(Arc::new(Field::new_list_field(value.clone(), true))),
            [value, ..] => value.clone(),
            [] => return plan_err!("{} expects arguments", self.name()),
        })
    }

    /// Catalyst evaluates the value under `If(ordering is better, value, ..)`,
    /// so a row with a NULL ordering never evaluates it (and cannot raise
    /// `DIVIDE_BY_ZERO`).
    fn simplify(
        &self,
    ) -> Option<datafusion::logical_expr::function::AggregateFunctionSimplification> {
        use datafusion::logical_expr::{Expr, when};
        Some(Box::new(|mut function, _info| {
            if let [value, ordering] = function.params.args.as_mut_slice() {
                let guarded = matches!(value, Expr::Case(case)
                    if matches!(case.when_then_expr.as_slice(),
                        [(when, _)] if **when == ordering.clone().is_not_null()));
                if !guarded && !matches!(value, Expr::Column(_) | Expr::Literal(..)) {
                    *value = when(ordering.clone().is_not_null(), value.clone()).end()?;
                }
            }
            Ok(Expr::AggregateFunction(function))
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let list = |name: &str, field: &FieldRef| {
            Arc::new(Field::new(
                format!("{}[{name}]", args.name),
                DataType::List(Arc::new(Field::new_list_field(
                    field.data_type().clone(),
                    true,
                ))),
                true,
            ))
        };
        Ok(vec![
            list("values", &args.input_fields[0]),
            list("orderings", &args.input_fields[1]),
        ])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(MaxMinByAccumulator::new(
            self.max,
            k(&args)?,
            &args,
        )))
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(SlidingMaxMinByAccumulator {
            template: MaxMinByAccumulator::new(self.max, k(&args)?, &args),
            rows: VecDeque::new(),
        }))
    }
}

/// `k` must be a constant in Spark's `[1, 100000]`.
fn k(args: &AccumulatorArgs) -> Result<Option<usize>> {
    let Some(expr) = args.exprs.get(2) else {
        return Ok(None);
    };
    let empty = RecordBatch::new_empty(Arc::new(args.schema.clone()));
    let ColumnarValue::Scalar(value) = expr.evaluate(&empty)? else {
        return plan_err!("The `k` of {} must be a constant", args.name);
    };
    let k = match value {
        ScalarValue::Int32(Some(k)) => i64::from(k),
        ScalarValue::Int64(Some(k)) => k,
        other => return plan_err!("The `k` of {} must be an integer, got {other}", args.name),
    };
    if !(1..=MAX_K).contains(&k) {
        return plan_err!("The `k` must be between [1, {MAX_K}] (current value = {k})");
    }
    Ok(Some(k as usize))
}

#[derive(Debug, Clone)]
struct MaxMinByAccumulator {
    max: bool,
    k: Option<usize>,
    value_type: DataType,
    ordering_type: DataType,
    /// Slot storage; with `k`, `heap` holds slot indices in heap order.
    values: Vec<ScalarValue>,
    orderings: Vec<ScalarValue>,
    heap: Vec<usize>,
}

impl MaxMinByAccumulator {
    fn new(max: bool, k: Option<usize>, args: &AccumulatorArgs) -> Self {
        Self {
            max,
            k,
            value_type: args.exprs[0]
                .data_type(args.schema)
                .unwrap_or(DataType::Null),
            ordering_type: args.exprs[1]
                .data_type(args.schema)
                .unwrap_or(DataType::Null),
            values: Vec::new(),
            orderings: Vec::new(),
            heap: Vec::new(),
        }
    }

    /// Spark's ordering, flipped for `min_by`: positive means `a` is better.
    fn compare(&self, a: &ScalarValue, b: &ScalarValue) -> Ordering {
        let ordering = a.partial_cmp(b).unwrap_or(Ordering::Equal);
        if self.max {
            ordering
        } else {
            ordering.reverse()
        }
    }

    fn insert(&mut self, value: ScalarValue, ordering: ScalarValue) {
        if ordering.is_null() {
            return;
        }
        let Some(k) = self.k else {
            // MaxMinBy: keep the old value only if strictly better.
            let keep = self
                .orderings
                .first()
                .is_some_and(|old| self.compare(old, &ordering) == Ordering::Greater);
            if !keep {
                self.values = vec![value];
                self.orderings = vec![ordering];
            }
            return;
        };
        let size = self.heap.len();
        if size < k {
            self.values.push(value);
            self.orderings.push(ordering);
            self.heap.push(size);
            self.sift_up(size);
        } else if self.compare(&ordering, &self.orderings[self.heap[0]]) == Ordering::Greater {
            let slot = self.heap[0];
            self.values[slot] = value;
            self.orderings[slot] = ordering;
            self.sift_down(0);
        }
    }

    /// The heap root is the worst kept ordering (a min-heap under `compare`).
    fn sift_up(&mut self, mut current: usize) {
        while current > 0 {
            let parent = (current - 1) / 2;
            let order = self.compare(
                &self.orderings[self.heap[current]],
                &self.orderings[self.heap[parent]],
            );
            if order != Ordering::Less {
                return;
            }
            self.heap.swap(current, parent);
            current = parent;
        }
    }

    fn sift_down(&mut self, mut current: usize) {
        let size = self.heap.len();
        while 2 * current + 1 < size {
            let left = 2 * current + 1;
            let right = left + 1;
            let preferred = if right < size
                && self.compare(
                    &self.orderings[self.heap[right]],
                    &self.orderings[self.heap[left]],
                ) == Ordering::Less
            {
                right
            } else {
                left
            };
            let order = self.compare(
                &self.orderings[self.heap[current]],
                &self.orderings[self.heap[preferred]],
            );
            if order != Ordering::Greater {
                return;
            }
            self.heap.swap(current, preferred);
            current = preferred;
        }
    }

    /// Kept (value, ordering) pairs in heap order, the order Spark merges in.
    fn entries(&self) -> Vec<(ScalarValue, ScalarValue)> {
        match self.k {
            None => self
                .values
                .iter()
                .cloned()
                .zip(self.orderings.iter().cloned())
                .collect(),
            Some(_) => self
                .heap
                .iter()
                .map(|&slot| (self.values[slot].clone(), self.orderings[slot].clone()))
                .collect(),
        }
    }

    fn update_rows(&mut self, values: &ArrayRef, orderings: &ArrayRef) -> Result<()> {
        for row in 0..values.len() {
            self.insert(
                ScalarValue::try_from_array(values, row)?,
                ScalarValue::try_from_array(orderings, row)?,
            );
        }
        Ok(())
    }
}

fn list_items(list: &ListArray, row: usize) -> Result<Vec<ScalarValue>> {
    if list.is_null(row) {
        return Ok(Vec::new());
    }
    let items = list.value(row);
    (0..items.len())
        .map(|index| ScalarValue::try_from_array(&items, index))
        .collect()
}

impl Accumulator for MaxMinByAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.update_rows(&values[0], &values[1])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let (Some(values), Some(orderings)) = (
            states[0].as_any().downcast_ref::<ListArray>(),
            states[1].as_any().downcast_ref::<ListArray>(),
        ) else {
            return exec_err!("max_by/min_by state must be lists");
        };
        for row in 0..values.len() {
            for (value, ordering) in list_items(values, row)?
                .into_iter()
                .zip(list_items(orderings, row)?)
            {
                self.insert(value, ordering);
            }
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let (values, orderings): (Vec<_>, Vec<_>) = self.entries().into_iter().unzip();
        Ok(vec![
            ScalarValue::List(ScalarValue::new_list_nullable(&values, &self.value_type)),
            ScalarValue::List(ScalarValue::new_list_nullable(
                &orderings,
                &self.ordering_type,
            )),
        ])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let Some(_) = self.k else {
            return Ok(self
                .values
                .first()
                .cloned()
                .unwrap_or(ScalarValue::try_from(&self.value_type)?));
        };
        if self.heap.is_empty() {
            return ScalarValue::try_from(&DataType::List(Arc::new(Field::new_list_field(
                self.value_type.clone(),
                true,
            ))));
        }
        // Spark sorts the heap's slot array (not heap order), best first.
        let mut slots = (0..self.values.len()).collect::<Vec<_>>();
        slots.sort_by(|&a, &b| self.compare(&self.orderings[b], &self.orderings[a]));
        let values = slots
            .into_iter()
            .map(|slot| self.values[slot].clone())
            .collect::<Vec<_>>();
        Ok(ScalarValue::List(ScalarValue::new_list_nullable(
            &values,
            &self.value_type,
        )))
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + self
                .values
                .iter()
                .chain(&self.orderings)
                .map(ScalarValue::size)
                .sum::<usize>()
    }
}

/// Spark recomputes sliding frames from their rows, so replay them.
#[derive(Debug)]
struct SlidingMaxMinByAccumulator {
    template: MaxMinByAccumulator,
    rows: VecDeque<(ScalarValue, ScalarValue)>,
}

impl Accumulator for SlidingMaxMinByAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for row in 0..values[0].len() {
            self.rows.push_back((
                ScalarValue::try_from_array(&values[0], row)?,
                ScalarValue::try_from_array(&values[1], row)?,
            ));
        }
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let count = values[0].len().min(self.rows.len());
        self.rows.drain(..count);
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn merge_batch(&mut self, _states: &[ArrayRef]) -> Result<()> {
        not_impl_err!("sliding max_by/min_by accumulators are not merged")
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        not_impl_err!("sliding max_by/min_by accumulators have no state")
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let mut accumulator = self.template.clone();
        for (value, ordering) in &self.rows {
            accumulator.insert(value.clone(), ordering.clone());
        }
        accumulator.evaluate()
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + self
                .rows
                .iter()
                .map(|(value, ordering)| value.size() + ordering.size())
                .sum::<usize>()
    }
}
