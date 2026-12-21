//! Bounded native Spark SQL `collect_list` and `collect_set` aggregates.
//!
//! Both aggregates ignore top-level NULL values. `collect_list` preserves
//! repeated values in local input order; `collect_set` retains the first local
//! occurrence of each value. Spark does not guarantee element order after a
//! shuffle, so distributed merge order is intentionally not promised here.

use datafusion::arrow::array::{Array, ListArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, Signature, TypeSignature, Volatility,
};
use std::collections::HashMap;
use std::sync::Arc;

const MAX_COLLECT_ITEMS: usize = 1_000_000;
const MAX_COLLECT_BYTES: usize = 128 * 1024 * 1024;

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
            false,
        ))])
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
        if self.values.len() - self.start >= MAX_COLLECT_ITEMS {
            return Err(DataFusionError::Execution(format!(
                "collect aggregate exceeds the local item limit of {MAX_COLLECT_ITEMS}"
            )));
        }
        let value_bytes = value.size();
        let next_bytes = self.bytes.checked_add(value_bytes).ok_or_else(|| {
            DataFusionError::Execution("collect aggregate byte count overflow".into())
        })?;
        if next_bytes > MAX_COLLECT_BYTES {
            return Err(DataFusionError::Execution(format!(
                "collect aggregate exceeds the local value-size limit of {MAX_COLLECT_BYTES} bytes"
            )));
        }
        self.bytes = next_bytes;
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
        Ok(())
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
            if let Some(value) = self.values.get(self.start) {
                self.bytes = self.bytes.saturating_sub(value.size());
                self.start += 1;
            }
        }
        // Reclaim the retracted prefix once it dominates.
        if self.start > 1024 && self.start * 2 > self.values.len() {
            self.values.drain(..self.start);
            self.start = 0;
        }
        Ok(())
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self.bytes
            + self.values.len() * std::mem::size_of::<ScalarValue>()
            + self
                .seen
                .as_ref()
                .map_or(0, |seen| seen.len() * std::mem::size_of::<ScalarValue>())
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
        Ok(())
    }
}
