//! Native Spark SQL `first` and `last` aggregate functions.
//!
//! These aggregates are order-sensitive and non-deterministic after shuffles,
//! as in Spark. They preserve the first/last value encountered by the local
//! DataFusion aggregation order and optionally skip NULLs.

use datafusion::arrow::array::{Array, BooleanArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, Signature, TypeSignature, Volatility,
};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum FirstLastKind {
    First,
    Last,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct FirstLastFunction {
    kind: FirstLastKind,
    signature: Signature,
}

impl FirstLastFunction {
    pub(crate) fn first() -> Self {
        Self::new(FirstLastKind::First)
    }

    pub(crate) fn last() -> Self {
        Self::new(FirstLastKind::Last)
    }

    fn new(kind: FirstLastKind) -> Self {
        Self {
            kind,
            signature: Signature::one_of(
                vec![TypeSignature::Any(1), TypeSignature::Any(2)],
                Volatility::Volatile,
            ),
        }
    }

    fn name_for(&self) -> &'static str {
        match self.kind {
            FirstLastKind::First => "first",
            FirstLastKind::Last => "last",
        }
    }
}

impl AggregateUDFImpl for FirstLastFunction {
    fn name(&self) -> &str {
        self.name_for()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        match argument_types {
            [value] => Ok(value.clone()),
            [value, DataType::Boolean] => Ok(value.clone()),
            [_, second] => Err(DataFusionError::Plan(format!(
                "{} second argument must be BOOLEAN, got {second}",
                self.name()
            ))),
            _ => Err(DataFusionError::Plan(format!(
                "{} expects one or two arguments, got {}",
                self.name(),
                argument_types.len()
            ))),
        }
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        let types = arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let data_type = self.return_type(&types)?;
        // Even a non-nullable input can yield NULL for an empty group or when
        // every value is skipped by the ignore-null option.
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let value_type = args.return_field.data_type().clone();
        Ok(vec![
            Arc::new(Field::new(
                format!("{}_value_set", args.name),
                DataType::Boolean,
                false,
            )),
            Arc::new(Field::new(format!("{}_value", args.name), value_type, true)),
        ])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let data_type = args.return_field.data_type().clone();
        let empty = ScalarValue::try_from(&data_type)?;
        Ok(Box::new(FirstLastAccumulator {
            kind: self.kind,
            data_type,
            value: empty,
            value_set: false,
            ignore_nulls: args.ignore_nulls,
        }))
    }
}

#[derive(Debug)]
struct FirstLastAccumulator {
    kind: FirstLastKind,
    data_type: DataType,
    value: ScalarValue,
    value_set: bool,
    ignore_nulls: bool,
}

impl FirstLastAccumulator {
    fn consume(&mut self, candidate: ScalarValue, ignore_nulls: bool) {
        let is_null = candidate.is_null();
        if ignore_nulls && is_null {
            return;
        }
        match self.kind {
            FirstLastKind::First if !self.value_set => {
                self.value = candidate;
                self.value_set = true;
            }
            FirstLastKind::First => {}
            FirstLastKind::Last => {
                self.value = candidate;
                self.value_set = true;
            }
        }
    }
}

impl Accumulator for FirstLastAccumulator {
    fn update_batch(&mut self, values: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let (input, ignore_array) = match values {
            [input] => (input, None),
            [input, ignore] => (input, Some(ignore)),
            _ => {
                return Err(DataFusionError::Internal(format!(
                    "{} accumulator expects one or two inputs, got {}",
                    match self.kind {
                        FirstLastKind::First => "first",
                        FirstLastKind::Last => "last",
                    },
                    values.len()
                )));
            }
        };
        let ignore_values = ignore_array
            .map(|array| {
                array
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "first/last ignore-null input was not BOOLEAN".into(),
                        )
                    })
            })
            .transpose()?;
        for row in 0..input.len() {
            let ignore_nulls = if let Some(array) = ignore_values {
                if array.is_null(row) {
                    return Err(DataFusionError::Execution(
                        "first/last ignore-null argument must be a non-NULL BOOLEAN literal".into(),
                    ));
                }
                self.ignore_nulls || array.value(row)
            } else {
                self.ignore_nulls
            };
            self.consume(ScalarValue::try_from_array(input, row)?, ignore_nulls);
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.value_set {
            Ok(self.value.clone())
        } else {
            ScalarValue::try_from(&self.data_type)
        }
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.value.size()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::Boolean(Some(self.value_set)),
            self.value.clone(),
        ])
    }

    fn merge_batch(&mut self, states: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let [set_states, value_states] = states else {
            return Err(DataFusionError::Internal(
                "first/last merge expects value-set and value states".into(),
            ));
        };
        let set_states = set_states
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("first/last set state was not BOOLEAN".into())
            })?;
        for row in 0..set_states.len() {
            if set_states.is_null(row) || !set_states.value(row) {
                continue;
            }
            let value = ScalarValue::try_from_array(value_states, row)?;
            match self.kind {
                FirstLastKind::First if !self.value_set => {
                    self.value = value;
                    self.value_set = true;
                }
                FirstLastKind::First => {}
                FirstLastKind::Last => {
                    self.value = value;
                    self.value_set = true;
                }
            }
        }
        Ok(())
    }
}
