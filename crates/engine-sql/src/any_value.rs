//! Native Spark SQL `any_value` aggregate.
//!
//! Spark's default keeps NULL values; the optional `isIgnoreNull` literal
//! selects the first non-NULL value when true.

use datafusion::arrow::array::{Array, ArrayRef, BooleanArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::logical_plan::LogicalPlan;
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, Expr, Signature, TypeSignature, Volatility,
};
use datafusion::optimizer::analyzer::AnalyzerRule;
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct AnyValueFunction {
    signature: Signature,
}

impl AnyValueFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(1), TypeSignature::Any(2)],
                Volatility::Volatile,
            ),
        }
    }
}

impl AggregateUDFImpl for AnyValueFunction {
    fn name(&self) -> &str {
        "any_value"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        match argument_types {
            [value] => Ok(value.clone()),
            [value, DataType::Boolean] => Ok(value.clone()),
            [_, other] => Err(DataFusionError::Plan(format!(
                "any_value isIgnoreNull must be BOOLEAN, got {other}"
            ))),
            _ => Err(DataFusionError::Plan(format!(
                "any_value expects one or two arguments, got {}",
                argument_types.len()
            ))),
        }
    }

    fn return_field(&self, fields: &[FieldRef]) -> Result<FieldRef> {
        let value_field = fields
            .first()
            .ok_or_else(|| DataFusionError::Plan("any_value expects a value argument".into()))?;
        let argument_types = fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        Ok(Arc::new(
            Field::new(self.name(), self.return_type(&argument_types)?, true)
                .with_metadata(value_field.metadata().clone()),
        ))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![
            Arc::new(Field::new(
                format!("{}_value_set", args.name),
                DataType::Boolean,
                false,
            )),
            Arc::new(Field::new(
                format!("{}_value", args.name),
                args.return_field.data_type().clone(),
                true,
            )),
        ])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let data_type = args.return_field.data_type().clone();
        Ok(Box::new(AnyValueAccumulator {
            data_type: data_type.clone(),
            value: ScalarValue::try_from(&data_type)?,
            value_set: false,
            ignore_nulls: args.ignore_nulls,
            ignore_nulls_argument: None,
            retract_values: Some(Vec::new()),
        }))
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }
}

#[derive(Debug, Default)]
pub(crate) struct AnyValueConstantOptionRule;

impl AnalyzerRule for AnyValueConstantOptionRule {
    fn analyze(
        &self,
        plan: LogicalPlan,
        _config: &datafusion::common::config::ConfigOptions,
    ) -> Result<LogicalPlan> {
        let plan = plan.transform_up_with_subqueries(|plan| {
            plan.map_expressions(|expression| {
                expression.transform_up(|expression| {
                    let Expr::AggregateFunction(function) = expression else {
                        return Ok(Transformed::no(expression));
                    };
                    if function.func.name() == "any_value"
                        && function.params.args.len() == 2
                        && !matches!(
                            function.params.args[1],
                            Expr::Literal(ScalarValue::Boolean(Some(_)), _)
                        )
                    {
                        return Err(DataFusionError::Plan(
                            "any_value isIgnoreNull must be a BOOLEAN constant".into(),
                        ));
                    }
                    Ok(Transformed::no(Expr::AggregateFunction(function)))
                })
            })
        })?;
        Ok(plan.data)
    }

    fn name(&self) -> &str {
        "spark_any_value_constant_option"
    }
}

#[derive(Debug)]
struct AnyValueAccumulator {
    data_type: DataType,
    value: ScalarValue,
    value_set: bool,
    ignore_nulls: bool,
    ignore_nulls_argument: Option<bool>,
    retract_values: Option<Vec<(ScalarValue, usize)>>,
}

impl AnyValueAccumulator {
    fn add(&mut self, value: ScalarValue, ignore_nulls: bool) {
        if self.value_set || (ignore_nulls && value.is_null()) {
            return;
        }
        self.value = value;
        self.value_set = true;
    }
}

impl Accumulator for AnyValueAccumulator {
    fn update_batch(&mut self, values: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let (input, ignore_array) = match values {
            [input] => (input, None),
            [input, ignore] => (input, Some(ignore)),
            _ => {
                return Err(DataFusionError::Internal(format!(
                    "any_value accumulator expects one or two inputs, got {}",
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
                            "any_value isIgnoreNull input was not BOOLEAN".into(),
                        )
                    })
            })
            .transpose()?;

        for row in 0..input.len() {
            let ignore_nulls = if let Some(ignore_values) = ignore_values {
                if ignore_values.is_null(row) {
                    return Err(DataFusionError::Execution(
                        "any_value isIgnoreNull must be a non-NULL BOOLEAN constant".into(),
                    ));
                }
                let current = ignore_values.value(row);
                if self
                    .ignore_nulls_argument
                    .is_some_and(|previous| previous != current)
                {
                    return Err(DataFusionError::Execution(
                        "any_value isIgnoreNull must be a constant".into(),
                    ));
                }
                self.ignore_nulls_argument = Some(current);
                current
            } else {
                self.ignore_nulls
            };
            let value = ScalarValue::try_from_array(input, row)?;
            if let Some(values) = &mut self.retract_values {
                if let Some((_, count)) = values.iter_mut().find(|(item, _)| item == &value) {
                    *count = count.saturating_add(1);
                } else {
                    values.push((value.clone(), 1));
                }
            }
            self.add(value, ignore_nulls);
        }
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let (input, ignore_array) = match values {
            [input] => (input, None),
            [input, ignore] => (input, Some(ignore)),
            _ => {
                return Err(DataFusionError::Internal(format!(
                    "any_value retract expects one or two inputs, got {}",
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
                            "any_value isIgnoreNull retract input was not BOOLEAN".into(),
                        )
                    })
            })
            .transpose()?;
        let (chosen_was_retracted, replacement) = {
            let Some(retained_values) = &mut self.retract_values else {
                return Err(DataFusionError::Internal(
                    "any_value retraction requires an ordered window accumulator".into(),
                ));
            };
            let mut chosen_was_retracted = false;
            for row in 0..input.len() {
                if let Some(ignore_values) = ignore_values {
                    if ignore_values.is_null(row)
                        || self
                            .ignore_nulls_argument
                            .is_some_and(|previous| previous != ignore_values.value(row))
                    {
                        return Err(DataFusionError::Execution(
                            "any_value isIgnoreNull must be a non-NULL BOOLEAN constant".into(),
                        ));
                    }
                    self.ignore_nulls_argument = Some(ignore_values.value(row));
                }
                let value = ScalarValue::try_from_array(input, row)?;
                let Some(index) = retained_values
                    .iter()
                    .position(|(retained, _)| retained == &value)
                else {
                    return Err(DataFusionError::Internal(
                        "any_value could not retract a value outside its window state".into(),
                    ));
                };
                if self.value_set && self.value == value {
                    chosen_was_retracted = true;
                }
                if retained_values[index].1 > 1 {
                    retained_values[index].1 -= 1;
                } else {
                    retained_values.remove(index);
                }
            }
            let replacement = if chosen_was_retracted {
                retained_values
                    .iter()
                    .find(|(value, _)| {
                        !self.ignore_nulls_argument.unwrap_or(self.ignore_nulls) || !value.is_null()
                    })
                    .map(|(value, _)| value.clone())
            } else {
                None
            };
            (chosen_was_retracted, replacement)
        };

        if chosen_was_retracted {
            self.value_set = replacement.is_some();
            self.value = if let Some(replacement) = replacement {
                replacement
            } else {
                ScalarValue::try_from(&self.data_type)?
            };
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        self.retract_values.is_some()
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.value_set {
            Ok(self.value.clone())
        } else {
            ScalarValue::try_from(&self.data_type)
        }
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self.value.size()
            + self
                .retract_values
                .as_ref()
                .map(|values| {
                    values.capacity()
                        * (std::mem::size_of::<ScalarValue>() + std::mem::size_of::<usize>())
                        + values.iter().map(|(value, _)| value.size()).sum::<usize>()
                })
                .unwrap_or_default()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let state = vec![
            ScalarValue::Boolean(Some(self.value_set)),
            self.value.clone(),
        ];
        // Once a grouped accumulator has been serialized, its retraction index
        // is no longer needed. Window accumulators do not use partial states.
        self.retract_values = None;
        Ok(state)
    }

    fn merge_batch(&mut self, states: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let [set_states, value_states] = states else {
            return Err(DataFusionError::Internal(
                "any_value merge expects value-set and value states".into(),
            ));
        };
        let set_states = set_states
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("any_value value-set state was not BOOLEAN".into())
            })?;
        for row in 0..set_states.len() {
            if set_states.is_null(row) {
                return Err(DataFusionError::Internal(
                    "any_value value-set state was NULL".into(),
                ));
            }
            if !self.value_set && set_states.value(row) {
                self.value = ScalarValue::try_from_array(value_states, row)?;
                self.value_set = true;
            }
        }
        Ok(())
    }
}
