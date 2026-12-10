//! Native Spark SQL `cardinality` implementation for arrays and maps.

use datafusion::arrow::array::{Array, Int32Array, LargeListArray, ListArray, MapArray};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Debug)]
pub(crate) struct CardinalityFunction {
    name: &'static str,
    signature: Signature,
    legacy_size_of_null: Arc<AtomicBool>,
}

impl PartialEq for CardinalityFunction {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
            && self.signature == other.signature
            && Arc::ptr_eq(&self.legacy_size_of_null, &other.legacy_size_of_null)
    }
}

impl Eq for CardinalityFunction {}

impl Hash for CardinalityFunction {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
        self.signature.hash(state);
        (Arc::as_ptr(&self.legacy_size_of_null) as usize).hash(state);
    }
}

impl CardinalityFunction {
    pub(crate) fn new(name: &'static str, legacy_size_of_null: Arc<AtomicBool>) -> Self {
        Self {
            name,
            signature: Signature::any(1, Volatility::Immutable),
            legacy_size_of_null,
        }
    }
}

impl ScalarUDFImpl for CardinalityFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        match argument_types {
            [
                DataType::Null
                | DataType::List(_)
                | DataType::LargeList(_)
                | DataType::FixedSizeList(_, _)
                | DataType::Map(_, _),
            ] => Ok(DataType::Int32),
            [other] => Err(DataFusionError::Plan(format!(
                "{} expects ARRAY or MAP, got {other}",
                self.name
            ))),
            _ => Err(DataFusionError::Plan(format!(
                "{} requires exactly one argument, got {}",
                self.name,
                argument_types.len()
            ))),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [input] = args.arg_fields else {
            return Err(DataFusionError::Plan(format!(
                "{} requires exactly one argument, got {}",
                self.name,
                args.arg_fields.len()
            )));
        };
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(&[input.data_type().clone()])?,
            (input.is_nullable() || input.data_type() == &DataType::Null)
                && !self.legacy_size_of_null.load(Ordering::Relaxed),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [argument] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "{} requires exactly one argument, got {}",
                self.name,
                args.args.len()
            )));
        };
        let data_type = argument.data_type();
        self.return_type(&[data_type.clone()])?;
        let input = argument.clone().into_array(args.number_rows)?;
        let legacy_null = self.legacy_size_of_null.load(Ordering::Relaxed)
            && !args.config_options.execution.enable_ansi_mode;

        if data_type == DataType::Null {
            let values = if legacy_null {
                vec![Some(-1); args.number_rows]
            } else {
                vec![None; args.number_rows]
            };
            return Ok(ColumnarValue::Array(Arc::new(Int32Array::from(values))));
        }

        let mut output = Vec::with_capacity(input.len());
        for row in 0..input.len() {
            if input.is_null(row) {
                output.push(if legacy_null { Some(-1) } else { None });
                continue;
            }
            let length = match data_type {
                DataType::List(_) => {
                    let list = input.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                        DataFusionError::Internal(format!("invalid ListArray for {}", self.name))
                    })?;
                    list.value_offsets()[row + 1] - list.value_offsets()[row]
                }
                DataType::LargeList(_) => {
                    let list =
                        input
                            .as_any()
                            .downcast_ref::<LargeListArray>()
                            .ok_or_else(|| {
                                DataFusionError::Internal(format!(
                                    "invalid LargeListArray for {}",
                                    self.name
                                ))
                            })?;
                    i32::try_from(list.value_offsets()[row + 1] - list.value_offsets()[row])
                        .map_err(|_| {
                            DataFusionError::Execution(format!(
                                "{} result exceeds INT range",
                                self.name
                            ))
                        })?
                }
                DataType::FixedSizeList(_, width) => width,
                DataType::Map(_, _) => {
                    let map = input.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                        DataFusionError::Internal(format!("invalid MapArray for {}", self.name))
                    })?;
                    map.value_offsets()[row + 1] - map.value_offsets()[row]
                }
                _ => unreachable!("return_type validated cardinality input"),
            };
            output.push(Some(length));
        }
        Ok(ColumnarValue::Array(Arc::new(Int32Array::from(output))))
    }
}
