//! Native Rust implementations of Spark SQL map extraction functions.

use datafusion::arrow::array::{Array, ArrayRef, ListArray, MapArray};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct MapExtractorFunction {
    name: &'static str,
    signature: Signature,
}

impl MapExtractorFunction {
    pub(crate) fn new(name: &'static str) -> Self {
        Self {
            name,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for MapExtractorFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        let [map_type] = argument_types else {
            return Err(DataFusionError::Plan(format!(
                "{} requires exactly one argument",
                self.name
            )));
        };
        Ok(output_type(self.name, map_type)?.data_type().clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [map] = args.arg_fields else {
            return Err(DataFusionError::Plan(format!(
                "{} requires exactly one argument",
                self.name
            )));
        };
        let output = output_type(self.name, map.data_type())?;
        Ok(Arc::new(Field::new(
            self.name,
            output.data_type().clone(),
            map.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [argument] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "{} requires exactly one argument",
                self.name
            )));
        };
        let output_type = output_type(self.name, &argument.data_type())?
            .data_type()
            .clone();
        let input = argument.clone().into_array(args.number_rows)?;
        if input.data_type() == &DataType::Null {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_null_array(&output_type, args.number_rows),
            ));
        }
        let map = input
            .as_any()
            .downcast_ref::<MapArray>()
            .ok_or_else(|| DataFusionError::Execution(format!("{} expects MAP", self.name)))?;
        let entries = map.entries();
        let values: ArrayRef = match self.name {
            "map_keys" => Arc::clone(entries.column(0)),
            "map_values" => Arc::clone(entries.column(1)),
            "map_entries" => Arc::new(entries.clone()),
            _ => {
                return Err(DataFusionError::Internal(format!(
                    "unknown map extractor {}",
                    self.name
                )));
            }
        };
        let DataType::List(item_field) = output_type else {
            unreachable!("map extractor output must be an array")
        };
        let output = ListArray::try_new(
            item_field,
            map.offsets().clone(),
            values,
            map.nulls().cloned(),
        )?;
        Ok(ColumnarValue::Array(Arc::new(output)))
    }
}

fn output_type(name: &str, input: &DataType) -> Result<Arc<Field>> {
    let (entries, _) = match input {
        DataType::Map(entries, ordered) => (entries, ordered),
        DataType::Null => {
            return Ok(Arc::new(Field::new(
                name,
                DataType::List(Arc::new(Field::new("item", DataType::Null, true))),
                true,
            )));
        }
        other => {
            return Err(DataFusionError::Plan(format!(
                "{name} expects MAP, got {other}"
            )));
        }
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return Err(DataFusionError::Plan(format!(
            "{name} expects MAP entries to be a struct"
        )));
    };
    if fields.len() != 2 {
        return Err(DataFusionError::Plan(format!(
            "{name} expects MAP entries with key and value fields"
        )));
    }
    let key = &fields[0];
    let value = &fields[1];
    let item = match name {
        // Spark's `MapKeys` is `ArrayType(keyType)`: containsNull = true.
        "map_keys" => Field::new("item", key.data_type().clone(), true),
        // `MapValues` is `ArrayType(valueType)` too.
        "map_values" => Field::new("item", value.data_type().clone(), true),
        "map_entries" => Field::new("item", entries.data_type().clone(), false),
        _ => {
            return Err(DataFusionError::Internal(format!(
                "unknown map extractor {name}"
            )));
        }
    };
    Ok(Arc::new(Field::new(
        name,
        DataType::List(Arc::new(item)),
        true,
    )))
}
