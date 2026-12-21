//! Spark's `container[key]` / `Column.getItem` / `Column.getField`:
//! 0-based array access (INVALID_ARRAY_INDEX under ANSI), map lookup
//! (NULL when the key is missing) and case-insensitive struct field access.

use std::sync::Arc;

use datafusion::arrow::array::{Array, Int32Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use crate::{SparkElementAtFunction, SparkGetFunction};

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkExtractValue {
    signature: Signature,
}

impl SparkExtractValue {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

fn struct_field<'a>(fields: &'a [FieldRef], name: &str) -> Result<&'a FieldRef> {
    fields
        .iter()
        .find(|field| field.name() == name)
        .or_else(|| {
            fields
                .iter()
                .find(|field| field.name().eq_ignore_ascii_case(name))
        })
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "[FIELD_NOT_FOUND] No such struct field `{name}`. SQLSTATE: 42704"
            ))
        })
}

fn field_name(key: Option<&ScalarValue>) -> Result<String> {
    match key {
        Some(ScalarValue::Utf8(Some(name)))
        | Some(ScalarValue::LargeUtf8(Some(name)))
        | Some(ScalarValue::Utf8View(Some(name))) => Ok(name.clone()),
        _ => Err(DataFusionError::Plan(
            "[INVALID_EXTRACT_FIELD] a struct field must be extracted with a string literal. \
             SQLSTATE: 42601"
                .into(),
        )),
    }
}

impl ScalarUDFImpl for SparkExtractValue {
    fn name(&self) -> &str {
        "spark_extract_value"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types.first() {
            Some(DataType::Map(_, _)) => SparkElementAtFunction::new(false).coerce_types(arg_types),
            Some(DataType::Struct(_)) => Ok(arg_types.to_vec()),
            _ => SparkGetFunction::new().coerce_types(arg_types),
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Err(DataFusionError::Internal(
            "spark_extract_value uses return_field_from_args".into(),
        ))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let container = args
            .arg_fields
            .first()
            .ok_or_else(|| DataFusionError::Plan("spark_extract_value needs 2 arguments".into()))?;
        let data_type = match container.data_type() {
            DataType::Null => DataType::Null,
            DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
                item.data_type().clone()
            }
            DataType::Map(entries, _) => match entries.data_type() {
                DataType::Struct(fields) if fields.len() == 2 => fields[1].data_type().clone(),
                other => {
                    return Err(DataFusionError::Plan(format!(
                        "invalid map entries {other}"
                    )));
                }
            },
            DataType::Struct(fields) => {
                let key = args.scalar_arguments.get(1).copied().flatten();
                struct_field(fields, &field_name(key)?)?.data_type().clone()
            }
            other => {
                return Err(DataFusionError::Plan(format!(
                    "[INVALID_EXTRACT_BASE_FIELD_TYPE] Can't extract a value from {other}. \
                     Need a complex type [STRUCT, ARRAY, MAP] but got {other}. SQLSTATE: 42000"
                )));
            }
        };
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        match args.arg_fields[0].data_type().clone() {
            DataType::Map(_, _) => SparkElementAtFunction::new(false).invoke_with_args(args),
            DataType::Struct(fields) => {
                let key = match &args.args[1] {
                    ColumnarValue::Scalar(value) => Some(value),
                    ColumnarValue::Array(_) => None,
                };
                let name = struct_field(&fields, &field_name(key)?)?.name().clone();
                args.args[1] = ColumnarValue::Scalar(ScalarValue::Utf8(Some(name)));
                datafusion::functions::core::getfield::GetFieldFunc::default()
                    .invoke_with_args(args)
            }
            _ => {
                if args.config_options.execution.enable_ansi_mode {
                    check_array_bounds(&args)?;
                }
                SparkGetFunction::new().invoke_with_args(args)
            }
        }
    }
}

fn check_array_bounds(args: &ScalarFunctionArgs) -> Result<()> {
    let rows = args.number_rows;
    let array = args.args[0].to_array(rows)?;
    let index = cast(&args.args[1].to_array(rows)?, &DataType::Int32)?;
    let index = index
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| DataFusionError::Internal("array index was not cast to INT".into()))?;
    let length = |row: usize| -> Option<i64> {
        use datafusion::common::cast::{as_large_list_array, as_list_array};
        match array.data_type() {
            DataType::List(_) => as_list_array(&array)
                .ok()
                .map(|a| a.value_length(row) as i64),
            DataType::LargeList(_) => as_large_list_array(&array)
                .ok()
                .map(|a| a.value_length(row)),
            _ => None,
        }
    };
    for row in 0..index.len() {
        if array.is_null(row) || index.is_null(row) {
            continue;
        }
        let Some(len) = length(row) else { continue };
        let position = i64::from(index.value(row));
        if position < 0 || position >= len {
            return Err(DataFusionError::Execution(format!(
                "[INVALID_ARRAY_INDEX] The index {position} is out of bounds. The array has {len} \
                 elements. Use the SQL function `get()` to tolerate accessing element at invalid \
                 index and return NULL instead. SQLSTATE: 22003"
            )));
        }
    }
    Ok(())
}

/// DataFusion's `map_extract` without its `element_at` alias: the alias
/// would replace Spark's `element_at` whenever the function registry is
/// rebuilt (registration order follows a HashMap).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct MapExtractNoAlias(datafusion::functions_nested::map_extract::MapExtract);

impl MapExtractNoAlias {
    pub(crate) fn new() -> Self {
        Self(datafusion::functions_nested::map_extract::MapExtract::new())
    }
}

impl ScalarUDFImpl for MapExtractNoAlias {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn signature(&self) -> &Signature {
        self.0.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.0.return_type(arg_types)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.0.coerce_types(arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.0.invoke_with_args(args)
    }
}
