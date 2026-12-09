//! Native Spark SQL `to_json` for nested Arrow values.
//!
//! Spark Connect's DataFrame `toJSON()` builds `to_json(struct(*))`; the same
//! provider is usable from local SQL and the Connect expression resolver.

use datafusion::arrow::array::{Array, ArrayRef, MapArray, StringArray, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::arrow::json::writer::{make_encoder, EncoderOptions};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;

const MAX_ROWS_PER_BATCH: usize = 1_000_000;
const MAX_INPUT_BYTES_PER_BATCH: usize = 128 * 1024 * 1024;
const MAX_OUTPUT_BYTES_PER_VALUE: usize = 16 * 1024 * 1024;
const MAX_OUTPUT_BYTES_PER_BATCH: usize = 64 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ToJsonFunction {
    signature: Signature,
}

impl ToJsonFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(1), TypeSignature::Any(2)],
                Volatility::Immutable,
            ),
        }
    }

    fn check_json_type(data_type: &DataType, path: &str, depth: usize) -> Result<()> {
        if depth > 64 {
            return Err(DataFusionError::Plan(format!(
                "to_json nested type at {path} exceeds local depth limit of 64"
            )));
        }
        match data_type {
            DataType::Struct(fields) => {
                for field in fields {
                    Self::check_json_type(
                        field.data_type(),
                        &format!("{path}.{}", field.name()),
                        depth + 1,
                    )?;
                }
                Ok(())
            }
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _) => {
                Self::check_json_type(field.data_type(), &format!("{path}[]"), depth + 1)
            }
            DataType::Map(entries, _) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    return Err(DataFusionError::Plan(format!(
                        "to_json map at {path} has no entries struct"
                    )));
                };
                if fields.len() != 2
                    || !matches!(
                        fields[0].data_type(),
                        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                    )
                {
                    return Err(DataFusionError::Plan(format!(
                        "to_json map at {path} requires STRING keys in the local implementation"
                    )));
                }
                Self::check_json_type(fields[1].data_type(), &format!("{path}[]"), depth + 1)
            }
            DataType::Null
            | DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::FixedSizeBinary(_)
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Dictionary(_, _) => Ok(()),
            other => Err(DataFusionError::Plan(format!(
                "to_json field {path} has unsupported local JSON type {other}"
            ))),
        }
    }

    fn check_arguments(types: &[DataType]) -> Result<()> {
        if types.len() != 1 && types.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "to_json expects 1 or 2 arguments, got {}",
                types.len()
            )));
        }
        if !matches!(
            types[0],
            DataType::Struct(_)
                | DataType::List(_)
                | DataType::LargeList(_)
                | DataType::FixedSizeList(_, _)
                | DataType::Map(_, _)
        ) {
            return Err(DataFusionError::Plan(format!(
                "to_json expects STRUCT, ARRAY, or MAP input, got {}",
                types[0]
            )));
        }
        Self::check_json_type(&types[0], "$", 0)?;
        if types.len() == 2 {
            match &types[1] {
                DataType::Map(entries, _) => match entries.data_type() {
                    DataType::Struct(fields)
                        if fields.len() == 2
                            && matches!(
                                fields[0].data_type(),
                                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                            )
                            && matches!(
                                fields[1].data_type(),
                                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                            ) => {}
                    _ => {
                        return Err(DataFusionError::Plan(
                            "to_json options must be a MAP<STRING, STRING>".into(),
                        ));
                    }
                },
                DataType::Null => {}
                other => {
                    return Err(DataFusionError::Plan(format!(
                        "to_json options must be a MAP<STRING, STRING>, got {other}"
                    )));
                }
            }
        }
        Ok(())
    }

    fn string_at(array: &dyn Array, index: usize) -> Option<&str> {
        if array.is_null(index) {
            return None;
        }
        match array.data_type() {
            DataType::Utf8 => array
                .as_any()
                .downcast_ref::<StringArray>()
                .map(|array| array.value(index)),
            DataType::LargeUtf8 => array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::LargeStringArray>()
                .map(|array| array.value(index)),
            DataType::Utf8View => array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringViewArray>()
                .map(|array| array.value(index)),
            _ => None,
        }
    }

    fn ignore_null_fields(options: Option<&MapArray>, row: usize) -> Result<bool> {
        let Some(options) = options else {
            return Ok(true);
        };
        if options.is_null(row) {
            return Ok(true);
        }
        let offsets = options.value_offsets();
        let keys = options.keys();
        let values = options.values();
        for index in offsets[row] as usize..offsets[row + 1] as usize {
            let Some(key) = Self::string_at(keys.as_ref(), index) else {
                continue;
            };
            if key.eq_ignore_ascii_case("ignoreNullFields") {
                let Some(value) = Self::string_at(values.as_ref(), index) else {
                    return Ok(true);
                };
                return match value.trim().to_ascii_lowercase().as_str() {
                    "true" => Ok(true),
                    "false" => Ok(false),
                    _ => Err(DataFusionError::Execution(format!(
                        "to_json option ignoreNullFields expects true or false, got {value}"
                    ))),
                };
            }
        }
        Ok(true)
    }
}

impl ScalarUDFImpl for ToJsonFunction {
    fn name(&self) -> &str {
        "to_json"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        Self::check_arguments(argument_types)?;
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        Self::check_arguments(&types)?;
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Utf8,
            args.arg_fields
                .first()
                .is_none_or(|field| field.is_nullable()),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.is_empty() || args.args.len() > 2 {
            return Err(DataFusionError::Execution(format!(
                "to_json expects 1 or 2 arguments, got {}",
                args.args.len()
            )));
        }
        let input_types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        Self::check_arguments(&input_types)?;

        let scalar = args
            .args
            .iter()
            .all(|argument| matches!(argument, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        if rows > MAX_ROWS_PER_BATCH {
            return Err(DataFusionError::Execution(format!(
                "to_json input exceeds local batch limit of {MAX_ROWS_PER_BATCH} rows"
            )));
        }

        let input = args.args[0].clone().into_array(rows)?;
        if input.get_array_memory_size() > MAX_INPUT_BYTES_PER_BATCH {
            return Err(DataFusionError::Execution(format!(
                "to_json input exceeds local Arrow batch limit of {MAX_INPUT_BYTES_PER_BATCH} bytes"
            )));
        }
        let input_field =
            args.arg_fields.first().cloned().unwrap_or_else(|| {
                Arc::new(Field::new(self.name(), input.data_type().clone(), true))
            });
        let options = if args.args.len() == 2 {
            Some(args.args[1].clone().into_array(rows)?)
        } else {
            None
        };
        let options_map = options
            .as_ref()
            .map(|array| {
                array.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                    DataFusionError::Internal("to_json options cast was not MAP".into())
                })
            })
            .transpose()?;

        let encoder_options = [
            EncoderOptions::default().with_explicit_nulls(false),
            EncoderOptions::default().with_explicit_nulls(true),
        ];
        let mut encoders = Vec::with_capacity(2);
        for options in &encoder_options {
            encoders.push(make_encoder(&input_field, input.as_ref(), options)?);
        }

        let mut builder = StringBuilder::with_capacity(rows, 1024);
        let mut output_bytes = 0usize;
        let mut buffer = Vec::with_capacity(256);
        for row in 0..rows {
            if input.is_null(row) {
                builder.append_null();
                continue;
            }
            let ignore_nulls = Self::ignore_null_fields(options_map, row)?;
            buffer.clear();
            encoders[usize::from(!ignore_nulls)].encode(row, &mut buffer);
            if buffer.len() > MAX_OUTPUT_BYTES_PER_VALUE {
                return Err(DataFusionError::Execution(format!(
                    "to_json output exceeds local per-value limit of {MAX_OUTPUT_BYTES_PER_VALUE} bytes"
                )));
            }
            output_bytes = output_bytes.checked_add(buffer.len()).ok_or_else(|| {
                DataFusionError::Execution("to_json output size overflowed".into())
            })?;
            if output_bytes > MAX_OUTPUT_BYTES_PER_BATCH {
                return Err(DataFusionError::Execution(format!(
                    "to_json output exceeds local batch limit of {MAX_OUTPUT_BYTES_PER_BATCH} bytes"
                )));
            }
            let json = std::str::from_utf8(&buffer).map_err(|error| {
                DataFusionError::Execution(format!("to_json produced invalid UTF-8: {error}"))
            })?;
            builder.append_value(json);
        }
        let output = Arc::new(builder.finish()) as ArrayRef;
        if scalar {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&output, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}
