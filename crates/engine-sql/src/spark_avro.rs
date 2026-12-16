//! Spark's Avro SQL functions: `from_avro`, `to_avro` and `schema_of_avro`.
//!
//! Values are bare Avro datums (no container header, no single-object
//! prefix), as in Spark. Types follow Spark's `SchemaConverters`: records are
//! structs, `[T, "null"]` unions are nullable `T`, other unions become
//! `struct<member0, member1, ...>`, enums are strings, fixed is binary, and
//! `timestamp-*` / `local-timestamp-*` are TIMESTAMP / TIMESTAMP_NTZ.

use std::sync::Arc;

use arrow_avro::codec::Tz;
use arrow_avro::reader::{Decoder, DecoderMode, ReaderBuilder};
use arrow_avro::schema::{AvroSchema, SchemaStore, SCHEMA_METADATA_KEY};
use arrow_avro::writer::format::AvroBinaryFormat;
use arrow_avro::writer::WriterBuilder;
use datafusion::arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, BinaryBuilder, ListArray, MapArray, RecordBatch,
    StructArray, UInt32Array,
};
use datafusion::arrow::compute::{cast, concat, take};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, TimeUnit, UnionMode};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

const WRAPPER_FIELD: &str = "value";

fn plan_error(message: impl Into<String>) -> DataFusionError {
    DataFusionError::Plan(message.into())
}

/// The Avro schema as a top-level record: records stay as they are, any
/// other type becomes the only field of a wrapper record, whose datum is
/// byte-for-byte the field's datum.
fn record_schema(json: &str) -> Result<(String, bool)> {
    let value: serde_json::Value = serde_json::from_str(json)
        .map_err(|error| plan_error(format!("[INVALID_AVRO_SCHEMA] {error}: {json}")))?;
    let is_record = value.get("type").and_then(|t| t.as_str()) == Some("record");
    if is_record {
        return Ok((json.to_string(), true));
    }
    let wrapper = serde_json::json!({
        "type": "record",
        "name": "sparkRustAvroWrapper",
        "fields": [{"name": WRAPPER_FIELD, "type": value}],
    });
    Ok((wrapper.to_string(), false))
}

fn decoder(json: &str, rows: usize) -> Result<(Decoder, bool)> {
    let (record, is_record) = record_schema(json)?;
    let mut store = SchemaStore::new();
    let fingerprint = store
        .register(AvroSchema::new(record))
        .map_err(|error| plan_error(format!("[INVALID_AVRO_SCHEMA] {error}")))?;
    let decoder = ReaderBuilder::new()
        .with_writer_schema_store(store)
        .with_active_fingerprint(fingerprint)
        .with_decoder_mode(DecoderMode::UnframedDatum)
        .with_batch_size(rows.max(1))
        .with_tz(Tz::Utc)
        .build_decoder()
        .map_err(|error| plan_error(format!("[INVALID_AVRO_SCHEMA] {error}")))?;
    Ok((decoder, is_record))
}

/// The Arrow type a decoded Avro value has once shaped like Spark's.
fn spark_type(data_type: &DataType) -> Result<DataType> {
    Ok(match data_type {
        DataType::Dictionary(_, _) | DataType::Utf8View | DataType::LargeUtf8 => DataType::Utf8,
        DataType::FixedSizeBinary(_) | DataType::BinaryView | DataType::LargeBinary => {
            DataType::Binary
        }
        DataType::Timestamp(_, zone) => {
            DataType::Timestamp(TimeUnit::Microsecond, zone.as_ref().map(|_| Arc::from("UTC")))
        }
        DataType::Struct(fields) => DataType::Struct(spark_fields(fields)?),
        DataType::List(item) | DataType::LargeList(item) => {
            DataType::List(Arc::new(spark_field(item)?))
        }
        DataType::Map(entries, sorted) => DataType::Map(Arc::new(spark_field(entries)?), *sorted),
        DataType::Union(fields, _) => DataType::Struct(
            fields
                .iter()
                .filter(|(_, field)| field.data_type() != &DataType::Null)
                .enumerate()
                .map(|(index, (_, field))| {
                    Ok(Field::new(format!("member{index}"), spark_type(field.data_type())?, true))
                })
                .collect::<Result<Vec<_>>>()?
                .into(),
        ),
        other => other.clone(),
    })
}

fn spark_field(field: &Field) -> Result<Field> {
    Ok(Field::new(field.name(), spark_type(field.data_type())?, field.is_nullable()))
}

fn spark_fields(fields: &Fields) -> Result<Fields> {
    Ok(fields.iter().map(|f| spark_field(f)).collect::<Result<Vec<_>>>()?.into())
}

/// `array` converted to `spark_type(array.data_type())`.
fn to_spark(array: &ArrayRef) -> Result<ArrayRef> {
    let target = spark_type(array.data_type())?;
    Ok(match array.data_type() {
        DataType::Struct(_) => {
            let array = array.as_struct();
            let DataType::Struct(fields) = &target else { unreachable!() };
            let columns = array.columns().iter().map(to_spark).collect::<Result<Vec<_>>>()?;
            Arc::new(StructArray::try_new(fields.clone(), columns, array.nulls().cloned())?)
        }
        DataType::List(_) | DataType::LargeList(_) => {
            let array = if matches!(array.data_type(), DataType::LargeList(_)) {
                let DataType::LargeList(item) = array.data_type() else { unreachable!() };
                cast(array, &DataType::List(item.clone()))?
            } else {
                array.clone()
            };
            let list = array.as_list::<i32>();
            let DataType::List(item) = &target else { unreachable!() };
            Arc::new(ListArray::try_new(
                item.clone(),
                list.offsets().clone(),
                to_spark(list.values())?,
                list.nulls().cloned(),
            )?)
        }
        DataType::Map(_, sorted) => {
            let map = array.as_map();
            let DataType::Map(entries, _) = &target else { unreachable!() };
            let DataType::Struct(entry_fields) = entries.data_type() else { unreachable!() };
            let inner: ArrayRef = Arc::new(map.entries().clone());
            let converted = to_spark(&inner)?;
            Arc::new(MapArray::try_new(
                entries.clone(),
                map.offsets().clone(),
                StructArray::try_new(
                    entry_fields.clone(),
                    converted.as_struct().columns().to_vec(),
                    None,
                )?,
                map.nulls().cloned(),
                *sorted,
            )?)
        }
        DataType::Union(fields, mode) => {
            let union = array.as_union();
            let DataType::Struct(members) = &target else { unreachable!() };
            let mut columns = Vec::new();
            let mut row_valid = vec![false; union.len()];
            for (type_id, field) in fields.iter() {
                if field.data_type() == &DataType::Null {
                    continue;
                }
                let indices: UInt32Array = (0..union.len())
                    .map(|row| {
                        (union.type_id(row) == type_id).then(|| {
                            row_valid[row] = true;
                            match mode {
                                UnionMode::Dense => union.value_offset(row) as u32,
                                UnionMode::Sparse => row as u32,
                            }
                        })
                    })
                    .collect();
                columns.push(take(to_spark(union.child(type_id))?.as_ref(), &indices, None)?);
            }
            let nulls = datafusion::arrow::buffer::NullBuffer::from(row_valid);
            Arc::new(StructArray::try_new(members.clone(), columns, Some(nulls))?)
        }
        _ if &target == array.data_type() => array.clone(),
        _ => cast(array, &target)?,
    })
}

/// Spark's `DataType.sql` (as `schema_of_avro` prints it).
fn sql_type(data_type: &DataType) -> Result<String> {
    let quote = |name: &str| {
        let plain = name.chars().next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        if plain { name.to_string() } else { format!("`{}`", name.replace('`', "``")) }
    };
    Ok(match data_type {
        DataType::Null => "VOID".into(),
        DataType::Boolean => "BOOLEAN".into(),
        DataType::Int32 => "INT".into(),
        DataType::Int64 => "BIGINT".into(),
        DataType::Float32 => "FLOAT".into(),
        DataType::Float64 => "DOUBLE".into(),
        DataType::Utf8 => "STRING".into(),
        DataType::Binary => "BINARY".into(),
        DataType::Date32 => "DATE".into(),
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP".into(),
        DataType::Timestamp(_, None) => "TIMESTAMP_NTZ".into(),
        DataType::Decimal128(precision, scale) => format!("DECIMAL({precision},{scale})"),
        DataType::List(item) => format!("ARRAY<{}>", sql_type(item.data_type())?),
        DataType::Map(entries, _) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return Err(plan_error("malformed map type"));
            };
            format!("MAP<{}, {}>", sql_type(kv[0].data_type())?, sql_type(kv[1].data_type())?)
        }
        DataType::Struct(fields) => {
            let fields = fields
                .iter()
                .map(|field| {
                    Ok(format!(
                        "{}: {}{}",
                        quote(field.name()),
                        sql_type(field.data_type())?,
                        if field.is_nullable() { "" } else { " NOT NULL" }
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            format!("STRUCT<{}>", fields.join(", "))
        }
        other => return Err(plan_error(format!("no Spark type for Avro-derived Arrow type {other}"))),
    })
}

/// The Spark type `from_avro` returns for `json`, and whether it can be null
/// on its own (a non-record schema keeps the wrapper field's nullability).
fn output_field(json: &str) -> Result<Field> {
    let (decoder, is_record) = decoder(json, 1)?;
    let schema = decoder.schema();
    let field = if is_record {
        Field::new("from_avro", DataType::Struct(schema.fields().clone()), false)
    } else {
        let inner = schema.field(0);
        Field::new("from_avro", inner.data_type().clone(), inner.is_nullable())
    };
    spark_field(&field)
}

fn constant_string(value: Option<&ScalarValue>, what: &str) -> Result<String> {
    match value {
        Some(ScalarValue::Utf8(Some(text)))
        | Some(ScalarValue::LargeUtf8(Some(text)))
        | Some(ScalarValue::Utf8View(Some(text))) => Ok(text.clone()),
        _ => Err(plan_error(format!("{what} must be a constant, non-null STRING"))),
    }
}

/// `(key, value)` pairs of a constant `map<string,string>` option argument.
fn options(value: Option<&ScalarValue>) -> Result<Vec<(String, String)>> {
    let Some(ScalarValue::Map(map)) = value else {
        return match value {
            None | Some(ScalarValue::Null) => Ok(Vec::new()),
            Some(_) => Err(plan_error("options must be a constant MAP<STRING, STRING>")),
        };
    };
    let mut out = Vec::new();
    if map.is_empty() || map.is_null(0) {
        return Ok(out);
    }
    let entries = map.value(0);
    let keys = cast(entries.column(0), &DataType::Utf8)?;
    let values = cast(entries.column(1), &DataType::Utf8)?;
    for (key, value) in keys.as_string::<i32>().iter().zip(values.as_string::<i32>().iter()) {
        out.push((key.unwrap_or_default().to_string(), value.unwrap_or_default().to_string()));
    }
    Ok(out)
}

fn scalar_argument(args: &ScalarFunctionArgs, index: usize) -> Option<ScalarValue> {
    match args.args.get(index) {
        Some(ColumnarValue::Scalar(value)) => Some(value.clone()),
        _ => None,
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct FromAvroFunction {
    signature: Signature,
}

impl FromAvroFunction {
    pub(crate) fn new() -> Self {
        Self { signature: Signature::variadic_any(Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for FromAvroFunction {
    fn name(&self) -> &str {
        "from_avro"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        // The real type comes from return_field_from_args; erroring here would
        // break planning of unrelated expressions.
        Ok(DataType::Null)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if !(2..=3).contains(&args.arg_fields.len()) {
            return Err(plan_error("from_avro expects (data, jsonFormatSchema[, options])"));
        }
        let schema = constant_string(args.scalar_arguments[1], "from_avro jsonFormatSchema")?;
        let field = output_field(&schema)?;
        Ok(Arc::new(Field::new(self.name(), field.data_type().clone(), true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let input_type = args.arg_fields.first().map(|field| field.data_type());
        if let Some(input_type) = input_type.filter(|t| {
            !matches!(t, DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::Null)
        }) {
            return Err(DataFusionError::Plan(format!(
                // Spark 4.3.0 fails this type check inside the runtime
                // replacement and reports it as an internal error.
                "[INTERNAL_ERROR] Cannot resolve the runtime replaceable expression \"from_avro\". The replacement is unresolved: from_avro needs a BINARY input, got {input_type}. SQLSTATE: XX000"
            )));
        }
        let schema = constant_string(scalar_argument(&args, 1).as_ref(), "from_avro jsonFormatSchema")?;
        let mut permissive = false;
        for (key, value) in options(scalar_argument(&args, 2).as_ref())? {
            match key.to_ascii_lowercase().as_str() {
                "mode" if value.eq_ignore_ascii_case("PERMISSIVE") => permissive = true,
                "mode" if value.eq_ignore_ascii_case("FAILFAST") => permissive = false,
                "mode" => {
                    return Err(DataFusionError::Execution(format!(
                        "[PARSE_MODE_UNSUPPORTED] The function from_avro doesn't support the {value} mode. Acceptable modes are PERMISSIVE and FAILFAST."
                    )))
                }
                "datetimerebasemode" => {}
                other => {
                    return Err(DataFusionError::Execution(format!(
                        "from_avro option {other:?} is not supported"
                    )))
                }
            }
        }
        let rows = args.number_rows;
        let data = args.args[0].to_array(rows)?;
        let data = cast(&data, &DataType::Binary)?;
        let data = data.as_binary::<i32>();

        // Decode the non-null, well-formed rows; `slots` maps output rows to
        // decoded rows. A failed row leaves the decoder in an unknown state,
        // so it is rebuilt and the rows since the last flush decoded again.
        let (mut decoder, is_record) = decoder(&schema, rows)?;
        let mut batches: Vec<RecordBatch> = Vec::new();
        let mut pending: Vec<usize> = Vec::new();
        let mut slots: Vec<Option<u32>> = Vec::with_capacity(rows);
        let mut decoded = 0u32;
        for row in 0..rows {
            if data.is_null(row) {
                slots.push(None);
                continue;
            }
            match decoder.decode(data.value(row)) {
                Ok(_) => {
                    pending.push(row);
                    slots.push(Some(decoded));
                    decoded += 1;
                }
                Err(error) if permissive => {
                    slots.push(None);
                    let _ = error;
                    decoder = self::decoder(&schema, rows)?.0;
                    for &again in &pending {
                        decoder.decode(data.value(again)).map_err(|e| {
                            DataFusionError::Execution(format!("from_avro: {e}"))
                        })?;
                    }
                }
                Err(error) => {
                    return Err(DataFusionError::Execution(format!(
                        "Malformed records are detected in record parsing. Current parse Mode: FAILFAST. To process malformed records as null result, try setting the option 'mode' as 'PERMISSIVE'. ({error})"
                    )))
                }
            }
        }
        if let Some(batch) = decoder
            .flush()
            .map_err(|e| DataFusionError::Execution(format!("from_avro: {e}")))?
        {
            batches.push(batch);
        }
        let _ = pending;

        let output_type = args.return_field.data_type().clone();
        let values: ArrayRef = match batches.as_slice() {
            [] => return Ok(ColumnarValue::Array(new_null_array(&output_type, rows))),
            batches => {
                let columns: Vec<ArrayRef> = if is_record {
                    batches
                        .iter()
                        .map(|b| Arc::new(StructArray::from(b.clone())) as ArrayRef)
                        .collect()
                } else {
                    batches.iter().map(|b| b.column(0).clone()).collect()
                };
                let refs: Vec<&dyn Array> = columns.iter().map(|c| c.as_ref()).collect();
                to_spark(&concat(&refs)?)?
            }
        };
        let indices: UInt32Array = slots.into_iter().collect();
        let result = take(values.as_ref(), &indices, None)?;
        if result.data_type() != &output_type {
            return Err(DataFusionError::Internal(format!(
                "from_avro produced {} instead of {output_type}",
                result.data_type()
            )));
        }
        Ok(ColumnarValue::Array(result))
    }
}

/// Spark's default Avro schema for a value of `data_type`
/// (`SchemaConverters.toAvroType`): nullable values are `[T, "null"]`.
fn avro_type(data_type: &DataType, nullable: bool, names: &mut usize) -> Result<serde_json::Value> {
    use serde_json::json;
    let base = match data_type {
        DataType::Null => return Ok(json!("null")),
        DataType::Boolean => json!("boolean"),
        DataType::Int8 | DataType::Int16 | DataType::Int32 => json!("int"),
        DataType::Int64 => json!("long"),
        DataType::Float32 => json!("float"),
        DataType::Float64 => json!("double"),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => json!("string"),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => json!("bytes"),
        DataType::Date32 => json!({"type": "int", "logicalType": "date"}),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
            json!({"type": "long", "logicalType": "timestamp-micros"})
        }
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            json!({"type": "long", "logicalType": "local-timestamp-micros"})
        }
        DataType::Decimal128(precision, scale) => {
            *names += 1;
            let mut size = 1u32;
            while 2u128.pow(8 * size - 1) < 10u128.pow(*precision as u32) {
                size += 1;
            }
            json!({"type": "fixed", "name": format!("fixed{names}"), "size": size,
                   "logicalType": "decimal", "precision": precision, "scale": scale})
        }
        DataType::List(item) | DataType::LargeList(item) => {
            json!({"type": "array", "items": avro_type(item.data_type(), item.is_nullable(), names)?})
        }
        DataType::Map(entries, _) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return Err(plan_error("malformed map type"));
            };
            if !matches!(kv[0].data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) {
                return Err(DataFusionError::Execution(
                    "[AVRO_INCOMPATIBLE_TYPE] Avro maps need STRING keys".into(),
                ));
            }
            json!({"type": "map", "values": avro_type(kv[1].data_type(), kv[1].is_nullable(), names)?})
        }
        DataType::Struct(fields) => {
            *names += 1;
            let name = format!("record{names}");
            let fields = fields
                .iter()
                .map(|f| Ok(json!({"name": f.name(), "type": avro_type(f.data_type(), f.is_nullable(), names)?})))
                .collect::<Result<Vec<_>>>()?;
            json!({"type": "record", "name": name, "fields": fields})
        }
        other => {
            return Err(DataFusionError::Execution(format!(
                "[AVRO_INCOMPATIBLE_TYPE] to_avro cannot convert {other} to Avro"
            )))
        }
    };
    Ok(if nullable { json!([base, "null"]) } else { base })
}

/// `array` shaped for the Avro writer under the Avro type `avro`: enums
/// become dictionaries over exactly the enum symbols, the rest is cast to
/// the writer's Arrow types. `named` collects named types for references.
fn prepare(
    array: &ArrayRef,
    avro: &serde_json::Value,
    named: &mut std::collections::HashMap<String, serde_json::Value>,
) -> Result<ArrayRef> {
    use serde_json::Value;
    let avro = match avro {
        Value::String(name) if named.contains_key(name) => named[name].clone(),
        Value::Array(branches) => {
            let non_null: Vec<&Value> = branches.iter().filter(|b| b.as_str() != Some("null")).collect();
            return match non_null.as_slice() {
                [only] => prepare(array, only, named),
                _ => Err(DataFusionError::Execution(
                    "[AVRO_INCOMPATIBLE_TYPE] to_avro supports only unions of one type with null".into(),
                )),
            };
        }
        other => other.clone(),
    };
    if let Some(name) = avro.get("name").and_then(Value::as_str) {
        named.insert(name.to_string(), avro.clone());
    }
    let kind = avro.get("type").and_then(Value::as_str).unwrap_or_default();
    Ok(match (kind, array.data_type()) {
        ("record", DataType::Struct(_)) => {
            let input = array.as_struct();
            let empty = Vec::new();
            let fields = avro.get("fields").and_then(Value::as_array).unwrap_or(&empty);
            let mut out_fields = Vec::new();
            let mut columns = Vec::new();
            for field in fields {
                let name = field.get("name").and_then(Value::as_str).unwrap_or_default();
                let column = input.column_by_name(name).ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "[AVRO_INCOMPATIBLE_TYPE] Cannot find field {name:?} of the Avro schema in the SQL struct"
                    ))
                })?;
                let nullable = input.fields().find(name).map(|(_, f)| f.is_nullable()).unwrap_or(true);
                let converted = prepare(column, &field["type"], named)?;
                out_fields.push(Field::new(name, converted.data_type().clone(), nullable));
                columns.push(converted);
            }
            Arc::new(StructArray::try_new(out_fields.into(), columns, input.nulls().cloned())?)
        }
        ("array", DataType::List(item)) => {
            let list = array.as_list::<i32>();
            let values = prepare(list.values(), &avro["items"], named)?;
            Arc::new(ListArray::try_new(
                Arc::new(Field::new(item.name(), values.data_type().clone(), item.is_nullable())),
                list.offsets().clone(),
                values,
                list.nulls().cloned(),
            )?)
        }
        ("map", DataType::Map(entries, sorted)) => {
            let map = array.as_map();
            let keys = writer_array(map.keys())?;
            let values = prepare(map.values(), &avro["values"], named)?;
            let DataType::Struct(kv) = entries.data_type() else { unreachable!() };
            let fields: Fields = vec![
                Field::new(kv[0].name(), keys.data_type().clone(), false),
                Field::new(kv[1].name(), values.data_type().clone(), kv[1].is_nullable()),
            ]
            .into();
            Arc::new(MapArray::try_new(
                Arc::new(Field::new(entries.name(), DataType::Struct(fields.clone()), false)),
                map.offsets().clone(),
                StructArray::try_new(fields, vec![keys, values], None)?,
                map.nulls().cloned(),
                *sorted,
            )?)
        }
        ("enum", _) => {
            let symbols: Vec<String> = avro
                .get("symbols")
                .and_then(Value::as_array)
                .map(|s| s.iter().filter_map(|x| x.as_str().map(str::to_string)).collect())
                .unwrap_or_default();
            let strings = cast(array, &DataType::Utf8)?;
            let keys = strings
                .as_string::<i32>()
                .iter()
                .map(|value| match value {
                    None => Ok(None),
                    Some(value) => symbols.iter().position(|s| s == value).map(|i| Some(i as i32)).ok_or_else(|| {
                        DataFusionError::Execution(format!(
                            "[AVRO_INCOMPATIBLE_TYPE] Cannot write \"{value}\" since it's not defined in enum \"{}\"",
                            symbols.join("\", \"")
                        ))
                    }),
                })
                .collect::<Result<datafusion::arrow::array::Int32Array>>()?;
            Arc::new(datafusion::arrow::array::DictionaryArray::try_new(
                keys,
                Arc::new(datafusion::arrow::array::StringArray::from(symbols)),
            )?)
        }
        _ => writer_array(array)?,
    })
}

/// `array` with the Arrow types the Avro writer expects for Spark values.
fn writer_array(array: &ArrayRef) -> Result<ArrayRef> {
    let target = writer_type(array.data_type());
    Ok(if &target == array.data_type() { array.clone() } else { cast(array, &target)? })
}

fn writer_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Int8 | DataType::Int16 => DataType::Int32,
        DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        DataType::LargeBinary | DataType::BinaryView => DataType::Binary,
        DataType::List(item) | DataType::LargeList(item) => DataType::List(Arc::new(
            Field::new(item.name(), writer_type(item.data_type()), item.is_nullable()),
        )),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| Field::new(f.name(), writer_type(f.data_type()), f.is_nullable()))
                .collect::<Vec<_>>()
                .into(),
        ),
        DataType::Map(entries, sorted) => DataType::Map(
            Arc::new(Field::new(entries.name(), writer_type(entries.data_type()), false)),
            *sorted,
        ),
        other => other.clone(),
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ToAvroFunction {
    signature: Signature,
}

impl ToAvroFunction {
    pub(crate) fn new() -> Self {
        Self { signature: Signature::variadic_any(Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for ToAvroFunction {
    fn name(&self) -> &str {
        "to_avro"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if !(1..=2).contains(&args.args.len()) {
            return Err(plan_error("to_avro expects (data[, jsonFormatSchema])"));
        }
        let rows = args.number_rows;
        let input = args.args[0].to_array(rows)?;
        let input_field = &args.arg_fields[0];
        let mut builder = BinaryBuilder::new();
        if input.data_type() == &DataType::Null {
            builder.append_nulls(rows);
            return Ok(ColumnarValue::Array(Arc::new(builder.finish())));
        }
        let avro = match args.args.get(1) {
            Some(ColumnarValue::Scalar(value)) => serde_json::from_str::<serde_json::Value>(
                &constant_string(Some(value), "to_avro jsonFormatSchema")?,
            )
            .map_err(|error| DataFusionError::Execution(format!("[INVALID_AVRO_SCHEMA] {error}")))?,
            Some(_) => return Err(plan_error("to_avro jsonFormatSchema must be a constant")),
            None => avro_type(input.data_type(), input_field.is_nullable(), &mut 0)?,
        };
        let record = serde_json::json!({
            "type": "record",
            "name": "sparkRustAvroWrapper",
            "fields": [{"name": WRAPPER_FIELD, "type": avro}],
        });
        // Null rows give null output (Spark evaluates to_avro null-safely);
        // the others are encoded together.
        let present: UInt32Array = (0..rows as u32).filter(|&row| input.is_valid(row as usize)).collect();
        let values = prepare(&take(input.as_ref(), &present, None)?, &avro, &mut Default::default())?;
        let schema = Schema::new(vec![Field::new(
            WRAPPER_FIELD,
            values.data_type().clone(),
            input_field.is_nullable(),
        )])
        .with_metadata([(SCHEMA_METADATA_KEY.to_string(), record.to_string())].into_iter().collect::<std::collections::HashMap<_, _>>());
        let batch = RecordBatch::try_new(Arc::new(schema.clone()), vec![values])?;
        let mut encoder = WriterBuilder::new(schema)
            .build_encoder::<AvroBinaryFormat>()
            .map_err(|error| DataFusionError::Execution(format!("to_avro: {error}")))?;
        encoder
            .encode(&batch)
            .map_err(|error| DataFusionError::Execution(format!("[AVRO_INCOMPATIBLE_TYPE] to_avro: {error}")))?;
        let encoded = encoder.flush();
        let mut next = encoded.iter();
        for row in 0..rows {
            if input.is_valid(row) {
                let bytes = next.next().ok_or_else(|| {
                    DataFusionError::Internal("to_avro encoded fewer rows than it was given".into())
                })?;
                builder.append_value(bytes);
            } else {
                builder.append_null();
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SchemaOfAvroFunction {
    signature: Signature,
}

impl SchemaOfAvroFunction {
    pub(crate) fn new() -> Self {
        Self { signature: Signature::variadic_any(Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for SchemaOfAvroFunction {
    fn name(&self) -> &str {
        "schema_of_avro"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let schema = constant_string(scalar_argument(&args, 0).as_ref(), "schema_of_avro jsonFormatSchema")?;
        let field = output_field(&schema)?;
        Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(sql_type(field.data_type())?))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;

    async fn run(sql: &str) -> Vec<String> {
        let context = SessionContext::new();
        context.register_udf(datafusion::logical_expr::ScalarUDF::new_from_impl(FromAvroFunction::new()));
        context.register_udf(datafusion::logical_expr::ScalarUDF::new_from_impl(ToAvroFunction::new()));
        context.register_udf(datafusion::logical_expr::ScalarUDF::new_from_impl(SchemaOfAvroFunction::new()));
        let batches = context.sql(sql).await.unwrap().collect().await.unwrap();
        let text = datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string();
        text.lines().skip(3).filter(|l| !l.starts_with('+')).map(|l| l.trim_matches('|').trim().to_string()).collect()
    }

    const UNION: &str = r#"{"type": "record", "name": "struct", "fields": [{"name": "u", "type": ["int", "string"]}]}"#;

    #[tokio::test]
    async fn schema_of_avro_matches_spark() {
        assert_eq!(
            run(&format!("SELECT schema_of_avro('{UNION}')")).await,
            ["STRUCT<u: STRUCT<member0: INT, member1: STRING> NOT NULL>"]
        );
        assert_eq!(run(r#"SELECT schema_of_avro('["null", "long"]')"#).await, ["BIGINT"]);
    }

    #[tokio::test]
    async fn spark_encodings_round_trip() {
        // Spark wraps nullable values as ["T","null"]: index 0, then the value.
        assert_eq!(run("SELECT encode(to_avro(CAST(1 AS INT)), 'hex')").await, ["02"]);
        assert_eq!(run("SELECT encode(to_avro(a), 'hex') FROM (VALUES (CAST(1 AS INT)), (NULL)) t(a)").await, ["0002", ""]);
        assert_eq!(run("SELECT to_avro(CAST(NULL AS INT)) IS NULL").await, ["true"]);
        // union branch 1 (string) "a": index 1 (zigzag 02), length 1 (02), 'a'
        assert_eq!(
            run(&format!("SELECT from_avro(X'020261', '{UNION}')")).await,
            ["{u: {member0: , member1: a}}"]
        );
        assert_eq!(
            run(r#"SELECT from_avro(to_avro(named_struct('a', CAST(1 AS INT), 'b', 'x'), '{"type":"record","name":"r","fields":[{"name":"a","type":"int"},{"name":"b","type":"string"}]}'), '{"type":"record","name":"r","fields":[{"name":"a","type":"int"},{"name":"b","type":"string"}]}')"#).await,
            ["{a: 1, b: x}"]
        );
    }

    #[tokio::test]
    async fn malformed_rows_fail_fast_or_become_null() {
        let context = SessionContext::new();
        context.register_udf(datafusion::logical_expr::ScalarUDF::new_from_impl(FromAvroFunction::new()));
        let error = context
            .sql(r#"SELECT from_avro(X'02', '"string"')"#)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Malformed records are detected in record parsing"), "{error}");
        assert_eq!(
            run(r#"SELECT from_avro(b, '"string"', map('mode', 'PERMISSIVE')) FROM (VALUES (X'0461'), (X'026162')) t(b)"#).await,
            ["", "a"]
        );
    }
}
