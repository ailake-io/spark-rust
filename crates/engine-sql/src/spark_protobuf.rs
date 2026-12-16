//! Spark's Protobuf SQL functions: `from_protobuf` and `to_protobuf`.
//!
//! The message type comes from a `FileDescriptorSet` (`protoc
//! --include_imports --descriptor_set_out=...`), given as a file path or as
//! binary, like Spark's `descFilePath` / `binaryFileDescriptorSet`
//! arguments; Java class names need a JVM and are refused. Types follow
//! Spark's `SchemaConverters`: messages are structs, repeated fields arrays,
//! map fields maps, enums strings, `google.protobuf.Timestamp` TIMESTAMP and
//! `google.protobuf.Duration` INTERVAL DAY TO SECOND. Unset fields read as
//! null unless the `emit.default.values` option is true.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, BooleanArray,
    DurationMicrosecondArray, Float32Array, Float64Array, Int32Array, Int64Array, ListArray,
    MapArray, StringArray, StructArray, TimestampMicrosecondArray,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use prost::encoding::{decode_varint, encode_varint};
use prost::Message;
use prost_types::field_descriptor_proto::{Label, Type};
use prost_types::{DescriptorProto, EnumDescriptorProto, FieldDescriptorProto, FileDescriptorSet};

const MAX_DEPTH: usize = 64;

fn plan_error(message: impl Into<String>) -> DataFusionError {
    DataFusionError::Plan(message.into())
}

fn exec_error(message: impl Into<String>) -> DataFusionError {
    DataFusionError::Execution(message.into())
}

/// Every message and enum of a descriptor set by full name (no leading dot).
struct Descriptors {
    messages: HashMap<String, (DescriptorProto, bool)>,
    enums: HashMap<String, EnumDescriptorProto>,
}

impl Descriptors {
    fn load(source: &ScalarValue) -> Result<Self> {
        let bytes = match source {
            ScalarValue::Utf8(Some(path)) | ScalarValue::LargeUtf8(Some(path)) | ScalarValue::Utf8View(Some(path)) => {
                read_descriptor_file(path)?
            }
            ScalarValue::Binary(Some(bytes)) | ScalarValue::LargeBinary(Some(bytes)) | ScalarValue::BinaryView(Some(bytes)) => {
                bytes.clone()
            }
            _ => return Err(plan_error("the Protobuf descriptor must be a constant file path or BINARY")),
        };
        let set = FileDescriptorSet::decode(bytes.as_slice()).map_err(|error| {
            plan_error(format!("[CANNOT_PARSE_PROTOBUF_DESCRIPTOR] Error parsing descriptor bytes into Protobuf FileDescriptorSet: {error}"))
        })?;
        let mut out = Descriptors { messages: HashMap::new(), enums: HashMap::new() };
        for file in &set.file {
            let proto3 = file.syntax() == "proto3";
            let prefix = file.package().to_string();
            for message in &file.message_type {
                out.add_message(&prefix, message, proto3);
            }
            for enumeration in &file.enum_type {
                out.enums.insert(join(&prefix, enumeration.name()), enumeration.clone());
            }
        }
        out.validate()?;
        Ok(out)
    }

    /// Every message/enum reference resolves and every map entry has a key
    /// and a value, so later lookups cannot fail on a malformed descriptor.
    fn validate(&self) -> Result<()> {
        for (name, (message, _)) in &self.messages {
            let is_entry = message.options.as_ref().and_then(|o| o.map_entry).unwrap_or(false);
            if is_entry && message.field.len() != 2 {
                return Err(plan_error(format!("Protobuf map entry {name} must have exactly two fields")));
            }
            for field in &message.field {
                let target = field.type_name().trim_start_matches('.');
                let resolves = match field.r#type() {
                    Type::Message | Type::Group => self.messages.contains_key(target),
                    Type::Enum => self.enums.contains_key(target),
                    _ => true,
                };
                if !resolves {
                    return Err(plan_error(format!(
                        "[PROTOBUF_DEPENDENCY_NOT_FOUND] Unable to locate Message {target} in Descriptor."
                    )));
                }
            }
        }
        Ok(())
    }

    fn add_message(&mut self, prefix: &str, message: &DescriptorProto, proto3: bool) {
        let name = join(prefix, message.name());
        for nested in &message.nested_type {
            self.add_message(&name, nested, proto3);
        }
        for enumeration in &message.enum_type {
            self.enums.insert(join(&name, enumeration.name()), enumeration.clone());
        }
        self.messages.insert(name, (message.clone(), proto3));
    }

    /// `name` as a full name, or the only message with that simple name.
    fn find(&self, name: &str) -> Result<String> {
        let name = name.trim_start_matches('.');
        if self.messages.contains_key(name) {
            return Ok(name.to_string());
        }
        let matches: Vec<&String> = self
            .messages
            .keys()
            .filter(|full| full.rsplit('.').next() == Some(name))
            .collect();
        match matches.as_slice() {
            [only] => Ok((*only).clone()),
            [] => Err(plan_error(format!(
                "[PROTOBUF_DEPENDENCY_NOT_FOUND] Unable to locate Message {name} in Descriptor."
            ))),
            _ => Err(plan_error(format!("Protobuf message name {name} is ambiguous; use its full name"))),
        }
    }

    fn message(&self, name: &str) -> &(DescriptorProto, bool) {
        &self.messages[name.trim_start_matches('.')]
    }

    fn map_entry(&self, field: &FieldDescriptorProto) -> Option<&DescriptorProto> {
        if field.label() != Label::Repeated || field.r#type() != Type::Message {
            return None;
        }
        let (entry, _) = self.messages.get(field.type_name().trim_start_matches('.'))?;
        entry.options.as_ref().and_then(|o| o.map_entry).unwrap_or(false).then_some(entry)
    }
}

/// Descriptor sets are small; the cap keeps a path such as /dev/zero from
/// exhausting memory.
const MAX_DESCRIPTOR_BYTES: u64 = 16 * 1024 * 1024;

/// A regular file of at most MAX_DESCRIPTOR_BYTES. The error does not say
/// why the read failed, so it cannot be used to probe the server's files.
fn read_descriptor_file(path: &str) -> Result<Vec<u8>> {
    use std::io::Read;
    let not_found = || {
        plan_error(format!(
            "[PROTOBUF_DESCRIPTOR_FILE_NOT_FOUND] Error reading Protobuf descriptor file at path: {path}."
        ))
    };
    let file = std::fs::File::open(path).map_err(|_| not_found())?;
    if !file.metadata().map_err(|_| not_found())?.is_file() {
        return Err(not_found());
    }
    let mut bytes = Vec::new();
    file.take(MAX_DESCRIPTOR_BYTES + 1).read_to_end(&mut bytes).map_err(|_| not_found())?;
    if bytes.len() as u64 > MAX_DESCRIPTOR_BYTES {
        return Err(plan_error("Protobuf descriptor file is larger than 16 MiB"));
    }
    Ok(bytes)
}

fn join(prefix: &str, name: &str) -> String {
    if prefix.is_empty() { name.to_string() } else { format!("{prefix}.{name}") }
}

const TIMESTAMP: &str = "google.protobuf.Timestamp";
const DURATION: &str = "google.protobuf.Duration";

/// Most fields a Spark type may expand to: a descriptor whose messages
/// reuse each other many times (no recursion needed) could otherwise build
/// an exponentially large schema.
const MAX_SCHEMA_FIELDS: usize = 100_000;

/// Schema walk state: messages on the current path (recursion check) and
/// fields still allowed.
struct Walk {
    path: Vec<String>,
    budget: usize,
}

/// Spark type of a single (non-repeated) value of `field`.
fn value_type(d: &Descriptors, field: &FieldDescriptorProto, walk: &mut Walk) -> Result<DataType> {
    Ok(match field.r#type() {
        Type::Double => DataType::Float64,
        Type::Float => DataType::Float32,
        Type::Int64 | Type::Uint64 | Type::Sint64 | Type::Fixed64 | Type::Sfixed64 => DataType::Int64,
        Type::Int32 | Type::Uint32 | Type::Sint32 | Type::Fixed32 | Type::Sfixed32 => DataType::Int32,
        Type::Bool => DataType::Boolean,
        Type::String | Type::Enum => DataType::Utf8,
        Type::Bytes => DataType::Binary,
        Type::Message | Type::Group => match field.type_name().trim_start_matches('.') {
            TIMESTAMP => DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            DURATION => DataType::Duration(TimeUnit::Microsecond),
            name => message_type(d, name, walk)?,
        },
    })
}

fn field_type(d: &Descriptors, field: &FieldDescriptorProto, walk: &mut Walk) -> Result<DataType> {
    if let Some(entry) = d.map_entry(field) {
        let key = Field::new("key", value_type(d, &entry.field[0], walk)?, false);
        let value = Field::new("value", value_type(d, &entry.field[1], walk)?, true);
        return Ok(DataType::Map(
            Arc::new(Field::new("entries", DataType::Struct(vec![key, value].into()), false)),
            false,
        ));
    }
    let value = value_type(d, field, walk)?;
    Ok(if field.label() == Label::Repeated {
        DataType::List(Arc::new(Field::new("element", value, true)))
    } else {
        value
    })
}

fn message_type(d: &Descriptors, name: &str, walk: &mut Walk) -> Result<DataType> {
    if walk.path.iter().any(|seen| seen == name) || walk.path.len() > MAX_DEPTH {
        return Err(plan_error(format!(
            "[RECURSIVE_PROTOBUF_SCHEMA] Found recursive reference in Protobuf schema, which can not be processed by Spark by default: {name}"
        )));
    }
    let (message, _) = d.message(name);
    walk.budget = walk.budget.checked_sub(message.field.len()).ok_or_else(|| {
        plan_error(format!("Protobuf message {name} expands to more than {MAX_SCHEMA_FIELDS} fields"))
    })?;
    walk.path.push(name.to_string());
    let fields = message
        .field
        .iter()
        .map(|field| Ok(Field::new(field.name(), field_type(d, field, walk)?, true)))
        .collect::<Result<Vec<_>>>();
    walk.path.pop();
    Ok(DataType::Struct(fields?.into()))
}

/// A decoded Protobuf value.
#[derive(Clone, Debug)]
enum V {
    Bool(bool),
    I32(i32),
    I64(i64),
    F32(f32),
    F64(f64),
    Str(String),
    Bytes(Vec<u8>),
    /// Field values in descriptor order; `None` is unset.
    Msg(Vec<Option<V>>),
    List(Vec<V>),
    Map(Vec<(V, V)>),
}

fn read_varint(buf: &mut &[u8]) -> Result<u64> {
    decode_varint(buf).map_err(|e| exec_error(format!("malformed Protobuf varint: {e}")))
}

fn read_bytes<'a>(buf: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    if buf.len() < len {
        return Err(exec_error("truncated Protobuf message"));
    }
    let (head, tail) = buf.split_at(len);
    *buf = tail;
    Ok(head)
}

fn decode_message(d: &Descriptors, name: &str, mut buf: &[u8], depth: usize) -> Result<V> {
    if depth > MAX_DEPTH {
        return Err(exec_error("Protobuf message nested too deeply"));
    }
    let (message, _) = d.message(name);
    let mut values: Vec<Option<V>> = vec![None; message.field.len()];
    while !buf.is_empty() {
        let key = read_varint(&mut buf)?;
        let (number, wire) = ((key >> 3) as i32, (key & 7) as u8);
        let Some(index) = message.field.iter().position(|f| f.number() == number) else {
            skip(&mut buf, wire)?;
            continue;
        };
        let field = &message.field[index];
        let repeated = field.label() == Label::Repeated;
        if let Some(entry) = d.map_entry(field) {
            let len = read_varint(&mut buf)? as usize;
            let bytes = read_bytes(&mut buf, len)?;
            // Map entry types are nested in the message that declares them.
            let V::Msg(kv) = decode_message(d, &format!("{name}.{}", entry.name()), bytes, depth + 1)? else {
                unreachable!()
            };
            let key = kv[0].clone().unwrap_or_else(|| default_value(d, &entry.field[0]));
            let value = kv[1].clone().unwrap_or_else(|| default_value(d, &entry.field[1]));
            match values[index].get_or_insert_with(|| V::Map(Vec::new())) {
                V::Map(entries) => entries.push((key, value)),
                _ => unreachable!(),
            }
            continue;
        }
        // Packed repeated scalars arrive as one length-delimited run.
        if repeated && wire == 2 && is_packable(field) {
            let len = read_varint(&mut buf)? as usize;
            let mut run = read_bytes(&mut buf, len)?;
            while !run.is_empty() {
                let value = decode_scalar(d, field, &mut run, scalar_wire(field), depth)?;
                push(&mut values[index], value);
            }
            continue;
        }
        let value = decode_scalar(d, field, &mut buf, wire, depth)?;
        if repeated {
            push(&mut values[index], value);
        } else {
            // ponytail: last value wins; protobuf merges repeated occurrences
            // of a sub-message, which writers rarely emit.
            values[index] = Some(value);
        }
    }
    Ok(V::Msg(values))
}

fn push(slot: &mut Option<V>, value: V) {
    match slot.get_or_insert_with(|| V::List(Vec::new())) {
        V::List(items) => items.push(value),
        _ => unreachable!(),
    }
}

fn is_packable(field: &FieldDescriptorProto) -> bool {
    !matches!(field.r#type(), Type::String | Type::Bytes | Type::Message | Type::Group)
}

fn scalar_wire(field: &FieldDescriptorProto) -> u8 {
    match field.r#type() {
        Type::Double | Type::Fixed64 | Type::Sfixed64 => 1,
        Type::Float | Type::Fixed32 | Type::Sfixed32 => 5,
        Type::String | Type::Bytes | Type::Message => 2,
        Type::Group => 3,
        _ => 0,
    }
}

fn skip(buf: &mut &[u8], wire: u8) -> Result<()> {
    match wire {
        0 => read_varint(buf).map(drop),
        1 => read_bytes(buf, 8).map(drop),
        2 => {
            let len = read_varint(buf)? as usize;
            read_bytes(buf, len).map(drop)
        }
        5 => read_bytes(buf, 4).map(drop),
        other => Err(exec_error(format!("unsupported Protobuf wire type {other}"))),
    }
}

fn decode_scalar(d: &Descriptors, field: &FieldDescriptorProto, buf: &mut &[u8], wire: u8, depth: usize) -> Result<V> {
    if wire != scalar_wire(field) {
        return Err(exec_error(format!(
            "Protobuf field {} has wire type {wire}, expected {}",
            field.name(),
            scalar_wire(field)
        )));
    }
    let fixed4 = |buf: &mut &[u8]| -> Result<[u8; 4]> { Ok(read_bytes(buf, 4)?.try_into().unwrap()) };
    let fixed8 = |buf: &mut &[u8]| -> Result<[u8; 8]> { Ok(read_bytes(buf, 8)?.try_into().unwrap()) };
    Ok(match field.r#type() {
        Type::Double => V::F64(f64::from_le_bytes(fixed8(buf)?)),
        Type::Float => V::F32(f32::from_le_bytes(fixed4(buf)?)),
        Type::Int64 | Type::Uint64 => V::I64(read_varint(buf)? as i64),
        Type::Sint64 => {
            let n = read_varint(buf)?;
            V::I64(((n >> 1) as i64) ^ -((n & 1) as i64))
        }
        Type::Fixed64 | Type::Sfixed64 => V::I64(i64::from_le_bytes(fixed8(buf)?)),
        Type::Int32 | Type::Uint32 => V::I32(read_varint(buf)? as i32),
        Type::Sint32 => {
            let n = read_varint(buf)? as u32;
            V::I32(((n >> 1) as i32) ^ -((n & 1) as i32))
        }
        Type::Fixed32 | Type::Sfixed32 => V::I32(i32::from_le_bytes(fixed4(buf)?)),
        Type::Bool => V::Bool(read_varint(buf)? != 0),
        Type::Enum => {
            let number = read_varint(buf)? as i32;
            let enumeration = &d.enums[field.type_name().trim_start_matches('.')];
            match enumeration.value.iter().find(|v| v.number() == number) {
                Some(value) => V::Str(value.name().to_string()),
                None => V::Str(number.to_string()),
            }
        }
        Type::String => {
            let len = read_varint(buf)? as usize;
            V::Str(
                String::from_utf8(read_bytes(buf, len)?.to_vec())
                    .map_err(|_| exec_error(format!("Protobuf field {} is not valid UTF-8", field.name())))?,
            )
        }
        Type::Bytes => {
            let len = read_varint(buf)? as usize;
            V::Bytes(read_bytes(buf, len)?.to_vec())
        }
        Type::Message => {
            let len = read_varint(buf)? as usize;
            decode_message(d, field.type_name().trim_start_matches('.'), read_bytes(buf, len)?, depth + 1)?
        }
        Type::Group => return Err(exec_error("Protobuf groups are not supported")),
    })
}

fn default_value(d: &Descriptors, field: &FieldDescriptorProto) -> V {
    match field.r#type() {
        Type::Double => V::F64(0.0),
        Type::Float => V::F32(0.0),
        Type::Int64 | Type::Uint64 | Type::Sint64 | Type::Fixed64 | Type::Sfixed64 => V::I64(0),
        Type::Int32 | Type::Uint32 | Type::Sint32 | Type::Fixed32 | Type::Sfixed32 => V::I32(0),
        Type::Bool => V::Bool(false),
        Type::String => V::Str(String::new()),
        Type::Bytes => V::Bytes(Vec::new()),
        Type::Enum => V::Str(
            d.enums
                .get(field.type_name().trim_start_matches('.'))
                .and_then(|e| e.value.first())
                .map(|v| v.name().to_string())
                .unwrap_or_default(),
        ),
        Type::Message | Type::Group => V::Msg(Vec::new()),
    }
}

/// Unset repeated and map fields read as empty, as in Spark.
fn with_empty_collections(d: &Descriptors, name: &str, value: V) -> V {
    let V::Msg(mut values) = value else { return value };
    let (message, _) = d.message(name);
    for (slot, field) in values.iter_mut().zip(&message.field) {
        match slot.take() {
            None if field.label() == Label::Repeated => {
                *slot = Some(if d.map_entry(field).is_some() { V::Map(Vec::new()) } else { V::List(Vec::new()) })
            }
            Some(V::Msg(inner)) if field.r#type() == Type::Message && d.map_entry(field).is_none() => {
                let nested = field.type_name().trim_start_matches('.');
                *slot = Some(if nested == TIMESTAMP || nested == DURATION {
                    V::Msg(inner)
                } else {
                    with_empty_collections(d, nested, V::Msg(inner))
                });
            }
            other => *slot = other,
        }
    }
    V::Msg(values)
}

/// Fill unset implicit-presence scalar fields with their defaults
/// (`emit.default.values`); `optional` and oneof fields stay null.
fn with_defaults(d: &Descriptors, name: &str, value: V) -> V {
    let V::Msg(mut values) = value else { return value };
    let (message, _) = d.message(name);
    for (slot, field) in values.iter_mut().zip(&message.field) {
        match slot.take() {
            Some(V::Msg(inner)) if field.r#type() == Type::Message && d.map_entry(field).is_none() => {
                let nested = field.type_name().trim_start_matches('.');
                *slot = Some(if nested == TIMESTAMP || nested == DURATION {
                    V::Msg(inner)
                } else {
                    with_defaults(d, nested, V::Msg(inner))
                });
            }
            Some(other) => *slot = Some(other),
            None if field.label() != Label::Repeated
                && field.r#type() != Type::Message
                && !field.proto3_optional()
                && field.oneof_index.is_none() =>
            {
                *slot = Some(default_value(d, field))
            }
            None => {}
        }
    }
    V::Msg(values)
}

/// Seconds/nanos of a Timestamp or Duration message, in microseconds.
fn micros(value: &V) -> Option<i64> {
    let V::Msg(parts) = value else { return None };
    let seconds = match parts.first() { Some(Some(V::I64(s))) => *s, _ => 0 };
    let nanos = match parts.get(1) { Some(Some(V::I32(n))) => *n as i64, _ => 0 };
    Some(seconds * 1_000_000 + nanos / 1_000)
}

/// One Arrow column of `data_type` from per-row values.
fn build(values: &[Option<&V>], data_type: &DataType) -> Result<ArrayRef> {
    macro_rules! scalar {
        ($array:ty, $variant:ident) => {
            Arc::new(
                values
                    .iter()
                    .map(|v| match v {
                        Some(V::$variant(x)) => Some(x.clone()),
                        _ => None,
                    })
                    .collect::<$array>(),
            ) as ArrayRef
        };
    }
    Ok(match data_type {
        DataType::Boolean => scalar!(BooleanArray, Bool),
        DataType::Int32 => scalar!(Int32Array, I32),
        DataType::Int64 => scalar!(Int64Array, I64),
        DataType::Float32 => scalar!(Float32Array, F32),
        DataType::Float64 => scalar!(Float64Array, F64),
        DataType::Utf8 => Arc::new(
            values
                .iter()
                .map(|v| match v {
                    Some(V::Str(s)) => Some(s.as_str()),
                    _ => None,
                })
                .collect::<StringArray>(),
        ),
        DataType::Binary => Arc::new(
            values
                .iter()
                .map(|v| match v {
                    Some(V::Bytes(b)) => Some(b.as_slice()),
                    _ => None,
                })
                .collect::<BinaryArray>(),
        ),
        DataType::Timestamp(_, _) => Arc::new(
            values
                .iter()
                .map(|v| v.and_then(micros))
                .collect::<TimestampMicrosecondArray>()
                .with_timezone("UTC"),
        ),
        DataType::Duration(_) => {
            Arc::new(values.iter().map(|v| v.and_then(micros)).collect::<DurationMicrosecondArray>())
        }
        DataType::Struct(fields) => {
            let columns = fields
                .iter()
                .enumerate()
                .map(|(index, field)| {
                    let children: Vec<Option<&V>> = values
                        .iter()
                        .map(|v| match v {
                            Some(V::Msg(parts)) => parts.get(index).and_then(Option::as_ref),
                            _ => None,
                        })
                        .collect();
                    build(&children, field.data_type())
                })
                .collect::<Result<Vec<_>>>()?;
            let nulls = NullBuffer::from(values.iter().map(|v| matches!(v, Some(V::Msg(_)))).collect::<Vec<_>>());
            Arc::new(StructArray::try_new(fields.clone(), columns, Some(nulls))?)
        }
        DataType::List(item) => {
            let mut lengths = Vec::with_capacity(values.len());
            let mut items: Vec<Option<&V>> = Vec::new();
            for value in values {
                match value {
                    Some(V::List(list)) => {
                        lengths.push(list.len());
                        items.extend(list.iter().map(Some));
                    }
                    _ => lengths.push(0),
                }
            }
            let nulls = NullBuffer::from(values.iter().map(|v| matches!(v, Some(V::List(_)))).collect::<Vec<_>>());
            Arc::new(ListArray::try_new(
                item.clone(),
                OffsetBuffer::from_lengths(lengths),
                build(&items, item.data_type())?,
                Some(nulls),
            )?)
        }
        DataType::Map(entries, sorted) => {
            let DataType::Struct(kv) = entries.data_type() else { unreachable!() };
            let mut lengths = Vec::with_capacity(values.len());
            let (mut keys, mut vals): (Vec<Option<&V>>, Vec<Option<&V>>) = (Vec::new(), Vec::new());
            for value in values {
                match value {
                    Some(V::Map(map)) => {
                        lengths.push(map.len());
                        for (k, v) in map {
                            keys.push(Some(k));
                            vals.push(Some(v));
                        }
                    }
                    _ => lengths.push(0),
                }
            }
            let nulls = NullBuffer::from(values.iter().map(|v| matches!(v, Some(V::Map(_)))).collect::<Vec<_>>());
            let entries_array = StructArray::try_new(
                kv.clone(),
                vec![build(&keys, kv[0].data_type())?, build(&vals, kv[1].data_type())?],
                None,
            )?;
            Arc::new(MapArray::try_new(
                entries.clone(),
                OffsetBuffer::from_lengths(lengths),
                entries_array,
                Some(nulls),
                *sorted,
            )?)
        }
        other => return Err(exec_error(format!("no Protobuf decoding into {other}"))),
    })
}

/// `(messageName, descriptor, options)` of a call's constant arguments.
fn call_arguments(
    function: &str,
    scalars: &[Option<&ScalarValue>],
) -> Result<(Descriptors, String, Vec<(String, String)>)> {
    let name = match scalars.get(1).copied().flatten() {
        Some(ScalarValue::Utf8(Some(n))) | Some(ScalarValue::LargeUtf8(Some(n))) | Some(ScalarValue::Utf8View(Some(n))) => n.clone(),
        _ => return Err(plan_error(format!("{function} messageName must be a constant STRING"))),
    };
    let Some(source) = scalars.get(2).copied().flatten() else {
        return Err(plan_error(format!(
            "{function} needs a descriptor file path or binary FileDescriptorSet; Java message classes are not available without a JVM"
        )));
    };
    let descriptors = Descriptors::load(source)?;
    let full = descriptors.find(&name)?;
    let mut options = Vec::new();
    if let Some(ScalarValue::Map(map)) = scalars.get(3).copied().flatten() {
        if !map.is_empty() && !map.is_null(0) {
            let entries = map.value(0);
            let keys = cast(entries.column(0), &DataType::Utf8)?;
            let values = cast(entries.column(1), &DataType::Utf8)?;
            for (k, v) in keys.as_string::<i32>().iter().zip(values.as_string::<i32>().iter()) {
                options.push((k.unwrap_or_default().to_string(), v.unwrap_or_default().to_string()));
            }
        }
    }
    Ok((descriptors, full, options))
}

fn scalars(args: &ScalarFunctionArgs) -> Vec<Option<ScalarValue>> {
    args.args
        .iter()
        .map(|a| match a {
            ColumnarValue::Scalar(s) => Some(s.clone()),
            ColumnarValue::Array(_) => None,
        })
        .collect()
}

fn flag(options: &[(String, String)], key: &str) -> bool {
    options.iter().any(|(k, v)| k.eq_ignore_ascii_case(key) && v.eq_ignore_ascii_case("true"))
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct FromProtobufFunction {
    signature: Signature,
}

impl FromProtobufFunction {
    pub(crate) fn new() -> Self {
        Self { signature: Signature::variadic_any(Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for FromProtobufFunction {
    fn name(&self) -> &str {
        "from_protobuf"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        // The real type comes from return_field_from_args.
        Ok(DataType::Null)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let (descriptors, name, _) = call_arguments("from_protobuf", args.scalar_arguments)?;
        Ok(Arc::new(Field::new(self.name(), message_type(&descriptors, &name, &mut Walk { path: Vec::new(), budget: MAX_SCHEMA_FIELDS })?, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalars = scalars(&args);
        let refs: Vec<Option<&ScalarValue>> = scalars.iter().map(Option::as_ref).collect();
        let (descriptors, name, options) = call_arguments("from_protobuf", &refs)?;
        let mut permissive = false;
        for (key, value) in &options {
            match key.as_str() {
                "mode" => permissive = value.eq_ignore_ascii_case("PERMISSIVE"),
                "emit.default.values" | "recursive.fields.max.depth" => {}
                other => return Err(exec_error(format!("from_protobuf option {other:?} is not supported"))),
            }
        }
        let emit_defaults = flag(&options, "emit.default.values");
        let rows = args.number_rows;
        let output_type = args.return_field.data_type().clone();
        let data = cast(&args.args[0].to_array(rows)?, &DataType::Binary)?;
        if data.data_type() == &DataType::Null {
            return Ok(ColumnarValue::Array(new_null_array(&output_type, rows)));
        }
        let data = data.as_binary::<i32>();
        let mut decoded: Vec<Option<V>> = Vec::with_capacity(rows);
        for row in 0..rows {
            if data.is_null(row) {
                decoded.push(None);
                continue;
            }
            match decode_message(&descriptors, &name, data.value(row), 0) {
                Ok(value) => {
                    let value = with_empty_collections(&descriptors, &name, value);
                    decoded.push(Some(if emit_defaults { with_defaults(&descriptors, &name, value) } else { value }))
                }
                Err(_) if permissive => decoded.push(None),
                Err(error) => {
                    return Err(exec_error(format!(
                        "[MALFORMED_PROTOBUF_MESSAGE] Malformed Protobuf messages are detected in message deserialization. Parse Mode: FAILFAST. To process malformed protobuf message as null result, try setting the option 'mode' as 'PERMISSIVE'. SQLSTATE: XX000 ({error})"
                    )))
                }
            }
        }
        let refs: Vec<Option<&V>> = decoded.iter().map(Option::as_ref).collect();
        Ok(ColumnarValue::Array(build(&refs, &output_type)?))
    }
}

/// The Protobuf value of row `row` of `array` for `field`'s value type.
fn to_value(d: &Descriptors, field: &FieldDescriptorProto, array: &ArrayRef, row: usize) -> Result<Option<V>> {
    if array.is_null(row) {
        return Ok(None);
    }
    let int64 = |a: &ArrayRef| -> Result<i64> { Ok(cast(&a.slice(row, 1), &DataType::Int64)?.as_primitive::<datafusion::arrow::datatypes::Int64Type>().value(0)) };
    Ok(Some(match field.r#type() {
        Type::Double => V::F64(cast(&array.slice(row, 1), &DataType::Float64)?.as_primitive::<datafusion::arrow::datatypes::Float64Type>().value(0)),
        Type::Float => V::F32(cast(&array.slice(row, 1), &DataType::Float32)?.as_primitive::<datafusion::arrow::datatypes::Float32Type>().value(0)),
        Type::Int64 | Type::Uint64 | Type::Sint64 | Type::Fixed64 | Type::Sfixed64 => V::I64(int64(array)?),
        Type::Int32 | Type::Uint32 | Type::Sint32 | Type::Fixed32 | Type::Sfixed32 => V::I32(int64(array)? as i32),
        Type::Bool => V::Bool(cast(&array.slice(row, 1), &DataType::Boolean)?.as_boolean().value(0)),
        Type::String | Type::Enum => V::Str(cast(&array.slice(row, 1), &DataType::Utf8)?.as_string::<i32>().value(0).to_string()),
        Type::Bytes => V::Bytes(cast(&array.slice(row, 1), &DataType::Binary)?.as_binary::<i32>().value(0).to_vec()),
        Type::Message | Type::Group => match field.type_name().trim_start_matches('.') {
            TIMESTAMP | DURATION => {
                let micros = match array.data_type() {
                    DataType::Timestamp(_, _) => cast(&array.slice(row, 1), &DataType::Timestamp(TimeUnit::Microsecond, None))?
                        .as_primitive::<datafusion::arrow::datatypes::TimestampMicrosecondType>()
                        .value(0),
                    DataType::Duration(_) => cast(&array.slice(row, 1), &DataType::Duration(TimeUnit::Microsecond))?
                        .as_primitive::<datafusion::arrow::datatypes::DurationMicrosecondType>()
                        .value(0),
                    other => return Err(exec_error(format!("cannot write {other} as {}", field.type_name()))),
                };
                // Spark writes Timestamp/Duration nanos at millisecond precision.
                let (seconds, nanos) = (micros.div_euclid(1_000_000), (micros.rem_euclid(1_000_000) / 1_000 * 1_000_000) as i32);
                V::Msg(vec![(seconds != 0).then_some(V::I64(seconds)), (nanos != 0).then_some(V::I32(nanos))])
            }
            name => struct_value(d, name, array.as_struct(), row)?,
        },
    }))
}

fn struct_value(d: &Descriptors, name: &str, array: &StructArray, row: usize) -> Result<V> {
    let (message, _) = d.message(name);
    let mut values = Vec::with_capacity(message.field.len());
    for field in &message.field {
        let Some(column) = array.column_by_name(field.name()) else {
            values.push(None);
            continue;
        };
        if column.is_null(row) {
            values.push(None);
            continue;
        }
        values.push(Some(if let Some(entry) = d.map_entry(field) {
            let map = column.as_map();
            let (start, end) = (map.value_offsets()[row] as usize, map.value_offsets()[row + 1] as usize);
            let mut entries = Vec::new();
            for i in start..end {
                let key = to_value(d, &entry.field[0], map.keys(), i)?.ok_or_else(|| exec_error("null map key"))?;
                let value = to_value(d, &entry.field[1], map.values(), i)?.unwrap_or_else(|| default_value(d, &entry.field[1]));
                entries.push((key, value));
            }
            V::Map(entries)
        } else if field.label() == Label::Repeated {
            let list = column.as_list::<i32>();
            let (start, end) = (list.value_offsets()[row] as usize, list.value_offsets()[row + 1] as usize);
            let mut items = Vec::new();
            for i in start..end {
                items.push(to_value(d, field, list.values(), i)?.ok_or_else(|| {
                    exec_error(format!("null element in repeated Protobuf field {}", field.name()))
                })?);
            }
            V::List(items)
        } else {
            match to_value(d, field, column, row)? {
                Some(value) => value,
                None => {
                    values.push(None);
                    continue;
                }
            }
        }));
    }
    Ok(V::Msg(values))
}

fn is_default(value: &V) -> bool {
    match value {
        V::Bool(b) => !b,
        V::I32(n) => *n == 0,
        V::I64(n) => *n == 0,
        V::F32(n) => *n == 0.0 && n.is_sign_positive(),
        V::F64(n) => *n == 0.0 && n.is_sign_positive(),
        V::Str(s) => s.is_empty(),
        V::Bytes(b) => b.is_empty(),
        V::List(items) => items.is_empty(),
        V::Map(entries) => entries.is_empty(),
        V::Msg(_) => false,
    }
}

fn encode_message(d: &Descriptors, name: &str, value: &V, out: &mut Vec<u8>) -> Result<()> {
    let (message, proto3) = d.message(name);
    let V::Msg(values) = value else { return Err(exec_error("expected a message value")) };
    for (field, value) in message.field.iter().zip(values) {
        let Some(value) = value else { continue };
        // proto3 fields without presence are not written when they hold the
        // default value, as protobuf-java serializes them.
        let implicit = *proto3 && !field.proto3_optional() && field.oneof_index.is_none() && field.r#type() != Type::Message;
        let enum_default = field.r#type() == Type::Enum
            && matches!(value, V::Str(symbol) if d.enums.get(field.type_name().trim_start_matches('.'))
                .and_then(|e| e.value.iter().find(|v| v.name() == symbol))
                .is_some_and(|v| v.number() == 0));
        if implicit && (enum_default || (field.r#type() != Type::Enum && is_default(value))) {
            continue;
        }
        let number = field.number() as u64;
        match value {
            V::Map(entries) => {
                let entry = d.map_entry(field).ok_or_else(|| exec_error("map value for a non-map field"))?;
                for (k, v) in entries {
                    let mut body = Vec::new();
                    encode_field(d, &entry.field[0], k, &mut body)?;
                    encode_field(d, &entry.field[1], v, &mut body)?;
                    encode_varint(number << 3 | 2, out);
                    encode_varint(body.len() as u64, out);
                    out.extend_from_slice(&body);
                }
            }
            V::List(items) => {
                let packed = is_packable(field)
                    && field.options.as_ref().and_then(|o| o.packed).unwrap_or(*proto3);
                if packed {
                    if items.is_empty() {
                        continue;
                    }
                    let mut body = Vec::new();
                    for item in items {
                        encode_raw(d, field, item, &mut body)?;
                    }
                    encode_varint(number << 3 | 2, out);
                    encode_varint(body.len() as u64, out);
                    out.extend_from_slice(&body);
                } else {
                    for item in items {
                        encode_field(d, field, item, out)?;
                    }
                }
            }
            value => encode_field(d, field, value, out)?,
        }
    }
    Ok(())
}

fn encode_field(d: &Descriptors, field: &FieldDescriptorProto, value: &V, out: &mut Vec<u8>) -> Result<()> {
    encode_varint((field.number() as u64) << 3 | scalar_wire(field) as u64, out);
    encode_raw(d, field, value, out)
}

/// The value without its tag.
fn encode_raw(d: &Descriptors, field: &FieldDescriptorProto, value: &V, out: &mut Vec<u8>) -> Result<()> {
    match (field.r#type(), value) {
        (Type::Double, V::F64(x)) => out.extend_from_slice(&x.to_le_bytes()),
        (Type::Float, V::F32(x)) => out.extend_from_slice(&x.to_le_bytes()),
        (Type::Int64 | Type::Uint64, V::I64(x)) => encode_varint(*x as u64, out),
        (Type::Sint64, V::I64(x)) => encode_varint(((x << 1) ^ (x >> 63)) as u64, out),
        (Type::Fixed64 | Type::Sfixed64, V::I64(x)) => out.extend_from_slice(&x.to_le_bytes()),
        // int32 negatives are sign-extended to 10 bytes, as protobuf does.
        (Type::Int32, V::I32(x)) => encode_varint(*x as i64 as u64, out),
        (Type::Uint32, V::I32(x)) => encode_varint(*x as u32 as u64, out),
        (Type::Sint32, V::I32(x)) => encode_varint(((x << 1) ^ (x >> 31)) as u32 as u64, out),
        (Type::Fixed32 | Type::Sfixed32, V::I32(x)) => out.extend_from_slice(&x.to_le_bytes()),
        (Type::Bool, V::Bool(b)) => encode_varint(*b as u64, out),
        (Type::Enum, V::Str(symbol)) => {
            let enumeration = &d.enums[field.type_name().trim_start_matches('.')];
            let number = enumeration
                .value
                .iter()
                .find(|v| v.name() == symbol)
                .map(|v| v.number())
                .ok_or_else(|| {
                    exec_error(format!(
                        "[CANNOT_CONVERT_SQL_VALUE_TO_PROTOBUF_ENUM_TYPE] Cannot convert SQL `{0}` to Protobuf field '{0}' because {symbol} is not in defined values for enum: {1}. SQLSTATE: 42846",
                        field.name(),
                        enumeration.value.iter().map(|v| format!("\"{}\"", v.name())).collect::<Vec<_>>().join(", ")
                    ))
                })?;
            encode_varint(number as i64 as u64, out)
        }
        (Type::String, V::Str(s)) => {
            encode_varint(s.len() as u64, out);
            out.extend_from_slice(s.as_bytes());
        }
        (Type::Bytes, V::Bytes(b)) => {
            encode_varint(b.len() as u64, out);
            out.extend_from_slice(b);
        }
        (Type::Message, message) => {
            let mut body = Vec::new();
            encode_message(d, field.type_name().trim_start_matches('.'), message, &mut body)?;
            encode_varint(body.len() as u64, out);
            out.extend_from_slice(&body);
        }
        (kind, value) => return Err(exec_error(format!("cannot write {value:?} as Protobuf {kind:?}"))),
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ToProtobufFunction {
    signature: Signature,
}

impl ToProtobufFunction {
    pub(crate) fn new() -> Self {
        Self { signature: Signature::variadic_any(Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for ToProtobufFunction {
    fn name(&self) -> &str {
        "to_protobuf"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        // Spark checks the input type before it reads the descriptor.
        let input_type = args.arg_fields.first().map(|field| field.data_type());
        if let Some(input_type) = input_type.filter(|t| !matches!(t, DataType::Struct(_))) {
            return Err(plan_error(format!(
                "[DATATYPE_MISMATCH.NON_STRUCT_TYPE] Cannot resolve \"to_protobuf\" due to data type mismatch: the input data should be a struct expression, got {input_type}."
            )));
        }
        let scalars = scalars(&args);
        let refs: Vec<Option<&ScalarValue>> = scalars.iter().map(Option::as_ref).collect();
        let (descriptors, name, options) = call_arguments("to_protobuf", &refs)?;
        // Spark accepts emitDefaultValues here, but it does not change the bytes.
        let _ = options;
        let rows = args.number_rows;
        let input = args.args[0].to_array(rows)?;
        let mut builder = BinaryBuilder::new();
        let DataType::Struct(_) = input.data_type() else {
            return Err(exec_error(format!("to_protobuf needs a STRUCT, got {}", input.data_type())));
        };
        let input = input.as_struct();
        for row in 0..rows {
            if input.is_null(row) {
                builder.append_null();
                continue;
            }
            let value = struct_value(&descriptors, &name, input, row)?;
            let mut out = Vec::new();
            encode_message(&descriptors, &name, &value, &mut out)?;
            builder.append_value(out);
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}
