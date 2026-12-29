//! Local CPython execution for the Spark 4.3.0 Python Data Source API:
//! - `CommandType::RegisterDataSource` (`spark.dataSource.register(MyDataSource)`)
//! - `RelType::CommonInlineUserDefinedDataSource`
//! - `ReadType::DataSource` lookup for registered Python data sources
//! - `WriteOperation` lookup for registered Python data sources (`DataSourceWriter` / `DataSourceArrowWriter`)
//!
//! Runs the user's cloudpickled `DataSource` class in a local CPython worker
//! without any JVM. Blocked in restricted sessions.

use std::collections::HashMap;
use std::io::{Cursor, Read, Write};
use std::process::Stdio;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use engine_sql::NativeQuery;
use futures::StreamExt;

use crate::{ConnectError, ConnectSession, option_map, proto};

const MAX_COMMAND_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Debug)]
pub(crate) struct RegisteredPythonDataSource {
    pub(crate) name: String,
    pub(crate) command: Vec<u8>,
    pub(crate) python_ver: String,
}

const PYTHON_DATASOURCE_READ_SCRIPT: &str = r#"
import collections.abc
import datetime
import decimal
import json
import os
import struct
import sys

expected = sys.argv[1]
actual = f"{sys.version_info.major}.{sys.version_info.minor}"
if expected and actual != expected:
    raise RuntimeError(f"Python version mismatch: client uses {expected}, worker uses {actual}")

import cloudpickle
import pyarrow as pa

# Real stdout carries binary Arrow frames; user prints go to stderr.
results = os.fdopen(os.dup(1), "wb", buffering=1 << 20)
os.dup2(2, 1)
sys.stdout = sys.stderr

stdin = sys.stdin.buffer
command_hex = stdin.readline().rstrip(b"\n").decode("ascii")
meta = json.loads(stdin.readline().decode("utf-8"))
options_dict = meta.get("options", {})
explicit_schema_str = meta.get("explicit_schema")
explicit_schema_ipc_len = struct.unpack(">Q", stdin.read(8))[0]
explicit_arrow_schema = None
if explicit_schema_ipc_len > 0:
    schema_ipc = stdin.read(explicit_schema_ipc_len)
    explicit_arrow_schema = pa.ipc.open_stream(schema_ipc).schema

class CaseInsensitiveDict(collections.abc.MutableMapping):
    def __init__(self, data=None):
        self._store = {}
        if data:
            for k, v in data.items():
                self[k] = v
    def __setitem__(self, key, value):
        self._store[key.lower()] = (key, value)
    def __getitem__(self, key):
        return self._store[key.lower()][1]
    def __delitem__(self, key):
        del self._store[key.lower()]
    def __iter__(self):
        return (orig for orig, _ in self._store.values())
    def __len__(self):
        return len(self._store)
    def __repr__(self):
        return repr({orig: val for orig, val in self._store.values()})

def spark_type_to_arrow(dt):
    cls_name = type(dt).__name__
    if cls_name == "BooleanType":
        return pa.bool_()
    if cls_name == "ByteType":
        return pa.int8()
    if cls_name == "ShortType":
        return pa.int16()
    if cls_name == "IntegerType":
        return pa.int32()
    if cls_name == "LongType":
        return pa.int64()
    if cls_name == "FloatType":
        return pa.float32()
    if cls_name == "DoubleType":
        return pa.float64()
    if cls_name in ("StringType", "VarcharType", "CharType"):
        return pa.string()
    if cls_name == "BinaryType":
        return pa.binary()
    if cls_name == "DateType":
        return pa.date32()
    if cls_name == "TimestampType":
        return pa.timestamp("us", tz="UTC")
    if cls_name == "TimestampNTZType":
        return pa.timestamp("us")
    if cls_name == "DecimalType":
        return pa.decimal128(dt.precision, dt.scale)
    if cls_name == "ArrayType":
        return pa.list_(pa.field("item", spark_type_to_arrow(dt.elementType), nullable=dt.containsNull))
    if cls_name == "MapType":
        return pa.map_(spark_type_to_arrow(dt.keyType), spark_type_to_arrow(dt.valueType))
    if cls_name == "StructType":
        return pa.struct([pa.field(f.name, spark_type_to_arrow(f.dataType), nullable=f.nullable) for f in dt.fields])
    if cls_name == "NullType":
        return pa.null()
    return pa.string()

def arrow_type_to_spark(t):
    try:
        from pyspark.sql import types as T
    except ImportError:
        return str(t)
    if pa.types.is_boolean(t):
        return T.BooleanType()
    if pa.types.is_int8(t):
        return T.ByteType()
    if pa.types.is_int16(t):
        return T.ShortType()
    if pa.types.is_int32(t):
        return T.IntegerType()
    if pa.types.is_int64(t):
        return T.LongType()
    if pa.types.is_float32(t):
        return T.FloatType()
    if pa.types.is_float64(t):
        return T.DoubleType()
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return T.StringType()
    if pa.types.is_binary(t) or pa.types.is_large_binary(t):
        return T.BinaryType()
    if pa.types.is_date(t):
        return T.DateType()
    if pa.types.is_timestamp(t):
        return T.TimestampType() if t.tz is not None else T.TimestampNTZType()
    if pa.types.is_decimal(t):
        return T.DecimalType(t.precision, t.scale)
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        return T.ArrayType(arrow_type_to_spark(t.value_type), t.value_field.nullable)
    if pa.types.is_map(t):
        return T.MapType(arrow_type_to_spark(t.key_type), arrow_type_to_spark(t.item_type), t.item_field.nullable)
    if pa.types.is_struct(t):
        return T.StructType([T.StructField(f.name, arrow_type_to_spark(f.type), f.nullable) for f in t])
    return T.StringType()

def parse_ddl_simple(ddl):
    try:
        from pyspark.sql import types as T
        from pyspark.sql.types import _parse_datatype_string
        dt = _parse_datatype_string(ddl)
        if isinstance(dt, T.StructType):
            return dt
    except Exception:
        pass
    # Fallback simple comma-separated "col TYPE, ..." parser (works even without pyspark installed)
    class _FType:
        def __init__(self, name):
            self._name = name
    class _FField:
        def __init__(self, name, dt, nullable=True):
            self.name = name
            self.dataType = dt
            self.nullable = nullable
    class _FStruct:
        def __init__(self, fields):
            self.fields = fields
    try:
        from pyspark.sql import types as T
        mk_field = lambda n, dt: T.StructField(n, dt, True)
        mk_struct = T.StructType
        tmap = {
            "boolean": T.BooleanType(), "bool": T.BooleanType(),
            "tinyint": T.ByteType(), "byte": T.ByteType(),
            "smallint": T.ShortType(), "short": T.ShortType(),
            "int": T.IntegerType(), "integer": T.IntegerType(),
            "bigint": T.LongType(), "long": T.LongType(),
            "float": T.FloatType(), "double": T.DoubleType(),
            "string": T.StringType(), "binary": T.BinaryType(),
            "date": T.DateType(), "timestamp": T.TimestampType(),
            "timestamp_ntz": T.TimestampNTZType(),
        }
    except ImportError:
        def _mk_t(cls_name):
            return type(cls_name, (), {})()
        mk_field = lambda n, dt: _FField(n, dt, True)
        mk_struct = _FStruct
        tmap = {
            "boolean": _mk_t("BooleanType"), "bool": _mk_t("BooleanType"),
            "tinyint": _mk_t("ByteType"), "byte": _mk_t("ByteType"),
            "smallint": _mk_t("ShortType"), "short": _mk_t("ShortType"),
            "int": _mk_t("IntegerType"), "integer": _mk_t("IntegerType"),
            "bigint": _mk_t("LongType"), "long": _mk_t("LongType"),
            "float": _mk_t("FloatType"), "double": _mk_t("DoubleType"),
            "string": _mk_t("StringType"), "binary": _mk_t("BinaryType"),
            "date": _mk_t("DateType"), "timestamp": _mk_t("TimestampType"),
            "timestamp_ntz": _mk_t("TimestampNTZType"),
        }
    fields = []
    for part in ddl.split(","):
        part = part.strip()
        if not part:
            continue
        pieces = part.split(None, 1)
        if len(pieces) != 2:
            raise ValueError(f"Cannot parse DDL schema field: {part!r}")
        name = pieces[0].strip("`")
        tname = pieces[1].strip().lower()
        dt = tmap.get(tname, tmap["string"])
        fields.append(mk_field(name, dt))
    return mk_struct(fields)

loaded = cloudpickle.loads(bytes.fromhex(command_hex))
ds_cls = loaded[0] if isinstance(loaded, tuple) else loaded
ds = ds_cls(options=CaseInsensitiveDict(options_dict))

if explicit_arrow_schema is not None:
    from pyspark.sql import types as T
    spark_schema = T.StructType([
        T.StructField(f.name, arrow_type_to_spark(f.type), f.nullable)
        for f in explicit_arrow_schema
    ])
    arrow_schema = explicit_arrow_schema
elif explicit_schema_str:
    spark_schema = parse_ddl_simple(explicit_schema_str)
    arrow_schema = pa.schema([
        pa.field(f.name, spark_type_to_arrow(f.dataType), nullable=f.nullable)
        for f in spark_schema.fields
    ])
else:
    raw_schema = ds.schema()
    if isinstance(raw_schema, str):
        spark_schema = parse_ddl_simple(raw_schema)
    else:
        spark_schema = raw_schema
    arrow_schema = pa.schema([
        pa.field(f.name, spark_type_to_arrow(f.dataType), nullable=f.nullable)
        for f in spark_schema.fields
    ])

def row_to_tuple(item, field_names):
    if isinstance(item, dict):
        return tuple(item.get(name) for name in field_names)
    if hasattr(item, "asDict") and not isinstance(item, tuple):
        d = item.asDict(recursive=False)
        return tuple(d.get(name) for name in field_names)
    if isinstance(item, (tuple, list)):
        return tuple(item)
    return (item,)

def rows_to_batch(rows_buf, schema):
    cols = [[] for _ in range(len(schema))]
    for r in rows_buf:
        if len(r) != len(schema):
            raise ValueError(f"Python DataSource row has {len(r)} values, expected {len(schema)}")
        for idx, val in enumerate(r):
            cols[idx].append(val)
    arrays = [pa.array(col, type=schema.field(i).type) for i, col in enumerate(cols)]
    return pa.RecordBatch.from_arrays(arrays, schema=schema)

def write_iter_as_part(items_iter):
    field_names = arrow_schema.names
    part_sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(part_sink, arrow_schema) as writer:
        rows_buf = []
        for item in items_iter:
            if isinstance(item, pa.RecordBatch):
                if rows_buf:
                    writer.write_batch(rows_to_batch(rows_buf, arrow_schema))
                    rows_buf.clear()
                batch = item
                if batch.schema.names == arrow_schema.names and batch.schema.types == arrow_schema.types:
                    batch = pa.RecordBatch.from_arrays(batch.columns, schema=arrow_schema)
                writer.write_batch(batch)
            else:
                rows_buf.append(row_to_tuple(item, field_names))
                if len(rows_buf) >= 4096:
                    writer.write_batch(rows_to_batch(rows_buf, arrow_schema))
                    rows_buf.clear()
        if rows_buf:
            writer.write_batch(rows_to_batch(rows_buf, arrow_schema))
            rows_buf.clear()
    part_bytes = part_sink.getvalue().to_pybytes()
    results.write(struct.pack(">Q", len(part_bytes)))
    results.write(part_bytes)

stream_mode = meta.get("stream_mode")

if stream_mode == "schema":
    schema_sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(schema_sink, arrow_schema) as w:
        pass
    schema_bytes = schema_sink.getvalue().to_pybytes()
    results.write(struct.pack(">Q", len(schema_bytes)))
    results.write(schema_bytes)
    results.write(struct.pack(">I", 0))
    results.flush()
    sys.exit(0)

if stream_mode in ("read", "commit"):
    is_simple = False
    try:
        sreader = ds.streamReader(spark_schema)
    except NotImplementedError:
        sreader = ds.simpleStreamReader(spark_schema)
        is_simple = True

    if stream_mode == "commit":
        commit_offset = json.loads(meta["commit_offset_json"])
        if hasattr(sreader, "commit"):
            sreader.commit(commit_offset)
        resp = json.dumps({"committed": True}).encode("utf-8")
        results.write(struct.pack(">Q", len(resp)))
        results.write(resp)
        results.flush()
        sys.exit(0)

    prev_json = meta.get("prev_offset_json")
    start_offset = sreader.initialOffset() if prev_json is None else json.loads(prev_json)
    if not is_simple and hasattr(sreader, "latestOffset") and hasattr(sreader, "partitions"):
        end_offset = sreader.latestOffset()
        has_data = (end_offset != start_offset)
        part_iters = [sreader.read(p) for p in list(sreader.partitions(start_offset, end_offset))] if has_data else []
    else:
        rows_iter, end_offset = sreader.read(start_offset)
        has_data = (end_offset != start_offset)
        part_iters = [rows_iter] if has_data else []

    stream_meta = json.dumps({
        "end_offset_json": json.dumps(end_offset),
        "has_data": has_data,
    }).encode("utf-8")
    results.write(struct.pack(">Q", len(stream_meta)))
    results.write(stream_meta)

    schema_sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(schema_sink, arrow_schema) as w:
        pass
    schema_bytes = schema_sink.getvalue().to_pybytes()
    results.write(struct.pack(">Q", len(schema_bytes)))
    results.write(schema_bytes)
    results.write(struct.pack(">I", len(part_iters)))
    for it in part_iters:
        write_iter_as_part(it)
    results.flush()
    sys.exit(0)

reader = ds.reader(spark_schema)
try:
    parts = list(reader.partitions())
except NotImplementedError:
    try:
        from pyspark.sql.datasource import InputPartition
        parts = [InputPartition(None)]
    except Exception:
        parts = [None]

# Emit header schema IPC
schema_sink = pa.BufferOutputStream()
with pa.ipc.new_stream(schema_sink, arrow_schema) as w:
    pass
schema_bytes = schema_sink.getvalue().to_pybytes()
results.write(struct.pack(">Q", len(schema_bytes)))
results.write(schema_bytes)
results.write(struct.pack(">I", len(parts)))

for part in parts:
    write_iter_as_part(reader.read(part))
results.flush()
"#;

const PYTHON_DATASOURCE_WRITE_SCRIPT: &str = r#"
import collections.abc
import json
import os
import struct
import sys

expected = sys.argv[1]
actual = f"{sys.version_info.major}.{sys.version_info.minor}"
if expected and actual != expected:
    raise RuntimeError(f"Python version mismatch: client uses {expected}, worker uses {actual}")

import cloudpickle
import pyarrow as pa
try:
    from pyspark.sql import Row, types as T
    from pyspark.sql.datasource import WriterCommitMessage
    _HAS_PYSPARK = True
except ImportError:
    _HAS_PYSPARK = False
    WriterCommitMessage = None
    T = None
    def Row(*fields):
        class _FallbackRow(tuple):
            __fields__ = fields
            def __new__(cls, *values):
                return super().__new__(cls, values)
            def asDict(self, recursive=False):
                return dict(zip(self.__fields__, self))
            def __getattr__(self, name):
                if name in self.__fields__:
                    return self[self.__fields__.index(name)]
                raise AttributeError(name)
        return _FallbackRow
try:
    from pyspark.sql.datasource import DataSourceArrowWriter
except ImportError:
    DataSourceArrowWriter = None

# Redirect user prints to stderr
os.dup2(2, 1)
sys.stdout = sys.stderr

stdin = sys.stdin.buffer
command_hex = stdin.readline().rstrip(b"\n").decode("ascii")
meta = json.loads(stdin.readline().decode("utf-8"))
options_dict = meta.get("options", {})
overwrite = bool(meta.get("overwrite", False))

schema_len = struct.unpack(">Q", stdin.read(8))[0]
schema_ipc = stdin.read(schema_len)
arrow_schema = pa.ipc.open_stream(schema_ipc).schema
num_parts = struct.unpack(">I", stdin.read(4))[0]

class CaseInsensitiveDict(collections.abc.MutableMapping):
    def __init__(self, data=None):
        self._store = {}
        if data:
            for k, v in data.items():
                self[k] = v
    def __setitem__(self, key, value):
        self._store[key.lower()] = (key, value)
    def __getitem__(self, key):
        return self._store[key.lower()][1]
    def __delitem__(self, key):
        del self._store[key.lower()]
    def __iter__(self):
        return (orig for orig, _ in self._store.values())
    def __len__(self):
        return len(self._store)

def arrow_type_to_spark(t):
    if pa.types.is_boolean(t):
        return T.BooleanType()
    if pa.types.is_int8(t):
        return T.ByteType()
    if pa.types.is_int16(t):
        return T.ShortType()
    if pa.types.is_int32(t):
        return T.IntegerType()
    if pa.types.is_int64(t):
        return T.LongType()
    if pa.types.is_float32(t):
        return T.FloatType()
    if pa.types.is_float64(t):
        return T.DoubleType()
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return T.StringType()
    if pa.types.is_binary(t) or pa.types.is_large_binary(t):
        return T.BinaryType()
    if pa.types.is_date(t):
        return T.DateType()
    if pa.types.is_timestamp(t):
        return T.TimestampType() if t.tz is not None else T.TimestampNTZType()
    if pa.types.is_decimal(t):
        return T.DecimalType(t.precision, t.scale)
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        return T.ArrayType(arrow_type_to_spark(t.value_type), t.value_field.nullable)
    if pa.types.is_map(t):
        return T.MapType(arrow_type_to_spark(t.key_type), arrow_type_to_spark(t.item_type), t.item_field.nullable)
    if pa.types.is_struct(t):
        return T.StructType([T.StructField(f.name, arrow_type_to_spark(f.type), f.nullable) for f in t])
    return T.StringType()

if _HAS_PYSPARK:
    spark_schema = T.StructType([
        T.StructField(f.name, arrow_type_to_spark(f.type), f.nullable)
        for f in arrow_schema
    ])
else:
    spark_schema = arrow_schema

loaded = cloudpickle.loads(bytes.fromhex(command_hex))
ds_cls = loaded[0] if isinstance(loaded, tuple) else loaded
ds = ds_cls(options=CaseInsensitiveDict(options_dict))
writer = ds.writer(spark_schema, overwrite)
is_arrow_writer = DataSourceArrowWriter is not None and isinstance(writer, DataSourceArrowWriter)
RowCls = Row(*arrow_schema.names)

part_payloads = []
for _ in range(num_parts):
    part_len = struct.unpack(">Q", stdin.read(8))[0]
    part_payloads.append(stdin.read(part_len))

messages = []
try:
    for payload in part_payloads:
        reader = pa.ipc.open_stream(payload)
        batches = list(reader)
        if is_arrow_writer:
            msg = writer.write(iter(batches))
        else:
            def row_iter(bs=batches):
                for b in bs:
                    cols = [c.to_pylist() for c in b.columns]
                    for i in range(b.num_rows):
                        yield RowCls(*(col[i] for col in cols))
            msg = writer.write(row_iter())
        if msg is not None and WriterCommitMessage is not None and not isinstance(msg, WriterCommitMessage):
            raise RuntimeError(
                f"[DATA_SOURCE_TYPE_MISMATCH] Expected 'WriterCommitMessage' as the return type of the `write` method, but got {type(msg).__name__}. SQLSTATE: 38000"
            )
        messages.append(msg)
    writer.commit(messages)
except Exception:
    try:
        writer.abort(messages)
    except Exception:
        pass
    raise
"#;

fn encode_hex(bytes: &[u8]) -> String {
    let mut hex = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

fn schema_to_ipc(schema: &Schema) -> Result<Vec<u8>, ConnectError> {
    let mut out = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut out, schema)?;
        writer.finish()?;
    }
    Ok(out)
}

fn batches_to_ipc(schema: &Schema, batches: &[RecordBatch]) -> Result<Vec<u8>, ConnectError> {
    let mut out = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut out, schema)?;
        for batch in batches {
            writer.write(batch)?;
        }
        writer.finish()?;
    }
    Ok(out)
}

fn python_executable() -> std::ffi::OsString {
    if let Some(exe) = std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE") {
        if !exe.is_empty() {
            return exe;
        }
    }
    #[cfg(test)]
    {
        let venv = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../.venv/connect-worker-3.14/bin/python");
        if venv.exists() {
            return venv.into_os_string();
        }
    }
    "python3".into()
}

fn format_python_error(name: &str, stderr_text: &str, status: std::process::ExitStatus) -> ConnectError {
    if stderr_text.contains("[DATA_SOURCE_TYPE_MISMATCH]") {
        if let Some(pos) = stderr_text.find("[DATA_SOURCE_TYPE_MISMATCH]") {
            return ConnectError::UnsupportedPlan(stderr_text[pos..].trim().to_owned());
        }
    }
    ConnectError::UnsupportedPlan(
        crate::python_udf::python_exception(stderr_text).unwrap_or_else(|| {
            format!(
                "Python DataSource worker for `{name}` failed ({status}): {}",
                stderr_text.trim()
            )
        }),
    )
}

fn parse_explicit_arrow_schema(
    session: &ConnectSession,
    schema_str: &str,
) -> Result<Option<Schema>, ConnectError> {
    let trimmed = schema_str.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if let Ok(DataType::Struct(fields)) = session.parse_type_ddl(trimmed) {
        return Ok(Some(Schema::new(fields)));
    }
    Ok(None)
}

impl ConnectSession {
    pub(crate) fn register_python_data_source(
        &self,
        ds: &proto::CommonInlineUserDefinedDataSource,
    ) -> Result<(), ConnectError> {
        let name = ds.name.trim();
        if name.is_empty() {
            return Err(ConnectError::UnsupportedPlan(
                "RegisterDataSource requires a non-empty name".into(),
            ));
        }
        let Some(proto::common_inline_user_defined_data_source::DataSource::PythonDataSource(py)) =
            ds.data_source.as_ref()
        else {
            return Err(ConnectError::UnsupportedPlan(format!(
                "RegisterDataSource `{name}` requires python_data_source"
            )));
        };
        if py.command.len() > MAX_COMMAND_BYTES {
            return Err(ConnectError::UnsupportedPlan(format!(
                "Python DataSource `{name}` command exceeds local limit of {MAX_COMMAND_BYTES} bytes"
            )));
        }
        let entry = RegisteredPythonDataSource {
            name: name.to_owned(),
            command: py.command.clone(),
            python_ver: py.python_ver.clone(),
        };
        self.registered_data_sources
            .write()
            .map_err(|_| ConnectError::UnsupportedPlan("registered_data_sources lock poisoned".into()))?
            .insert(name.to_ascii_lowercase(), entry);
        Ok(())
    }

    pub(crate) fn lookup_python_data_source(
        &self,
        format: &str,
    ) -> Result<Option<RegisteredPythonDataSource>, ConnectError> {
        let key = format.trim().to_ascii_lowercase();
        let guard = self
            .registered_data_sources
            .read()
            .map_err(|_| ConnectError::UnsupportedPlan("registered_data_sources lock poisoned".into()))?;
        Ok(guard.get(&key).cloned())
    }

    pub(crate) async fn read_inline_python_data_source(
        &self,
        ds: &proto::CommonInlineUserDefinedDataSource,
    ) -> Result<NativeQuery, ConnectError> {
        if self.restricted {
            return Err(crate::restricted_error("Python data sources"));
        }
        let Some(proto::common_inline_user_defined_data_source::DataSource::PythonDataSource(py)) =
            ds.data_source.as_ref()
        else {
            return Err(ConnectError::UnsupportedPlan(
                "CommonInlineUserDefinedDataSource requires python_data_source".into(),
            ));
        };
        let reg = RegisteredPythonDataSource {
            name: ds.name.clone(),
            command: py.command.clone(),
            python_ver: py.python_ver.clone(),
        };
        self.read_registered_python_data_source(&reg, &[], &HashMap::new(), None)
            .await
    }

    pub(crate) async fn read_registered_python_data_source(
        &self,
        ds: &RegisteredPythonDataSource,
        paths: &[String],
        options: &HashMap<String, String>,
        explicit_schema: Option<&str>,
    ) -> Result<NativeQuery, ConnectError> {
        if self.restricted {
            return Err(crate::restricted_error("Python data sources"));
        }
        let mut opts = options.clone();
        if paths.len() == 1 && !opts.keys().any(|k| k.eq_ignore_ascii_case("path")) {
            opts.insert("path".to_owned(), paths[0].clone());
        } else if paths.len() > 1 && !opts.keys().any(|k| k.eq_ignore_ascii_case("paths")) {
            if let Ok(json_paths) = serde_json::to_string(paths) {
                opts.insert("paths".to_owned(), json_paths);
            }
        }
        let explicit_arrow = explicit_schema
            .map(|s| parse_explicit_arrow_schema(self, s))
            .transpose()?
            .flatten();
        let explicit_schema_ipc = match explicit_arrow.as_ref() {
            Some(s) => schema_to_ipc(s)?,
            None => Vec::new(),
        };

        let ds_cloned = ds.clone();
        let explicit_schema_owned = explicit_schema.map(str::to_owned);
        let (schema, partitions) = tokio::task::spawn_blocking(move || {
            run_python_datasource_read(
                &ds_cloned,
                &opts,
                explicit_schema_owned.as_deref(),
                &explicit_schema_ipc,
            )
        })
        .await
        .map_err(|e| ConnectError::UnsupportedPlan(format!("Python DataSource read task failed: {e}")))??;

        let normalized_schema = normalize_arrow_schema(&schema);
        let partitions = if partitions.is_empty() {
            vec![Vec::new()]
        } else {
            partitions
        };
        self.sql
            .read_batches(normalized_schema, partitions)
            .map_err(ConnectError::Sql)
    }

    /// Resolve schema of a registered Python DataSource without reading rows
    /// (used by streaming `readStream` schema analysis when `reader()` is not implemented).
    pub(crate) async fn read_registered_python_data_source_schema(
        &self,
        ds: &RegisteredPythonDataSource,
        paths: &[String],
        options: &HashMap<String, String>,
        explicit_schema: Option<&str>,
    ) -> Result<NativeQuery, ConnectError> {
        if self.restricted {
            return Err(crate::restricted_error("Python data sources"));
        }
        let mut opts = options.clone();
        if paths.len() == 1 && !opts.keys().any(|k| k.eq_ignore_ascii_case("path")) {
            opts.insert("path".to_owned(), paths[0].clone());
        }
        let explicit_arrow = explicit_schema
            .map(|s| parse_explicit_arrow_schema(self, s))
            .transpose()?
            .flatten();
        let explicit_schema_ipc = match explicit_arrow.as_ref() {
            Some(s) => schema_to_ipc(s)?,
            None => Vec::new(),
        };
        let ds_cloned = ds.clone();
        let explicit_schema_owned = explicit_schema.map(str::to_owned);
        let schema = tokio::task::spawn_blocking(move || {
            run_python_datasource_schema_only(
                &ds_cloned,
                &opts,
                explicit_schema_owned.as_deref(),
                &explicit_schema_ipc,
            )
        })
        .await
        .map_err(|e| {
            ConnectError::UnsupportedPlan(format!("Python DataSource schema task failed: {e}"))
        })??;
        let normalized_schema = normalize_arrow_schema(&schema);
        self.sql
            .read_batches(normalized_schema, vec![Vec::new()])
            .map_err(ConnectError::Sql)
    }

    /// Execute one streaming micro-batch read using Spark 4.3.0's Python
    /// `DataSource.streamReader` / `DataSource.simpleStreamReader` offset protocol.
    pub(crate) async fn read_python_datasource_stream_batch(
        &self,
        ds: &RegisteredPythonDataSource,
        options: &HashMap<String, String>,
        explicit_schema: Option<&str>,
        prev_offset_json: Option<&str>,
    ) -> Result<(String, Vec<RecordBatch>, bool), ConnectError> {
        if self.restricted {
            return Err(crate::restricted_error("Python data sources"));
        }
        let explicit_arrow = explicit_schema
            .map(|s| parse_explicit_arrow_schema(self, s))
            .transpose()?
            .flatten();
        let explicit_schema_ipc = match explicit_arrow.as_ref() {
            Some(s) => schema_to_ipc(s)?,
            None => Vec::new(),
        };
        let ds_cloned = ds.clone();
        let opts = options.clone();
        let explicit_schema_owned = explicit_schema.map(str::to_owned);
        let prev_owned = prev_offset_json.map(str::to_owned);
        tokio::task::spawn_blocking(move || {
            run_python_datasource_stream_read(
                &ds_cloned,
                &opts,
                explicit_schema_owned.as_deref(),
                &explicit_schema_ipc,
                prev_owned.as_deref(),
            )
        })
        .await
        .map_err(|e| {
            ConnectError::UnsupportedPlan(format!("Python DataSource stream read task failed: {e}"))
        })?
    }

    /// Notify `DataSourceStreamReader.commit(end)` after a micro-batch commits.
    pub(crate) async fn commit_python_datasource_stream_offset(
        &self,
        ds: &RegisteredPythonDataSource,
        options: &HashMap<String, String>,
        explicit_schema: Option<&str>,
        commit_offset_json: &str,
    ) -> Result<(), ConnectError> {
        if self.restricted {
            return Err(crate::restricted_error("Python data sources"));
        }
        let explicit_arrow = explicit_schema
            .map(|s| parse_explicit_arrow_schema(self, s))
            .transpose()?
            .flatten();
        let explicit_schema_ipc = match explicit_arrow.as_ref() {
            Some(s) => schema_to_ipc(s)?,
            None => Vec::new(),
        };
        let ds_cloned = ds.clone();
        let opts = options.clone();
        let explicit_schema_owned = explicit_schema.map(str::to_owned);
        let commit_owned = commit_offset_json.to_owned();
        tokio::task::spawn_blocking(move || {
            run_python_datasource_stream_commit(
                &ds_cloned,
                &opts,
                explicit_schema_owned.as_deref(),
                &explicit_schema_ipc,
                &commit_owned,
            )
        })
        .await
        .map_err(|e| {
            ConnectError::UnsupportedPlan(format!(
                "Python DataSource stream commit task failed: {e}"
            ))
        })?
    }

    pub(crate) async fn write_registered_python_data_source(
        &self,
        ds: &RegisteredPythonDataSource,
        write: &proto::WriteOperation,
    ) -> Result<(), ConnectError> {
        if self.restricted {
            return Err(crate::restricted_error("Python data sources"));
        }
        let input = write.input.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("WriteOperation has no input relation".into())
        })?;
        let query = self.plan_relation(input).await?;
        let schema = query.arrow_schema();
        let streams = query
            .execute_stream_partitioned()
            .await
            .map_err(ConnectError::Sql)?;
        let mut partitions: Vec<Vec<RecordBatch>> = Vec::with_capacity(streams.len());
        for mut stream in streams {
            let mut part_batches = Vec::new();
            while let Some(batch) = stream.next().await {
                part_batches.push(batch.map_err(ConnectError::Sql)?);
            }
            partitions.push(part_batches);
        }
        if partitions.is_empty() {
            partitions.push(Vec::new());
        }

        let mut opts = option_map(&write.options);
        if let Some(proto::write_operation::SaveType::Path(path)) = write.save_type.as_ref() {
            if !path.is_empty() && !opts.keys().any(|k| k.eq_ignore_ascii_case("path")) {
                opts.insert("path".to_owned(), path.clone());
            }
        }
        use proto::write_operation::SaveMode;
        let mode = SaveMode::try_from(write.mode).unwrap_or(SaveMode::ErrorIfExists);
        let overwrite = match mode {
            SaveMode::Append => false,
            SaveMode::Overwrite => true,
            SaveMode::ErrorIfExists | SaveMode::Unspecified => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "[_JVM_EXCEPTION:org.apache.spark.sql.AnalysisException] [UNSUPPORTED_DATA_SOURCE_SAVE_MODE] The data source {:?} cannot be written in the \"ErrorIfExists\" mode. Please use either the \"Append\" or \"Overwrite\" mode instead. SQLSTATE: 0A000",
                    ds.name
                )));
            }
            SaveMode::Ignore => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "[_JVM_EXCEPTION:org.apache.spark.sql.AnalysisException] [UNSUPPORTED_DATA_SOURCE_SAVE_MODE] The data source {:?} cannot be written in the \"Ignore\" mode. Please use either the \"Append\" or \"Overwrite\" mode instead. SQLSTATE: 0A000",
                    ds.name
                )));
            }
        };
        let ds_cloned = ds.clone();

        tokio::task::spawn_blocking(move || {
            run_python_datasource_write(&ds_cloned, &opts, overwrite, &schema, &partitions)
        })
        .await
        .map_err(|e| ConnectError::UnsupportedPlan(format!("Python DataSource write task failed: {e}")))?
    }
}

fn normalize_arrow_schema(schema: &SchemaRef) -> SchemaRef {
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| {
            let dt = match f.data_type() {
                DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
                    DataType::Timestamp(TimeUnit::Microsecond, None)
                }
                other => other.clone(),
            };
            Arc::new(Field::new(f.name(), dt, f.is_nullable()))
        })
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

fn run_python_datasource_read(
    ds: &RegisteredPythonDataSource,
    options: &HashMap<String, String>,
    explicit_schema: Option<&str>,
    explicit_schema_ipc: &[u8],
) -> Result<(SchemaRef, Vec<Vec<RecordBatch>>), ConnectError> {
    let executable = python_executable();
    let mut child = crate::python_udf::worker_command(&executable)
        .arg("-c")
        .arg(PYTHON_DATASOURCE_READ_SCRIPT)
        .arg(&ds.python_ver)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| {
            ConnectError::UnsupportedPlan(format!(
                "could not start Python DataSource worker for `{}` using {executable:?}: {e}",
                ds.name
            ))
        })?;

    let mut stdin = child.stdin.take().ok_or_else(|| {
        ConnectError::UnsupportedPlan("Python DataSource worker stdin unavailable".into())
    })?;
    let mut stdout = child.stdout.take().ok_or_else(|| {
        ConnectError::UnsupportedPlan("Python DataSource worker stdout unavailable".into())
    })?;
    let mut stderr = child.stderr.take().ok_or_else(|| {
        ConnectError::UnsupportedPlan("Python DataSource worker stderr unavailable".into())
    })?;

    let command_hex = encode_hex(&ds.command);
    let meta_json = serde_json::json!({
        "options": options,
        "explicit_schema": explicit_schema,
    })
    .to_string();

    let (write_res, read_res, stderr_text) = std::thread::scope(|scope| {
        let writer = scope.spawn(move || -> std::io::Result<()> {
            stdin.write_all(command_hex.as_bytes())?;
            stdin.write_all(b"\n")?;
            stdin.write_all(meta_json.as_bytes())?;
            stdin.write_all(b"\n")?;
            stdin.write_all(&(explicit_schema_ipc.len() as u64).to_be_bytes())?;
            stdin.write_all(explicit_schema_ipc)?;
            stdin.flush()?;
            Ok(())
        });
        let err_reader = scope.spawn(move || {
            let mut text = String::new();
            let _ = stderr.read_to_string(&mut text);
            text
        });
        let out_res = (|| -> Result<(SchemaRef, Vec<Vec<RecordBatch>>), ConnectError> {
            let mut len_buf = [0u8; 8];
            stdout.read_exact(&mut len_buf).map_err(|e| {
                ConnectError::UnsupportedPlan(format!(
                    "Python DataSource worker closed before schema header: {e}"
                ))
            })?;
            let schema_len = u64::from_be_bytes(len_buf) as usize;
            let mut schema_bytes = vec![0u8; schema_len];
            stdout.read_exact(&mut schema_bytes).map_err(|e| {
                ConnectError::UnsupportedPlan(format!("truncated Python DataSource schema: {e}"))
            })?;
            let schema = StreamReader::try_new(Cursor::new(&schema_bytes), None)?.schema();

            let mut parts_buf = [0u8; 4];
            stdout.read_exact(&mut parts_buf).map_err(|e| {
                ConnectError::UnsupportedPlan(format!(
                    "truncated Python DataSource partition count: {e}"
                ))
            })?;
            let num_parts = u32::from_be_bytes(parts_buf) as usize;
            let mut partitions = Vec::with_capacity(num_parts);
            for _ in 0..num_parts {
                let mut plen_buf = [0u8; 8];
                stdout.read_exact(&mut plen_buf).map_err(|e| {
                    ConnectError::UnsupportedPlan(format!(
                        "truncated Python DataSource partition header: {e}"
                    ))
                })?;
                let plen = u64::from_be_bytes(plen_buf) as usize;
                let mut pbytes = vec![0u8; plen];
                stdout.read_exact(&mut pbytes).map_err(|e| {
                    ConnectError::UnsupportedPlan(format!(
                        "truncated Python DataSource partition payload: {e}"
                    ))
                })?;
                let reader = StreamReader::try_new(Cursor::new(&pbytes), None)?;
                let mut batches = Vec::new();
                for batch in reader {
                    batches.push(batch?);
                }
                partitions.push(batches);
            }
            Ok((schema, partitions))
        })();
        let w = writer.join().unwrap_or(Ok(()));
        let e = err_reader.join().unwrap_or_default();
        (w, out_res, e)
    });

    let status = child.wait().map_err(|e| {
        ConnectError::UnsupportedPlan(format!("wait Python DataSource worker failed: {e}"))
    })?;
    if !status.success() {
        return Err(format_python_error(&ds.name, &stderr_text, status));
    }
    if let Err(e) = write_res {
        return Err(ConnectError::UnsupportedPlan(format!(
            "failed sending input to Python DataSource worker `{}`: {e}",
            ds.name
        )));
    }
    read_res
}

fn run_python_datasource_schema_only(
    ds: &RegisteredPythonDataSource,
    options: &HashMap<String, String>,
    explicit_schema: Option<&str>,
    explicit_schema_ipc: &[u8],
) -> Result<SchemaRef, ConnectError> {
    let executable = python_executable();
    let mut child = crate::python_udf::worker_command(&executable)
        .arg("-c")
        .arg(PYTHON_DATASOURCE_READ_SCRIPT)
        .arg(&ds.python_ver)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| {
            ConnectError::UnsupportedPlan(format!(
                "could not start Python DataSource worker for `{}` using {executable:?}: {e}",
                ds.name
            ))
        })?;
    let mut stdin = child.stdin.take().ok_or_else(|| {
        ConnectError::UnsupportedPlan("Python DataSource worker stdin unavailable".into())
    })?;
    let mut stdout = child.stdout.take().ok_or_else(|| {
        ConnectError::UnsupportedPlan("Python DataSource worker stdout unavailable".into())
    })?;
    let mut stderr = child.stderr.take().ok_or_else(|| {
        ConnectError::UnsupportedPlan("Python DataSource worker stderr unavailable".into())
    })?;
    let command_hex = encode_hex(&ds.command);
    let meta_json = serde_json::json!({
        "options": options,
        "explicit_schema": explicit_schema,
        "stream_mode": "schema",
    })
    .to_string();
    let (write_res, read_res, stderr_text) = std::thread::scope(|scope| {
        let writer = scope.spawn(move || -> std::io::Result<()> {
            stdin.write_all(command_hex.as_bytes())?;
            stdin.write_all(b"\n")?;
            stdin.write_all(meta_json.as_bytes())?;
            stdin.write_all(b"\n")?;
            stdin.write_all(&(explicit_schema_ipc.len() as u64).to_be_bytes())?;
            stdin.write_all(explicit_schema_ipc)?;
            stdin.flush()?;
            Ok(())
        });
        let err_reader = scope.spawn(move || {
            let mut text = String::new();
            let _ = stderr.read_to_string(&mut text);
            text
        });
        let out_res = (|| -> Result<SchemaRef, ConnectError> {
            let mut len_buf = [0u8; 8];
            stdout.read_exact(&mut len_buf).map_err(|e| {
                ConnectError::UnsupportedPlan(format!(
                    "Python DataSource worker closed before schema header: {e}"
                ))
            })?;
            let schema_len = u64::from_be_bytes(len_buf) as usize;
            let mut schema_bytes = vec![0u8; schema_len];
            stdout.read_exact(&mut schema_bytes).map_err(|e| {
                ConnectError::UnsupportedPlan(format!("truncated Python DataSource schema: {e}"))
            })?;
            let schema = StreamReader::try_new(Cursor::new(&schema_bytes), None)?.schema();
            let mut parts_buf = [0u8; 4];
            let _ = stdout.read_exact(&mut parts_buf);
            Ok(schema)
        })();
        let w = writer.join().unwrap_or(Ok(()));
        let e = err_reader.join().unwrap_or_default();
        (w, out_res, e)
    });
    let status = child.wait().map_err(|e| {
        ConnectError::UnsupportedPlan(format!("wait Python DataSource worker failed: {e}"))
    })?;
    if !status.success() {
        return Err(format_python_error(&ds.name, &stderr_text, status));
    }
    if let Err(e) = write_res {
        return Err(ConnectError::UnsupportedPlan(format!(
            "failed sending input to Python DataSource worker `{}`: {e}",
            ds.name
        )));
    }
    read_res
}

fn run_python_datasource_stream_read(
    ds: &RegisteredPythonDataSource,
    options: &HashMap<String, String>,
    explicit_schema: Option<&str>,
    explicit_schema_ipc: &[u8],
    prev_offset_json: Option<&str>,
) -> Result<(String, Vec<RecordBatch>, bool), ConnectError> {
    let executable = python_executable();
    let mut child = crate::python_udf::worker_command(&executable)
        .arg("-c")
        .arg(PYTHON_DATASOURCE_READ_SCRIPT)
        .arg(&ds.python_ver)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| {
            ConnectError::UnsupportedPlan(format!(
                "could not start Python DataSource stream worker for `{}` using {executable:?}: {e}",
                ds.name
            ))
        })?;
    let mut stdin = child.stdin.take().ok_or_else(|| {
        ConnectError::UnsupportedPlan("Python DataSource worker stdin unavailable".into())
    })?;
    let mut stdout = child.stdout.take().ok_or_else(|| {
        ConnectError::UnsupportedPlan("Python DataSource worker stdout unavailable".into())
    })?;
    let mut stderr = child.stderr.take().ok_or_else(|| {
        ConnectError::UnsupportedPlan("Python DataSource worker stderr unavailable".into())
    })?;
    let command_hex = encode_hex(&ds.command);
    let meta_json = serde_json::json!({
        "options": options,
        "explicit_schema": explicit_schema,
        "stream_mode": "read",
        "prev_offset_json": prev_offset_json,
    })
    .to_string();

    let (write_res, read_res, stderr_text) = std::thread::scope(|scope| {
        let writer = scope.spawn(move || -> std::io::Result<()> {
            stdin.write_all(command_hex.as_bytes())?;
            stdin.write_all(b"\n")?;
            stdin.write_all(meta_json.as_bytes())?;
            stdin.write_all(b"\n")?;
            stdin.write_all(&(explicit_schema_ipc.len() as u64).to_be_bytes())?;
            stdin.write_all(explicit_schema_ipc)?;
            stdin.flush()?;
            Ok(())
        });
        let err_reader = scope.spawn(move || {
            let mut text = String::new();
            let _ = stderr.read_to_string(&mut text);
            text
        });
        let out_res = (|| -> Result<(String, Vec<RecordBatch>, bool), ConnectError> {
            let mut mlen_buf = [0u8; 8];
            stdout.read_exact(&mut mlen_buf).map_err(|e| {
                ConnectError::UnsupportedPlan(format!(
                    "Python DataSource stream worker closed before offset header: {e}"
                ))
            })?;
            let mlen = u64::from_be_bytes(mlen_buf) as usize;
            let mut mbytes = vec![0u8; mlen];
            stdout.read_exact(&mut mbytes).map_err(|e| {
                ConnectError::UnsupportedPlan(format!(
                    "truncated Python DataSource stream offset header: {e}"
                ))
            })?;
            let stream_meta: serde_json::Value = serde_json::from_slice(&mbytes).map_err(|e| {
                ConnectError::UnsupportedPlan(format!(
                    "invalid Python DataSource stream offset header: {e}"
                ))
            })?;
            let end_offset_json = stream_meta
                .get("end_offset_json")
                .and_then(|v| v.as_str())
                .unwrap_or("null")
                .to_owned();
            let has_data = stream_meta
                .get("has_data")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);

            let mut len_buf = [0u8; 8];
            stdout.read_exact(&mut len_buf).map_err(|e| {
                ConnectError::UnsupportedPlan(format!(
                    "Python DataSource stream worker closed before schema header: {e}"
                ))
            })?;
            let schema_len = u64::from_be_bytes(len_buf) as usize;
            let mut schema_bytes = vec![0u8; schema_len];
            stdout.read_exact(&mut schema_bytes).map_err(|e| {
                ConnectError::UnsupportedPlan(format!("truncated Python DataSource schema: {e}"))
            })?;
            let raw_schema = StreamReader::try_new(Cursor::new(&schema_bytes), None)?.schema();
            let normalized_schema = normalize_arrow_schema(&raw_schema);

            let mut parts_buf = [0u8; 4];
            stdout.read_exact(&mut parts_buf).map_err(|e| {
                ConnectError::UnsupportedPlan(format!(
                    "truncated Python DataSource partition count: {e}"
                ))
            })?;
            let num_parts = u32::from_be_bytes(parts_buf) as usize;
            let mut all_batches = Vec::new();
            for _ in 0..num_parts {
                let mut plen_buf = [0u8; 8];
                stdout.read_exact(&mut plen_buf).map_err(|e| {
                    ConnectError::UnsupportedPlan(format!(
                        "truncated Python DataSource partition header: {e}"
                    ))
                })?;
                let plen = u64::from_be_bytes(plen_buf) as usize;
                let mut pbytes = vec![0u8; plen];
                stdout.read_exact(&mut pbytes).map_err(|e| {
                    ConnectError::UnsupportedPlan(format!(
                        "truncated Python DataSource partition payload: {e}"
                    ))
                })?;
                let reader = StreamReader::try_new(Cursor::new(&pbytes), None)?;
                for batch in reader {
                    let batch = batch?;
                    if batch.schema() == normalized_schema {
                        all_batches.push(batch);
                    } else {
                        all_batches.push(RecordBatch::try_new(
                            Arc::clone(&normalized_schema),
                            batch.columns().to_vec(),
                        )?);
                    }
                }
            }
            Ok((end_offset_json, all_batches, has_data))
        })();
        let w = writer.join().unwrap_or(Ok(()));
        let e = err_reader.join().unwrap_or_default();
        (w, out_res, e)
    });
    let status = child.wait().map_err(|e| {
        ConnectError::UnsupportedPlan(format!("wait Python DataSource stream worker failed: {e}"))
    })?;
    if !status.success() {
        return Err(format_python_error(&ds.name, &stderr_text, status));
    }
    if let Err(e) = write_res {
        return Err(ConnectError::UnsupportedPlan(format!(
            "failed sending input to Python DataSource stream worker `{}`: {e}",
            ds.name
        )));
    }
    read_res
}

fn run_python_datasource_stream_commit(
    ds: &RegisteredPythonDataSource,
    options: &HashMap<String, String>,
    explicit_schema: Option<&str>,
    explicit_schema_ipc: &[u8],
    commit_offset_json: &str,
) -> Result<(), ConnectError> {
    let executable = python_executable();
    let mut child = crate::python_udf::worker_command(&executable)
        .arg("-c")
        .arg(PYTHON_DATASOURCE_READ_SCRIPT)
        .arg(&ds.python_ver)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| {
            ConnectError::UnsupportedPlan(format!(
                "could not start Python DataSource stream commit worker for `{}`: {e}",
                ds.name
            ))
        })?;
    let mut stdin = child.stdin.take().ok_or_else(|| {
        ConnectError::UnsupportedPlan("Python DataSource worker stdin unavailable".into())
    })?;
    let mut stdout = child.stdout.take().ok_or_else(|| {
        ConnectError::UnsupportedPlan("Python DataSource worker stdout unavailable".into())
    })?;
    let mut stderr = child.stderr.take().ok_or_else(|| {
        ConnectError::UnsupportedPlan("Python DataSource worker stderr unavailable".into())
    })?;
    let command_hex = encode_hex(&ds.command);
    let meta_json = serde_json::json!({
        "options": options,
        "explicit_schema": explicit_schema,
        "stream_mode": "commit",
        "commit_offset_json": commit_offset_json,
    })
    .to_string();
    let (write_res, stderr_text) = std::thread::scope(|scope| {
        let writer = scope.spawn(move || -> std::io::Result<()> {
            stdin.write_all(command_hex.as_bytes())?;
            stdin.write_all(b"\n")?;
            stdin.write_all(meta_json.as_bytes())?;
            stdin.write_all(b"\n")?;
            stdin.write_all(&(explicit_schema_ipc.len() as u64).to_be_bytes())?;
            stdin.write_all(explicit_schema_ipc)?;
            stdin.flush()?;
            Ok(())
        });
        let err_reader = scope.spawn(move || {
            let mut text = String::new();
            let _ = stderr.read_to_string(&mut text);
            text
        });
        let mut len_buf = [0u8; 8];
        if stdout.read_exact(&mut len_buf).is_ok() {
            let len = u64::from_be_bytes(len_buf) as usize;
            let mut sink = vec![0u8; len];
            let _ = stdout.read_exact(&mut sink);
        }
        let w = writer.join().unwrap_or(Ok(()));
        let e = err_reader.join().unwrap_or_default();
        (w, e)
    });
    let status = child.wait().map_err(|e| {
        ConnectError::UnsupportedPlan(format!(
            "wait Python DataSource stream commit worker failed: {e}"
        ))
    })?;
    if !status.success() {
        return Err(format_python_error(&ds.name, &stderr_text, status));
    }
    if let Err(e) = write_res {
        return Err(ConnectError::UnsupportedPlan(format!(
            "failed sending commit offset to Python DataSource worker `{}`: {e}",
            ds.name
        )));
    }
    Ok(())
}

fn run_python_datasource_write(
    ds: &RegisteredPythonDataSource,
    options: &HashMap<String, String>,
    overwrite: bool,
    schema: &SchemaRef,
    partitions: &[Vec<RecordBatch>],
) -> Result<(), ConnectError> {
    let executable = python_executable();
    let schema_ipc = schema_to_ipc(schema.as_ref())?;
    let mut part_ipcs = Vec::with_capacity(partitions.len());
    for part in partitions {
        part_ipcs.push(batches_to_ipc(schema.as_ref(), part)?);
    }

    let mut child = crate::python_udf::worker_command(&executable)
        .arg("-c")
        .arg(PYTHON_DATASOURCE_WRITE_SCRIPT)
        .arg(&ds.python_ver)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| {
            ConnectError::UnsupportedPlan(format!(
                "could not start Python DataSource write worker for `{}` using {executable:?}: {e}",
                ds.name
            ))
        })?;

    let mut stdin = child.stdin.take().ok_or_else(|| {
        ConnectError::UnsupportedPlan("Python DataSource write worker stdin unavailable".into())
    })?;
    let mut stderr = child.stderr.take().ok_or_else(|| {
        ConnectError::UnsupportedPlan("Python DataSource write worker stderr unavailable".into())
    })?;

    let command_hex = encode_hex(&ds.command);
    let meta_json = serde_json::json!({
        "options": options,
        "overwrite": overwrite,
    })
    .to_string();

    let (write_res, stderr_text) = std::thread::scope(|scope| {
        let writer = scope.spawn(move || -> std::io::Result<()> {
            stdin.write_all(command_hex.as_bytes())?;
            stdin.write_all(b"\n")?;
            stdin.write_all(meta_json.as_bytes())?;
            stdin.write_all(b"\n")?;
            stdin.write_all(&(schema_ipc.len() as u64).to_be_bytes())?;
            stdin.write_all(&schema_ipc)?;
            stdin.write_all(&(part_ipcs.len() as u32).to_be_bytes())?;
            for payload in &part_ipcs {
                stdin.write_all(&(payload.len() as u64).to_be_bytes())?;
                stdin.write_all(payload)?;
            }
            stdin.flush()?;
            Ok(())
        });
        let mut text = String::new();
        let _ = stderr.read_to_string(&mut text);
        let w = writer.join().unwrap_or(Ok(()));
        (w, text)
    });

    let status = child.wait().map_err(|e| {
        ConnectError::UnsupportedPlan(format!("wait Python DataSource write worker failed: {e}"))
    })?;
    if !status.success() {
        return Err(format_python_error(&ds.name, &stderr_text, status));
    }
    if let Err(e) = write_res {
        return Err(ConnectError::UnsupportedPlan(format!(
            "failed sending batches to Python DataSource write worker `{}`: {e}",
            ds.name
        )));
    }
    Ok(())
}
