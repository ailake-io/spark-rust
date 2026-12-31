//! Local Python workers for Spark Connect scalar and grouped-aggregate UDFs.
//!
//! This path is intentionally distinct from the JVM bridge. It executes the
//! cloudpickled Python callable supplied by Spark Connect in a local CPython
//! subprocess. The workers support Spark's row-at-a-time `SQL_BATCHED_UDF`,
//! Arrow-batched and scalar Pandas UDFs, and grouped-aggregate Pandas UDFs with
//! bounded local Arrow state.

use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, FixedSizeListArray,
    Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeListArray,
    LargeStringArray, ListArray, MapArray, StringArray, StructArray, UInt8Array, UInt16Array,
    UInt32Array, UInt64Array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::{
    DataType, Field, Fields, IntervalDayTime, IntervalUnit, TimeUnit,
};
use datafusion::arrow::ipc::{reader::StreamReader, writer::StreamWriter};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDFImpl, Signature, TypeSignature, Volatility, utils::format_state_name,
};
use serde_json::{Number, Value};
use std::io::{Cursor, Write};
use std::process::{Command, Stdio};
use std::sync::Arc;

const PYTHON_UDF_SCRIPT: &str = r#"
import atexit
import contextlib
import decimal
import datetime
import json
import math
import os
import sys
from datetime import timedelta

_original_stdout = sys.stdout
_original_dunder_stdout = sys.__stdout__
_saved_stdout_fd = os.dup(1)
def restore_worker_stdout():
    global _saved_stdout_fd
    if _saved_stdout_fd is None:
        return
    saved_fd = _saved_stdout_fd
    os.dup2(saved_fd, 1)
    _saved_stdout_fd = None
    try:
        os.close(saved_fd)
    finally:
        sys.stdout = _original_stdout
        sys.__stdout__ = _original_dunder_stdout

atexit.register(restore_worker_stdout)
os.dup2(2, 1)
sys.stdout = sys.stderr
sys.__stdout__ = sys.stderr

expected = sys.argv[1]
max_output_bytes = int(sys.argv[2])
actual = f"{sys.version_info.major}.{sys.version_info.minor}"
if actual != expected:
    raise RuntimeError(f"Python version mismatch: client uses {expected}, worker uses {actual}")
try:
    import cloudpickle
except ImportError as error:
    raise RuntimeError("cloudpickle is required to execute Spark Connect Python UDFs") from error

command_hex = sys.stdin.readline().rstrip("\n")
rows = json.loads(sys.stdin.readline())
function, _return_type = cloudpickle.loads(bytes.fromhex(command_hex))

# Keyword arguments: the last len(names) inputs are passed by name.
_kwarg_names = [n for n in os.environ.get("SPARK_RUST_UDF_KWARGS", "").split(",") if n]
if _kwarg_names:
    _positional_function = function
    def function(*args, _f=_positional_function, _names=_kwarg_names):
        split = len(args) - len(_names)
        return _f(*args[:split], **dict(zip(_names, args[split:])))

def contains_year_month_interval(data_type, depth=0):
    if data_type is None or depth > 64:
        return False
    if data_type.__class__.__name__ == "YearMonthIntervalType":
        return True
    if contains_year_month_interval(getattr(data_type, "elementType", None), depth + 1):
        return True
    if contains_year_month_interval(getattr(data_type, "keyType", None), depth + 1):
        return True
    if contains_year_month_interval(getattr(data_type, "valueType", None), depth + 1):
        return True
    return any(contains_year_month_interval(getattr(field, "dataType", None), depth + 1)
               for field in getattr(data_type, "fields", ()))

if (contains_year_month_interval(_return_type)
        and os.environ.get("PYSPARK_YM_INTERVAL_LEGACY") != "1"):
    raise RuntimeError("YearMonthIntervalType Python UDF return types require PYSPARK_YM_INTERVAL_LEGACY=1")

def revive(value):
    if isinstance(value, dict) and set(value) == {"__spark_year_month_interval__"}:
        if os.environ.get("PYSPARK_YM_INTERVAL_LEGACY") != "1":
            raise RuntimeError("YearMonthIntervalType Python UDF values require PYSPARK_YM_INTERVAL_LEGACY=1")
        return value["__spark_year_month_interval__"]
    if isinstance(value, dict) and set(value) == {"__spark_day_time_interval__"}:
        return datetime.timedelta(microseconds=value["__spark_day_time_interval__"])
    if isinstance(value, dict) and set(value) == {"__spark_time__"}:
        return datetime.time.fromisoformat(value["__spark_time__"])
    if isinstance(value, dict) and set(value) == {"__spark_timestamp__"}:
        return datetime.datetime.fromisoformat(value["__spark_timestamp__"])
    if isinstance(value, dict) and set(value) == {"__spark_date__"}:
        return datetime.date.fromisoformat(value["__spark_date__"])
    if isinstance(value, dict) and set(value) == {"__spark_binary__"}:
        return bytes.fromhex(value["__spark_binary__"])
    if isinstance(value, dict) and set(value) == {"__spark_decimal__"}:
        return decimal.Decimal(value["__spark_decimal__"])
    if isinstance(value, dict) and set(value) == {"__spark_float__"}:
        return {"nan": float("nan"), "inf": float("inf"), "-inf": float("-inf")}[value["__spark_float__"]]
    if isinstance(value, dict) and set(value) == {"__spark_struct__"}:
        from pyspark.sql import Row
        return Row(**{key: revive(item) for key, item in value["__spark_struct__"].items()})
    if isinstance(value, dict) and set(value) == {"__spark_map__"}:
        return {revive(key): revive(item) for key, item in value["__spark_map__"]}
    if isinstance(value, list):
        return [revive(item) for item in value]
    if isinstance(value, dict):
        return {key: revive(item) for key, item in value.items()}
    return value

def encode(value):
    if isinstance(value, datetime.timedelta):
        micros = ((value.days * 86400 + value.seconds) * 1000000) + value.microseconds
        return {"__spark_day_time_interval__": micros}
    if isinstance(value, datetime.time):
        if value.tzinfo is not None:
            raise ValueError("Python UDF TimeType values must not carry a time zone")
        return {"__spark_time__": value.isoformat(timespec="microseconds")}
    if isinstance(value, datetime.datetime):
        offset = value.utcoffset()
        if offset is not None and offset != timedelta(0):
            raise ValueError("Python UDF timestamps must be naive or UTC; other time zones are unsupported")
        if offset is not None:
            value = value.replace(tzinfo=None)
        return {"__spark_timestamp__": value.isoformat(timespec="microseconds")}
    if type(value) is datetime.date:
        return {"__spark_date__": value.isoformat()}
    if isinstance(value, (bytes, bytearray)):
        if len(value) > max_output_bytes // 2:
            raise ValueError("Python UDF binary value exceeds local limit")
        return {"__spark_binary__": bytes(value).hex()}
    if isinstance(value, decimal.Decimal):
        if not value.is_finite():
            raise ValueError("Python UDF returned a non-finite Decimal")
        return {"__spark_decimal__": format(value, "f")}
    if isinstance(value, float) and not math.isfinite(value):
        return {"__spark_float__": "nan" if math.isnan(value) else ("inf" if value > 0 else "-inf")}
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if hasattr(value, "asDict"):
        value = value.asDict(recursive=False)
        if not isinstance(value, dict):
            raise TypeError("Python UDF Row.asDict() must return a mapping")
    if isinstance(value, (list, tuple)):
        return [encode(item) for item in value]
    if isinstance(value, dict):
        return {"__spark_mapping__": [[encode(key), encode(item)] for key, item in value.items()]}
    raise TypeError(f"Python UDF returned unsupported value type {type(value).__name__}")

results = []
with contextlib.redirect_stdout(sys.stderr):
    for row in rows:
        results.append(encode(function(*[revive(value) for value in row])))
output = json.dumps(results, separators=(",", ":"), allow_nan=False).encode("utf-8")
if len(output) > max_output_bytes:
    raise RuntimeError(f"Python UDF output batch exceeds local limit of {max_output_bytes} bytes")
restore_worker_stdout()
sys.stdout.buffer.write(output + b"\n")
"#;

const PYTHON_ARROW_UDF_SCRIPT: &str = r#"
import atexit
import contextlib
import io
import os
import struct
import sys

_in_server = globals().get("_SPARK_RUST_SERVER", False)
if not _in_server:
    _original_stdout = sys.stdout
    _original_dunder_stdout = sys.__stdout__
    _saved_stdout_fd = os.dup(1)
    def restore_worker_stdout():
        global _saved_stdout_fd
        if _saved_stdout_fd is None:
            return
        saved_fd = _saved_stdout_fd
        os.dup2(saved_fd, 1)
        _saved_stdout_fd = None
        try:
            os.close(saved_fd)
        finally:
            sys.stdout = _original_stdout
            sys.__stdout__ = _original_dunder_stdout
    atexit.register(restore_worker_stdout)
    os.dup2(2, 1)
    sys.stdout = sys.stderr
    sys.__stdout__ = sys.stderr
else:
    def restore_worker_stdout():
        pass

expected = sys.argv[1]
max_bytes = int(sys.argv[2])
eval_type = int(sys.argv[3])
actual = f"{sys.version_info.major}.{sys.version_info.minor}"
if actual != expected:
    raise RuntimeError(f"Python version mismatch: client uses {expected}, worker uses {actual}")
try:
    import cloudpickle
except ImportError as error:
    raise RuntimeError("cloudpickle is required to execute Spark Connect Python UDFs") from error
try:
    import pyarrow as pa
except ImportError as error:
    raise RuntimeError("PyArrow is required for Spark Connect Arrow/Pandas UDFs (eval types 101, 200, and 202); install pyarrow in the configured Python worker environment") from error

command_hex = sys.stdin.buffer.readline().rstrip(b"\n")
_func_cache = globals().get("_SPARK_RUST_FUNC_CACHE")
_kwarg_env = os.environ.get("SPARK_RUST_UDF_KWARGS", "")
_cache_key = (command_hex, _kwarg_env)
if _func_cache is not None and _cache_key in _func_cache:
    function = _func_cache[_cache_key]
else:
    function, _return_type = cloudpickle.loads(bytes.fromhex(command_hex.decode("ascii")))
    # Keyword arguments: the last len(names) inputs are passed by name.
    _kwarg_names = [n for n in _kwarg_env.split(",") if n]
    if _kwarg_names:
        _positional_function = function
        def function(*args, _f=_positional_function, _names=_kwarg_names):
            split = len(args) - len(_names)
            return _f(*args[:split], **dict(zip(_names, args[split:])))
    if _func_cache is not None:
        if len(_func_cache) >= 32:
            _func_cache.clear()
        _func_cache[_cache_key] = function

def read_blob(stream):
    header = stream.read(8)
    if len(header) != 8:
        raise RuntimeError("truncated Arrow UDF input frame")
    length = struct.unpack(">Q", header)[0]
    if length > max_bytes:
        raise RuntimeError(f"Arrow UDF input frame exceeds local limit of {max_bytes} bytes")
    payload = stream.read(length)
    if len(payload) != length:
        raise RuntimeError("truncated Arrow UDF input payload")
    return payload

input_ipc = read_blob(sys.stdin.buffer)
output_schema_ipc = read_blob(sys.stdin.buffer)
if sys.stdin.buffer.read(1):
    raise RuntimeError("unexpected trailing bytes in Arrow UDF input")
table = pa.ipc.open_stream(input_ipc).read_all()
output_schema = pa.ipc.open_stream(output_schema_ipc).schema
if len(output_schema) != 1:
    raise RuntimeError("Arrow UDF output schema must have exactly one field")

max_nested_depth = 64
max_container_items = 1_000_000

def check_depth(depth):
    if depth > max_nested_depth:
        raise RuntimeError(f"Arrow UDF nested value exceeds local depth limit of {max_nested_depth}")

def check_size(value):
    if len(value) > max_container_items:
        raise RuntimeError(f"Arrow UDF nested container exceeds local item limit of {max_container_items}")

def convert_plain_input(value, data_type, depth=0):
    check_depth(depth)
    if value is None:
        return None
    if pa.types.is_list(data_type) or pa.types.is_large_list(data_type) or pa.types.is_fixed_size_list(data_type):
        check_size(value)
        return [convert_plain_input(item, data_type.value_type, depth + 1) for item in value]
    if pa.types.is_struct(data_type):
        values = [convert_plain_input(value[field.name], field.type, depth + 1)
                  for field in data_type]
        from pyspark.sql import Row
        names = [field.name for field in data_type]
        return Row(*names)(*values) if names else Row()
    if pa.types.is_map(data_type):
        check_size(value)
        items = value.items() if isinstance(value, dict) else value
        result = {}
        for key, item in items:
            key = convert_plain_input(key, data_type.key_type, depth + 1)
            if key in result:
                raise RuntimeError("Arrow UDF Map input contains duplicate keys that cannot be represented by a Python dict")
            result[key] = convert_plain_input(item, data_type.item_type, depth + 1)
        return result
    return value

def from_arrow_input(scalar, data_type):
    return convert_plain_input(scalar.as_py(), data_type)

def normalize_output(value, data_type, depth=0):
    check_depth(depth)
    if value is None:
        return None
    if pa.types.is_list(data_type) or pa.types.is_large_list(data_type) or pa.types.is_fixed_size_list(data_type):
        if not isinstance(value, (list, tuple)):
            raise TypeError(f"Arrow UDF array output must be list/tuple, got {type(value).__name__}")
        check_size(value)
        return [normalize_output(item, data_type.value_type, depth + 1) for item in value]
    if pa.types.is_struct(data_type):
        if isinstance(value, tuple) and hasattr(value, "__fields__"):
            value = list(value)
        elif hasattr(value, "asDict"):
            value = value.asDict(recursive=False)
        if isinstance(value, dict):
            return {field.name: normalize_output(value.get(field.name), field.type, depth + 1)
                    for field in data_type}
        if isinstance(value, (list, tuple)) and len(value) == data_type.num_fields:
            return {field.name: normalize_output(value[index], field.type, depth + 1)
                    for index, field in enumerate(data_type)}
        raise TypeError(f"Arrow UDF struct output must be a mapping or a {data_type.num_fields}-item tuple/list")
    if pa.types.is_map(data_type):
        if isinstance(value, dict):
            items = list(value.items())
        elif isinstance(value, (list, tuple)):
            items = list(value)
        else:
            raise TypeError(f"Arrow UDF map output must be a mapping or key/value pairs, got {type(value).__name__}")
        check_size(items)
        result = []
        seen = set()
        for key, item in items:
            key = normalize_output(key, data_type.key_type, depth + 1)
            if key in seen:
                raise ValueError("Arrow UDF Map output contains duplicate keys")
            seen.add(key)
            result.append((key, normalize_output(item, data_type.item_type, depth + 1)))
        return result
    return value

def _user_call(user_function, *args):
    # The user's own exception reaches Spark as raised, not wrapped below.
    try:
        return user_function(*args)
    except Exception as error:
        error._spark_rust_user = True
        raise

try:
    output_type = output_schema.field(0).type
    if eval_type in (200, 202):
        try:
            import pandas as pd
        except ImportError as error:
            raise RuntimeError("pandas is required for Spark Connect Pandas UDF eval type 200 or 202; install pandas in the configured Python worker environment") from error

        def arrow_column_to_pandas(column):
            if column.null_count:
                data_type = column.type
                if pa.types.is_int8(data_type):
                    pandas_dtype = pd.Int8Dtype()
                elif pa.types.is_int16(data_type):
                    pandas_dtype = pd.Int16Dtype()
                elif pa.types.is_int32(data_type):
                    pandas_dtype = pd.Int32Dtype()
                elif pa.types.is_int64(data_type):
                    pandas_dtype = pd.Int64Dtype()
                elif pa.types.is_float32(data_type):
                    pandas_dtype = pd.Float32Dtype()
                elif pa.types.is_float64(data_type):
                    pandas_dtype = pd.Float64Dtype()
                elif pa.types.is_boolean(data_type):
                    pandas_dtype = pd.BooleanDtype()
                elif pa.types.is_string(data_type) or pa.types.is_large_string(data_type):
                    pandas_dtype = pd.StringDtype()
                else:
                    pandas_dtype = None
                if pandas_dtype is not None:
                    frame = pa.Table.from_arrays([column], names=["value"]).to_pandas(
                        types_mapper=lambda arrow_type: pandas_dtype
                        if arrow_type == data_type
                        else None
                    )
                    return frame["value"]
            return column.to_pandas()

        with contextlib.redirect_stdout(sys.stderr):
            arguments = [arrow_column_to_pandas(column) for column in table.columns]
            result = _user_call(function, *arguments)
        if eval_type == 200:
            if not isinstance(result, pd.Series):
                raise TypeError(f"SQL_SCALAR_PANDAS_UDF must return pandas.Series, got {type(result).__name__}")
            if len(result) != table.num_rows:
                raise ValueError(f"SQL_SCALAR_PANDAS_UDF returned {len(result)} rows for {table.num_rows} input rows")
            result_array = pa.Array.from_pandas(result, type=output_type)
        else:
            result_array = pa.array([result], type=output_type, from_pandas=True)
    elif eval_type == 250:
        # SQL_SCALAR_ARROW_UDF: function receives one ChunkedArray per
        # input column and returns a ChunkedArray/Array result.
        with contextlib.redirect_stdout(sys.stderr):
            result = _user_call(function, *table.columns)
        if isinstance(result, pa.ChunkedArray):
            combined = result.combine_chunks()
            result_array = combined if combined.type == output_type else combined.cast(output_type)
        elif isinstance(result, pa.Array):
            result_array = result if result.type == output_type else result.cast(output_type)
        else:
            result_array = pa.array(result, type=output_type)
        if result_array is not None and len(result_array) != table.num_rows:
            raise ValueError(f"SQL_SCALAR_ARROW_UDF returned {len(result_array)} rows for {table.num_rows} input rows")
    elif eval_type in (100, 101):
        # Row-at-a-time Python UDF (`@udf` / `SQL_ARROW_BATCHED_UDF`) over
        # Arrow IPC transport. Use fast C-level `to_pylist()` + tight list
        # comprehension when input/output types are plain primitives.
        def _is_plain_type(dt):
            return not (
                pa.types.is_nested(dt)
                or pa.types.is_dictionary(dt)
            )

        all_plain_in = all(_is_plain_type(f.type) for f in table.schema)
        plain_out = _is_plain_type(output_type)
        with contextlib.redirect_stdout(sys.stderr):
            if all_plain_in:
                cols = [col.to_pylist() for col in table.columns]
                try:
                    if len(cols) == 0:
                        results = [function() for _ in range(table.num_rows)]
                    elif len(cols) == 1:
                        results = [function(x) for x in cols[0]]
                    elif len(cols) == 2:
                        results = [function(a, b) for a, b in zip(cols[0], cols[1])]
                    else:
                        results = [function(*row) for row in zip(*cols)]
                except Exception as error:
                    error._spark_rust_user = True
                    raise
            else:
                results = []
                for row_index in range(table.num_rows):
                    results.append(_user_call(function, *[
                        from_arrow_input(column[row_index], table.schema.field(index).type)
                        for index, column in enumerate(table.columns)
                    ]))
        if plain_out:
            try:
                result_array = pa.array(results, type=output_type, from_pandas=False)
            except (pa.ArrowInvalid, pa.ArrowTypeError, TypeError, ValueError):
                if eval_type == 100 and (pa.types.is_string(output_type) or pa.types.is_large_string(output_type)):
                    coerced = [None if v is None else (v if isinstance(v, str) else str(v)) for v in results]
                    result_array = pa.array(coerced, type=output_type, from_pandas=False)
                elif eval_type == 100 and pa.types.is_integer(output_type):
                    coerced = [v if (isinstance(v, int) and not isinstance(v, bool)) else None for v in results]
                    result_array = pa.array(coerced, type=output_type, from_pandas=False)
                elif eval_type == 100 and pa.types.is_floating(output_type):
                    coerced = [float(v) if (isinstance(v, (int, float)) and not isinstance(v, bool)) else None for v in results]
                    result_array = pa.array(coerced, type=output_type, from_pandas=False)
                elif eval_type == 100 and pa.types.is_boolean(output_type):
                    coerced = [v if isinstance(v, bool) else None for v in results]
                    result_array = pa.array(coerced, type=output_type, from_pandas=False)
                else:
                    raise
        else:
            normalized = [normalize_output(result, output_type) for result in results]
            result_array = pa.array(normalized, type=output_type, from_pandas=False)
    else:
        raise RuntimeError(f"unsupported Arrow Python UDF eval type {eval_type}")
    result_batch = pa.RecordBatch.from_arrays([result_array], schema=output_schema)
except Exception as error:
    if getattr(error, "_spark_rust_user", False):
        raise
    raise RuntimeError(f"Python UDF result does not match declared Arrow type {output_schema.field(0).type}: {error}") from error
output = io.BytesIO()
with pa.ipc.new_stream(output, output_schema) as writer:
    writer.write_batch(result_batch)
output_bytes = output.getvalue()
if len(output_bytes) > max_bytes:
    raise RuntimeError(f"Python UDF Arrow output batch exceeds local limit of {max_bytes} bytes")
restore_worker_stdout()
sys.stdout.buffer.write(output_bytes)
"#;

/// Build a worker command inheriting the server environment, with
/// `$SPARK_HOME/python` prepended to PYTHONPATH when SPARK_HOME is set
/// (cloudpickled callables may reference pyspark modules, as under a
/// real Spark Connect server launcher).
/// Spark's error for an exception raised in a Python worker: a
/// PythonException carrying the traceback, with this engine's own worker
/// frames left out as PySpark's simplified traceback leaves out its own.
/// `None` when `stderr` holds no Python traceback.
pub(crate) fn python_exception(stderr: &str) -> Option<String> {
    let start = stderr.find("Traceback (most recent call last):")?;
    let mut traceback = String::new();
    let mut skipping = false;
    for line in stderr[start..].trim_end().lines() {
        if let Some(frame) = line.strip_prefix("  File \"") {
            skipping = frame.starts_with('<') && (frame.starts_with("<string>") || frame.starts_with("<spark-rust"));
        } else if !line.starts_with("    ") {
            skipping = false;
        }
        if !skipping {
            traceback.push_str(line);
            traceback.push('\n');
        }
    }
    Some(format!(
        "{}org.apache.spark.api.python.PythonException] [PYTHON_EXCEPTION] An exception was thrown from the Python worker: {traceback} SQLSTATE: 38000",
        crate::JVM_EXCEPTION_PREFIX
    ))
}

#[cfg(test)]
mod python_exception_tests {
    #[test]
    fn keeps_user_frames_and_drops_worker_frames() {
        let stderr = "user print\nTraceback (most recent call last):\n  File \"<string>\", line 64, in <module>\n    for item in result:\n  File \"/x/job.py\", line 4, in <lambda>\n    1 // 0\n    ~~^^~~\nZeroDivisionError: division by zero\n";
        let message = super::python_exception(stderr).unwrap();
        assert!(message.ends_with("[PYTHON_EXCEPTION] An exception was thrown from the Python worker: Traceback (most recent call last):\n  File \"/x/job.py\", line 4, in <lambda>\n    1 // 0\n    ~~^^~~\nZeroDivisionError: division by zero\n SQLSTATE: 38000"), "{message}");
        assert!(super::python_exception("no traceback").is_none());
    }
}

pub(crate) fn worker_command(executable: &std::ffi::OsStr) -> Command {
    let mut command = Command::new(executable);
    // PySpark runs its Python workers with PYTHONHASHSEED=0 unless the driver
    // sets one, so `hash(str)` (portable_hash, partitionBy) agrees across workers.
    if std::env::var_os("PYTHONHASHSEED").is_none() {
        command.env("PYTHONHASHSEED", "0");
    }
    if let Some(spark_home) = std::env::var_os("SPARK_HOME") {
        let spark_python = std::path::Path::new(&spark_home).join("python");
        if spark_python.is_dir() {
            let existing = std::env::var_os("PYTHONPATH").unwrap_or_default();
            let mut paths: Vec<std::path::PathBuf> = vec![spark_python];
            if !existing.is_empty() {
                paths.extend(std::env::split_paths(&existing));
            }
            if let Ok(joined) = std::env::join_paths(&paths) {
                command.env("PYTHONPATH", joined);
            }
        }
    }
    command
}

const PYTHON_UDTF_SCRIPT: &str = r#"
import atexit
import contextlib
import json
import os
import sys

_original_stdout = sys.stdout
_original_dunder_stdout = sys.__stdout__
_saved_stdout_fd = os.dup(1)
def restore_worker_stdout():
    global _saved_stdout_fd
    if _saved_stdout_fd is None:
        return
    saved_fd = _saved_stdout_fd
    os.dup2(saved_fd, 1)
    _saved_stdout_fd = None
    try:
        os.close(saved_fd)
    finally:
        sys.stdout = _original_stdout
        sys.__stdout__ = _original_dunder_stdout

atexit.register(restore_worker_stdout)
os.dup2(2, 1)
sys.stdout = sys.stderr
sys.__stdout__ = sys.stderr

expected = sys.argv[1]
eval_type = int(sys.argv[2]) if len(sys.argv) > 2 else 300
actual = f"{sys.version_info.major}.{sys.version_info.minor}"
if actual != expected:
    raise RuntimeError(f"Python version mismatch: client uses {expected}, worker uses {actual}")
import cloudpickle

command_hex = sys.stdin.readline().rstrip("\n")
arg_rows = json.loads(sys.stdin.readline())
_meta_line = sys.stdin.readline()
try:
    _meta = json.loads(_meta_line) if _meta_line.strip() else {}
except Exception:
    _meta = {}
table_args = _meta.get("table_args", [])
partitions = _meta.get("partitions", [])
loaded = cloudpickle.loads(bytes.fromhex(command_hex))
func = loaded[0] if isinstance(loaded, tuple) else loaded

def _eval_callable(f):
    if isinstance(f, type):
        return f().eval
    if hasattr(f, "eval"):
        return f.eval
    return f

eval_fn = _eval_callable(func)

def _jsonable(value):
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    return str(value)

results = []
if eval_type == 302:
    import pyarrow as pa
    _obj = func() if isinstance(func, type) else func
    _arrow_eval = _obj.eval if hasattr(_obj, "eval") else _obj
    def _collect_arrow(produced, row_index):
        for item in produced:
            if isinstance(item, pa.Table):
                batches = item.to_batches()
            elif isinstance(item, pa.RecordBatch):
                batches = [item]
            else:
                raise TypeError(f"Arrow UDTF must yield pa.Table/pa.RecordBatch, got {type(item).__name__}")
            for batch in batches:
                for r in batch.to_pylist():
                    results.append({"input": row_index, "values": [_jsonable(r[k]) for k in batch.schema.names]})
    with contextlib.redirect_stdout(sys.stderr):
        if partitions:
            _table_set = set(table_args)
            for (_gs, _ge) in partitions:
                _gobj = func() if isinstance(func, type) else func
                _geval = _gobj.eval if hasattr(_gobj, "eval") else _gobj
                _group_rows = arg_rows[_gs:_ge]
                if _table_set and _group_rows:
                    _call_args = []
                    for i in range(len(_group_rows[0])):
                        if i in _table_set:
                            _tbl = pa.Table.from_pylist([r[i] for r in _group_rows])
                            _call_args.append(_tbl.combine_chunks().to_batches()[0] if _tbl.num_rows else _tbl.to_record_batch())
                        else:
                            _call_args.append(pa.RecordBatch.from_arrays([[_group_rows[0][i]]], names=[f"arg_{i}"]))
                    _collect_arrow(_geval(*_call_args), _gs)
                else:
                    for _ri in range(_gs, _ge):
                        _row = arg_rows[_ri]
                        _arg_batches = [pa.RecordBatch.from_arrays([[v]], names=[f"arg_{i}"]) for i, v in enumerate(_row)]
                        _collect_arrow(_geval(*_arg_batches), _ri)
                if hasattr(_gobj, "terminate"):
                    _collect_arrow(_gobj.terminate(), max(_gs, _ge - 1))
        elif table_args and arg_rows:
            _table_set = set(table_args)
            _call_args = []
            for i in range(len(arg_rows[0])):
                if i in _table_set:
                    _tbl = pa.Table.from_pylist([r[i] for r in arg_rows])
                    _call_args.append(_tbl.combine_chunks().to_batches()[0] if _tbl.num_rows else _tbl.to_record_batch())
                else:
                    _call_args.append(pa.RecordBatch.from_arrays([[arg_rows[0][i]]], names=[f"arg_{i}"]))
            _collect_arrow(_arrow_eval(*_call_args), 0)
            if hasattr(_obj, "terminate"):
                _collect_arrow(_obj.terminate(), len(arg_rows) - 1 if arg_rows else 0)
        else:
            for row_index, row in enumerate(arg_rows):
                arg_batches = [pa.RecordBatch.from_arrays([[v]], names=[f"arg_{i}"]) for i, v in enumerate(row)]
                _collect_arrow(_arrow_eval(*arg_batches), row_index)
            if hasattr(_obj, "terminate"):
                _collect_arrow(_obj.terminate(), len(arg_rows) - 1 if arg_rows else 0)
else:
    if table_args:
        from pyspark.sql import Row
        for _row in arg_rows:
            for _i in table_args:
                _row[_i] = Row(**_row[_i])
    with contextlib.redirect_stdout(sys.stderr):
        if partitions:
            for (_gs, _ge) in partitions:
                _gobj = func() if isinstance(func, type) else func
                _geval = _gobj.eval if hasattr(_gobj, "eval") else _gobj
                for row_index in range(_gs, _ge):
                    for produced in _geval(*arg_rows[row_index]) or ():
                        if isinstance(produced, (list, tuple)):
                            values = list(produced)
                        else:
                            values = [produced]
                        results.append({"input": row_index, "values": [_jsonable(v) for v in values]})
                if hasattr(_gobj, "terminate"):
                    for produced in _gobj.terminate() or []:
                        if isinstance(produced, (list, tuple)):
                            values = list(produced)
                        else:
                            values = [produced]
                        results.append({"input": max(_gs, _ge - 1) if _ge > _gs else _gs, "values": [_jsonable(v) for v in values]})
        else:
            for row_index, row in enumerate(arg_rows):
                for produced in eval_fn(*row) or ():
                    if isinstance(produced, (list, tuple)):
                        values = list(produced)
                    else:
                        values = [produced]
                    results.append({"input": row_index, "values": [_jsonable(v) for v in values]})
output_bytes = json.dumps(results).encode("utf-8")
restore_worker_stdout()
sys.stdout.buffer.write(output_bytes)
"#;

/// A Python UDTF registered through Spark Connect (eval_type 300 row-based or 302 Arrow).
pub(crate) struct RegisteredUdtf {
    pub command: Vec<u8>,
    pub python_ver: String,
    pub eval_type: i32,
    pub return_type: DataType,
}

/// Execute a registered Python UDTF (eval_type 300 or 302) over the
/// given argument rows, returning output rows grouped by input row.
pub(crate) fn run_python_udtf_rows(
    udtf: &RegisteredUdtf,
    arg_rows: &[Vec<serde_json::Value>],
) -> Result<Vec<Vec<serde_json::Value>>, DataFusionError> {
    Ok(run_python_udtf_rows_grouped(udtf, arg_rows, &[], &[])?
        .into_iter()
        .flatten()
        .collect())
}

/// Like [`run_python_udtf_rows`] but keeps output rows grouped by input
/// row (for lateral/table UDTF execution), and tells the worker which
/// argument positions are whole-table arguments (Arrow eval_type 302).
pub(crate) fn run_python_udtf_rows_grouped(
    udtf: &RegisteredUdtf,
    arg_rows: &[Vec<serde_json::Value>],
    table_args: &[usize],
    partitions: &[(usize, usize)],
) -> Result<Vec<Vec<Vec<serde_json::Value>>>, DataFusionError> {
    let executable =
        std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|| "python3".into());
    let mut child = worker_command(&executable)
        .arg("-c")
        .arg(PYTHON_UDTF_SCRIPT)
        .arg(&udtf.python_ver)
        .arg(udtf.eval_type.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| {
            DataFusionError::Execution(format!(
                "could not start Python UDTF worker using {executable:?}: {error}; set SPARK_RUST_PYTHON_EXECUTABLE to the matching Python interpreter"
            ))
        })?;
    {
        let mut stdin = child.stdin.take().ok_or_else(|| {
            DataFusionError::Execution("Python UDTF worker stdin unavailable".to_string())
        })?;
        for byte in &udtf.command {
            write!(stdin, "{byte:02x}").map_err(|error| {
                DataFusionError::Execution(format!(
                    "could not send Python UDTF command to worker: {error}"
                ))
            })?;
        }
        writeln!(stdin).map_err(|error| {
            DataFusionError::Execution(format!(
                "could not send Python UDTF command to worker: {error}"
            ))
        })?;
        writeln!(
            stdin,
            "{}",
            serde_json::to_string(arg_rows).map_err(|error| {
                DataFusionError::Execution(format!("encode UDTF argument rows: {error}"))
            })?
        )
        .map_err(|error| {
            DataFusionError::Execution(format!(
                "could not send Python UDTF arguments to worker: {error}"
            ))
        })?;
        writeln!(
            stdin,
            "{}",
            serde_json::json!({ "table_args": table_args, "partitions": partitions })
        )
        .map_err(|error| {
            DataFusionError::Execution(format!(
                "could not send Python UDTF meta to worker: {error}"
            ))
        })?;
    }
    let output = child.wait_with_output().map_err(|error| {
        DataFusionError::Execution(format!("Python UDTF worker failed: {error}"))
    })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(DataFusionError::Execution(python_exception(&stderr).unwrap_or_else(|| format!(
            "Python UDTF worker failed ({}): {}",
            output.status,
            stderr.trim()
        ))));
    }
    let parsed: Vec<serde_json::Value> =
        serde_json::from_slice(&output.stdout).map_err(|error| {
            DataFusionError::Execution(format!("decode Python UDTF worker output: {error}"))
        })?;
    let mut grouped: Vec<Vec<serde_json::Value>> = vec![Vec::new(); arg_rows.len()];
    for entry in parsed {
        let input_index = entry.get("input").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
        let values = entry
            .get("values")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        if input_index < grouped.len() {
            grouped[input_index].push(serde_json::Value::Array(values));
        }
    }
    Ok(grouped
        .into_iter()
        .map(|rows| {
            rows.into_iter()
                .map(|row| match row {
                    serde_json::Value::Array(values) => values,
                    other => vec![other],
                })
                .collect()
        })
        .collect())
}

const MAX_PYTHON_UDF_BATCH_BYTES: usize = 64 * 1024 * 1024;
const MAX_PYTHON_UDF_BATCH_ROWS: usize = 10_000;
const MAX_NESTED_SCHEMA_DEPTH: usize = 64;
const MAX_NESTED_CONTAINER_ITEMS: usize = 1_000_000;

/// Grouped-aggregate Pandas UDF created from Spark Connect eval_type=202.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct GroupedPandasUdf {
    name: String,
    command: Vec<u8>,
    output_type: DataType,
    python_version: String,
    input_count: usize,
    signature: Signature,
}

impl GroupedPandasUdf {
    pub(crate) fn new(
        name: String,
        command: Vec<u8>,
        output_type: DataType,
        python_version: String,
        input_count: usize,
        deterministic: bool,
    ) -> Self {
        Self {
            name,
            command,
            output_type,
            python_version,
            input_count,
            signature: Signature::new(
                TypeSignature::Any(input_count),
                if deterministic {
                    Volatility::Immutable
                } else {
                    Volatility::Volatile
                },
            ),
        }
    }
}

impl AggregateUDFImpl for GroupedPandasUdf {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.len() != self.input_count || self.input_count == 0 {
            return Err(DataFusionError::Plan(format!(
                "SQL_GROUPED_AGG_PANDAS_UDF {} expects {} input columns, got {}",
                self.name,
                self.input_count,
                argument_types.len()
            )));
        }
        if !is_arrow_batch_compatible(&self.output_type)
            || argument_types
                .iter()
                .any(|data_type| !is_arrow_batch_compatible(data_type))
        {
            return Err(DataFusionError::Plan(format!(
                "SQL_GROUPED_AGG_PANDAS_UDF {} supports primitive Arrow types, nested lists/structs, and maps with simple scalar keys only",
                self.name
            )));
        }
        if !year_month_legacy_enabled()
            && (contains_year_month_interval(&self.output_type, 0)
                || argument_types
                    .iter()
                    .any(|data_type| contains_year_month_interval(data_type, 0)))
        {
            return Err(DataFusionError::Plan(format!(
                "SQL_GROUPED_AGG_PANDAS_UDF {} with YearMonthIntervalType requires PYSPARK_YM_INTERVAL_LEGACY=1",
                self.name
            )));
        }
        Ok(self.output_type.clone())
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<Arc<Field>>> {
        Ok(vec![Arc::new(Field::new(
            format_state_name(args.name, "python_group_rows"),
            DataType::Binary,
            false,
        ))])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        self.return_type(
            &args
                .expr_fields
                .iter()
                .map(|field| field.data_type().clone())
                .collect::<Vec<_>>(),
        )?;
        Ok(Box::new(GroupedPandasAccumulator {
            name: self.name.clone(),
            command: self.command.clone(),
            python_version: self.python_version.clone(),
            output_type: self.output_type.clone(),
            argument_types: args
                .expr_fields
                .iter()
                .map(|field| field.data_type().clone())
                .collect(),
            columns: vec![Vec::new(); self.input_count],
        }))
    }
}

#[derive(Debug)]
struct GroupedPandasAccumulator {
    name: String,
    command: Vec<u8>,
    python_version: String,
    output_type: DataType,
    argument_types: Vec<DataType>,
    columns: Vec<Vec<ScalarValue>>,
}

impl GroupedPandasAccumulator {
    fn arrays(&self) -> Result<Vec<ArrayRef>> {
        self.argument_types
            .iter()
            .zip(&self.columns)
            .map(|(data_type, values)| {
                if values.is_empty() {
                    Ok(datafusion::arrow::array::new_empty_array(data_type))
                } else {
                    array_from_scalars(data_type, values.clone())
                }
            })
            .collect()
    }

    fn encoded_state(&self) -> Result<Vec<u8>> {
        let arrays = self.arrays()?;
        let fields = self
            .argument_types
            .iter()
            .enumerate()
            .map(|(index, data_type)| Field::new(format!("arg_{index}"), data_type.clone(), true))
            .collect::<Vec<_>>();
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(fields));
        let row_count = self.columns.first().map_or(0, Vec::len);
        let options = RecordBatchOptions::new().with_row_count(Some(row_count));
        let batch = RecordBatch::try_new_with_options(schema, arrays, &options)?;
        let bytes = arrow_batch_stream(&batch)?;
        if bytes.len() > MAX_PYTHON_UDF_BATCH_BYTES {
            return Err(DataFusionError::Execution(format!(
                "SQL_GROUPED_AGG_PANDAS_UDF {} aggregate state exceeds local limit of {MAX_PYTHON_UDF_BATCH_BYTES} bytes",
                self.name
            )));
        }
        Ok(bytes)
    }

    fn merge_state_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        let mut reader = StreamReader::try_new(Cursor::new(bytes), None)?;
        let expected_fields = self
            .argument_types
            .iter()
            .enumerate()
            .map(|(index, data_type)| Field::new(format!("arg_{index}"), data_type.clone(), true))
            .collect::<Vec<_>>();
        let expected_schema = datafusion::arrow::datatypes::Schema::new(expected_fields);
        if reader.schema().as_ref() != &expected_schema {
            return Err(DataFusionError::Execution(
                "SQL_GROUPED_AGG_PANDAS_UDF state schema does not match its input schema".into(),
            ));
        }
        for batch in &mut reader {
            let batch = batch?;
            if batch.num_columns() != self.columns.len() {
                return Err(DataFusionError::Execution(
                    "SQL_GROUPED_AGG_PANDAS_UDF state has an invalid column count".into(),
                ));
            }
            let current_rows = self.columns.first().map_or(0, Vec::len);
            if current_rows.saturating_add(batch.num_rows()) > MAX_PYTHON_UDF_BATCH_ROWS {
                return Err(DataFusionError::Execution(format!(
                    "SQL_GROUPED_AGG_PANDAS_UDF {} merged group exceeds local limit of {MAX_PYTHON_UDF_BATCH_ROWS} rows",
                    self.name
                )));
            }
            for row in 0..batch.num_rows() {
                for (index, values) in self.columns.iter_mut().enumerate() {
                    values.push(ScalarValue::try_from_array(batch.column(index), row)?);
                }
            }
        }
        Ok(())
    }
}

impl Accumulator for GroupedPandasAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if values.len() != self.columns.len() {
            return Err(DataFusionError::Execution(format!(
                "SQL_GROUPED_AGG_PANDAS_UDF {} expected {} input arrays, got {}",
                self.name,
                self.columns.len(),
                values.len()
            )));
        }
        let row_count = values.first().map_or(0, |array| array.len());
        if values.iter().any(|array| array.len() != row_count) {
            return Err(DataFusionError::Execution(
                "SQL_GROUPED_AGG_PANDAS_UDF received input arrays with different lengths".into(),
            ));
        }
        let current_rows = self.columns.first().map_or(0, Vec::len);
        if current_rows.saturating_add(row_count) > MAX_PYTHON_UDF_BATCH_ROWS {
            return Err(DataFusionError::Execution(format!(
                "SQL_GROUPED_AGG_PANDAS_UDF {} group exceeds local limit of {MAX_PYTHON_UDF_BATCH_ROWS} rows",
                self.name
            )));
        }
        for (index, array) in values.iter().enumerate() {
            for row in 0..row_count {
                self.columns[index].push(ScalarValue::try_from_array(array, row)?);
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let arrays = self.arrays()?;
        let output = run_grouped_pandas_aggregate(
            &self.name,
            &self.command,
            &self.python_version,
            &self.output_type,
            &arrays,
        )?;
        ScalarValue::try_from_array(&output, 0)
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self
                .columns
                .iter()
                .map(|values| values.capacity() * std::mem::size_of::<ScalarValue>())
                .sum::<usize>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Binary(Some(self.encoded_state()?))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        if states.len() != 1 {
            return Err(DataFusionError::Execution(format!(
                "SQL_GROUPED_AGG_PANDAS_UDF state requires one BINARY column, got {}",
                states.len()
            )));
        }
        let Some(state) = states.first() else {
            return Err(DataFusionError::Execution(
                "SQL_GROUPED_AGG_PANDAS_UDF state is missing".into(),
            ));
        };
        let state = state
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| {
                DataFusionError::Execution("SQL_GROUPED_AGG_PANDAS_UDF state must be BINARY".into())
            })?;
        for row in 0..state.len() {
            if !state.is_null(row) {
                self.merge_state_bytes(state.value(row))?;
            }
        }
        Ok(())
    }
}

/// Dynamic scalar UDF created from a Spark Connect `PythonUDF` expression.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct PythonUdfFunction {
    name: String,
    command: Vec<u8>,
    output_type: DataType,
    python_version: String,
    input_count: usize,
    eval_type: i32,
    signature: Signature,
    /// Names of trailing keyword arguments, comma separated ("" if none).
    kwargs: String,
}

impl PythonUdfFunction {
    pub(crate) fn new(
        name: String,
        command: Vec<u8>,
        output_type: DataType,
        python_version: String,
        input_count: usize,
        eval_type: i32,
        deterministic: bool,
    ) -> Self {
        Self {
            name,
            command,
            output_type,
            python_version,
            input_count,
            eval_type,
            kwargs: String::new(),
            signature: if input_count == usize::MAX {
                // Registered (named) UDFs: arity is only known at call time.
                Signature::variadic_any(if deterministic {
                    Volatility::Immutable
                } else {
                    Volatility::Volatile
                })
            } else {
                Signature::any(
                    input_count,
                    if deterministic {
                        Volatility::Immutable
                    } else {
                        Volatility::Volatile
                    },
                )
            },
        }
    }
}

/// Prefix of the string literal that stands for `name =>` in SQL calls to
/// registered Python UDFs; the UDF turns it back into a keyword argument.
const SQL_KWARG_MARKER: &str = "\u{1}spark_rust_kwarg:";

/// `f(id, c => 7)` → `f(id, '<marker>c', 7)` inside calls to the given
/// Python UDFs. None when nothing changes.
pub(crate) fn mark_sql_keyword_arguments(
    sql: &str,
    udf_names: &std::collections::HashSet<String>,
) -> Option<String> {
    use datafusion::sql::sqlparser::dialect::GenericDialect;
    use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
    let tokens = Tokenizer::new(&GenericDialect {}, sql).tokenize().ok()?;
    let mut calls: Vec<bool> = Vec::new();
    let mut out = String::with_capacity(sql.len());
    let mut changed = false;
    let mut previous_word: Option<String> = None;
    let mut index = 0;
    while index < tokens.len() {
        let token = &tokens[index];
        match token {
            Token::LParen => {
                calls.push(
                    previous_word
                        .as_deref()
                        .is_some_and(|name| udf_names.contains(&name.to_ascii_lowercase())),
                );
            }
            Token::RParen => {
                calls.pop();
            }
            Token::Word(word) if calls.last() == Some(&true) => {
                let next = tokens[index + 1..]
                    .iter()
                    .position(|t| !matches!(t, Token::Whitespace(_)))
                    .map(|offset| index + 1 + offset);
                if let Some(arrow) = next.filter(|&at| tokens[at] == Token::RArrow) {
                    out.push_str(&format!("'{SQL_KWARG_MARKER}{}', ", word.value));
                    changed = true;
                    index = arrow + 1;
                    previous_word = None;
                    continue;
                }
            }
            _ => {}
        }
        if !matches!(token, Token::Whitespace(_)) {
            previous_word = match token {
                Token::Word(word) => Some(word.value.clone()),
                _ => None,
            };
        }
        out.push_str(&token.to_string());
        index += 1;
    }
    changed.then_some(out)
}

impl PythonUdfFunction {
    pub(crate) fn with_kwargs(mut self, names: &[String]) -> Self {
        self.kwargs = names.join(",");
        self
    }
}

impl ScalarUDFImpl for PythonUdfFunction {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if self.input_count != usize::MAX && argument_types.len() != self.input_count {
            return Err(DataFusionError::Plan(format!(
                "Python UDF {} expects {} arguments, got {}",
                self.name,
                self.input_count,
                argument_types.len()
            )));
        }
        if !year_month_legacy_enabled() && contains_year_month_interval(&self.output_type, 0) {
            return Err(DataFusionError::Plan(format!(
                "Python UDF {} output type {} contains YearMonthIntervalType, which requires PYSPARK_YM_INTERVAL_LEGACY=1",
                self.name, self.output_type
            )));
        }
        if !year_month_legacy_enabled()
            && argument_types
                .iter()
                .any(|data_type| contains_year_month_interval(data_type, 0))
        {
            return Err(DataFusionError::Plan(format!(
                "Python UDF {} has a YearMonthIntervalType input, which requires PYSPARK_YM_INTERVAL_LEGACY=1",
                self.name
            )));
        }
        if self.eval_type == 100 && !is_json_compatible(&self.output_type) {
            return Err(DataFusionError::Plan(format!(
                "Python UDF {} output type {} is outside the current local worker subset",
                self.name, self.output_type
            )));
        }
        if self.eval_type == 100
            && argument_types
                .iter()
                .any(|data_type| !is_json_compatible(data_type))
        {
            return Err(DataFusionError::Plan(format!(
                "Python UDF {} accepts only primitive and nested array, struct, or map inputs in the current local worker",
                self.name
            )));
        }
        if self.eval_type == 101 || self.eval_type == 200 || self.eval_type == 250 {
            if self.eval_type == 200 && self.input_count == 0 {
                return Err(DataFusionError::Plan(format!(
                    "SQL_SCALAR_PANDAS_UDF {} requires at least one input column",
                    self.name
                )));
            }
            if !is_arrow_batch_compatible(&self.output_type)
                || argument_types
                    .iter()
                    .any(|data_type| !is_arrow_batch_compatible(data_type))
            {
                return Err(DataFusionError::Plan(format!(
                    "Python Arrow/Pandas UDF {} supports primitive Arrow types, nested lists/structs, and maps with simple scalar keys only",
                    self.name
                )));
            }
        }
        Ok(self.output_type.clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        self.return_type(&types)?;
        Ok(Arc::new(Field::new(
            self.name(),
            self.output_type.clone(),
            true,
        )))
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        // SQL `name => value`: a marker literal precedes each named value.
        let mut kwargs = self.kwargs.clone();
        let marker_at = |value: &ColumnarValue| match value {
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(text))) => {
                text.strip_prefix(SQL_KWARG_MARKER).map(str::to_owned)
            }
            _ => None,
        };
        if args.args.iter().any(|value| marker_at(value).is_some()) {
            let mut names = Vec::new();
            let mut kept = Vec::with_capacity(args.args.len());
            for value in args.args.drain(..) {
                match marker_at(&value) {
                    Some(name) => names.push(name),
                    None => kept.push(value),
                }
            }
            args.args = kept;
            kwargs = names.join(",");
        }
        let input_types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        self.return_type(&input_types)?;
        let scalar_result = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let row_count = if scalar_result {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let arrays = args
            .args
            .iter()
            .map(|value| value.clone().into_array(row_count))
            .collect::<Result<Vec<_>>>()?;

        let arrow_native = self.eval_type == 101 || self.eval_type == 200 || self.eval_type == 250;
        let arrow_eligible = is_arrow_batch_compatible(&self.output_type)
            && arrays
                .iter()
                .all(|array| is_arrow_batch_compatible(array.data_type()));
        if arrow_native || (self.eval_type == 100 && arrow_eligible) {
            if !arrow_eligible {
                return Err(DataFusionError::Execution(format!(
                    "Python Arrow/Pandas UDF {} supports primitive Arrow types, nested lists/structs, and maps with simple scalar keys only",
                    self.name
                )));
            }
            match run_arrow_python_batches(
                &self.name,
                &self.command,
                &self.python_version,
                &kwargs,
                self.eval_type,
                &self.output_type,
                &arrays,
                row_count,
            ) {
                Ok(output) => {
                    if scalar_result {
                        return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                            &output, 0,
                        )?));
                    }
                    return Ok(ColumnarValue::Array(output));
                }
                Err(err)
                    if self.eval_type == 100
                        && err.to_string().contains("PyArrow is required") =>
                {
                    // Fall back to the JSON worker when PyArrow is unavailable.
                }
                Err(err) => return Err(err),
            }
        }

        let mut rows = Vec::with_capacity(row_count);
        for row in 0..row_count {
            let values = arrays
                .iter()
                .map(|array| scalar_to_json(ScalarValue::try_from_array(array, row)?))
                .collect::<Result<Vec<_>>>()?;
            rows.push(Value::Array(values));
        }
        let output = run_python_worker(
            &self.name,
            &self.command,
            &self.python_version,
            &kwargs,
            &Value::Array(rows),
        )?;
        let values = output.as_array().ok_or_else(|| {
            DataFusionError::Execution(format!(
                "Python UDF {} worker returned a non-array result",
                self.name
            ))
        })?;
        if values.len() != row_count {
            return Err(DataFusionError::Execution(format!(
                "Python UDF {} returned {} rows for {} inputs",
                self.name,
                values.len(),
                row_count
            )));
        }
        let array = json_to_array(&self.output_type, values)?;
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

fn is_json_compatible(data_type: &DataType) -> bool {
    is_json_compatible_at(data_type, 0)
}

fn is_arrow_batch_compatible(data_type: &DataType) -> bool {
    is_arrow_batch_compatible_at(data_type, 0)
}

fn is_arrow_batch_compatible_at(data_type: &DataType, depth: usize) -> bool {
    if depth > MAX_NESTED_SCHEMA_DEPTH {
        return false;
    }
    match data_type {
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            is_arrow_batch_compatible_at(field.data_type(), depth + 1)
        }
        DataType::Struct(fields) => fields
            .iter()
            .all(|field| is_arrow_batch_compatible_at(field.data_type(), depth + 1)),
        DataType::Map(field, _) => match field.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => {
                is_arrow_simple_map_key(fields[0].data_type())
                    && is_arrow_batch_compatible_at(fields[1].data_type(), depth + 1)
            }
            _ => false,
        },
        _ => {
            matches!(
                data_type,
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
                    | DataType::Date32
                    | DataType::Binary
                    | DataType::LargeBinary
                    | DataType::FixedSizeBinary(_)
                    | DataType::Utf8
                    | DataType::LargeUtf8
            ) || matches!(data_type, DataType::Timestamp(_, timezone)
        if supported_timestamp_timezone(timezone.as_deref()))
        }
    }
}

fn is_arrow_simple_map_key(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Decimal128(_, _)
            | DataType::Date32
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::FixedSizeBinary(_)
            | DataType::Utf8
            | DataType::LargeUtf8
    ) || matches!(
        data_type,
        DataType::Timestamp(_, timezone) if supported_timestamp_timezone(timezone.as_deref())
    )
}

fn run_arrow_python_batches(
    name: &str,
    cloudpickled_command: &[u8],
    python_version: &str,
    kwargs: &str,
    eval_type: i32,
    output_type: &DataType,
    input_arrays: &[ArrayRef],
    row_count: usize,
) -> Result<ArrayRef> {
    let eval_name = if eval_type == 200 {
        "SQL_SCALAR_PANDAS_UDF"
    } else {
        "SQL_ARROW_BATCHED_UDF"
    };
    let output_schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![Field::new(
        name,
        output_type.clone(),
        true,
    )]));
    let output_schema_ipc = arrow_schema_stream(output_schema.as_ref())?;
    let mut output_arrays = Vec::new();
    let mut offset = 0;

    while offset < row_count {
        let chunk_rows = (row_count - offset).min(MAX_PYTHON_UDF_BATCH_ROWS);
        let fields = input_arrays
            .iter()
            .enumerate()
            .map(|(index, array)| {
                Field::new(format!("arg_{index}"), array.data_type().clone(), true)
            })
            .collect::<Vec<_>>();
        let input_schema = Arc::new(datafusion::arrow::datatypes::Schema::new(fields));
        let columns = input_arrays
            .iter()
            .map(|array| array.slice(offset, chunk_rows))
            .collect::<Vec<_>>();
        let batch_options = RecordBatchOptions::new().with_row_count(Some(chunk_rows));
        let input_batch =
            RecordBatch::try_new_with_options(Arc::clone(&input_schema), columns, &batch_options)?;
        let input_ipc = arrow_batch_stream(&input_batch)?;
        if input_ipc.len() > MAX_PYTHON_UDF_BATCH_BYTES {
            return Err(DataFusionError::Execution(format!(
                "{eval_name} {name} Arrow input batch is {} bytes; local limit is {MAX_PYTHON_UDF_BATCH_BYTES}",
                input_ipc.len()
            )));
        }
        let output_ipc = run_arrow_python_worker(
            name,
            cloudpickled_command,
            python_version,
            kwargs,
            eval_type,
            &input_ipc,
            &output_schema_ipc,
        )?;
        let mut reader = StreamReader::try_new(Cursor::new(output_ipc), None)?;
        if reader.schema().as_ref() != output_schema.as_ref() {
            return Err(DataFusionError::Execution(format!(
                "{eval_name} {name} returned an Arrow schema that does not match the declared output type {output_type}"
            )));
        }
        let output_batch = reader.next().transpose()?.ok_or_else(|| {
            DataFusionError::Execution(format!("{eval_name} {name} returned no Arrow output batch"))
        })?;
        if output_batch.num_rows() != chunk_rows || output_batch.num_columns() != 1 {
            return Err(DataFusionError::Execution(format!(
                "{eval_name} {name} returned {} rows and {} columns for a batch of {chunk_rows} rows",
                output_batch.num_rows(),
                output_batch.num_columns()
            )));
        }
        if !reader.schema().field(0).is_nullable() && output_batch.column(0).null_count() > 0 {
            return Err(DataFusionError::Execution(format!(
                "{eval_name} {name} returned NULL for non-nullable output field {:?}",
                reader.schema().field(0).name()
            )));
        }
        if let Some(extra) = reader.next() {
            extra?;
            return Err(DataFusionError::Execution(format!(
                "{eval_name} {name} returned more than one Arrow batch for one input batch"
            )));
        }
        output_arrays.push(output_batch.column(0).clone());
        offset += chunk_rows;
    }

    if output_arrays.is_empty() {
        return Ok(datafusion::arrow::array::new_empty_array(output_type));
    }
    let array_refs = output_arrays
        .iter()
        .map(|array| array.as_ref())
        .collect::<Vec<_>>();
    datafusion::arrow::compute::concat(&array_refs).map_err(Into::into)
}

fn run_grouped_pandas_aggregate(
    name: &str,
    cloudpickled_command: &[u8],
    python_version: &str,
    output_type: &DataType,
    input_arrays: &[ArrayRef],
) -> Result<ArrayRef> {
    let fields = input_arrays
        .iter()
        .enumerate()
        .map(|(index, array)| Field::new(format!("arg_{index}"), array.data_type().clone(), true))
        .collect::<Vec<_>>();
    let input_schema = Arc::new(datafusion::arrow::datatypes::Schema::new(fields));
    let row_count = input_arrays.first().map_or(0, |array| array.len());
    if row_count > MAX_PYTHON_UDF_BATCH_ROWS {
        return Err(DataFusionError::Execution(format!(
            "SQL_GROUPED_AGG_PANDAS_UDF {name} group has {row_count} rows; local limit is {MAX_PYTHON_UDF_BATCH_ROWS}"
        )));
    }
    if input_arrays.iter().any(|array| array.len() != row_count) {
        return Err(DataFusionError::Execution(
            "SQL_GROUPED_AGG_PANDAS_UDF received input arrays with different lengths".into(),
        ));
    }
    let options = RecordBatchOptions::new().with_row_count(Some(row_count));
    let input_batch =
        RecordBatch::try_new_with_options(input_schema, input_arrays.to_vec(), &options)?;
    let input_ipc = arrow_batch_stream(&input_batch)?;
    if input_ipc.len() > MAX_PYTHON_UDF_BATCH_BYTES {
        return Err(DataFusionError::Execution(format!(
            "SQL_GROUPED_AGG_PANDAS_UDF {name} input group is {} bytes; local limit is {MAX_PYTHON_UDF_BATCH_BYTES}",
            input_ipc.len()
        )));
    }
    let output_schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![Field::new(
        name,
        output_type.clone(),
        true,
    )]));
    let output_schema_ipc = arrow_schema_stream(output_schema.as_ref())?;
    let output_ipc = run_arrow_python_worker(
        name,
        cloudpickled_command,
        python_version,
        "",
        202,
        &input_ipc,
        &output_schema_ipc,
    )?;
    let mut reader = StreamReader::try_new(Cursor::new(output_ipc), None)?;
    if reader.schema().as_ref() != output_schema.as_ref() {
        return Err(DataFusionError::Execution(format!(
            "SQL_GROUPED_AGG_PANDAS_UDF {name} returned an Arrow schema that does not match declared output type {output_type}"
        )));
    }
    let batch = reader.next().transpose()?.ok_or_else(|| {
        DataFusionError::Execution(format!(
            "SQL_GROUPED_AGG_PANDAS_UDF {name} returned no Arrow output row"
        ))
    })?;
    if batch.num_columns() != 1 || batch.num_rows() != 1 {
        return Err(DataFusionError::Execution(format!(
            "SQL_GROUPED_AGG_PANDAS_UDF {name} must return exactly one scalar, got {} rows and {} columns",
            batch.num_rows(),
            batch.num_columns()
        )));
    }
    if let Some(extra) = reader.next() {
        extra?;
        return Err(DataFusionError::Execution(format!(
            "SQL_GROUPED_AGG_PANDAS_UDF {name} returned more than one Arrow batch"
        )));
    }
    Ok(batch.column(0).clone())
}

fn arrow_batch_stream(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut bytes, batch.schema().as_ref())?;
        writer.write(batch)?;
        writer.finish()?;
    }
    Ok(bytes)
}

fn arrow_schema_stream(schema: &datafusion::arrow::datatypes::Schema) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut bytes, schema)?;
        writer.finish()?;
    }
    Ok(bytes)
}

fn run_arrow_python_worker(
    name: &str,
    cloudpickled_command: &[u8],
    python_version: &str,
    kwargs: &str,
    eval_type: i32,
    input_ipc: &[u8],
    output_schema_ipc: &[u8],
) -> Result<Vec<u8>> {
    let eval_name = match eval_type {
        200 => "SQL_SCALAR_PANDAS_UDF",
        202 => "SQL_GROUPED_AGG_PANDAS_UDF",
        _ => "SQL_ARROW_BATCHED_UDF",
    };
    fn write_frame(stdin: &mut impl Write, bytes: &[u8], name: &str) -> Result<()> {
        let length = u64::try_from(bytes.len()).map_err(|_| {
            DataFusionError::Execution(format!("Python UDF {name} Arrow frame is too large"))
        })?;
        stdin.write_all(&length.to_be_bytes()).map_err(|error| {
            DataFusionError::Execution(format!(
                "could not send Arrow frame for Python UDF {name}: {error}"
            ))
        })?;
        stdin.write_all(bytes).map_err(|error| {
            DataFusionError::Execution(format!(
                "could not send Arrow frame for Python UDF {name}: {error}"
            ))
        })
    }

    if cloudpickled_command.len() > MAX_PYTHON_UDF_BATCH_BYTES
        || input_ipc.len() > MAX_PYTHON_UDF_BATCH_BYTES
        || output_schema_ipc.len() > MAX_PYTHON_UDF_BATCH_BYTES
    {
        return Err(DataFusionError::Execution(format!(
            "{eval_name} {name} command or Arrow IPC frame exceeds local limit of {MAX_PYTHON_UDF_BATCH_BYTES} bytes"
        )));
    }
    // The script's stdin for one batch: command hex line, then the frames.
    let mut request = Vec::with_capacity(cloudpickled_command.len() * 2 + input_ipc.len() + 64);
    for byte in cloudpickled_command {
        write!(request, "{byte:02x}").map_err(|error| DataFusionError::Execution(error.to_string()))?;
    }
    request.push(b'\n');
    write_frame(&mut request, input_ipc, name)?;
    write_frame(&mut request, output_schema_ipc, name)?;
    let key = format!(
        "{python_version}|{eval_type}|{kwargs}|{:x}",
        {
            use std::hash::{Hash, Hasher};
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            cloudpickled_command.hash(&mut hasher);
            hasher.finish()
        }
    );
    let mut worker = match ARROW_WORKERS.lock().ok().and_then(|mut pool| pool.get_mut(&key)?.pop()) {
        Some(worker) => worker,
        None => ArrowWorker::spawn(python_version, eval_type, kwargs).map_err(|error| {
            DataFusionError::Execution(format!(
                "could not start Python worker for {eval_name} {name}; ensure pandas and PyArrow are installed for eval type 200 and set SPARK_RUST_PYTHON_EXECUTABLE to the matching interpreter: {error}"
            ))
        })?,
    };
    let (ok, payload) = worker.call(&request).map_err(|error| {
        DataFusionError::Execution(format!("{eval_name} {name} worker failed: {error}"))
    })?;
    if !ok {
        // The worker survives a Python exception; keep it for the next batch.
        release_arrow_worker(key, worker);
        let stderr = String::from_utf8_lossy(&payload);
        return Err(DataFusionError::Execution(python_exception(&stderr).unwrap_or_else(|| format!(
            "{eval_name} {name} worker failed (exit status: 1): {}",
            stderr.trim()
        ))));
    }
    release_arrow_worker(key, worker);
    if payload.len() > MAX_PYTHON_UDF_BATCH_BYTES {
        return Err(DataFusionError::Execution(format!(
            "{eval_name} {name} output batch exceeds local limit of {MAX_PYTHON_UDF_BATCH_BYTES} bytes"
        )));
    }
    Ok(payload)
}

/// Runs `PYTHON_ARROW_UDF_SCRIPT` once per request inside one long-lived
/// interpreter, so a UDF pays Python start-up and imports once instead of
/// once per batch. Frames: request `u64 len + bytes` (the script's stdin);
/// reply `u8 ok + u64 len + bytes` (its stdout, or the error text).
const PYTHON_ARROW_UDF_SERVER: &str = r#"
import io, os, struct, sys, traceback
script = os.environ["SPARK_RUST_UDF_SCRIPT"]
code = compile(script, "<spark-rust-arrow-udf>", "exec")
out = os.fdopen(os.dup(1), "wb")
inp = sys.stdin.buffer
argv = list(sys.argv)
func_cache = {}
while True:
    header = inp.read(8)
    if len(header) != 8:
        break
    request = inp.read(struct.unpack(">Q", header)[0])
    captured = io.BytesIO()
    sys.stdin = io.TextIOWrapper(io.BytesIO(request))
    sys.stdout = io.TextIOWrapper(captured, write_through=True)
    sys.__stdout__ = sys.stdout
    sys.argv = list(argv)
    try:
        exec(code, {"__name__": "__main__", "_SPARK_RUST_SERVER": True, "_SPARK_RUST_FUNC_CACHE": func_cache})
        sys.stdout.flush()
        status, payload = 1, captured.getvalue()
    except BaseException:
        status, payload = 0, traceback.format_exc().encode()
    finally:
        sys.stdout = sys.__stderr__
    out.write(bytes([status]) + struct.pack(">Q", len(payload)) + payload)
    out.flush()
"#;

struct ArrowWorker {
    child: std::process::Child,
    stdin: std::process::ChildStdin,
    stdout: std::process::ChildStdout,
}

impl ArrowWorker {
    fn spawn(python_version: &str, eval_type: i32, kwargs: &str) -> std::io::Result<Self> {
        let executable =
            std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|| "python3".into());
        let mut child = worker_command(&executable)
            .arg("-c")
            .arg(PYTHON_ARROW_UDF_SERVER)
            .arg(python_version)
            .arg(MAX_PYTHON_UDF_BATCH_BYTES.to_string())
            .arg(eval_type.to_string())
            .env("SPARK_RUST_UDF_KWARGS", kwargs)
            .env("SPARK_RUST_UDF_SCRIPT", PYTHON_ARROW_UDF_SCRIPT)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let stdin = child.stdin.take().ok_or_else(|| std::io::Error::other("no stdin"))?;
        let stdout = child.stdout.take().ok_or_else(|| std::io::Error::other("no stdout"))?;
        Ok(Self { child, stdin, stdout })
    }

    fn call(&mut self, request: &[u8]) -> std::io::Result<(bool, Vec<u8>)> {
        use std::io::Read;
        self.stdin.write_all(&(request.len() as u64).to_be_bytes())?;
        self.stdin.write_all(request)?;
        self.stdin.flush()?;
        let mut header = [0_u8; 9];
        self.stdout.read_exact(&mut header)?;
        let length = u64::from_be_bytes(header[1..].try_into().expect("8 bytes")) as usize;
        if length > MAX_PYTHON_UDF_BATCH_BYTES.max(1 << 20) * 2 {
            return Err(std::io::Error::other("Python worker reply exceeds local limit"));
        }
        let mut payload = vec![0_u8; length];
        self.stdout.read_exact(&mut payload)?;
        Ok((header[0] == 1, payload))
    }
}

impl Drop for ArrowWorker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Idle workers by UDF (command hash, Python version, eval type, kwargs).
static ARROW_WORKERS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, Vec<ArrowWorker>>>,
> = std::sync::LazyLock::new(Default::default);

fn release_arrow_worker(key: String, worker: ArrowWorker) {
    let Ok(mut pool) = ARROW_WORKERS.lock() else { return };
    // ponytail: whole-pool reset past 32 UDFs; LRU if many UDFs stay hot.
    if !pool.contains_key(&key) && pool.len() >= 32 {
        pool.clear();
    }
    let idle = pool.entry(key).or_default();
    if idle.len() < std::thread::available_parallelism().map_or(4, |n| n.get()) {
        idle.push(worker);
    }
}

fn contains_year_month_interval(data_type: &DataType, depth: usize) -> bool {
    if depth > MAX_NESTED_SCHEMA_DEPTH {
        return false;
    }
    match data_type {
        DataType::Interval(IntervalUnit::YearMonth) => true,
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            contains_year_month_interval(field.data_type(), depth + 1)
        }
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| contains_year_month_interval(field.data_type(), depth + 1)),
        DataType::Map(field, _) => match field.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => {
                contains_year_month_interval(fields[0].data_type(), depth + 1)
                    || contains_year_month_interval(fields[1].data_type(), depth + 1)
            }
            _ => false,
        },
        _ => false,
    }
}

fn is_json_compatible_at(data_type: &DataType, depth: usize) -> bool {
    if depth > MAX_NESTED_SCHEMA_DEPTH {
        return false;
    }
    match data_type {
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            is_json_compatible_at(field.data_type(), depth + 1)
        }
        DataType::Struct(fields) => fields
            .iter()
            .all(|field| is_json_compatible_at(field.data_type(), depth + 1)),
        DataType::Map(field, _) => match field.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => {
                is_simple_map_key(fields[0].data_type())
                    && is_json_compatible_at(fields[1].data_type(), depth + 1)
            }
            _ => false,
        },
        DataType::Timestamp(_, timezone) => supported_timestamp_timezone(timezone.as_deref()),
        DataType::Time32(unit) => matches!(unit, TimeUnit::Second | TimeUnit::Millisecond),
        DataType::Time64(unit) => matches!(unit, TimeUnit::Microsecond | TimeUnit::Nanosecond),
        DataType::Interval(IntervalUnit::YearMonth) => year_month_legacy_enabled(),
        DataType::Interval(IntervalUnit::DayTime) => true,
        _ => matches!(
            data_type,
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
                | DataType::Date32
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
                | DataType::FixedSizeBinary(_)
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
        ),
    }
}

fn is_simple_map_key(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date32
            | DataType::Interval(IntervalUnit::DayTime)
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
    ) || matches!(data_type,
        DataType::Timestamp(_, timezone) if supported_timestamp_timezone(timezone.as_deref()))
        || matches!(
            data_type,
            DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
        )
        || matches!(
            data_type,
            DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond)
        )
        || matches!(data_type, DataType::Interval(IntervalUnit::DayTime))
        || matches!(data_type, DataType::Interval(IntervalUnit::YearMonth) if year_month_legacy_enabled())
}

fn supported_timestamp_timezone(timezone: Option<&str>) -> bool {
    timezone.is_none_or(|zone| matches!(zone, "UTC" | "+00:00" | "Etc/UTC"))
}

fn scalar_to_json(value: ScalarValue) -> Result<Value> {
    Ok(match value {
        ScalarValue::Null => Value::Null,
        ScalarValue::Boolean(value) => value.map_or(Value::Null, Value::Bool),
        ScalarValue::Int8(value) => value.map_or(Value::Null, |v| Value::Number(v.into())),
        ScalarValue::Int16(value) => value.map_or(Value::Null, |v| Value::Number(v.into())),
        ScalarValue::Int32(value) => value.map_or(Value::Null, |v| Value::Number(v.into())),
        ScalarValue::Int64(value) => value.map_or(Value::Null, |v| Value::Number(v.into())),
        ScalarValue::UInt8(value) => value.map_or(Value::Null, |v| Value::Number(v.into())),
        ScalarValue::UInt16(value) => value.map_or(Value::Null, |v| Value::Number(v.into())),
        ScalarValue::UInt32(value) => value.map_or(Value::Null, |v| Value::Number(v.into())),
        ScalarValue::UInt64(value) => value.map_or(Value::Null, |v| Value::Number(v.into())),
        ScalarValue::Float32(value) => value.map_or(Value::Null, |v| float_to_json(v as f64)),
        ScalarValue::Float64(value) => value.map_or(Value::Null, float_to_json),
        ScalarValue::Utf8(value) | ScalarValue::LargeUtf8(value) => {
            value.map_or(Value::Null, Value::String)
        }
        ScalarValue::Utf8View(value) => value.map_or(Value::Null, Value::String),
        ScalarValue::Decimal128(value, _, scale) => value.map_or(Value::Null, |unscaled| {
            let scale = scale.max(0) as u32;
            let negative = unscaled < 0;
            let digits = unscaled.unsigned_abs().to_string();
            let formatted = if scale == 0 {
                digits
            } else if digits.len() <= scale as usize {
                format!("0.{}{}", "0".repeat(scale as usize - digits.len()), digits)
            } else {
                let split = digits.len() - scale as usize;
                format!("{}.{}", &digits[..split], &digits[split..])
            };
            let formatted = if negative {
                format!("-{formatted}")
            } else {
                formatted
            };
            marked_decimal(&formatted)
        }),
        ScalarValue::Date32(value) => match value {
            Some(days) => marked_date(civil_from_days(days)?),
            None => Value::Null,
        },
        ScalarValue::IntervalYearMonth(value) => {
            value.map_or(Value::Null, marked_year_month_interval)
        }
        ScalarValue::IntervalDayTime(value) => match value {
            Some(interval) => {
                let millis = i64::from(interval.days)
                    .checked_mul(86_400_000)
                    .and_then(|days| days.checked_add(i64::from(interval.milliseconds)))
                    .ok_or_else(|| {
                        DataFusionError::Execution("DayTime interval overflow".into())
                    })?;
                let micros = millis.checked_mul(1_000).ok_or_else(|| {
                    DataFusionError::Execution(
                        "DayTime interval exceeds Spark microsecond range".into(),
                    )
                })?;
                marked_day_time_interval(micros)
            }
            None => Value::Null,
        },
        ScalarValue::Time32Second(value) => {
            time_scalar_to_json(value.map(i64::from), TimeUnit::Second)?
        }
        ScalarValue::Time32Millisecond(value) => {
            time_scalar_to_json(value.map(i64::from), TimeUnit::Millisecond)?
        }
        ScalarValue::Time64Microsecond(value) => time_scalar_to_json(value, TimeUnit::Microsecond)?,
        ScalarValue::Time64Nanosecond(value) => time_scalar_to_json(value, TimeUnit::Nanosecond)?,
        ScalarValue::TimestampSecond(value, timezone) => {
            timestamp_scalar_to_json(value, TimeUnit::Second, timezone.as_deref())?
        }
        ScalarValue::TimestampMillisecond(value, timezone) => {
            timestamp_scalar_to_json(value, TimeUnit::Millisecond, timezone.as_deref())?
        }
        ScalarValue::TimestampMicrosecond(value, timezone) => {
            timestamp_scalar_to_json(value, TimeUnit::Microsecond, timezone.as_deref())?
        }
        ScalarValue::TimestampNanosecond(value, timezone) => {
            timestamp_scalar_to_json(value, TimeUnit::Nanosecond, timezone.as_deref())?
        }
        ScalarValue::Binary(value)
        | ScalarValue::BinaryView(value)
        | ScalarValue::LargeBinary(value)
        | ScalarValue::FixedSizeBinary(_, value) => match value {
            None => Value::Null,
            Some(bytes) => {
                check_binary_value_size(bytes.len())?;
                marked_binary(&bytes)
            }
        },
        ScalarValue::List(array) => list_scalar_to_json(array.as_ref(), 0)?,
        ScalarValue::LargeList(array) => list_scalar_to_json(array.as_ref(), 0)?,
        ScalarValue::FixedSizeList(array) => list_scalar_to_json(array.as_ref(), 0)?,
        ScalarValue::Struct(array) => {
            if array.is_null(0) {
                Value::Null
            } else {
                check_nested_container_size(array.fields().len())?;
                let mut fields = serde_json::Map::new();
                for (index, field) in array.fields().iter().enumerate() {
                    let value = ScalarValue::try_from_array(array.column(index), 0)?;
                    fields.insert(field.name().clone(), scalar_to_json(value)?);
                }
                let mut tagged = serde_json::Map::new();
                tagged.insert("__spark_struct__".into(), Value::Object(fields));
                Value::Object(tagged)
            }
        }
        ScalarValue::Map(array) => {
            if array.is_null(0) {
                Value::Null
            } else {
                let entries = array.value(0);
                check_nested_container_size(entries.len())?;
                let keys = entries.column(0);
                let values = entries.column(1);
                let mut pairs = Vec::with_capacity(entries.len());
                for row in 0..entries.len() {
                    pairs.push(Value::Array(vec![
                        scalar_to_json(ScalarValue::try_from_array(keys, row)?)?,
                        scalar_to_json(ScalarValue::try_from_array(values, row)?)?,
                    ]));
                }
                let mut tagged = serde_json::Map::new();
                tagged.insert("__spark_map__".into(), Value::Array(pairs));
                Value::Object(tagged)
            }
        }
        other => {
            return Err(DataFusionError::Execution(format!(
                "Python UDF input value {other:?} is outside the local worker subset"
            )));
        }
    })
}

fn list_scalar_to_json(array: &dyn Array, row: usize) -> Result<Value> {
    if array.is_null(row) {
        return Ok(Value::Null);
    }
    let values: ArrayRef = match array.data_type() {
        DataType::List(_) => array
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| DataFusionError::Internal("invalid List scalar".into()))?
            .value(row),
        DataType::LargeList(_) => array
            .as_any()
            .downcast_ref::<LargeListArray>()
            .ok_or_else(|| DataFusionError::Internal("invalid LargeList scalar".into()))?
            .value(row),
        DataType::FixedSizeList(_, _) => array
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .ok_or_else(|| DataFusionError::Internal("invalid FixedSizeList scalar".into()))?
            .value(row),
        other => {
            return Err(DataFusionError::Internal(format!(
                "expected a list scalar, got {other}"
            )));
        }
    };
    check_nested_container_size(values.len())?;
    let mut output = Vec::with_capacity(values.len());
    for index in 0..values.len() {
        output.push(scalar_to_json(ScalarValue::try_from_array(
            &values, index,
        )?)?);
    }
    Ok(Value::Array(output))
}

fn float_to_json(value: f64) -> Value {
    if value.is_nan() {
        marked_float("nan")
    } else if value == f64::INFINITY {
        marked_float("inf")
    } else if value == f64::NEG_INFINITY {
        marked_float("-inf")
    } else {
        Value::Number(Number::from_f64(value).expect("finite f64 is a JSON number"))
    }
}

fn marked_float(kind: &str) -> Value {
    let mut object = serde_json::Map::new();
    object.insert(
        String::from("__spark_float__"),
        Value::String(kind.to_owned()),
    );
    Value::Object(object)
}

fn marked_decimal(value: &str) -> Value {
    let mut object = serde_json::Map::new();
    object.insert(
        String::from("__spark_decimal__"),
        Value::String(value.to_owned()),
    );
    Value::Object(object)
}

fn marked_day_time_interval(micros: i64) -> Value {
    Value::Object(serde_json::Map::from_iter([(
        "__spark_day_time_interval__".to_owned(),
        Value::Number(micros.into()),
    )]))
}

fn marked_year_month_interval(months: i32) -> Value {
    Value::Object(serde_json::Map::from_iter([(
        "__spark_year_month_interval__".to_owned(),
        Value::Number(months.into()),
    )]))
}

fn year_month_legacy_enabled() -> bool {
    std::env::var_os("PYSPARK_YM_INTERVAL_LEGACY").is_some_and(|value| value.to_str() == Some("1"))
}

fn marked_binary(bytes: &[u8]) -> Value {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut hex = String::with_capacity(bytes.len().saturating_mul(2));
    for &byte in bytes {
        hex.push(HEX[(byte >> 4) as usize] as char);
        hex.push(HEX[(byte & 0x0f) as usize] as char);
    }
    let mut object = serde_json::Map::new();
    object.insert("__spark_binary__".into(), Value::String(hex));
    Value::Object(object)
}

fn marked_date(iso_date: String) -> Value {
    let mut object = serde_json::Map::new();
    object.insert("__spark_date__".into(), Value::String(iso_date));
    Value::Object(object)
}

fn timestamp_scalar_to_json(
    value: Option<i64>,
    unit: TimeUnit,
    timezone: Option<&str>,
) -> Result<Value> {
    let Some(value) = value else {
        return Ok(Value::Null);
    };
    if !supported_timestamp_timezone(timezone) {
        return Err(DataFusionError::Plan(format!(
            "Python UDF supports timestamp timezone UTC only, got {timezone:?}"
        )));
    }
    let micros = match unit {
        TimeUnit::Second => value.checked_mul(1_000_000),
        TimeUnit::Millisecond => value.checked_mul(1_000),
        TimeUnit::Microsecond => Some(value),
        TimeUnit::Nanosecond if value % 1_000 == 0 => Some(value / 1_000),
        TimeUnit::Nanosecond => None,
    }
    .ok_or_else(|| {
        DataFusionError::Execution(
            "Python UDF timestamp is out of range or has sub-microsecond precision".into(),
        )
    })?;
    Ok(marked_timestamp(timestamp_micros_to_iso(micros)?))
}

fn marked_timestamp(iso_timestamp: String) -> Value {
    let mut object = serde_json::Map::new();
    object.insert("__spark_timestamp__".into(), Value::String(iso_timestamp));
    Value::Object(object)
}

fn time_scalar_to_json(value: Option<i64>, unit: TimeUnit) -> Result<Value> {
    let Some(value) = value else {
        return Ok(Value::Null);
    };
    let micros = match unit {
        TimeUnit::Second => value.checked_mul(1_000_000),
        TimeUnit::Millisecond => value.checked_mul(1_000),
        TimeUnit::Microsecond => Some(value),
        TimeUnit::Nanosecond if value % 1_000 == 0 => Some(value / 1_000),
        TimeUnit::Nanosecond => None,
    }
    .filter(|micros| (0..86_400_000_000).contains(micros))
    .ok_or_else(|| {
        DataFusionError::Execution(
            "Python UDF time is outside one day or has sub-microsecond precision".into(),
        )
    })?;
    let hour = micros / 3_600_000_000;
    let minute = (micros / 60_000_000) % 60;
    let second = (micros / 1_000_000) % 60;
    let subsecond = micros % 1_000_000;
    let mut object = serde_json::Map::new();
    object.insert(
        "__spark_time__".into(),
        Value::String(format!("{hour:02}:{minute:02}:{second:02}.{subsecond:06}")),
    );
    Ok(Value::Object(object))
}

fn timestamp_micros_to_iso(micros: i64) -> Result<String> {
    let days = micros.div_euclid(86_400_000_000);
    let within_day = micros.rem_euclid(86_400_000_000);
    let days = i32::try_from(days).map_err(|_| {
        DataFusionError::Execution("Python UDF timestamp is outside Date32 range".into())
    })?;
    let date = civil_from_days(days)?;
    let hour = within_day / 3_600_000_000;
    let minute = (within_day / 60_000_000) % 60;
    let second = (within_day / 1_000_000) % 60;
    let subsecond = within_day % 1_000_000;
    Ok(format!(
        "{date}T{hour:02}:{minute:02}:{second:02}.{subsecond:06}"
    ))
}

fn civil_from_days(days_since_epoch: i32) -> Result<String> {
    let z = i64::from(days_since_epoch) + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_part = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_part + 2) / 5 + 1;
    let month = month_part + if month_part < 10 { 3 } else { -9 };
    if month <= 2 {
        year += 1;
    }
    if !(1..=9999).contains(&year) {
        return Err(DataFusionError::Execution(
            "Python UDF DateType input is outside Python datetime.date range".into(),
        ));
    }
    Ok(format!("{year:04}-{month:02}-{day:02}"))
}

fn run_python_worker(
    name: &str,
    cloudpickled_command: &[u8],
    python_version: &str,
    kwargs: &str,
    rows: &Value,
) -> Result<Value> {
    validate_python_command_size(name, cloudpickled_command.len())?;
    let rows_json = serde_json::to_vec(rows).map_err(|error| {
        DataFusionError::Execution(format!(
            "could not serialize inputs for Python UDF {name}: {error}"
        ))
    })?;
    if rows_json.len() > MAX_PYTHON_UDF_BATCH_BYTES {
        return Err(DataFusionError::Execution(format!(
            "Python UDF {name} input batch is {} bytes; local limit is {MAX_PYTHON_UDF_BATCH_BYTES}",
            rows_json.len()
        )));
    }
    let executable =
        std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|| "python3".into());
    let mut child = worker_command(&executable)
        .arg("-c")
        .arg(PYTHON_UDF_SCRIPT)
        .arg(python_version)
        .arg(MAX_PYTHON_UDF_BATCH_BYTES.to_string())
        .env("SPARK_RUST_UDF_KWARGS", kwargs)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| {
            DataFusionError::Execution(format!(
                "could not start Python worker for UDF {name} using {:?}: {error}; set SPARK_RUST_PYTHON_EXECUTABLE to the matching Python interpreter",
                executable
            ))
        })?;
    {
        let mut stdin = child.stdin.take().ok_or_else(|| {
            DataFusionError::Execution(format!("Python worker stdin unavailable for UDF {name}"))
        })?;
        for byte in cloudpickled_command {
            write!(stdin, "{byte:02x}").map_err(|error| {
                DataFusionError::Execution(format!(
                    "could not send Python UDF {name} command to worker: {error}"
                ))
            })?;
        }
        writeln!(stdin).map_err(|error| {
            DataFusionError::Execution(format!(
                "could not send Python UDF {name} command to worker: {error}"
            ))
        })?;
        stdin.write_all(&rows_json).map_err(|error| {
            DataFusionError::Execution(format!(
                "could not send serialized inputs for Python UDF {name}: {error}"
            ))
        })?;
        writeln!(stdin).map_err(|error| {
            DataFusionError::Execution(format!(
                "could not terminate input for Python UDF {name}: {error}"
            ))
        })?;
    }
    let output = child.wait_with_output().map_err(|error| {
        DataFusionError::Execution(format!(
            "could not wait for Python UDF {name} worker: {error}"
        ))
    })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(DataFusionError::Execution(python_exception(&stderr).unwrap_or_else(|| format!(
            "Python UDF {name} worker failed ({}): {}",
            output.status,
            stderr.trim()
        ))));
    }
    serde_json::from_slice(&output.stdout).map_err(|error| {
        DataFusionError::Execution(format!(
            "Python UDF {name} worker returned invalid JSON: {error}; stderr: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    })
}

fn validate_python_command_size(name: &str, command_bytes: usize) -> Result<()> {
    if command_bytes > MAX_PYTHON_UDF_BATCH_BYTES {
        return Err(DataFusionError::Execution(format!(
            "Python UDF {name} command is {command_bytes} bytes; local limit is {MAX_PYTHON_UDF_BATCH_BYTES}"
        )));
    }
    Ok(())
}

fn json_to_array(data_type: &DataType, values: &[Value]) -> Result<ArrayRef> {
    match data_type {
        DataType::List(field) => json_to_list_array(field, values),
        DataType::LargeList(field) => json_to_large_list_array(field, values),
        DataType::FixedSizeList(field, size) => json_to_fixed_size_list_array(field, *size, values),
        DataType::Struct(fields) => json_to_struct_array(fields, values),
        DataType::Map(field, ordered) => json_to_map_array(field, *ordered, values),
        _ => json_to_primitive_array(data_type, values),
    }
}

fn json_to_primitive_array(data_type: &DataType, values: &[Value]) -> Result<ArrayRef> {
    macro_rules! signed_array {
        ($ty:ty, $array:ty) => {{
            let values = values
                .iter()
                .map(|value| {
                    if value.is_null() {
                        Ok(None)
                    } else {
                        value
                            .as_i64()
                            .and_then(|v| <$ty>::try_from(v).ok())
                            .map(Some)
                            .ok_or_else(|| {
                                DataFusionError::Execution(format!(
                                    "Python UDF result is not valid {data_type}"
                                ))
                            })
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            Arc::new(<$array>::from(values)) as ArrayRef
        }};
    }
    macro_rules! unsigned_array {
        ($ty:ty, $array:ty) => {{
            let values = values
                .iter()
                .map(|value| {
                    if value.is_null() {
                        Ok(None)
                    } else {
                        value
                            .as_u64()
                            .and_then(|v| <$ty>::try_from(v).ok())
                            .map(Some)
                            .ok_or_else(|| {
                                DataFusionError::Execution(format!(
                                    "Python UDF result is not valid {data_type}"
                                ))
                            })
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            Arc::new(<$array>::from(values)) as ArrayRef
        }};
    }
    Ok(match data_type {
        DataType::Null => datafusion::arrow::array::new_null_array(data_type, values.len()),
        DataType::Boolean => Arc::new(BooleanArray::from(
            values
                .iter()
                .map(|value| {
                    if value.is_null() {
                        Ok(None)
                    } else {
                        value.as_bool().map(Some).ok_or_else(|| {
                            DataFusionError::Execution("Python UDF result is not BOOLEAN".into())
                        })
                    }
                })
                .collect::<Result<Vec<_>>>()?,
        )),
        DataType::Int8 => signed_array!(i8, Int8Array),
        DataType::Int16 => signed_array!(i16, Int16Array),
        DataType::Int32 => signed_array!(i32, Int32Array),
        DataType::Int64 => signed_array!(i64, Int64Array),
        DataType::UInt8 => unsigned_array!(u8, UInt8Array),
        DataType::UInt16 => unsigned_array!(u16, UInt16Array),
        DataType::UInt32 => unsigned_array!(u32, UInt32Array),
        DataType::UInt64 => unsigned_array!(u64, UInt64Array),
        DataType::Float32 => Arc::new(Float32Array::from(
            values
                .iter()
                .map(json_to_f64)
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .map(|value| value.map(|v| v as f32))
                .collect::<Vec<_>>(),
        )),
        DataType::Float64 => Arc::new(Float64Array::from(
            values.iter().map(json_to_f64).collect::<Result<Vec<_>>>()?,
        )),
        DataType::Decimal128(precision, scale) => {
            let unscaled = values
                .iter()
                .map(|value| json_to_decimal(value, *precision, *scale))
                .collect::<Result<Vec<_>>>()?;
            Arc::new(
                Decimal128Array::from(unscaled)
                    .with_precision_and_scale(*precision, *scale)
                    .map_err(DataFusionError::from)?,
            )
        }
        DataType::Date32 => Arc::new(Date32Array::from(
            values
                .iter()
                .map(json_to_date)
                .collect::<Result<Vec<_>>>()?,
        )),
        DataType::Timestamp(unit, timezone) => {
            let scalars = values
                .iter()
                .map(|value| json_to_timestamp_scalar(value, *unit, timezone.clone()))
                .collect::<Result<Vec<_>>>()?;
            array_from_scalars(data_type, scalars)?
        }
        DataType::Time32(unit) | DataType::Time64(unit) => {
            let scalars = values
                .iter()
                .map(|value| json_to_time_scalar(value, *unit))
                .collect::<Result<Vec<_>>>()?;
            array_from_scalars(data_type, scalars)?
        }
        DataType::Interval(IntervalUnit::YearMonth) => {
            let scalars = values
                .iter()
                .map(|value| {
                    if value.is_null() {
                        Ok(ScalarValue::IntervalYearMonth(None))
                    } else {
                        value
                            .as_i64()
                            .and_then(|months| i32::try_from(months).ok())
                            .map(|months| ScalarValue::IntervalYearMonth(Some(months)))
                            .ok_or_else(|| {
                                DataFusionError::Execution(
                                    "Python UDF YearMonth interval must be an i32 month count"
                                        .into(),
                                )
                            })
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            array_from_scalars(data_type, scalars)?
        }
        DataType::Interval(IntervalUnit::DayTime) => {
            let scalars = values
                .iter()
                .map(|value| {
                    if value.is_null() {
                        return Ok(ScalarValue::IntervalDayTime(None));
                    }
                    let micros = value
                        .get("__spark_day_time_interval__")
                        .and_then(Value::as_i64)
                        .ok_or_else(|| {
                            DataFusionError::Execution(
                                "Python UDF DayTime interval must be a timedelta".into(),
                            )
                        })?;
                    if micros % 1_000 != 0 {
                        return Err(DataFusionError::Execution(
                            "Python UDF DayTime result has sub-millisecond precision unsupported by Arrow IntervalDayTime".into(),
                        ));
                    }
                    let millis = micros / 1_000;
                    let days = millis.div_euclid(86_400_000);
                    let day_millis = millis.rem_euclid(86_400_000);
                    let days = i32::try_from(days).map_err(|_| {
                        DataFusionError::Execution("Python UDF DayTime interval exceeds Arrow range".into())
                    })?;
                    let day_millis = i32::try_from(day_millis).expect("remainder fits i32");
                    Ok(ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(
                        days,
                        day_millis,
                    ))))
                })
                .collect::<Result<Vec<_>>>()?;
            array_from_scalars(data_type, scalars)?
        }
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => {
            let binary = BinaryArray::from_iter(
                values
                    .iter()
                    .map(json_to_binary)
                    .collect::<Result<Vec<_>>>()?,
            );
            let binary: ArrayRef = Arc::new(binary);
            if binary.data_type() == data_type {
                binary
            } else {
                datafusion::arrow::compute::cast(&binary, data_type)?
            }
        }
        DataType::Utf8 => Arc::new(StringArray::from(
            values
                .iter()
                .map(|value| {
                    if value.is_null() {
                        Ok(None)
                    } else {
                        python_str(value).map(Some).ok_or_else(|| {
                            DataFusionError::Execution("Python UDF result is not STRING".into())
                        })
                    }
                })
                .collect::<Result<Vec<_>>>()?,
        )),
        DataType::LargeUtf8 => Arc::new(LargeStringArray::from(
            values
                .iter()
                .map(|value| {
                    if value.is_null() {
                        Ok(None)
                    } else {
                        python_str(value).map(Some).ok_or_else(|| {
                            DataFusionError::Execution("Python UDF result is not STRING".into())
                        })
                    }
                })
                .collect::<Result<Vec<_>>>()?,
        )),
        DataType::Utf8View => {
            let strings = values
                .iter()
                .map(|value| {
                    if value.is_null() {
                        Ok(None)
                    } else {
                        python_str(value).map(Some).ok_or_else(|| {
                            DataFusionError::Execution("Python UDF result is not STRING".into())
                        })
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            let array: ArrayRef = Arc::new(StringArray::from(strings));
            datafusion::arrow::compute::cast(&array, &DataType::Utf8View)?
        }
        other => {
            return Err(DataFusionError::Plan(format!(
                "Python UDF output type {other} is outside the local worker subset"
            )));
        }
    })
}

fn json_to_scalar(data_type: &DataType, value: &Value) -> Result<ScalarValue> {
    let array = json_to_array(data_type, std::slice::from_ref(value))?;
    ScalarValue::try_from_array(&array, 0)
}

fn array_from_scalars(data_type: &DataType, values: Vec<ScalarValue>) -> Result<ArrayRef> {
    if values.is_empty() {
        return Ok(datafusion::arrow::array::new_empty_array(data_type));
    }
    let array = ScalarValue::iter_to_array(values)?;
    if array.data_type() == data_type {
        Ok(array)
    } else {
        datafusion::arrow::compute::cast(&array, data_type).map_err(DataFusionError::from)
    }
}

fn json_to_list_array(field: &Arc<Field>, rows: &[Value]) -> Result<ArrayRef> {
    let mut offsets = Vec::with_capacity(rows.len() + 1);
    let mut validity = Vec::with_capacity(rows.len());
    let mut children = Vec::new();
    offsets.push(0_i32);
    for row in rows {
        validity.push(!row.is_null());
        if !row.is_null() {
            let elements = row.as_array().ok_or_else(|| {
                DataFusionError::Execution("Python UDF array result must be a list".into())
            })?;
            check_nested_container_size(elements.len())?;
            for element in elements {
                children.push(json_to_scalar(field.data_type(), element)?);
            }
        }
        offsets.push(i32::try_from(children.len()).map_err(|_| {
            DataFusionError::Execution("Python UDF array result exceeds local offset limits".into())
        })?);
    }
    let child_array = array_from_scalars(field.data_type(), children)?;
    let array = ListArray::try_new(
        field.clone(),
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        child_array,
        Some(NullBuffer::from(validity)),
    )
    .map_err(DataFusionError::from)?;
    Ok(Arc::new(array))
}

fn json_to_large_list_array(field: &Arc<Field>, rows: &[Value]) -> Result<ArrayRef> {
    let mut offsets = Vec::with_capacity(rows.len() + 1);
    let mut validity = Vec::with_capacity(rows.len());
    let mut children = Vec::new();
    offsets.push(0_i64);
    for row in rows {
        validity.push(!row.is_null());
        if !row.is_null() {
            let elements = row.as_array().ok_or_else(|| {
                DataFusionError::Execution("Python UDF array result must be a list".into())
            })?;
            check_nested_container_size(elements.len())?;
            for element in elements {
                children.push(json_to_scalar(field.data_type(), element)?);
            }
        }
        offsets.push(i64::try_from(children.len()).map_err(|_| {
            DataFusionError::Execution(
                "Python UDF large array result exceeds local offset limits".into(),
            )
        })?);
    }
    let child_array = array_from_scalars(field.data_type(), children)?;
    let array = datafusion::arrow::array::LargeListArray::try_new(
        field.clone(),
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        child_array,
        Some(NullBuffer::from(validity)),
    )
    .map_err(DataFusionError::from)?;
    Ok(Arc::new(array))
}

fn json_to_fixed_size_list_array(
    field: &Arc<Field>,
    size: i32,
    rows: &[Value],
) -> Result<ArrayRef> {
    if size < 0 {
        return Err(DataFusionError::Plan(
            "Python UDF fixed-size list has a negative length".into(),
        ));
    }
    let mut validity = Vec::with_capacity(rows.len());
    let mut children = Vec::with_capacity(rows.len().saturating_mul(size as usize));
    for row in rows {
        validity.push(!row.is_null());
        if row.is_null() {
            children.extend(
                (0..size)
                    .map(|_| typed_null_scalar(field.data_type()))
                    .collect::<Result<Vec<_>>>()?,
            );
            continue;
        }
        let elements = row.as_array().ok_or_else(|| {
            DataFusionError::Execution("Python UDF fixed-size array result must be a list".into())
        })?;
        check_nested_container_size(elements.len())?;
        if elements.len() != size as usize {
            return Err(DataFusionError::Execution(format!(
                "Python UDF fixed-size array expected {size} items, got {}",
                elements.len()
            )));
        }
        for element in elements {
            children.push(json_to_scalar(field.data_type(), element)?);
        }
    }
    let child_array = array_from_scalars(field.data_type(), children)?;
    let array = FixedSizeListArray::try_new(
        field.clone(),
        size,
        child_array,
        Some(NullBuffer::from(validity)),
    )
    .map_err(DataFusionError::from)?;
    Ok(Arc::new(array))
}

fn typed_null_scalar(data_type: &DataType) -> Result<ScalarValue> {
    let array = datafusion::arrow::array::new_null_array(data_type, 1);
    ScalarValue::try_from_array(&array, 0)
}

fn json_to_struct_array(fields: &Fields, rows: &[Value]) -> Result<ArrayRef> {
    check_nested_container_size(fields.len())?;
    let mut validity = Vec::with_capacity(rows.len());
    let mut field_values = fields
        .iter()
        .map(|_| Vec::with_capacity(rows.len()))
        .collect::<Vec<_>>();
    for row in rows {
        validity.push(!row.is_null());
        for (index, field) in fields.iter().enumerate() {
            let value = struct_field_value(row, field.name(), index)?;
            field_values[index].push(json_to_scalar(field.data_type(), value)?);
        }
    }
    let columns = fields
        .iter()
        .enumerate()
        .map(|(index, field)| {
            array_from_scalars(field.data_type(), std::mem::take(&mut field_values[index]))
        })
        .collect::<Result<Vec<_>>>()?;
    let nulls = Some(NullBuffer::from(validity));
    let array = if fields.is_empty() {
        StructArray::try_new_with_length(fields.clone(), columns, nulls, rows.len())
    } else {
        StructArray::try_new(fields.clone(), columns, nulls)
    }
    .map_err(DataFusionError::from)?;
    Ok(Arc::new(array))
}

fn struct_field_value<'a>(row: &'a Value, name: &str, index: usize) -> Result<&'a Value> {
    static NULL_VALUE: Value = Value::Null;
    if row.is_null() {
        return Ok(&NULL_VALUE);
    }
    if let Some(fields) = row.as_object().and_then(|object| {
        object
            .get("__spark_struct__")
            .or_else(|| object.get("__spark_mapping__"))
    }) {
        if let Some(fields) = fields.as_object() {
            return Ok(fields.get(name).unwrap_or(&NULL_VALUE));
        }
        if let Some(pairs) = fields.as_array() {
            for pair in pairs {
                let Some(pair) = pair.as_array() else {
                    continue;
                };
                if pair.len() == 2 && pair[0].as_str() == Some(name) {
                    return Ok(&pair[1]);
                }
            }
            return Ok(&NULL_VALUE);
        }
    }
    if let Some(object) = row.as_object() {
        return Ok(object.get(name).unwrap_or(&NULL_VALUE));
    }
    if let Some(values) = row.as_array() {
        return Ok(values.get(index).unwrap_or(&NULL_VALUE));
    }
    Err(DataFusionError::Execution(
        "Python UDF struct result must be a mapping, tuple, or list".into(),
    ))
}

fn json_to_map_array(field: &Arc<Field>, ordered: bool, rows: &[Value]) -> Result<ArrayRef> {
    let DataType::Struct(entry_fields) = field.data_type() else {
        return Err(DataFusionError::Plan(
            "Python UDF map entries must have a struct type".into(),
        ));
    };
    if entry_fields.len() != 2 {
        return Err(DataFusionError::Plan(
            "Python UDF map entries must have key and value fields".into(),
        ));
    }
    let key_type = entry_fields[0].data_type();
    let value_type = entry_fields[1].data_type();
    if !is_simple_map_key(key_type) || !is_json_compatible(value_type) {
        return Err(DataFusionError::Plan(
            "Python UDF map requires primitive keys and JSON-compatible values".into(),
        ));
    }
    let mut offsets = Vec::with_capacity(rows.len() + 1);
    let mut validity = Vec::with_capacity(rows.len());
    let mut keys = Vec::new();
    let mut values = Vec::new();
    offsets.push(0_i32);
    for row in rows {
        validity.push(!row.is_null());
        if !row.is_null() {
            for (key, value) in map_pairs(row)? {
                if key.is_null() {
                    return Err(DataFusionError::Execution(
                        "Python UDF map keys cannot be NULL".into(),
                    ));
                }
                keys.push(json_to_scalar(key_type, &key)?);
                values.push(json_to_scalar(value_type, &value)?);
            }
        }
        offsets.push(i32::try_from(keys.len()).map_err(|_| {
            DataFusionError::Execution("Python UDF map result exceeds local offset limits".into())
        })?);
    }
    let keys = array_from_scalars(key_type, keys)?;
    let values = array_from_scalars(value_type, values)?;
    let entries = StructArray::try_new(entry_fields.clone(), vec![keys, values], None)
        .map_err(DataFusionError::from)?;
    let map = MapArray::try_new(
        field.clone(),
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        entries,
        Some(NullBuffer::from(validity)),
        ordered,
    )
    .map_err(DataFusionError::from)?;
    Ok(Arc::new(map))
}

fn map_pairs(row: &Value) -> Result<Vec<(Value, Value)>> {
    let Some(object) = row.as_object() else {
        return Err(DataFusionError::Execution(
            "Python UDF map result must be a mapping".into(),
        ));
    };
    let pairs = object
        .get("__spark_map__")
        .or_else(|| object.get("__spark_mapping__"));
    if let Some(pairs) = pairs {
        let pairs = pairs.as_array().ok_or_else(|| {
            DataFusionError::Execution("Python UDF map marker must contain key/value pairs".into())
        })?;
        check_nested_container_size(pairs.len())?;
        return pairs
            .iter()
            .map(|pair| {
                let pair = pair.as_array().ok_or_else(|| {
                    DataFusionError::Execution("Python UDF map entry must be a 2-item array".into())
                })?;
                if pair.len() != 2 {
                    return Err(DataFusionError::Execution(
                        "Python UDF map entry must be a 2-item array".into(),
                    ));
                }
                Ok((pair[0].clone(), pair[1].clone()))
            })
            .collect();
    }
    check_nested_container_size(object.len())?;
    Ok(object
        .iter()
        .map(|(key, value)| (Value::String(key.clone()), value.clone()))
        .collect())
}

fn check_nested_container_size(length: usize) -> Result<()> {
    if length > MAX_NESTED_CONTAINER_ITEMS {
        Err(DataFusionError::Execution(format!(
            "Python UDF nested container has {length} items; local limit is {MAX_NESTED_CONTAINER_ITEMS}"
        )))
    } else {
        Ok(())
    }
}

fn check_binary_value_size(length: usize) -> Result<()> {
    if length > MAX_PYTHON_UDF_BATCH_BYTES / 2 {
        Err(DataFusionError::Execution(format!(
            "Python UDF binary value has {length} bytes; local limit is {}",
            MAX_PYTHON_UDF_BATCH_BYTES / 2
        )))
    } else {
        Ok(())
    }
}

fn json_to_binary(value: &Value) -> Result<Option<Vec<u8>>> {
    if value.is_null() {
        return Ok(None);
    }
    let hex = value
        .as_object()
        .and_then(|object| object.get("__spark_binary__"))
        .and_then(Value::as_str)
        .ok_or_else(|| DataFusionError::Execution("Python UDF result is not bytes".into()))?;
    if hex.len() % 2 != 0 || !hex.is_ascii() {
        return Err(DataFusionError::Execution(
            "Python UDF returned invalid binary hex data".into(),
        ));
    }
    let length = hex.len() / 2;
    check_binary_value_size(length)?;
    let bytes = hex.as_bytes();
    let mut output = Vec::with_capacity(length);
    for pair in bytes.chunks_exact(2) {
        let high = hex_nibble(pair[0]).ok_or_else(|| {
            DataFusionError::Execution("Python UDF returned invalid binary hex data".into())
        })?;
        let low = hex_nibble(pair[1]).ok_or_else(|| {
            DataFusionError::Execution("Python UDF returned invalid binary hex data".into())
        })?;
        output.push((high << 4) | low);
    }
    Ok(Some(output))
}

fn json_to_date(value: &Value) -> Result<Option<i32>> {
    if value.is_null() {
        return Ok(None);
    }
    let text = value
        .as_object()
        .and_then(|object| object.get("__spark_date__"))
        .and_then(Value::as_str)
        .ok_or_else(|| {
            DataFusionError::Execution("Python UDF result is not datetime.date".into())
        })?;
    let bytes = text.as_bytes();
    if bytes.len() != 10 || !bytes.is_ascii() || bytes[4] != b'-' || bytes[7] != b'-' {
        return Err(DataFusionError::Execution(
            "Python UDF returned an invalid date".into(),
        ));
    }
    let year = parse_date_part(&bytes[0..4])?;
    let month = parse_date_part(&bytes[5..7])?;
    let day = parse_date_part(&bytes[8..10])?;
    if !(1..=9999).contains(&year) || !(1..=12).contains(&month) {
        return Err(DataFusionError::Execution(
            "Python UDF returned an invalid date".into(),
        ));
    }
    let leap_year = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days_in_month = [
        31,
        if leap_year { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    if day < 1 || day > days_in_month[(month - 1) as usize] {
        return Err(DataFusionError::Execution(
            "Python UDF returned an invalid date".into(),
        ));
    }
    let days = days_from_civil(year, month, day);
    i32::try_from(days).map(Some).map_err(|_| {
        DataFusionError::Execution("Python UDF date exceeds Arrow Date32 range".into())
    })
}

fn json_to_timestamp_scalar(
    value: &Value,
    unit: TimeUnit,
    timezone: Option<std::sync::Arc<str>>,
) -> Result<ScalarValue> {
    if !supported_timestamp_timezone(timezone.as_deref()) {
        return Err(DataFusionError::Plan(format!(
            "Python UDF supports timestamp timezone UTC only, got {:?}",
            timezone.as_deref()
        )));
    }
    let micros = if value.is_null() {
        None
    } else {
        let text = value
            .as_object()
            .and_then(|object| object.get("__spark_timestamp__"))
            .and_then(Value::as_str)
            .ok_or_else(|| {
                DataFusionError::Execution("Python UDF result is not datetime.datetime".into())
            })?;
        Some(parse_datetime_micros(text)?)
    };
    let units = match micros {
        None => None,
        Some(micros) => {
            let converted = match unit {
                TimeUnit::Second if micros % 1_000_000 == 0 => Some(micros / 1_000_000),
                TimeUnit::Millisecond if micros % 1_000 == 0 => Some(micros / 1_000),
                TimeUnit::Microsecond => Some(micros),
                TimeUnit::Nanosecond => micros.checked_mul(1_000),
                _ => None,
            }
            .ok_or_else(|| {
                DataFusionError::Execution(
                    "Python UDF timestamp cannot be represented at the declared Arrow unit".into(),
                )
            })?;
            Some(converted)
        }
    };
    Ok(match unit {
        TimeUnit::Second => ScalarValue::TimestampSecond(units, timezone),
        TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(units, timezone),
        TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(units, timezone),
        TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(units, timezone),
    })
}

fn json_to_time_scalar(value: &Value, unit: TimeUnit) -> Result<ScalarValue> {
    let micros = if value.is_null() {
        None
    } else {
        let text = value
            .as_object()
            .and_then(|object| object.get("__spark_time__"))
            .and_then(Value::as_str)
            .ok_or_else(|| {
                DataFusionError::Execution("Python UDF result is not datetime.time".into())
            })?;
        Some(parse_time_micros(text)?)
    };
    let raw = match micros {
        None => None,
        Some(micros) => {
            let raw = match unit {
                TimeUnit::Second if micros % 1_000_000 == 0 => Some(micros / 1_000_000),
                TimeUnit::Millisecond if micros % 1_000 == 0 => Some(micros / 1_000),
                TimeUnit::Microsecond => Some(micros),
                TimeUnit::Nanosecond => micros.checked_mul(1_000),
                _ => None,
            }
            .ok_or_else(|| {
                DataFusionError::Execution(
                    "Python UDF time cannot be represented exactly at the declared Arrow unit"
                        .into(),
                )
            })?;
            Some(raw)
        }
    };
    Ok(match unit {
        TimeUnit::Second => {
            ScalarValue::Time32Second(raw.map(i32::try_from).transpose().map_err(|_| {
                DataFusionError::Execution("Python UDF time exceeds Time32 range".into())
            })?)
        }
        TimeUnit::Millisecond => {
            ScalarValue::Time32Millisecond(raw.map(i32::try_from).transpose().map_err(|_| {
                DataFusionError::Execution("Python UDF time exceeds Time32 range".into())
            })?)
        }
        TimeUnit::Microsecond => ScalarValue::Time64Microsecond(raw),
        TimeUnit::Nanosecond => ScalarValue::Time64Nanosecond(raw),
    })
}

fn parse_time_micros(text: &str) -> Result<i64> {
    let bytes = text.as_bytes();
    if bytes.len() != 15
        || !bytes.is_ascii()
        || bytes[2] != b':'
        || bytes[5] != b':'
        || bytes[8] != b'.'
    {
        return Err(DataFusionError::Execution(
            "Python UDF returned an invalid time".into(),
        ));
    }
    let hour = parse_date_part(&bytes[0..2])?;
    let minute = parse_date_part(&bytes[3..5])?;
    let second = parse_date_part(&bytes[6..8])?;
    let micros = parse_date_part(&bytes[9..15])?;
    if hour > 23 || minute > 59 || second > 59 {
        return Err(DataFusionError::Execution(
            "Python UDF returned an invalid time".into(),
        ));
    }
    Ok(hour * 3_600_000_000 + minute * 60_000_000 + second * 1_000_000 + micros)
}

fn parse_datetime_micros(text: &str) -> Result<i64> {
    let bytes = text.as_bytes();
    if bytes.len() != 26
        || !bytes.is_ascii()
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || bytes[10] != b'T'
        || bytes[13] != b':'
        || bytes[16] != b':'
        || bytes[19] != b'.'
    {
        return Err(DataFusionError::Execution(
            "Python UDF returned an invalid datetime.datetime".into(),
        ));
    }
    let year = parse_date_part(&bytes[0..4])?;
    let month = parse_date_part(&bytes[5..7])?;
    let day = parse_date_part(&bytes[8..10])?;
    if !(1..=9999).contains(&year) || !(1..=12).contains(&month) {
        return Err(DataFusionError::Execution(
            "Python UDF returned an invalid datetime.datetime".into(),
        ));
    }
    let leap_year = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days_in_month = [
        31,
        if leap_year { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    if day < 1 || day > days_in_month[(month - 1) as usize] {
        return Err(DataFusionError::Execution(
            "Python UDF returned an invalid datetime.datetime".into(),
        ));
    }
    let hour = parse_date_part(&bytes[11..13])?;
    let minute = parse_date_part(&bytes[14..16])?;
    let second = parse_date_part(&bytes[17..19])?;
    let micros = parse_date_part(&bytes[20..26])?;
    if hour > 23 || minute > 59 || second > 59 {
        return Err(DataFusionError::Execution(
            "Python UDF returned an invalid datetime.datetime".into(),
        ));
    }
    let days = days_from_civil(year, month, day);
    days.checked_mul(86_400_000_000)
        .and_then(|v| v.checked_add(hour * 3_600_000_000))
        .and_then(|v| v.checked_add(minute * 60_000_000))
        .and_then(|v| v.checked_add(second * 1_000_000))
        .and_then(|v| v.checked_add(micros))
        .ok_or_else(|| {
            DataFusionError::Execution("Python UDF timestamp is outside local range".into())
        })
}

fn parse_date_part(bytes: &[u8]) -> Result<i64> {
    bytes.iter().try_fold(0_i64, |value, byte| {
        if byte.is_ascii_digit() {
            Ok(value * 10 + i64::from(*byte - b'0'))
        } else {
            Err(DataFusionError::Execution(
                "Python UDF returned an invalid date".into(),
            ))
        }
    })
}

fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = year - if month <= 2 { 1 } else { 0 };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let adjusted_month = month + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * adjusted_month + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn json_to_f64(value: &Value) -> Result<Option<f64>> {
    if value.is_null() {
        return Ok(None);
    }
    if let Some(object) = value.as_object() {
        if let Some(Value::String(special)) = object.get("__spark_float__") {
            return Ok(Some(match special.as_str() {
                "nan" => f64::NAN,
                "inf" => f64::INFINITY,
                "-inf" => f64::NEG_INFINITY,
                _ => {
                    return Err(DataFusionError::Execution(
                        "Python UDF returned an unknown special float".into(),
                    ));
                }
            }));
        }
    }
    value.as_f64().map(Some).ok_or_else(|| {
        DataFusionError::Execution("Python UDF result is not a floating point value".into())
    })
}

fn json_to_decimal(value: &Value, precision: u8, scale: i8) -> Result<Option<i128>> {
    if value.is_null() {
        return Ok(None);
    }
    let text = value
        .as_object()
        .and_then(|object| object.get("__spark_decimal__"))
        .and_then(Value::as_str)
        .ok_or_else(|| {
            DataFusionError::Execution("Python UDF result is not a decimal.Decimal".into())
        })?;
    if precision == 0 || precision > 38 || scale < 0 || scale > precision as i8 {
        return Err(DataFusionError::Plan(format!(
            "Python UDF decimal({precision},{scale}) has invalid precision or scale"
        )));
    }
    let (negative, unsigned) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let mut parts = unsigned.split('.');
    let whole = parts.next().unwrap_or_default();
    let fraction = parts.next().unwrap_or_default();
    if parts.next().is_some()
        || (whole.is_empty() && fraction.is_empty())
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(DataFusionError::Execution(
            "Python UDF returned an invalid Decimal representation".into(),
        ));
    }
    let scale = scale as usize;
    let kept_fraction = &fraction[..fraction.len().min(scale)];
    let mut digits = String::with_capacity(whole.len() + scale);
    if whole.is_empty() {
        digits.push('0');
    } else {
        digits.push_str(whole);
    }
    digits.push_str(kept_fraction);
    digits.extend(std::iter::repeat('0').take(scale.saturating_sub(kept_fraction.len())));
    let significant = digits.trim_start_matches('0');
    let significant_digits = if significant.is_empty() {
        1
    } else {
        significant.len()
    };
    if significant_digits > precision as usize {
        return Err(DataFusionError::Execution(format!(
            "Python UDF Decimal value exceeds declared precision {precision}"
        )));
    }
    let mut magnitude = digits.parse::<i128>().map_err(|_| {
        DataFusionError::Execution("Python UDF Decimal value exceeds the local i128 range".into())
    })?;
    // Spark Decimal.changePrecision uses ROUND_HALF_UP when converting a
    // Python UDF result to its declared DecimalType. Truncating here changed
    // values such as Decimal("1.235") returned as DECIMAL(5, 2) to 1.23.
    if fraction.len() > scale && fraction.as_bytes()[scale] >= b'5' {
        magnitude = magnitude.checked_add(1).ok_or_else(|| {
            DataFusionError::Execution(
                "Python UDF Decimal value exceeds the local i128 range".into(),
            )
        })?;
    }
    let rounded_digits = magnitude.to_string();
    let significant = rounded_digits.trim_start_matches('0');
    let significant_digits = if significant.is_empty() {
        1
    } else {
        significant.len()
    };
    if significant_digits > precision as usize {
        return Err(DataFusionError::Execution(format!(
            "Python UDF Decimal value exceeds declared precision {precision}"
        )));
    }
    Ok(Some(if negative { -magnitude } else { magnitude }))
}

#[cfg(test)]
mod tests {
    use super::{
        GroupedPandasAccumulator, MAX_PYTHON_UDF_BATCH_BYTES, json_to_decimal,
        validate_python_command_size,
    };
    use datafusion::arrow::array::{Array, Int64Array};
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::Accumulator;

    #[test]
    fn row_python_udf_rejects_commands_over_local_batch_limit() {
        validate_python_command_size("small", MAX_PYTHON_UDF_BATCH_BYTES)
            .expect("command exactly at the limit is allowed");

        let error = validate_python_command_size("oversized", MAX_PYTHON_UDF_BATCH_BYTES + 1)
            .expect_err("command over the limit must be rejected before spawning Python");
        let message = error.to_string();
        assert!(message.contains("Python UDF oversized command"));
        assert!(message.contains("local limit"));
    }

    #[test]
    fn python_udf_decimal_rescaling_uses_half_up_and_checks_precision_after_rounding() {
        let decimal = |value: &str| serde_json::json!({"__spark_decimal__": value});

        assert_eq!(json_to_decimal(&decimal("1.235"), 5, 2).unwrap(), Some(124));
        assert_eq!(json_to_decimal(&decimal("1.234"), 5, 2).unwrap(), Some(123));
        assert_eq!(
            json_to_decimal(&decimal("-1.235"), 5, 2).unwrap(),
            Some(-124)
        );

        let error = json_to_decimal(&decimal("9.995"), 3, 2)
            .expect_err("rounding into a fourth significant digit must exceed precision");
        assert!(error.to_string().contains("exceeds declared precision"));
    }

    #[test]
    fn grouped_pandas_accumulator_round_trips_partial_arrow_state() {
        let mut partial = GroupedPandasAccumulator {
            name: "grouped_sum".into(),
            command: Vec::new(),
            python_version: "3.12".into(),
            output_type: DataType::Int64,
            argument_types: vec![DataType::Int64],
            columns: vec![vec![ScalarValue::Int64(Some(4)), ScalarValue::Int64(None)]],
        };
        let state = partial.state().expect("partial state should serialize");
        let state_array = ScalarValue::iter_to_array(state).expect("state should be binary");

        let mut final_accumulator = GroupedPandasAccumulator {
            name: "grouped_sum".into(),
            command: Vec::new(),
            python_version: "3.12".into(),
            output_type: DataType::Int64,
            argument_types: vec![DataType::Int64],
            columns: vec![Vec::new()],
        };
        final_accumulator
            .merge_batch(&[state_array])
            .expect("final accumulator should merge partial state");

        let merged = final_accumulator
            .arrays()
            .expect("merged inputs should form Arrow arrays");
        let values = merged[0]
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("input type should remain BIGINT");
        assert_eq!(values.len(), 2);
        assert_eq!(values.value(0), 4);
        assert!(values.is_null(1));
    }
}

/// A STRING result as Spark's Python worker gives it: other scalars become
/// their Python `str()` text (`udf.register` defaults to STRING).
fn python_str(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::String(text) => Some(text.clone()),
        serde_json::Value::Number(number) => Some(number.to_string()),
        serde_json::Value::Bool(true) => Some("True".into()),
        serde_json::Value::Bool(false) => Some("False".into()),
        _ => None,
    }
}
