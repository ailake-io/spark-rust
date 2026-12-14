//! Local CPython execution for Spark Connect `GroupedData.applyInPandas` and `applyInArrow`.
//!
//! Grouping, key comparison, schema handling, and Arrow transport stay in the
//! Rust engine. Python runs only the user callback for each local group.

use super::{
    ConnectError, ConnectSession, NativeQuery, connect_data_type, connect_expression, proto,
};
use datafusion::arrow::array::UInt32Array;
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use std::collections::HashMap;
use std::io::{Cursor, Write};
use std::process::{Command, Stdio};
use std::sync::Arc;

const SQL_GROUPED_MAP_PANDAS_UDF: i32 = 201;
const SQL_GROUPED_MAP_PANDAS_ITER_UDF: i32 = 216;
const SQL_GROUPED_MAP_ARROW_UDF: i32 = 209;
const SQL_GROUPED_MAP_ARROW_ITER_UDF: i32 = 215;
const SQL_GROUPED_MAP_PANDAS_UDF_WITH_STATE: i32 = 208;
const MAX_COMMAND_BYTES: usize = 64 * 1024 * 1024;
const MAX_ROWS: usize = 1_000_000;
const MAX_BATCHES: usize = 100_000;
const MAX_ARROW_BYTES: usize = 128 * 1024 * 1024;
const MAX_GROUPS: usize = 4_096;
const MAX_GROUP_ROWS: usize = 1_000_000;
const MAX_GROUP_ARROW_BYTES: usize = 128 * 1024 * 1024;

const PYTHON_GROUP_MAP_SCRIPT: &str = r#"
import atexit
import contextlib
import io
import inspect
import os
import struct
import sys
from collections.abc import Iterator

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
eval_type = int(sys.argv[2])
max_bytes = int(sys.argv[3])
actual = f"{sys.version_info.major}.{sys.version_info.minor}"
if actual != expected:
    raise RuntimeError(f"Python version mismatch: client uses {expected}, worker uses {actual}")
try:
    import cloudpickle
except ImportError as error:
    raise RuntimeError("cloudpickle is required to execute Spark Connect GroupedData.applyInPandas") from error
try:
    import pyarrow as pa
except ImportError as error:
    raise RuntimeError("PyArrow is required to execute Spark Connect GroupedData.applyInPandas/applyInArrow") from error
is_pandas = eval_type in (201, 208, 216)
if is_pandas:
    try:
        import pandas as pd
        import numpy as np
    except ImportError as error:
        raise RuntimeError("pandas is required to execute Spark Connect GroupedData.applyInPandas") from error

def read_frame(stream):
    header = stream.read(8)
    if len(header) != 8:
        raise RuntimeError("truncated grouped map Arrow frame header")
    length = struct.unpack(">Q", header)[0]
    if length > max_bytes:
        raise RuntimeError(f"grouped map Arrow frame exceeds local limit of {max_bytes} bytes")
    payload = stream.read(length)
    if len(payload) != length:
        raise RuntimeError("truncated grouped map Arrow frame payload")
    return payload

command = bytes.fromhex(sys.stdin.buffer.readline().rstrip(b"\n").decode("ascii"))
loaded = cloudpickle.loads(command)
function = loaded[0] if isinstance(loaded, tuple) else loaded
input_ipc = read_frame(sys.stdin.buffer)
key_ipc = read_frame(sys.stdin.buffer)
schema_ipc = read_frame(sys.stdin.buffer)
if sys.stdin.buffer.read(1):
    raise RuntimeError("unexpected trailing bytes in grouped map input")
input_reader = pa.ipc.open_stream(input_ipc)
input_schema = input_reader.schema
input_batches = list(input_reader)
input_table = pa.Table.from_batches(input_batches, schema=input_schema)
input_value = input_table.to_pandas() if is_pandas else input_table
key_reader = pa.ipc.open_stream(key_ipc)
key_batches = list(key_reader)
key_table = pa.Table.from_batches(key_batches, schema=key_reader.schema)
if is_pandas:
    def pandas_key_value(column):
        scalar = column[0]
        if not scalar.is_valid:
            return None
        value = scalar.as_py()
        try:
            return np.asarray(value, dtype=column.type.to_pandas_dtype())[()]
        except (TypeError, ValueError, NotImplementedError):
            return value
    group_key = tuple(pandas_key_value(column) for column in key_table.columns)
else:
    group_key = tuple(column[0] for column in key_table.columns)
output_schema = pa.ipc.open_stream(schema_ipc).schema

def normalize_output(frame):
    if not isinstance(frame, pd.DataFrame):
        raise TypeError(f"grouped Pandas function returned {type(frame).__name__}; expected pandas.DataFrame")
    batch = pa.RecordBatch.from_pandas(frame, schema=output_schema, preserve_index=False)
    # `from_pandas` attaches its own schema metadata. The Connect output type
    # is authoritative, so preserve its metadata instead.
    batch = batch.replace_schema_metadata(output_schema.metadata)
    if not batch.schema.equals(output_schema, check_metadata=True):
        raise TypeError(f"grouped function returned schema {batch.schema}; expected {output_schema}")
    return batch

def normalize_arrow_batch(batch):
    if not isinstance(batch, pa.RecordBatch):
        raise TypeError(f"grouped Arrow iterator returned {type(batch).__name__}; expected pyarrow.RecordBatch")
    if batch.schema.names != output_schema.names:
        raise TypeError(f"grouped Arrow function returned columns {batch.schema.names}; expected {output_schema.names}")
    try:
        batch = batch.cast(output_schema)
    except (pa.ArrowException, TypeError) as error:
        raise TypeError(f"grouped Arrow function returned schema {batch.schema}; expected {output_schema}: {error}") from error
    batch = batch.replace_schema_metadata(output_schema.metadata)
    if not batch.schema.equals(output_schema, check_metadata=True):
        raise TypeError(f"grouped Arrow function returned schema {batch.schema}; expected {output_schema}")
    return batch

def normalize_arrow_table(table):
    if not isinstance(table, pa.Table):
        raise TypeError(f"grouped Arrow function returned {type(table).__name__}; expected pyarrow.Table")
    if table.schema.names != output_schema.names:
        raise TypeError(f"grouped Arrow function returned columns {table.schema.names}; expected {output_schema.names}")
    try:
        table = table.cast(output_schema)
    except (pa.ArrowException, TypeError) as error:
        raise TypeError(f"grouped Arrow function returned schema {table.schema}; expected {output_schema}: {error}") from error
    table = table.replace_schema_metadata(output_schema.metadata)
    if not table.schema.equals(output_schema, check_metadata=True):
        raise TypeError(f"grouped Arrow function returned schema {table.schema}; expected {output_schema}")
    return table

output = io.BytesIO()
output_bytes = 0
with contextlib.redirect_stdout(sys.stderr):
    with pa.ipc.new_stream(output, output_schema) as writer:
        try:
            function_arity = len(inspect.signature(function).parameters)
        except (TypeError, ValueError):
            function_arity = 1
        def call_function(value):
            return function(group_key, value) if function_arity >= 2 else function(value)
        if eval_type == 208:
            class _GroupState:
                def __init__(self):
                    self._value = None
                @property
                def exists(self):
                    return self._value is not None
                def get(self):
                    if self._value is None:
                        raise ValueError("state does not exist")
                    return tuple(self._value)
                @property
                def getOption(self):
                    return tuple(self._value) if self._value is not None else None
                @property
                def hasTimedOut(self):
                    return False
                @property
                def oldTimeoutTimestamp(self):
                    return 0
                def update(self, new_value):
                    self._value = tuple(new_value)
                def remove(self):
                    self._value = None
            def _state_iter():
                yield input_value
            _state = _GroupState()
            _result = function(group_key, _state_iter(), _state)
            for frame in _result:
                batch = normalize_output(frame)
                output_bytes += batch.nbytes
                if output_bytes > max_bytes:
                    raise RuntimeError(f"grouped map output exceeds local limit of {max_bytes} bytes")
                writer.write_batch(batch)
            if output.tell() > max_bytes:
                raise RuntimeError(f"grouped map output exceeds local limit of {max_bytes} bytes")
        elif eval_type == 201:
            result = call_function(input_value)
            if not isinstance(result, pd.DataFrame):
                raise TypeError(f"grouped Pandas function returned {type(result).__name__}; expected pandas.DataFrame")
            batch = normalize_output(result)
            output_bytes += batch.nbytes
            if output_bytes > max_bytes:
                raise RuntimeError(f"grouped map output exceeds local limit of {max_bytes} bytes")
            writer.write_batch(batch)
        elif eval_type == 216:
            def input_iterator():
                yield input_value
            result = call_function(input_iterator())
            if not hasattr(result, "__iter__"):
                raise TypeError("grouped iterator Pandas function must return an iterator")
            for frame in result:
                batch = normalize_output(frame)
                output_bytes += batch.nbytes
                if output_bytes > max_bytes:
                    raise RuntimeError(f"grouped map output exceeds local limit of {max_bytes} bytes")
                writer.write_batch(batch)
            if output.tell() > max_bytes:
                raise RuntimeError(f"grouped map output exceeds local limit of {max_bytes} bytes")
        elif eval_type == 209:
            table = normalize_arrow_table(call_function(input_value))
            for batch in table.to_batches():
                output_bytes += batch.nbytes
                if output_bytes > max_bytes:
                    raise RuntimeError(f"grouped map output exceeds local limit of {max_bytes} bytes")
                writer.write_batch(normalize_arrow_batch(batch))
            if output.tell() > max_bytes:
                raise RuntimeError(f"grouped map output exceeds local limit of {max_bytes} bytes")
        elif eval_type == 215:
            def input_iterator():
                yield from input_batches
            result = call_function(input_iterator())
            if not isinstance(result, Iterator):
                raise TypeError("grouped Arrow iterator function must return an iterator")
            for batch in result:
                batch = normalize_arrow_batch(batch)
                output_bytes += batch.nbytes
                if output_bytes > max_bytes:
                    raise RuntimeError(f"grouped map output exceeds local limit of {max_bytes} bytes")
                writer.write_batch(batch)
            if output.tell() > max_bytes:
                raise RuntimeError(f"grouped map output exceeds local limit of {max_bytes} bytes")
restore_worker_stdout()
sys.stdout.buffer.write(output.getvalue())
"#;

pub(super) struct GroupRows {
    key: GroupKey,
    rows: Vec<(usize, usize)>,
}

#[derive(Clone, Debug, Hash)]
pub(super) struct GroupKey(pub(super) Vec<ScalarValue>);

impl PartialEq for GroupKey {
    fn eq(&self, other: &Self) -> bool {
        self.0.len() == other.0.len()
            && self
                .0
                .iter()
                .zip(&other.0)
                .all(|(left, right)| match (left, right) {
                    (ScalarValue::Float16(Some(left)), ScalarValue::Float16(Some(right)))
                        if left.is_nan() && right.is_nan() =>
                    {
                        true
                    }
                    (ScalarValue::Float32(Some(left)), ScalarValue::Float32(Some(right)))
                        if left.is_nan() && right.is_nan() =>
                    {
                        true
                    }
                    (ScalarValue::Float64(Some(left)), ScalarValue::Float64(Some(right)))
                        if left.is_nan() && right.is_nan() =>
                    {
                        true
                    }
                    _ => left == right,
                })
    }
}

impl Eq for GroupKey {}

pub(super) async fn execute(
    session: &ConnectSession,
    plan: &proto::GroupMap,
) -> Result<NativeQuery, ConnectError> {
    if plan.initial_input.is_some()
        || plan.is_map_groups_with_state.unwrap_or(false)
        || plan.state_schema.is_some()
        || plan.transform_with_state_info.is_some()
    {
        return Err(ConnectError::UnsupportedPlan(
            "GroupMap stateful execution is not supported by the local batch engine".into(),
        ));
    }
    if !plan.sorting_expressions.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "GroupMap sorting expressions are not supported by the local Python worker".into(),
        ));
    }
    if plan.grouping_expressions.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "GroupedData.applyInPandas/applyInArrow requires at least one grouping expression"
                .into(),
        ));
    }
    let input_relation = plan
        .input
        .as_deref()
        .ok_or_else(|| ConnectError::UnsupportedPlan("GroupMap has no input relation".into()))?;
    let function = plan
        .func
        .as_ref()
        .ok_or_else(|| ConnectError::UnsupportedPlan("GroupMap has no inline function".into()))?;
    if function.is_distinct {
        return Err(ConnectError::UnsupportedPlan(
            "GroupMap does not accept distinct execution yet".into(),
        ));
    }
    // function.arguments carry grouping-column binding references for
    // grouped-map eval types; the worker receives only the key/pdf.
    let Some(proto::common_inline_user_defined_function::Function::PythonUdf(python)) =
        function.function.as_ref()
    else {
        return Err(ConnectError::UnsupportedPlan(
            "GroupedData.applyInPandas/applyInArrow supports Python callbacks only; JVM UDFs remain in the postponed plugin"
                .into(),
        ));
    };
    if !matches!(
        python.eval_type,
        SQL_GROUPED_MAP_PANDAS_UDF
            | SQL_GROUPED_MAP_PANDAS_ITER_UDF
            | SQL_GROUPED_MAP_ARROW_UDF
            | SQL_GROUPED_MAP_ARROW_ITER_UDF
    ) {
        return Err(ConnectError::UnsupportedPlan(format!(
            "GroupedData.applyInPandas/applyInArrow supports eval types {SQL_GROUPED_MAP_PANDAS_UDF}, {SQL_GROUPED_MAP_PANDAS_ITER_UDF}, {SQL_GROUPED_MAP_ARROW_UDF}, and {SQL_GROUPED_MAP_ARROW_ITER_UDF}, received {}",
            python.eval_type
        )));
    }
    if !python.additional_includes.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "GroupedData.applyInPandas/applyInArrow additional_includes are not supported by the local worker".into(),
        ));
    }
    if python.command.len() > MAX_COMMAND_BYTES {
        return Err(ConnectError::UnsupportedPlan(format!(
            "GroupMap command exceeds local limit of {MAX_COMMAND_BYTES} bytes"
        )));
    }
    let output_type = python.output_type.as_ref().ok_or_else(|| {
        ConnectError::UnsupportedPlan("GroupMap function has no output schema".into())
    })?;
    let output_type = connect_data_type(output_type)?;
    let DataType::Struct(fields) = output_type else {
        return Err(ConnectError::UnsupportedPlan(
            "GroupedData.applyInPandas/applyInArrow output type must be a StructType".into(),
        ));
    };
    let output_schema = Arc::new(Schema::new(fields));

    let input = session.plan_relation(input_relation).await?;
    let input_schema = input.arrow_schema();
    let input_partitions = input.collect_partitioned().await?;
    let grouping = plan
        .grouping_expressions
        .iter()
        .map(|expression| connect_expression(expression, &session.sql))
        .collect::<Result<Vec<_>, _>>()?;
    let key_batches = input
        .select(grouping)
        .map_err(ConnectError::Sql)?
        .collect_partitioned()
        .await?;
    if key_batches.len() != input_partitions.len() {
        return Err(ConnectError::UnsupportedPlan(
            "GroupMap key projection changed the number of input partitions".into(),
        ));
    }

    let mut source_batches = Vec::new();
    let mut group_rows: Vec<GroupRows> = Vec::new();
    let mut group_indices = HashMap::<GroupKey, usize>::new();
    let mut total_rows = 0_usize;
    let mut total_batches = 0_usize;
    let mut total_bytes = 0_usize;
    for (partition_index, (partition, key_partition)) in
        input_partitions.iter().zip(&key_batches).enumerate()
    {
        let input_partition_rows = partition.iter().map(RecordBatch::num_rows).sum::<usize>();
        let key_partition_rows = key_partition
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>();
        if input_partition_rows != key_partition_rows {
            return Err(ConnectError::UnsupportedPlan(
                "GroupMap key projection changed the number of rows".into(),
            ));
        }
        let mut partition_keys = Vec::with_capacity(key_partition_rows);
        for batch in key_partition {
            for row in 0..batch.num_rows() {
                let key = GroupKey(
                    batch
                        .columns()
                        .iter()
                        .map(|column| ScalarValue::try_from_array(column, row))
                        .collect::<datafusion::common::Result<Vec<_>>>()?
                        .into_iter()
                        .map(normalize_group_key)
                        .collect(),
                );
                partition_keys.push(key);
            }
        }
        let mut key_index = 0_usize;
        for batch in partition {
            total_rows = total_rows.saturating_add(batch.num_rows());
            total_batches = total_batches.saturating_add(1);
            total_bytes = total_bytes.saturating_add(batch.get_array_memory_size());
            if total_rows > MAX_ROWS || total_batches > MAX_BATCHES || total_bytes > MAX_ARROW_BYTES
            {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "GroupMap input exceeds local limit ({MAX_ROWS} rows, {MAX_BATCHES} batches, {MAX_ARROW_BYTES} Arrow bytes)"
                )));
            }
            let batch_index = source_batches.len();
            for row in 0..batch.num_rows() {
                let key = partition_keys.get(key_index).ok_or_else(|| {
                    ConnectError::UnsupportedPlan(
                        "GroupMap key projection ended before its input rows".into(),
                    )
                })?;
                key_index += 1;
                let group_index = match group_indices.get(key) {
                    Some(index) => *index,
                    None => {
                        if group_rows.len() >= MAX_GROUPS {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "GroupMap exceeds local limit of {MAX_GROUPS} groups"
                            )));
                        }
                        let index = group_rows.len();
                        group_rows.push(GroupRows {
                            key: key.clone(),
                            rows: Vec::new(),
                        });
                        group_indices.insert(key.clone(), index);
                        index
                    }
                };
                group_rows[group_index].rows.push((batch_index, row));
            }
            source_batches.push(batch.clone());
        }
        if key_index != partition_keys.len() {
            return Err(ConnectError::UnsupportedPlan(format!(
                "GroupMap key projection did not align with input partition {partition_index}"
            )));
        }
    }

    let mut output_batches = Vec::new();
    let mut total_output_rows = 0_usize;
    let mut total_output_bytes = 0_usize;
    let mut total_output_batches = 0_usize;
    for group in group_rows {
        let batches = group_record_batches(&input_schema, &source_batches, &group.rows)?;
        let (input_ipc, input_rows, input_bytes) = encode_group(&input_schema, &batches)?;
        if input_rows > MAX_GROUP_ROWS || input_bytes > MAX_GROUP_ARROW_BYTES {
            return Err(ConnectError::UnsupportedPlan(format!(
                "GroupMap group exceeds local limit ({MAX_GROUP_ROWS} rows, {MAX_GROUP_ARROW_BYTES} Arrow bytes)"
            )));
        }
        let key_ipc = encode_group_key(&group.key.0)?;
        let schema_ipc = encode_schema(&output_schema)?;
        let output_ipc = run_worker(
            &function.function_name,
            &python.command,
            &python.python_ver,
            python.eval_type,
            &input_ipc,
            &key_ipc,
            &schema_ipc,
        )?;
        let group_output = decode_group(&function.function_name, &output_schema, &output_ipc)?;
        for batch in group_output {
            total_output_rows = total_output_rows.saturating_add(batch.num_rows());
            total_output_bytes = total_output_bytes.saturating_add(batch.get_array_memory_size());
            total_output_batches = total_output_batches.saturating_add(1);
            if total_output_rows > MAX_ROWS
                || total_output_bytes > MAX_ARROW_BYTES
                || total_output_batches > MAX_BATCHES
            {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "GroupMap output exceeds local limit ({MAX_ROWS} rows, {MAX_BATCHES} batches, {MAX_ARROW_BYTES} Arrow bytes)"
                )));
            }
            output_batches.push(batch);
        }
    }
    session
        .sql
        .read_batches(output_schema, vec![output_batches])
        .map_err(ConnectError::Sql)
}

pub(super) async fn execute_with_state(
    session: &ConnectSession,
    plan: &proto::ApplyInPandasWithState,
) -> Result<NativeQuery, ConnectError> {
    if plan.grouping_expressions.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "applyInPandasWithState requires at least one grouping expression".into(),
        ));
    }
    let input_relation = plan
        .input
        .as_deref()
        .ok_or_else(|| ConnectError::UnsupportedPlan("ApplyInPandasWithState has no input relation".into()))?;
    let function = plan
        .func
        .as_ref()
        .ok_or_else(|| ConnectError::UnsupportedPlan("ApplyInPandasWithState has no inline function".into()))?;
    let Some(proto::common_inline_user_defined_function::Function::PythonUdf(python)) =
        function.function.as_ref()
    else {
        return Err(ConnectError::UnsupportedPlan(
            "applyInPandasWithState supports Python callbacks only".into(),
        ));
    };
    if python.eval_type != SQL_GROUPED_MAP_PANDAS_UDF_WITH_STATE {
        return Err(ConnectError::UnsupportedPlan(format!(
            "applyInPandasWithState supports eval type {SQL_GROUPED_MAP_PANDAS_UDF_WITH_STATE}, received {}",
            python.eval_type
        )));
    }
    if !python.additional_includes.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "applyInPandasWithState additional_includes are not supported by the local worker".into(),
        ));
    }
    if python.command.len() > MAX_COMMAND_BYTES {
        return Err(ConnectError::UnsupportedPlan(format!(
            "applyInPandasWithState command exceeds local limit of {MAX_COMMAND_BYTES} bytes"
        )));
    }
    let output_schema = super::parse_spark_schema(&plan.output_schema)?;
    let input = session.plan_relation(input_relation).await?;
    let input_schema = input.arrow_schema();
    let input_partitions = input.collect_partitioned().await?;
    let grouping = plan
        .grouping_expressions
        .iter()
        .map(|expression| connect_expression(expression, &session.sql))
        .collect::<Result<Vec<_>, _>>()?;
    let key_batches = input
        .select(grouping)
        .map_err(ConnectError::Sql)?
        .collect_partitioned()
        .await?;
    if key_batches.len() != input_partitions.len() {
        return Err(ConnectError::UnsupportedPlan(
            "applyInPandasWithState key projection changed the number of input partitions".into(),
        ));
    }
    let mut source_batches = Vec::new();
    let mut group_rows: Vec<GroupRows> = Vec::new();
    let mut group_indices = HashMap::<GroupKey, usize>::new();
    let mut total_rows = 0_usize;
    let mut total_batches = 0_usize;
    let mut total_bytes = 0_usize;
    for (partition_index, (partition, key_partition)) in
        input_partitions.iter().zip(&key_batches).enumerate()
    {
        let input_partition_rows = partition.iter().map(RecordBatch::num_rows).sum::<usize>();
        let key_partition_rows = key_partition
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>();
        if input_partition_rows != key_partition_rows {
            return Err(ConnectError::UnsupportedPlan(
                "applyInPandasWithState key projection changed the number of rows".into(),
            ));
        }
        let mut partition_keys = Vec::with_capacity(key_partition_rows);
        for batch in key_partition {
            for row in 0..batch.num_rows() {
                let key = GroupKey(
                    batch
                        .columns()
                        .iter()
                        .map(|column| ScalarValue::try_from_array(column, row))
                        .collect::<datafusion::common::Result<Vec<_>>>()?
                        .into_iter()
                        .map(normalize_group_key)
                        .collect(),
                );
                partition_keys.push(key);
            }
        }
        let mut key_index = 0_usize;
        for batch in partition {
            total_rows = total_rows.saturating_add(batch.num_rows());
            total_batches = total_batches.saturating_add(1);
            total_bytes = total_bytes.saturating_add(batch.get_array_memory_size());
            if total_rows > MAX_ROWS || total_batches > MAX_BATCHES || total_bytes > MAX_ARROW_BYTES
            {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "applyInPandasWithState input exceeds local limit ({MAX_ROWS} rows, {MAX_BATCHES} batches, {MAX_ARROW_BYTES} Arrow bytes)"
                )));
            }
            let batch_index = source_batches.len();
            for row in 0..batch.num_rows() {
                let key = partition_keys.get(key_index).ok_or_else(|| {
                    ConnectError::UnsupportedPlan(
                        "applyInPandasWithState key projection ended before its input rows".into(),
                    )
                })?;
                key_index += 1;
                let group_index = match group_indices.get(key) {
                    Some(index) => *index,
                    None => {
                        if group_rows.len() >= MAX_GROUPS {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "applyInPandasWithState exceeds local limit of {MAX_GROUPS} groups"
                            )));
                        }
                        let index = group_rows.len();
                        group_rows.push(GroupRows {
                            key: key.clone(),
                            rows: Vec::new(),
                        });
                        group_indices.insert(key.clone(), index);
                        index
                    }
                };
                group_rows[group_index].rows.push((batch_index, row));
            }
            source_batches.push(batch.clone());
        }
        if key_index != partition_keys.len() {
            return Err(ConnectError::UnsupportedPlan(
                format!("applyInPandasWithState key projection did not align with input partition {partition_index}")
            ));
        }
    }

    let mut output_batches = Vec::new();
    let mut total_output_rows = 0_usize;
    let mut total_output_bytes = 0_usize;
    let mut total_output_batches = 0_usize;
    for group in group_rows {
        let batches = group_record_batches(&input_schema, &source_batches, &group.rows)?;
        let (input_ipc, input_rows, input_bytes) = encode_group(&input_schema, &batches)?;
        if input_rows > MAX_GROUP_ROWS || input_bytes > MAX_GROUP_ARROW_BYTES {
            return Err(ConnectError::UnsupportedPlan(format!(
                "applyInPandasWithState group exceeds local limit ({MAX_GROUP_ROWS} rows, {MAX_GROUP_ARROW_BYTES} Arrow bytes)"
            )));
        }
        let key_ipc = encode_group_key(&group.key.0)?;
        let schema_ipc = encode_schema(&output_schema)?;
        let output_ipc = run_worker(
            &function.function_name,
            &python.command,
            &python.python_ver,
            python.eval_type,
            &input_ipc,
            &key_ipc,
            &schema_ipc,
        )?;
        let group_output = decode_group(&function.function_name, &output_schema, &output_ipc)?;
        for batch in group_output {
            total_output_rows = total_output_rows.saturating_add(batch.num_rows());
            total_output_bytes = total_output_bytes.saturating_add(batch.get_array_memory_size());
            total_output_batches = total_output_batches.saturating_add(1);
            if total_output_rows > MAX_ROWS
                || total_output_bytes > MAX_ARROW_BYTES
                || total_output_batches > MAX_BATCHES
            {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "applyInPandasWithState output exceeds local limit ({MAX_ROWS} rows, {MAX_BATCHES} batches, {MAX_ARROW_BYTES} Arrow bytes)"
                )));
            }
            output_batches.push(batch);
        }
    }
    session
        .sql
        .read_batches(output_schema, vec![output_batches])
        .map_err(ConnectError::Sql)
}

pub(super) fn normalize_group_key(value: ScalarValue) -> ScalarValue {
    match value {
        ScalarValue::Float16(Some(value)) if value.is_nan() => {
            ScalarValue::Float16(Some(half::f16::NAN))
        }
        ScalarValue::Float16(Some(value)) if value == half::f16::ZERO => {
            ScalarValue::Float16(Some(half::f16::ZERO))
        }
        ScalarValue::Float32(Some(value)) if value.is_nan() => ScalarValue::Float32(Some(f32::NAN)),
        ScalarValue::Float32(Some(value)) if value == 0.0 => ScalarValue::Float32(Some(0.0)),
        ScalarValue::Float64(Some(value)) if value.is_nan() => ScalarValue::Float64(Some(f64::NAN)),
        ScalarValue::Float64(Some(value)) if value == 0.0 => ScalarValue::Float64(Some(0.0)),
        value => value,
    }
}

pub(super) fn group_record_batches(
    schema: &SchemaRef,
    source_batches: &[RecordBatch],
    rows: &[(usize, usize)],
) -> Result<Vec<RecordBatch>, ConnectError> {
    let mut indices_by_batch = HashMap::<usize, Vec<u32>>::new();
    for (batch_index, row) in rows {
        let row = u32::try_from(*row).map_err(|_| {
            ConnectError::UnsupportedPlan("GroupMap row index exceeds UInt32".into())
        })?;
        indices_by_batch.entry(*batch_index).or_default().push(row);
    }
    let mut batches = Vec::with_capacity(indices_by_batch.len());
    let mut ordered_indices = indices_by_batch.into_iter().collect::<Vec<_>>();
    ordered_indices.sort_by_key(|(batch_index, _)| *batch_index);
    for (batch_index, indices) in ordered_indices {
        let source = source_batches.get(batch_index).ok_or_else(|| {
            ConnectError::UnsupportedPlan("GroupMap row points outside input batches".into())
        })?;
        let indices = UInt32Array::from(indices);
        let columns = source
            .columns()
            .iter()
            .map(|column| take(column.as_ref(), &indices, None).map_err(ConnectError::Arrow))
            .collect::<Result<Vec<_>, _>>()?;
        batches.push(RecordBatch::try_new(Arc::clone(schema), columns)?);
    }
    Ok(batches)
}

pub(super) fn encode_group(
    schema: &SchemaRef,
    batches: &[RecordBatch],
) -> Result<(Vec<u8>, usize, usize), ConnectError> {
    let mut output = Vec::new();
    let mut rows = 0_usize;
    let mut bytes = 0_usize;
    {
        let mut writer = StreamWriter::try_new(&mut output, schema.as_ref())?;
        for batch in batches {
            rows = rows.saturating_add(batch.num_rows());
            bytes = bytes.saturating_add(batch.get_array_memory_size());
            if rows > MAX_GROUP_ROWS || bytes > MAX_GROUP_ARROW_BYTES {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "GroupMap group exceeds local limit ({MAX_GROUP_ROWS} rows, {MAX_GROUP_ARROW_BYTES} Arrow bytes)"
                )));
            }
            writer.write(batch)?;
        }
        writer.finish()?;
    }
    if output.len() > MAX_GROUP_ARROW_BYTES {
        return Err(ConnectError::UnsupportedPlan(format!(
            "GroupMap input IPC exceeds local limit of {MAX_GROUP_ARROW_BYTES} bytes"
        )));
    }
    Ok((output, rows, bytes))
}

pub(super) fn encode_schema(schema: &SchemaRef) -> Result<Vec<u8>, ConnectError> {
    let mut output = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut output, schema.as_ref())?;
        writer.finish()?;
    }
    Ok(output)
}

pub(super) fn encode_group_key(values: &[ScalarValue]) -> Result<Vec<u8>, ConnectError> {
    let fields = values
        .iter()
        .enumerate()
        .map(|(index, value)| {
            datafusion::arrow::datatypes::Field::new(
                format!("key_{index}"),
                value.data_type(),
                true,
            )
        })
        .collect::<Vec<_>>();
    let columns = values
        .iter()
        .cloned()
        .map(|value| ScalarValue::iter_to_array(std::iter::once(value)).map_err(ConnectError::Sql))
        .collect::<Result<Vec<_>, _>>()?;
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), columns)?;
    let mut output = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut output, schema.as_ref())?;
        writer.write(&batch)?;
        writer.finish()?;
    }
    if output.len() > MAX_GROUP_ARROW_BYTES {
        return Err(ConnectError::UnsupportedPlan(format!(
            "GroupMap key IPC exceeds local limit of {MAX_GROUP_ARROW_BYTES} bytes"
        )));
    }
    Ok(output)
}

pub(super) fn decode_group(
    name: &str,
    schema: &SchemaRef,
    data: &[u8],
) -> Result<Vec<RecordBatch>, ConnectError> {
    let reader = StreamReader::try_new(Cursor::new(data), None)?;
    if reader.schema().as_ref() != schema.as_ref() {
        return Err(ConnectError::UnsupportedPlan(format!(
            "GroupMap {name} output schema does not match the declared Spark schema"
        )));
    }
    reader
        .map(|batch| batch.map_err(ConnectError::Arrow))
        .collect()
}

fn run_worker(
    function_name: &str,
    command: &[u8],
    python_version: &str,
    eval_type: i32,
    input_ipc: &[u8],
    key_ipc: &[u8],
    schema_ipc: &[u8],
) -> Result<Vec<u8>, ConnectError> {
    let executable =
        std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|| "python3".into());
    let mut child = crate::python_udf::worker_command(&executable)
        .arg("-c")
        .arg(PYTHON_GROUP_MAP_SCRIPT)
        .arg(python_version)
        .arg(eval_type.to_string())
        .arg(MAX_GROUP_ARROW_BYTES.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "could not start Python GroupMap worker for {function_name}: {error}"
            ))
        })?;
    let Some(mut stdin) = child.stdin.take() else {
        return Err(ConnectError::UnsupportedPlan(
            "Python GroupMap worker has no stdin".into(),
        ));
    };
    write_hex(&mut stdin, command).map_err(|error| {
        ConnectError::UnsupportedPlan(format!(
            "could not write Python GroupMap command for {function_name}: {error}"
        ))
    })?;
    stdin
        .write_all(b"\n")
        .and_then(|_| write_frame(&mut stdin, input_ipc))
        .and_then(|_| write_frame(&mut stdin, key_ipc))
        .and_then(|_| write_frame(&mut stdin, schema_ipc))
        .map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "could not write Python GroupMap input for {function_name}: {error}"
            ))
        })?;
    drop(stdin);
    let output = child.wait_with_output().map_err(|error| {
        ConnectError::UnsupportedPlan(format!(
            "could not wait for Python GroupMap worker {function_name}: {error}"
        ))
    })?;
    if !output.status.success() {
        let message = String::from_utf8_lossy(&output.stderr).trim().to_owned();
        return Err(ConnectError::UnsupportedPlan(format!(
            "Python GroupMap worker {function_name} failed: {message}"
        )));
    }
    if output.stdout.len() > MAX_GROUP_ARROW_BYTES {
        return Err(ConnectError::UnsupportedPlan(format!(
            "Python GroupMap output exceeds local limit of {MAX_GROUP_ARROW_BYTES} bytes"
        )));
    }
    Ok(output.stdout)
}

fn write_frame(writer: &mut impl Write, payload: &[u8]) -> std::io::Result<()> {
    writer.write_all(&(payload.len() as u64).to_be_bytes())?;
    writer.write_all(payload)
}

fn write_hex(writer: &mut impl Write, payload: &[u8]) -> std::io::Result<()> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in payload {
        writer.write_all(&[HEX[(byte >> 4) as usize], HEX[(byte & 0x0f) as usize]])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{GroupKey, normalize_group_key};
    use datafusion::common::ScalarValue;
    use half::f16;
    use std::hash::{Hash, Hasher};

    fn assert_equal_key_and_hash(left: GroupKey, right: GroupKey) {
        assert_eq!(left, right);

        let mut left_hash = std::collections::hash_map::DefaultHasher::new();
        left.hash(&mut left_hash);
        let mut right_hash = std::collections::hash_map::DefaultHasher::new();
        right.hash(&mut right_hash);
        assert_eq!(left_hash.finish(), right_hash.finish());
    }

    #[test]
    fn group_key_normalizes_nan_payloads_before_hashing() {
        assert_equal_key_and_hash(
            GroupKey(vec![normalize_group_key(ScalarValue::Float64(Some(
                f64::from_bits(0x7ff8_0000_0000_0001),
            )))]),
            GroupKey(vec![normalize_group_key(ScalarValue::Float64(Some(
                f64::from_bits(0x7ff8_0000_0000_0002),
            )))]),
        );
        assert_equal_key_and_hash(
            GroupKey(vec![normalize_group_key(ScalarValue::Float32(Some(
                f32::from_bits(0x7fc0_0001),
            )))]),
            GroupKey(vec![normalize_group_key(ScalarValue::Float32(Some(
                f32::from_bits(0x7fc0_0002),
            )))]),
        );
        assert_equal_key_and_hash(
            GroupKey(vec![normalize_group_key(ScalarValue::Float16(Some(
                f16::from_bits(0x7e01),
            )))]),
            GroupKey(vec![normalize_group_key(ScalarValue::Float16(Some(
                f16::from_bits(0xfe01),
            )))]),
        );
    }

    #[test]
    fn group_key_normalizes_negative_zero_before_hashing() {
        assert_equal_key_and_hash(
            GroupKey(vec![normalize_group_key(ScalarValue::Float16(Some(
                f16::from_bits(0x8000),
            )))]),
            GroupKey(vec![normalize_group_key(ScalarValue::Float16(Some(
                f16::ZERO,
            )))]),
        );
        assert_equal_key_and_hash(
            GroupKey(vec![normalize_group_key(ScalarValue::Float32(Some(-0.0)))]),
            GroupKey(vec![normalize_group_key(ScalarValue::Float32(Some(0.0)))]),
        );
        assert_equal_key_and_hash(
            GroupKey(vec![normalize_group_key(ScalarValue::Float64(Some(-0.0)))]),
            GroupKey(vec![normalize_group_key(ScalarValue::Float64(Some(0.0)))]),
        );
    }
}
