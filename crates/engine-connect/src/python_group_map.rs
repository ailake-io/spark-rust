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
use std::process::Stdio;
use std::sync::Arc;

const SQL_GROUPED_MAP_PANDAS_UDF: i32 = 201;
const SQL_GROUPED_MAP_PANDAS_ITER_UDF: i32 = 216;
const SQL_GROUPED_MAP_ARROW_UDF: i32 = 209;
const SQL_GROUPED_MAP_ARROW_ITER_UDF: i32 = 215;
const SQL_GROUPED_MAP_PANDAS_UDF_WITH_STATE: i32 = 208;
const SQL_TRANSFORM_WITH_STATE_PANDAS_UDF: i32 = 211;
const SQL_TRANSFORM_WITH_STATE_PANDAS_INIT_STATE_UDF: i32 = 212;
const SQL_TRANSFORM_WITH_STATE_PYTHON_ROW_UDF: i32 = 213;
const SQL_TRANSFORM_WITH_STATE_PYTHON_ROW_INIT_STATE_UDF: i32 = 214;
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
# Groups arrive one after another, each after a b"G"; b"E" or EOF ends.
_results = os.fdopen(os.dup(_saved_stdout_fd), "wb", buffering=1 << 20)
while sys.stdin.buffer.read(1) == b"G":
    input_ipc = read_frame(sys.stdin.buffer)
    key_ipc = read_frame(sys.stdin.buffer)
    schema_ipc = read_frame(sys.stdin.buffer)
    state_frame = read_frame(sys.stdin.buffer)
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
        batch = pa.RecordBatch.from_arrays([c.combine_chunks() for c in pa.Table.from_pandas(frame, schema=output_schema, preserve_index=False).columns], schema=output_schema)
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
                import json as _json
                import pickle as _pickle
                _st = _json.loads(state_frame.decode("utf-8") or "{}")
                _value = tuple(_pickle.loads(bytes.fromhex(_st["value_hex"]))) if _st.get("value_hex") else None
                _watermark = _st.get("watermark_ms")
                try:
                    from pyspark.sql.streaming.state import GroupState as _GroupState
                    from pyspark.sql.types import Row as _Row
                except ImportError:
                    _Row = lambda *values: tuple(values)
                    class _GroupState:
                        NO_TIMESTAMP = -1
                        def __init__(self, optionalValue, batchProcessingTimeMs, eventTimeWatermarkMs, timeoutConf, hasTimedOut, watermarkPresent, defined, updated, removed, timeoutTimestamp, keyAsUnsafe, valueSchema):
                            self._value = optionalValue
                            self._batch_processing_time_ms = batchProcessingTimeMs
                            self._event_time_watermark_ms = eventTimeWatermarkMs
                            self._timeout_conf = timeoutConf
                            self._has_timed_out = hasTimedOut
                            self._watermark_present = watermarkPresent
                            self._defined = defined
                            self._updated = updated
                            self._removed = removed
                            self._timeout_timestamp = timeoutTimestamp
                            self._old_timeout_timestamp = timeoutTimestamp
                        @property
                        def exists(self):
                            return self._defined
                        @property
                        def get(self):
                            if self._defined:
                                return tuple(self._value)
                            raise ValueError("[STATE_NOT_EXISTS] State is either not defined or has already been removed.")
                        @property
                        def getOption(self):
                            return tuple(self._value) if self._defined else None
                        @property
                        def hasTimedOut(self):
                            return self._has_timed_out
                        @property
                        def oldTimeoutTimestamp(self):
                            return self._old_timeout_timestamp
                        def update(self, newValue):
                            if newValue is None:
                                raise TypeError("[CANNOT_BE_NONE] Argument `newValue` cannot be None.")
                            converted = []
                            for v in newValue:
                                if isinstance(v, np.generic):
                                    v = v.tolist()
                                elif hasattr(v, "to_pytimedelta"):
                                    v = v.to_pytimedelta()
                                elif hasattr(v, "to_pydatetime"):
                                    v = v.to_pydatetime()
                                converted.append(v)
                            self._value = tuple(converted)
                            self._defined, self._updated, self._removed = True, True, False
                        def remove(self):
                            self._defined, self._updated, self._removed = False, False, True
                        def setTimeoutDuration(self, durationMs):
                            if isinstance(durationMs, str):
                                raise TypeError(f"[NOT_EXPECTED_TYPE] The argument `durationMs` is expected to be int, got str.")
                            if self._timeout_conf != "ProcessingTimeTimeout":
                                raise RuntimeError("[CANNOT_WITHOUT] Cannot set timeout duration without enabling processing time timeout in applyInPandasWithState.")
                            if durationMs <= 0:
                                raise ValueError(f"[VALUE_NOT_POSITIVE] Value for `durationMs` must be positive, got '{type(durationMs).__name__}'.")
                            self._timeout_timestamp = durationMs + self._batch_processing_time_ms
                        def setTimeoutTimestamp(self, timestampMs):
                            import datetime
                            if self._timeout_conf != "EventTimeTimeout":
                                raise RuntimeError("[CANNOT_WITHOUT] Cannot set timeout duration without enabling processing time timeout in applyInPandasWithState.")
                            if isinstance(timestampMs, datetime.datetime):
                                timestampMs = timestampMs.timestamp() * 1000
                            if timestampMs <= 0:
                                raise ValueError(f"[VALUE_NOT_POSITIVE] Value for `timestampMs` must be positive, got '{type(timestampMs).__name__}'.")
                            if self._event_time_watermark_ms != -1 and timestampMs < self._event_time_watermark_ms:
                                raise ValueError(f"[INVALID_TIMEOUT_TIMESTAMP] Timeout timestamp ({timestampMs}) cannot be earlier than the current watermark ({self._event_time_watermark_ms}).")
                            self._timeout_timestamp = timestampMs
                        def getCurrentWatermarkMs(self):
                            if not self._watermark_present:
                                raise RuntimeError("[CANNOT_WITHOUT] Cannot get event time watermark timestamp without setting watermark before applyInPandasWithState.")
                            return self._event_time_watermark_ms
                        def getCurrentProcessingTimeMs(self):
                            return self._batch_processing_time_ms
                        def __str__(self):
                            return "GroupState(%s)" % (self.get,) if self._defined else "GroupState(<undefined>)"
                _state = _GroupState(
                    None if _value is None else _Row(*_value),
                    int(_st.get("processing_ms", 0)),
                    -1 if _watermark is None else int(_watermark),
                    _st.get("timeout_conf", "NoTimeout"),
                    bool(_st.get("timed_out", False)),
                    _watermark is not None,
                    _value is not None,
                    False,
                    False,
                    -1,
                    b"",
                    None,
                )
                def _state_iter():
                    if not _st.get("timed_out", False):
                        yield input_value
                _result = function(group_key, _state_iter(), _state)
                for frame in _result:
                    batch = normalize_output(frame)
                    output_bytes += batch.nbytes
                    if output_bytes > max_bytes:
                        raise RuntimeError(f"grouped map output exceeds local limit of {max_bytes} bytes")
                    writer.write_batch(batch)
                if output.tell() > max_bytes:
                    raise RuntimeError(f"grouped map output exceeds local limit of {max_bytes} bytes")
                _state_out = _json.dumps({
                    "value_hex": _pickle.dumps(tuple(_state._value)).hex() if _state._defined else None,
                    "timeout": int(_state._timeout_timestamp),
                }).encode("utf-8")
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
                    # One DataFrame per maxRecordsPerBatch-row batch, as Spark.
                    for _batch in input_batches:
                        yield _batch.to_pandas()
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
    if eval_type == 208:
        _results.write(struct.pack(">Q", len(_state_out)) + _state_out)
    _payload = output.getvalue()
    _results.write(struct.pack(">Q", len(_payload)) + _payload)
    _results.flush()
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
    if plan.is_map_groups_with_state.unwrap_or(false) || plan.transform_with_state_info.is_some() {
        return execute_tws(session, plan).await;
    }
    if plan.initial_input.is_some() || plan.state_schema.is_some() {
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
    let grouping = plan
        .grouping_expressions
        .iter()
        .map(|expression| connect_expression(expression, &session.sql))
        .collect::<Result<Vec<_>, _>>()?;
    // As Spark's FlatMapGroupsInPandasExec: rows sorted by key (DataFusion's
    // sort spills), then each run of equal keys goes to a Python worker.
    let (sorted, key_types) = sorted_by_key(&input, grouping, None)?;
    let streams = sorted.execute_stream_partitioned().await?;
    let pool = GroupPool::new(
        session,
        PYTHON_GROUP_MAP_SCRIPT,
        Layout::Group,
        function.function_name.clone(),
        python,
        vec![Arc::clone(&input_schema)],
        Arc::clone(&output_schema),
    )?;
    let runtime = tokio::runtime::Handle::current();
    let output_batches = tokio::task::spawn_blocking(move || {
        let groups = SortedGroups::new(streams, input_schema, &key_types, runtime)?;
        pool.run(groups.map(|group| group.map(|(_, key, rows)| (key, vec![rows]))))
    })
    .await
    .map_err(|error| ConnectError::UnsupportedPlan(format!("GroupMap workers panicked: {error}")))??;
    session
        .sql
        .read_batches(output_schema, vec![output_batches])
        .map_err(ConnectError::Sql)
}

/// `input` with its grouping keys appended and sorted by them; the key
/// types. Float keys are normalized as Spark's NormalizeFloatingNumbers
/// does (-0.0 is 0.0, every NaN one NaN), so equal keys sort together.
/// `cast_to` gives the key types of the other side of a cogroup.
// ponytail: floats nested in struct or array keys are not normalized.
pub(super) fn sorted_by_key(
    input: &NativeQuery,
    grouping: Vec<engine_sql::Expr>,
    cast_to: Option<&[DataType]>,
) -> Result<(NativeQuery, Vec<DataType>), ConnectError> {
    use datafusion::logical_expr::{cast, lit, when};
    use datafusion::prelude::ident;
    let names = (0..grouping.len()).map(|index| format!("__spark_rust_group_key_{index}")).collect::<Vec<_>>();
    let keys = grouping
        .into_iter()
        .enumerate()
        .map(|(index, expression)| match cast_to.and_then(|types| types.get(index)) {
            Some(data_type) => cast(expression, data_type.clone()),
            None => expression,
        });
    let keyed = input.with_columns(names.iter().cloned().zip(keys).collect()).map_err(ConnectError::Sql)?;
    let schema = keyed.arrow_schema();
    let key_types = schema.fields()[schema.fields().len() - names.len()..]
        .iter()
        .map(|field| field.data_type().clone())
        .collect::<Vec<_>>();
    let normalized = names
        .iter()
        .zip(&key_types)
        .filter_map(|(name, data_type)| {
            let (nan, zero) = match data_type {
                DataType::Float32 => (lit(f32::NAN), lit(0.0_f32)),
                DataType::Float64 => (lit(f64::NAN), lit(0.0_f64)),
                _ => return None,
            };
            let key = ident(name);
            let normalized = when(datafusion::functions::math::expr_fn::isnan(key.clone()), nan)
                .when(key.clone().eq(zero.clone()), zero)
                .otherwise(key);
            Some(normalized.map(|expression| (name.clone(), expression)))
        })
        .collect::<datafusion::common::Result<Vec<_>>>()
        .map_err(ConnectError::Sql)?;
    let keyed = if normalized.is_empty() {
        keyed
    } else {
        keyed.with_columns(normalized).map_err(ConnectError::Sql)?
    };
    let sorted = keyed
        .sort(names.iter().map(|name| datafusion::logical_expr::SortExpr::new(ident(name), true, true)).collect())
        .map_err(ConnectError::Sql)?;
    Ok((sorted, key_types))
}

/// One group from [`SortedGroups`]: its key in Arrow's row format (which
/// orders as the sort did), its key values and its rows.
pub(super) type SortedGroup = (datafusion::arrow::row::OwnedRow, Vec<ScalarValue>, Vec<RecordBatch>);

/// The runs of equal keys in key-sorted streams whose trailing columns are
/// the keys ([`sorted_by_key`]), as the streams go.
pub(super) struct SortedGroups {
    streams: std::vec::IntoIter<datafusion::physical_plan::SendableRecordBatchStream>,
    current: Option<datafusion::physical_plan::SendableRecordBatchStream>,
    runtime: tokio::runtime::Handle,
    schema: SchemaRef,
    converter: datafusion::arrow::row::RowConverter,
    pieces: std::collections::VecDeque<SortedGroup>,
    pending: Option<SortedGroup>,
}

impl SortedGroups {
    /// `schema`: the rows without their key columns.
    pub(super) fn new(
        streams: Vec<datafusion::physical_plan::SendableRecordBatchStream>,
        schema: SchemaRef,
        key_types: &[DataType],
        runtime: tokio::runtime::Handle,
    ) -> Result<Self, ConnectError> {
        let converter = datafusion::arrow::row::RowConverter::new(
            key_types.iter().map(|data_type| datafusion::arrow::row::SortField::new(data_type.clone())).collect(),
        )?;
        Ok(Self {
            streams: streams.into_iter(),
            current: None,
            runtime,
            schema,
            converter,
            pieces: Default::default(),
            pending: None,
        })
    }

    /// Splits the next batch into runs of equal keys; `false` at the end.
    fn pull(&mut self) -> Result<bool, ConnectError> {
        use futures::StreamExt;
        loop {
            let Some(stream) = self.current.as_mut() else {
                match self.streams.next() {
                    Some(stream) => self.current = Some(stream),
                    None => return Ok(false),
                }
                continue;
            };
            let Some(batch) = self.runtime.block_on(stream.next()) else {
                self.current = None;
                continue;
            };
            let batch = batch?;
            if batch.num_rows() == 0 {
                continue;
            }
            let columns = self.schema.fields().len();
            let keys = &batch.columns()[columns..];
            let rows = RecordBatch::try_new(Arc::clone(&self.schema), batch.columns()[..columns].to_vec())?;
            let encoded = self.converter.convert_columns(keys)?;
            for range in datafusion::arrow::compute::partition(keys)?.ranges() {
                let values = keys
                    .iter()
                    .map(|column| ScalarValue::try_from_array(column, range.start))
                    .collect::<datafusion::common::Result<Vec<_>>>()?;
                self.pieces.push_back((
                    encoded.row(range.start).owned(),
                    values,
                    vec![rows.slice(range.start, range.end - range.start)],
                ));
            }
            return Ok(true);
        }
    }
}

impl Iterator for SortedGroups {
    type Item = Result<SortedGroup, ConnectError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(piece) = self.pieces.pop_front() {
                // A run may continue in the next batch.
                match self.pending.as_mut() {
                    Some(pending) if pending.0 == piece.0 => pending.2.extend(piece.2),
                    _ => {
                        if let Some(done) = self.pending.replace(piece) {
                            return Some(Ok(done));
                        }
                    }
                }
                continue;
            }
            match self.pull() {
                Ok(true) => {}
                Ok(false) => return self.pending.take().map(Ok),
                Err(error) => return Some(Err(error)),
            }
        }
    }
}

/// The frames a worker script reads per group.
#[derive(Clone, Copy)]
pub(super) enum Layout {
    /// rows, key, output schema, state.
    Group,
    /// left rows, right rows, key, output schema.
    Cogroup,
}

/// Runs one grouped or cogrouped map function on a pool of Python
/// processes, each taking many groups.
pub(super) struct GroupPool {
    script: &'static str,
    layout: Layout,
    function_name: String,
    command: Vec<u8>,
    python_version: String,
    eval_type: i32,
    schema_ipc: Vec<u8>,
    input_schemas: Vec<SchemaRef>,
    output_schema: SchemaRef,
    batch_rows: Option<usize>,
    output: crate::python_map_partitions::OutputBudget,
}

/// One group: its index in key order, the rows of each input and its key.
type GroupJob = (usize, Vec<Vec<RecordBatch>>, Vec<ScalarValue>);

impl GroupPool {
    pub(super) fn new(
        session: &ConnectSession,
        script: &'static str,
        layout: Layout,
        function_name: String,
        python: &proto::PythonUdf,
        input_schemas: Vec<SchemaRef>,
        output_schema: SchemaRef,
    ) -> Result<Self, ConnectError> {
        Ok(Self {
            script,
            layout,
            function_name,
            command: python.command.clone(),
            python_version: python.python_ver.clone(),
            eval_type: python.eval_type,
            schema_ipc: encode_schema(&output_schema)?,
            input_schemas,
            output_schema,
            batch_rows: crate::python_map_partitions::max_records_per_batch(session),
            output: crate::python_map_partitions::OutputBudget::new(),
        })
    }

    /// Output batches in key order.
    pub(super) fn run(
        &self,
        groups: impl Iterator<Item = Result<(Vec<ScalarValue>, Vec<Vec<RecordBatch>>), ConnectError>>,
    ) -> Result<Vec<RecordBatch>, ConnectError> {
        let workers = crate::python_map_partitions::python_worker_concurrency();
        std::thread::scope(|scope| {
            let mut senders: Vec<std::sync::mpsc::SyncSender<GroupJob>> = Vec::new();
            let mut handles = Vec::new();
            let mut produced = Ok(());
            for (index, group) in groups.enumerate() {
                let (key, sides) = match group {
                    Ok(group) => group,
                    Err(error) => {
                        produced = Err(error);
                        break;
                    }
                };
                let slot = index % workers;
                if slot == senders.len() {
                    // Workers start as groups arrive: no group, no process.
                    let (sender, receiver) = std::sync::mpsc::sync_channel::<GroupJob>(2);
                    senders.push(sender);
                    handles.push(scope.spawn(move || self.worker(receiver)));
                }
                if senders[slot].send((index, sides, key)).is_err() {
                    // That worker failed; its error is reported below.
                    break;
                }
            }
            drop(senders);
            let mut outputs = Vec::new();
            let mut failure = None;
            for handle in handles {
                match handle.join() {
                    Ok(Ok(groups)) => outputs.extend(groups),
                    Ok(Err(error)) => failure = failure.or(Some(error)),
                    Err(_) => failure = failure.or(Some(ConnectError::UnsupportedPlan("Python GroupMap worker thread panicked".into()))),
                }
            }
            if let Some(error) = failure {
                return Err(error);
            }
            produced?;
            outputs.sort_by_key(|(index, _)| *index);
            Ok(outputs.into_iter().flat_map(|(_, batches)| batches).collect())
        })
    }

    /// Writes one group's frames.
    fn write_group(&self, stdin: &mut impl Write, sides: &[Vec<RecordBatch>], key: &[ScalarValue]) -> Result<(), String> {
        let mut frames = Vec::with_capacity(4);
        for (schema, rows) in self.input_schemas.iter().zip(sides) {
            let rows = self.split(schema, rows).map_err(|error| error.to_string())?;
            frames.push(encode_batches(schema, &rows).map_err(|error| error.to_string())?);
        }
        let key = encode_group_key(key).map_err(|error| error.to_string())?;
        match self.layout {
            Layout::Group => frames.extend([key, self.schema_ipc.clone(), Vec::new()]),
            Layout::Cogroup => frames.extend([key, self.schema_ipc.clone()]),
        }
        stdin.write_all(b"G").map_err(|error| error.to_string())?;
        for frame in &frames {
            write_frame(stdin, frame).map_err(|error| error.to_string())?;
        }
        Ok(())
    }

    /// One Python process: feeds it the groups it receives, returns each
    /// group's output with the group's index.
    fn worker(&self, groups: std::sync::mpsc::Receiver<GroupJob>) -> Result<Vec<(usize, Vec<RecordBatch>)>, ConnectError> {
        let name = self.function_name.as_str();
        let failed = |detail: String| ConnectError::UnsupportedPlan(detail);
        let executable =
            std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|| "python3".into());
        let mut child = crate::python_udf::worker_command(&executable)
            .arg("-c")
            .arg(self.script)
            .arg(&self.python_version)
            .arg(self.eval_type.to_string())
            .arg(self.output.remaining().to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| failed(format!("could not start Python worker for {name}: {error}")))?;
        let stdin = child.stdin.take().ok_or_else(|| failed("Python worker has no stdin".into()))?;
        let stdout = child.stdout.take().ok_or_else(|| failed("Python worker has no stdout".into()))?;
        let mut stderr = child.stderr.take().ok_or_else(|| failed("Python worker has no stderr".into()))?;
        let (fed, outputs, stderr_text, killed) = std::thread::scope(|scope| {
            let feeder = scope.spawn(move || -> Result<Vec<usize>, String> {
                let mut stdin = std::io::BufWriter::with_capacity(1 << 20, stdin);
                let mut order = Vec::new();
                write_hex(&mut stdin, &self.command).and_then(|()| stdin.write_all(b"\n")).map_err(|error| error.to_string())?;
                for (index, sides, key) in groups {
                    self.write_group(&mut stdin, &sides, &key)?;
                    order.push(index);
                }
                stdin.write_all(b"E").and_then(|()| stdin.flush()).map_err(|error| error.to_string())?;
                Ok(order)
            });
            let errors = scope.spawn(move || {
                let mut text = String::new();
                let _ = std::io::Read::read_to_string(&mut stderr, &mut text);
                text
            });
            let outputs = self.read_outputs(stdout);
            // Unread output would block the worker, and the feeder with it;
            // a worker killed here failed for this reason.
            let killed = outputs.is_err() && matches!(child.try_wait(), Ok(None)) && child.kill().is_ok();
            let fed = feeder.join().unwrap_or_else(|_| Err("input thread panicked".into()));
            (fed, outputs, errors.join().unwrap_or_default(), killed)
        });
        let status = child
            .wait()
            .map_err(|error| failed(format!("could not wait for Python worker {name}: {error}")))?;
        // A worker that raised may still be exiting when its stream breaks.
        if killed && crate::python_udf::python_exception(&stderr_text).is_none() {
            return Err(outputs.err().unwrap_or_else(|| failed("Python worker stopped".into())));
        }
        if !status.success() {
            return Err(failed(crate::python_udf::python_exception(&stderr_text).unwrap_or_else(|| format!("Python worker {name} failed: {}", stderr_text.trim()))));
        }
        let order = fed.map_err(|error| failed(format!("could not write Python worker input for {name}: {error}")))?;
        let outputs = outputs?;
        if order.len() != outputs.len() {
            return Err(failed(format!("Python worker {name} answered {} of {} groups", outputs.len(), order.len())));
        }
        Ok(order.into_iter().zip(outputs).collect())
    }

    /// Each group's output: a length-prefixed Arrow stream.
    fn read_outputs(&self, stdout: std::process::ChildStdout) -> Result<Vec<Vec<RecordBatch>>, ConnectError> {
        use std::io::Read;
        let mut stdout = std::io::BufReader::with_capacity(1 << 20, stdout);
        let mut outputs = Vec::new();
        loop {
            let mut header = [0_u8; 8];
            match stdout.read_exact(&mut header) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(outputs),
                Err(error) => return Err(ConnectError::UnsupportedPlan(format!("could not read Python worker output: {error}"))),
            }
            let length = u64::from_be_bytes(header);
            if length > self.output.remaining() as u64 {
                self.output.spend(usize::try_from(length).unwrap_or(usize::MAX))?;
            }
            // Read what arrives, not what the header claims.
            let mut payload = Vec::new();
            (&mut stdout)
                .take(length)
                .read_to_end(&mut payload)
                .map_err(|error| ConnectError::UnsupportedPlan(format!("could not read Python worker output: {error}")))?;
            if payload.len() as u64 != length {
                return Err(ConnectError::UnsupportedPlan("truncated Python worker output frame".into()));
            }
            let batches = decode_group(&self.function_name, &self.output_schema, &payload)?;
            self.output.spend(batches.iter().map(RecordBatch::get_array_memory_size).sum())?;
            outputs.push(batches);
        }
    }

    /// A group's rows as maxRecordsPerBatch-row batches (one if unlimited).
    fn split(&self, schema: &SchemaRef, batches: &[RecordBatch]) -> Result<Vec<RecordBatch>, ConnectError> {
        let whole = datafusion::arrow::compute::concat_batches(schema, batches)?;
        let Some(limit) = self.batch_rows else {
            return Ok(vec![whole]);
        };
        Ok((0..whole.num_rows().max(1))
            .step_by(limit)
            .map(|start| whole.slice(start, limit.min(whole.num_rows() - start)))
            .collect())
    }
}

fn encode_batches(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<Vec<u8>, ConnectError> {
    let mut output = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut output, schema.as_ref())?;
        for batch in batches {
            writer.write(batch)?;
        }
        writer.finish()?;
    }
    Ok(output)
}

async fn collect_group_rows(
    session: &ConnectSession,
    input_relation: &proto::Relation,
    grouping_expressions: &[proto::Expression],
    label: &str,
) -> Result<(SchemaRef, Vec<RecordBatch>, Vec<GroupRows>), ConnectError> {
    let input = session.plan_relation(input_relation).await?;
    let input_schema = input.arrow_schema();
    let input_partitions = input.collect_partitioned().await?;
    let grouping = grouping_expressions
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
            format!("{label} key projection changed the number of input partitions").into(),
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
                format!("{label} key projection changed the number of rows").into(),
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
                    "{label} input exceeds local limit ({MAX_ROWS} rows, {MAX_BATCHES} batches, {MAX_ARROW_BYTES} Arrow bytes)"
                )));
            }
            let batch_index = source_batches.len();
            for row in 0..batch.num_rows() {
                let key = partition_keys.get(key_index).ok_or_else(|| {
                    ConnectError::UnsupportedPlan(
                        format!("{label} key projection ended before its input rows").into(),
                    )
                })?;
                key_index += 1;
                let group_index = match group_indices.get(key) {
                    Some(index) => *index,
                    None => {
                        if group_rows.len() >= MAX_GROUPS {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "{label} exceeds local limit of {MAX_GROUPS} groups"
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
                "{label} key projection did not align with input partition {partition_index}"
            )));
        }
    }

    Ok((input_schema, source_batches, group_rows))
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
    let input_relation = plan.input.as_deref().ok_or_else(|| {
        ConnectError::UnsupportedPlan("ApplyInPandasWithState has no input relation".into())
    })?;
    // A micro-batch arrives without its streaming source, under a query id.
    let in_stream = session
        .current_tws_query_id
        .lock()
        .ok()
        .is_some_and(|guard| guard.is_some());
    if !in_stream && !super::streaming::contains_streaming(input_relation) {
        return Err(ConnectError::UnsupportedPlan(format!(
            "{}java.lang.UnsupportedOperationException] applyInPandasWithState is unsupported in batch query. Use applyInPandas instead.",
            super::JVM_EXCEPTION_PREFIX
        )));
    }
    let function = plan.func.as_ref().ok_or_else(|| {
        ConnectError::UnsupportedPlan("ApplyInPandasWithState has no inline function".into())
    })?;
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
            "applyInPandasWithState additional_includes are not supported by the local worker"
                .into(),
        ));
    }
    if python.command.len() > MAX_COMMAND_BYTES {
        return Err(ConnectError::UnsupportedPlan(format!(
            "applyInPandasWithState command exceeds local limit of {MAX_COMMAND_BYTES} bytes"
        )));
    }
    let output_schema = super::parse_spark_schema(&plan.output_schema)?;
    let (input_schema, source_batches, group_rows) = collect_group_rows(
        session,
        input_relation,
        &plan.grouping_expressions,
        "applyInPandasWithState",
    )
    .await?;
    // Per-group state lives with the streaming query, keyed by the group
    // fingerprint; a batch query starts every group without state.
    let query_context = session
        .current_tws_query_id
        .lock()
        .ok()
        .and_then(|guard| guard.clone());
    let watermark_ms = if query_context.is_some() {
        session
            .current_tws_watermark_ms
            .lock()
            .ok()
            .and_then(|guard| *guard)
    } else {
        None
    };
    let processing_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    let timeout_conf = match plan.timeout_conf.as_str() {
        "ProcessingTimeTimeout" => "ProcessingTimeTimeout",
        "EventTimeTimeout" => "EventTimeTimeout",
        _ => "NoTimeout",
    };
    const STATE_PREFIX: &str = "applyInPandasWithState\u{0}";
    let stored_state = |fingerprint: &str| -> Option<serde_json::Value> {
        let context = query_context.as_ref()?;
        let snapshots = session.tws_snapshots.read().ok()?;
        let bytes = snapshots.get(&(context.clone(), format!("{STATE_PREFIX}{fingerprint}")))?;
        serde_json::from_slice(bytes).ok()
    };
    let schema_ipc = encode_schema(&output_schema)?;
    // (fingerprint, key IPC, input IPC, timed out)
    let mut calls: Vec<(String, Vec<u8>, Vec<u8>, bool)> = Vec::new();
    for group in &group_rows {
        let batches = group_record_batches(&input_schema, &source_batches, &group.rows)?;
        let (input_ipc, input_rows, input_bytes) = encode_group(&input_schema, &batches)?;
        if input_rows > MAX_GROUP_ROWS || input_bytes > MAX_GROUP_ARROW_BYTES {
            return Err(ConnectError::UnsupportedPlan(format!(
                "applyInPandasWithState group exceeds local limit ({MAX_GROUP_ROWS} rows, {MAX_GROUP_ARROW_BYTES} Arrow bytes)"
            )));
        }
        let key_ipc = encode_group_key(&group.key.0)?;
        calls.push((format!("{:?}", group.key.0), key_ipc, input_ipc, false));
    }
    // Groups without new data whose timeout passed are called with an empty
    // iterator and `hasTimedOut`, as Spark's FlatMapGroupsWithStateExec does.
    let threshold = match timeout_conf {
        "ProcessingTimeTimeout" => Some(processing_ms),
        "EventTimeTimeout" => watermark_ms,
        _ => None,
    };
    if let (Some(context), Some(threshold)) = (query_context.as_ref(), threshold) {
        let mut timed_out: Vec<(String, Vec<u8>)> = Vec::new();
        if let Ok(snapshots) = session.tws_snapshots.read() {
            for ((query, name), bytes) in snapshots.iter() {
                let Some(fingerprint) = name.strip_prefix(STATE_PREFIX) else {
                    continue;
                };
                if query != context || calls.iter().any(|call| call.0 == fingerprint) {
                    continue;
                }
                let Ok(state) = serde_json::from_slice::<serde_json::Value>(bytes) else {
                    continue;
                };
                let timeout = state.get("timeout").and_then(|v| v.as_i64()).unwrap_or(-1);
                let key_hex = state.get("key_ipc_hex").and_then(|v| v.as_str()).unwrap_or("");
                if timeout != -1 && timeout < threshold && !key_hex.is_empty() {
                    timed_out.push((fingerprint.to_string(), hex_decode(key_hex)));
                }
            }
        }
        timed_out.sort();
        let (empty_ipc, _, _) = encode_group(&input_schema, &[])?;
        for (fingerprint, key_ipc) in timed_out {
            calls.push((fingerprint, key_ipc, empty_ipc.clone(), true));
        }
    }
    let mut output_batches = Vec::new();
    let mut total_output_rows = 0_usize;
    let mut total_output_bytes = 0_usize;
    let mut total_output_batches = 0_usize;
    let mut new_states: Vec<(String, Option<Vec<u8>>)> = Vec::new();
    for (fingerprint, key_ipc, input_ipc, timed_out) in calls {
        let previous = stored_state(&fingerprint);
        let state_json = serde_json::json!({
            "value_hex": previous.as_ref().and_then(|state| state.get("value_hex").cloned()),
            "timeout_conf": timeout_conf,
            "timed_out": timed_out,
            "watermark_ms": watermark_ms,
            "processing_ms": processing_ms,
        });
        let output = run_worker(
            &function.function_name,
            &python.command,
            &python.python_ver,
            python.eval_type,
            &input_ipc,
            &key_ipc,
            &schema_ipc,
            state_json.to_string().as_bytes(),
        )?;
        let (state_out, output_ipc) = split_state_frame(&output)?;
        let state_out: serde_json::Value = serde_json::from_slice(state_out).map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "applyInPandasWithState worker returned invalid state: {error}"
            ))
        })?;
        let saved = state_out
            .get("value_hex")
            .and_then(|v| v.as_str())
            .map(|value_hex| {
                serde_json::json!({
                    "value_hex": value_hex,
                    "timeout": state_out.get("timeout").and_then(|v| v.as_i64()).unwrap_or(-1),
                    "key_ipc_hex": hex_encode(&key_ipc),
                })
                .to_string()
                .into_bytes()
            });
        new_states.push((fingerprint, saved));
        let group_output = decode_group(&function.function_name, &output_schema, output_ipc)?;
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
    if let Some(context) = &query_context {
        let mut snapshots = session.tws_snapshots.write().map_err(|_| {
            ConnectError::UnsupportedPlan("applyInPandasWithState state lock is poisoned".into())
        })?;
        for (fingerprint, saved) in new_states {
            let key = (context.clone(), format!("{STATE_PREFIX}{fingerprint}"));
            match saved {
                Some(bytes) => {
                    snapshots.insert(key, bytes);
                }
                None => {
                    snapshots.remove(&key);
                }
            }
        }
    }
    session
        .sql
        .read_batches(output_schema, vec![output_batches])
        .map_err(ConnectError::Sql)
}

fn split_state_frame(output: &[u8]) -> Result<(&[u8], &[u8]), ConnectError> {
    let invalid =
        || ConnectError::UnsupportedPlan("applyInPandasWithState worker output has no state".into());
    let header: [u8; 8] = output.get(..8).ok_or_else(invalid)?.try_into().map_err(|_| invalid())?;
    let length = usize::try_from(u64::from_be_bytes(header)).map_err(|_| invalid())?;
    let end = 8usize.checked_add(length).filter(|end| *end <= output.len()).ok_or_else(invalid)?;
    Ok((&output[8..end], &output[end..]))
}

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn hex_decode(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .filter_map(|i| u8::from_str_radix(text.get(i..i + 2)?, 16).ok())
        .collect()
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
    state_json: &[u8],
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
        .write_all(b"\nG")
        .and_then(|_| write_frame(&mut stdin, input_ipc))
        .and_then(|_| write_frame(&mut stdin, key_ipc))
        .and_then(|_| write_frame(&mut stdin, schema_ipc))
        .and_then(|_| write_frame(&mut stdin, state_json))
        .and_then(|_| stdin.write_all(b"E"))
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
        return Err(ConnectError::UnsupportedPlan(crate::python_udf::python_exception(&message).unwrap_or_else(|| format!(
            "Python GroupMap worker {function_name} failed: {message}"
        ))));
    }
    if output.stdout.len() > MAX_GROUP_ARROW_BYTES {
        return Err(ConnectError::UnsupportedPlan(format!(
            "Python GroupMap output exceeds local limit of {MAX_GROUP_ARROW_BYTES} bytes"
        )));
    }
    // The worker frames the group's Arrow stream (after the state frame of
    // applyInPandasWithState); callers take it bare.
    let mut stdout = output.stdout;
    let at = if eval_type == SQL_GROUPED_MAP_PANDAS_UDF_WITH_STATE {
        split_state_frame(&stdout)?.0.len() + 8
    } else {
        0
    };
    if stdout.len() < at + 8 {
        return Err(ConnectError::UnsupportedPlan(format!("Python GroupMap worker {function_name} returned no output")));
    }
    stdout.drain(at..at + 8);
    Ok(stdout)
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

const TWS_WORKER_SCRIPT: &str = r#"
import base64
import io
import json
import os
import sys
import traceback

import cloudpickle
import pyarrow as pa

try:
    command_hex = sys.stdin.readline().strip()
    meta = json.loads(sys.stdin.readline())
    loaded = cloudpickle.loads(bytes.fromhex(command_hex))
    candidate = loaded[0] if isinstance(loaded, tuple) else loaded
    util = getattr(candidate, "__self__", None)
    processor = getattr(util, "_stateful_processor", None) or getattr(util, "stateful_processor", None)
    if processor is None and hasattr(candidate, "handleInputRows"):
        processor = candidate
    if processor is None:
        _self = getattr(loaded, "__self__", None)
        _attrs = [a for a in dir(_self) if not a.startswith("__")] if _self is not None else []
        raise RuntimeError(f"could not extract StatefulProcessor: loaded={type(loaded).__name__} self={type(_self).__name__ if _self is not None else None} attrs={_attrs}")
    is_row = meta["eval_type"] in (213, 214)
    output_schema = pa.ipc.open_stream(io.BytesIO(base64.b64decode(meta["output_schema_ipc_b64"]))).schema
    if not is_row:
        import pandas as pd
    else:
        from pyspark.sql import Row

    class _TimerValues:
        def __init__(self, proc_ms, wm_ms):
            self._p = proc_ms
            self._w = wm_ms
        def getCurrentProcessingTimeInMs(self):
            return self._p
        def getCurrentWatermarkInMs(self):
            return self._w

    class _ExpiredTimerInfo:
        def __init__(self, ts):
            self._ts = ts
        def getExpiryTimeInMs(self):
            return self._ts

    class _ValueState:
        def __init__(self, store, name):
            self._s = store
            self._n = name
        def exists(self):
            return self._n in self._s["values"]
        def get(self):
            v = self._s["values"].get(self._n)
            return tuple(v) if v is not None else None
        def update(self, new_value):
            self._s["values"][self._n] = tuple(new_value)
        def clear(self):
            self._s["values"].pop(self._n, None)
        def remove(self):
            self.clear()

    class _ListState:
        def __init__(self, store, name):
            self._s = store
            self._n = name
        def exists(self):
            return bool(self._s["lists"].get(self._n))
        def get(self):
            return iter([tuple(v) for v in self._s["lists"].get(self._n, [])])
        def put(self, new_state):
            self._s["lists"][self._n] = [tuple(v) for v in new_state]
        def appendValue(self, new_state):
            self._s["lists"].setdefault(self._n, []).append(tuple(new_state))
        def appendList(self, new_state):
            self._s["lists"].setdefault(self._n, []).extend(tuple(v) for v in new_state)
        def clear(self):
            self._s["lists"].pop(self._n, None)
        def remove(self):
            self.clear()

    class _MapState:
        def __init__(self, store, name):
            self._s = store
            self._n = name
        def _map(self):
            return self._s["maps"].setdefault(self._n, {})
        def exists(self):
            return bool(self._s["maps"].get(self._n))
        def getValue(self, key):
            v = self._map().get(tuple(key))
            return tuple(v) if v is not None else None
        def containsKey(self, key):
            return tuple(key) in self._map()
        def updateValue(self, key, value):
            self._map()[tuple(key)] = tuple(value)
        def iterator(self):
            return iter([(tuple(k), tuple(v)) for k, v in self._map().items()])
        def keys(self):
            return iter([tuple(k) for k in self._map().keys()])
        def values(self):
            return iter([tuple(v) for v in self._map().values()])
        def removeKey(self, key):
            self._map().pop(tuple(key), None)
        def clear(self):
            self._s["maps"].pop(self._n, None)

    class _Handle:
        def __init__(self, store):
            self._store = store
        def getValueState(self, stateName, schema=None, ttlDurationMs=None):
            return _ValueState(self._store, stateName)
        def getListState(self, stateName, schema=None, ttlDurationMs=None):
            return _ListState(self._store, stateName)
        def getMapState(self, stateName, userKeySchema=None, valueSchema=None, ttlDurationMs=None):
            return _MapState(self._store, stateName)
        def registerTimer(self, expiryTimestampMs):
            if expiryTimestampMs not in self._store["timers"]:
                self._store["timers"].append(expiryTimestampMs)
        def deleteTimer(self, expiryTimestampMs):
            self._store["timers"] = [t for t in self._store["timers"] if t != expiryTimestampMs]
        def listTimers(self):
            return iter(sorted(self._store["timers"]))
        def deleteIfExists(self, stateName):
            self._store["values"].pop(stateName, None)
            self._store["lists"].pop(stateName, None)
            self._store["maps"].pop(stateName, None)

    def _normalize_pandas(frame):
        batch = pa.RecordBatch.from_arrays([c.combine_chunks() for c in pa.Table.from_pandas(frame, schema=output_schema, preserve_index=False).columns], schema=output_schema)
        return batch.replace_schema_metadata(output_schema.metadata)

    def _collect_pandas(result):
        batches = []
        if result is not None:
            for frame in result:
                batches.append(_normalize_pandas(frame))
        return batches

    def _collect_rows(result):
        rows = list(result) if result is not None else []
        if not rows:
            return []
        dicts = []
        for r in rows:
            if hasattr(r, "asDict"):
                dicts.append(r.asDict(recursive=False))
            else:
                dicts.append(dict(zip(output_schema.names, tuple(r))))
        return pa.Table.from_pylist(dicts, schema=output_schema).to_batches()

    def _collect(result):
        return _collect_rows(result) if is_row else _collect_pandas(result)

    out_groups = []
    for group in meta["groups"]:
        store = cloudpickle.loads(bytes.fromhex(group["state_hex"])) if group.get("state_hex") else {"values": {}, "lists": {}, "maps": {}, "timers": []}
        for k in ("values", "lists", "maps"):
            store.setdefault(k, {})
        store.setdefault("timers", [])
        handle = _Handle(store)
        processor.init(handle)
        kv = group["key_values"]
        key = Row(**{n: v for n, v in zip(group["key_names"], kv)}) if is_row else tuple(kv)
        tv = _TimerValues(meta["processing_ms"], meta["watermark_ms"] if meta["watermark_ms"] is not None else -1)
        out_batches = []
        if group.get("initial_ipc_b64"):
            itable = pa.ipc.open_stream(io.BytesIO(base64.b64decode(group["initial_ipc_b64"]))).read_all()
            if is_row:
                for d in itable.to_pylist():
                    processor.handleInitialState(key, Row(**d), tv)
            else:
                processor.handleInitialState(key, itable.to_pandas(), tv)
        threshold = meta["watermark_ms"] if meta["time_mode"] == "event" else meta["processing_ms"]
        if threshold is not None:
            expired = sorted(t for t in store["timers"] if t <= threshold)
            store["timers"] = [t for t in store["timers"] if t > threshold]
            for ts in expired:
                out_batches.extend(_collect(processor.handleExpiredTimer(key, tv, _ExpiredTimerInfo(ts))))
        table = pa.ipc.open_stream(io.BytesIO(base64.b64decode(group["input_ipc_b64"]))).read_all()
        if is_row:
            rows_in = [Row(**d) for d in table.to_pylist()]
            out_batches.extend(_collect_rows(processor.handleInputRows(key, iter(rows_in), tv)))
        else:
            pdf = table.to_pandas()
            out_batches.extend(_collect_pandas(processor.handleInputRows(key, iter([pdf]), tv)))
        buf = io.BytesIO()
        with pa.ipc.new_stream(buf, output_schema) as writer:
            for b in out_batches:
                writer.write_batch(b)
        out_groups.append({"state_hex": cloudpickle.dumps(store).hex(), "output_ipc_b64": base64.b64encode(buf.getvalue()).decode()})
    print(json.dumps({"groups": out_groups}), flush=True)
except BaseException:
    traceback.print_exc()
    os._exit(1)
os._exit(0)
"#;

fn tws_key_json_value(value: &ScalarValue) -> serde_json::Value {
    match value {
        ScalarValue::Null => serde_json::Value::Null,
        ScalarValue::Boolean(Some(v)) => serde_json::Value::Bool(*v),
        ScalarValue::Int8(Some(v)) => serde_json::json!(i64::from(*v)),
        ScalarValue::Int16(Some(v)) => serde_json::json!(i64::from(*v)),
        ScalarValue::Int32(Some(v)) => serde_json::json!(i64::from(*v)),
        ScalarValue::Int64(Some(v)) => serde_json::json!(*v),
        ScalarValue::UInt8(Some(v)) => serde_json::json!(i64::from(*v)),
        ScalarValue::UInt16(Some(v)) => serde_json::json!(i64::from(*v)),
        ScalarValue::UInt32(Some(v)) => serde_json::json!(i64::from(*v)),
        ScalarValue::UInt64(Some(v)) => serde_json::json!(*v),
        ScalarValue::Float32(Some(v)) => serde_json::json!(f64::from(*v)),
        ScalarValue::Float64(Some(v)) => serde_json::json!(*v),
        ScalarValue::Utf8(Some(v)) | ScalarValue::LargeUtf8(Some(v)) => {
            serde_json::Value::String(v.clone())
        }
        ScalarValue::TimestampMicrosecond(Some(v), _) => serde_json::json!(*v),
        ScalarValue::TimestampMillisecond(Some(v), _) => serde_json::json!(*v),
        ScalarValue::TimestampSecond(Some(v), _) => serde_json::json!(*v),
        ScalarValue::TimestampNanosecond(Some(v), _) => serde_json::json!(*v),
        ScalarValue::Date32(Some(v)) => serde_json::json!(*v),
        other => serde_json::Value::String(other.to_string()),
    }
}

fn tws_event_time_ms(value: &ScalarValue) -> Option<i64> {
    match value {
        ScalarValue::TimestampMicrosecond(Some(v), _) => Some(*v / 1000),
        ScalarValue::TimestampMillisecond(Some(v), _) => Some(*v),
        ScalarValue::TimestampSecond(Some(v), _) => Some(*v * 1000),
        ScalarValue::TimestampNanosecond(Some(v), _) => Some(v / 1_000_000),
        ScalarValue::Date32(Some(days)) => Some(i64::from(*days) * 86_400_000),
        ScalarValue::Int64(Some(v)) => Some(*v),
        _ => None,
    }
}

fn run_tws_worker(
    function_name: &str,
    command: &[u8],
    python_version: &str,
    meta: &serde_json::Value,
) -> Result<Vec<u8>, ConnectError> {
    use std::io::Write as _;
    let executable =
        std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|| "python3".into());
    let mut child = crate::python_udf::worker_command(&executable)
        .arg("-c")
        .arg(TWS_WORKER_SCRIPT)
        .arg(python_version)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "could not start transformWithState worker for {function_name}: {error}"
            ))
        })?;
    {
        let mut stdin = child.stdin.take().ok_or_else(|| {
            ConnectError::UnsupportedPlan("transformWithState worker has no stdin".into())
        })?;
        for byte in command {
            write!(stdin, "{byte:02x}").map_err(|error| {
                ConnectError::UnsupportedPlan(format!(
                    "could not write transformWithState command for {function_name}: {error}"
                ))
            })?;
        }
        writeln!(stdin).map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "could not write transformWithState command for {function_name}: {error}"
            ))
        })?;
        writeln!(stdin, "{meta}").map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "could not write transformWithState meta for {function_name}: {error}"
            ))
        })?;
    }
    let output = child.wait_with_output().map_err(|error| {
        ConnectError::UnsupportedPlan(format!(
            "transformWithState worker wait failed for {function_name}: {error}"
        ))
    })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let tail: String = stderr
            .chars()
            .rev()
            .take(6000)
            .collect::<String>()
            .chars()
            .rev()
            .collect();
        return Err(ConnectError::UnsupportedPlan(crate::python_udf::python_exception(&stderr).unwrap_or_else(|| format!(
            "transformWithState worker for {function_name} failed (exit {}): {tail}",
            output.status
        ))));
    }
    Ok(output.stdout)
}

async fn execute_tws(
    session: &ConnectSession,
    plan: &proto::GroupMap,
) -> Result<NativeQuery, ConnectError> {
    let info = plan.transform_with_state_info.as_ref().ok_or_else(|| {
        ConnectError::UnsupportedPlan(
            "transformWithState requires transform_with_state_info".into(),
        )
    })?;
    let function = plan
        .func
        .as_ref()
        .ok_or_else(|| ConnectError::UnsupportedPlan("GroupMap has no inline function".into()))?;
    let Some(proto::common_inline_user_defined_function::Function::PythonUdf(python)) =
        function.function.as_ref()
    else {
        return Err(ConnectError::UnsupportedPlan(
            "transformWithState supports Python processors only; Scala processors remain in the postponed JVM plugin"
                .into(),
        ));
    };
    if !matches!(
        python.eval_type,
        SQL_TRANSFORM_WITH_STATE_PANDAS_UDF
            | SQL_TRANSFORM_WITH_STATE_PANDAS_INIT_STATE_UDF
            | SQL_TRANSFORM_WITH_STATE_PYTHON_ROW_UDF
            | SQL_TRANSFORM_WITH_STATE_PYTHON_ROW_INIT_STATE_UDF
    ) {
        return Err(ConnectError::UnsupportedPlan(format!(
            "transformWithState supports eval types 211/212/213/214, received {}",
            python.eval_type
        )));
    }
    if !plan.sorting_expressions.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "transformWithState sorting expressions are not supported by the local worker yet"
                .into(),
        ));
    }
    if plan.grouping_expressions.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "transformWithState requires at least one grouping expression".into(),
        ));
    }
    let output_type = info
        .output_schema
        .as_ref()
        .or(python.output_type.as_ref())
        .ok_or_else(|| {
            ConnectError::UnsupportedPlan("transformWithState function has no output schema".into())
        })?;
    let output_type = connect_data_type(output_type)?;
    let DataType::Struct(fields) = output_type else {
        return Err(ConnectError::UnsupportedPlan(
            "transformWithState output type must be a StructType".into(),
        ));
    };
    let output_schema = Arc::new(Schema::new(fields));
    let input_relation = plan
        .input
        .as_deref()
        .ok_or_else(|| ConnectError::UnsupportedPlan("GroupMap has no input relation".into()))?;
    let (input_schema, source_batches, group_rows) = collect_group_rows(
        session,
        input_relation,
        &plan.grouping_expressions,
        "transformWithStateInPandas",
    )
    .await?;

    let query_context = session
        .current_tws_query_id
        .lock()
        .ok()
        .and_then(|guard| guard.clone())
        .unwrap_or_else(|| "__batch__".to_string());
    let replay = session
        .current_tws_replay
        .lock()
        .map(|guard| *guard)
        .unwrap_or(false);
    if replay {
        if let Ok(mut snapshots) = session.tws_snapshots.write() {
            snapshots.retain(|(query, _), _| query != &query_context);
        }
        if let Ok(mut initialized) = session.tws_initialized.write() {
            initialized.remove(&query_context);
        }
    }
    let is_first = {
        let initialized = session.tws_initialized.read().map_err(|_| {
            ConnectError::UnsupportedPlan("transformWithState registry lock is poisoned".into())
        })?;
        !initialized.contains(&query_context)
    };
    let time_mode = if info.time_mode.eq_ignore_ascii_case("eventtime")
        || info.time_mode.eq_ignore_ascii_case("event_time")
    {
        "event"
    } else {
        "processing"
    };
    let watermark_ms: Option<i64> = {
        let from_session = session
            .current_tws_watermark_ms
            .lock()
            .ok()
            .and_then(|guard| *guard);
        match from_session {
            Some(value) => Some(value),
            None if time_mode == "event" => {
                let event_col = info.event_time_column_name.as_deref().unwrap_or_default();
                match input_schema.index_of(event_col) {
                    Ok(idx) => {
                        let mut max_ns: Option<i64> = None;
                        for batch in &source_batches {
                            for row in 0..batch.num_rows() {
                                if let Ok(scalar) =
                                    ScalarValue::try_from_array(batch.column(idx), row)
                                {
                                    if let Some(ms) = tws_event_time_ms(&scalar) {
                                        max_ns = Some(max_ns.map_or(ms, |cur| cur.max(ms)));
                                    }
                                }
                            }
                        }
                        max_ns
                    }
                    Err(_) => None,
                }
            }
            None => None,
        }
    };
    let processing_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);

    // Initial state rows (first invocation for this query only).
    let mut initial_by_key: HashMap<String, Vec<RecordBatch>> = HashMap::new();
    if is_first {
        if let Some(initial_relation) = plan.initial_input.as_deref() {
            let initial_grouping: &[proto::Expression] =
                if plan.initial_grouping_expressions.is_empty() {
                    &plan.grouping_expressions
                } else {
                    &plan.initial_grouping_expressions
                };
            let (_initial_schema, initial_batches, initial_groups) = collect_group_rows(
                session,
                initial_relation,
                initial_grouping,
                "transformWithState initial state",
            )
            .await?;
            for group in initial_groups {
                let batches =
                    group_record_batches(&_initial_schema, &initial_batches, &group.rows)?;
                initial_by_key.insert(format!("{:?}", group.key.0), batches);
            }
        }
    }

    let key_names: Vec<String> = group_rows
        .first()
        .map(|group| {
            group
                .key
                .0
                .iter()
                .enumerate()
                .map(|(index, _)| {
                    input_schema
                        .field_with_name(
                            &plan
                                .grouping_expressions
                                .get(index)
                                .and_then(|expr| match &expr.expr_type {
                                    Some(proto::expression::ExprType::UnresolvedAttribute(
                                        attr,
                                    )) => Some(attr.unparsed_identifier.clone()),
                                    _ => None,
                                })
                                .unwrap_or_default(),
                        )
                        .map(|field| field.name().clone())
                        .unwrap_or_else(|_| format!("key_{index}"))
                })
                .collect()
        })
        .unwrap_or_default();

    let schema_ipc = encode_schema(&output_schema)?;
    let mut groups_meta: Vec<serde_json::Value> = Vec::with_capacity(group_rows.len());
    let mut fingerprints: Vec<String> = Vec::with_capacity(group_rows.len());
    for group in &group_rows {
        let fingerprint = format!("{:?}", group.key.0);
        let batches = group_record_batches(&input_schema, &source_batches, &group.rows)?;
        let (input_ipc, input_rows, input_bytes) = encode_group(&input_schema, &batches)?;
        if input_rows > MAX_GROUP_ROWS || input_bytes > MAX_GROUP_ARROW_BYTES {
            return Err(ConnectError::UnsupportedPlan(format!(
                "transformWithState group exceeds local limit ({MAX_GROUP_ROWS} rows, {MAX_GROUP_ARROW_BYTES} Arrow bytes)"
            )));
        }
        let state_hex = {
            let snapshots = session.tws_snapshots.read().map_err(|_| {
                ConnectError::UnsupportedPlan("transformWithState registry lock is poisoned".into())
            })?;
            snapshots
                .get(&(query_context.clone(), fingerprint.clone()))
                .map(|bytes| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>())
        };
        let initial_ipc_b64 = match initial_by_key.get(&fingerprint) {
            Some(initial_batches) => {
                let (ipc, _, _) =
                    encode_group(&_initial_schema_for(&initial_batches), initial_batches)?;
                Some(base64_encode(&ipc))
            }
            None => None,
        };
        groups_meta.push(serde_json::json!({
            "key_names": key_names,
            "key_values": group.key.0.iter().map(tws_key_json_value).collect::<Vec<_>>(),
            "input_ipc_b64": base64_encode(&input_ipc),
            "initial_ipc_b64": initial_ipc_b64,
            "state_hex": state_hex,
        }));
        fingerprints.push(fingerprint);
    }
    let meta = serde_json::json!({
        "eval_type": python.eval_type,
        "time_mode": time_mode,
        "watermark_ms": watermark_ms,
        "processing_ms": processing_ms,
        "output_schema_ipc_b64": base64_encode(&schema_ipc),
        "groups": groups_meta,
    });
    let stdout = run_tws_worker(
        &function.function_name,
        &python.command,
        &python.python_ver,
        &meta,
    )?;
    let stdout_text = String::from_utf8_lossy(&stdout);
    let last_line = stdout_text
        .lines()
        .filter(|line| !line.trim().is_empty())
        .last()
        .ok_or_else(|| {
            ConnectError::UnsupportedPlan("transformWithState worker returned no output".into())
        })?;
    let result_json: serde_json::Value = serde_json::from_str(last_line).map_err(|error| {
        ConnectError::UnsupportedPlan(format!(
            "transformWithState worker returned invalid result: {error}"
        ))
    })?;
    let result_groups = result_json
        .pointer("/groups")
        .and_then(|v| v.as_array())
        .ok_or_else(|| {
            ConnectError::UnsupportedPlan("transformWithState worker result missing groups".into())
        })?;
    if result_groups.len() != fingerprints.len() {
        return Err(ConnectError::UnsupportedPlan(
            "transformWithState worker returned unexpected group count".into(),
        ));
    }
    let mut output_batches = Vec::new();
    {
        let mut snapshots = session.tws_snapshots.write().map_err(|_| {
            ConnectError::UnsupportedPlan("transformWithState registry lock is poisoned".into())
        })?;
        for (fingerprint, group_result) in fingerprints.iter().zip(result_groups.iter()) {
            if let Some(state_hex) = group_result.pointer("/state_hex").and_then(|v| v.as_str()) {
                let bytes = (0..state_hex.len())
                    .step_by(2)
                    .filter_map(|i| u8::from_str_radix(state_hex.get(i..i + 2)?, 16).ok())
                    .collect::<Vec<u8>>();
                snapshots.insert((query_context.clone(), fingerprint.clone()), bytes);
            }
        }
    }
    for group_result in result_groups {
        let ipc_b64 = group_result
            .pointer("/output_ipc_b64")
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        if ipc_b64.is_empty() {
            continue;
        }
        let ipc = base64_decode(ipc_b64);
        let group_output = decode_group(&function.function_name, &output_schema, &ipc)?;
        output_batches.extend(group_output);
    }
    if is_first {
        if let Ok(mut initialized) = session.tws_initialized.write() {
            initialized.insert(query_context.clone());
        }
    }
    session
        .sql
        .read_batches(output_schema, vec![output_batches])
        .map_err(ConnectError::Sql)
}

fn _initial_schema_for(batches: &[RecordBatch]) -> SchemaRef {
    batches
        .first()
        .map(|b| b.schema())
        .unwrap_or_else(|| Arc::new(Schema::empty()))
}

fn base64_encode(data: &[u8]) -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
        out.push(ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(ALPHABET[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            ALPHABET[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

fn base64_decode(text: &str) -> Vec<u8> {
    fn value_of(byte: u8) -> Option<u32> {
        match byte {
            b'A'..=b'Z' => Some((byte - b'A') as u32),
            b'a'..=b'z' => Some((byte - b'a' + 26) as u32),
            b'0'..=b'9' => Some((byte - b'0' + 52) as u32),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    for chunk in bytes.chunks(4) {
        let mut vals = [0u32; 4];
        let mut padding = 0usize;
        for (i, byte) in chunk.iter().enumerate() {
            if *byte == b'=' {
                padding += 1;
                vals[i] = 0;
            } else {
                vals[i] = value_of(*byte).unwrap_or(0);
            }
        }
        let n = (vals[0] << 18) | (vals[1] << 12) | (vals[2] << 6) | vals[3];
        out.push((n >> 16) as u8);
        if padding < 2 {
            out.push((n >> 8) as u8);
        }
        if padding < 1 {
            out.push(n as u8);
        }
    }
    out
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
