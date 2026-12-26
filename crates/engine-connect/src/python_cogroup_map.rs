//! Local CPython execution for Spark Connect `PandasCogroupedOps`.
//!
//! As Spark's FlatMapCoGroupsInPandasExec: both inputs sorted by key, the
//! runs of each key merged as the streams go, and the Python callback run
//! for each key present on either side by a pool of worker processes.

use super::python_group_map::{GroupPool, Layout, SortedGroup, SortedGroups, sorted_by_key};
use super::{ConnectError, ConnectSession, NativeQuery, connect_data_type, connect_expression, proto};
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use std::sync::Arc;

const SQL_COGROUPED_MAP_PANDAS_UDF: i32 = 206;
const SQL_COGROUPED_MAP_ARROW_UDF: i32 = 210;
const MAX_COMMAND_BYTES: usize = 64 * 1024 * 1024;

const PYTHON_COGROUP_MAP_SCRIPT: &str = r#"
import contextlib, inspect, io, os, struct, sys

expected, eval_type, max_bytes = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
actual = f"{sys.version_info.major}.{sys.version_info.minor}"
if actual != expected:
    raise RuntimeError(f"Python version mismatch: client uses {expected}, worker uses {actual}")
try:
    import cloudpickle
    import pyarrow as pa
    import numpy as np
    if eval_type == 206:
        import pandas as pd
except ImportError as error:
    raise RuntimeError("cloudpickle and PyArrow are required for cogrouped Python callbacks; eval type 206 also requires pandas") from error

def read_frame():
    header = sys.stdin.buffer.read(8)
    if len(header) != 8: raise RuntimeError("truncated cogroup Arrow frame header")
    length = struct.unpack(">Q", header)[0]
    if length > max_bytes: raise RuntimeError(f"cogroup Arrow frame exceeds local limit of {max_bytes} bytes")
    payload = sys.stdin.buffer.read(length)
    if len(payload) != length: raise RuntimeError("truncated cogroup Arrow frame payload")
    return payload

command = bytes.fromhex(sys.stdin.buffer.readline().rstrip(b"\n").decode("ascii"))
saved_stdout_fd = os.dup(1)
os.dup2(2, 1)
try:
    with contextlib.redirect_stdout(sys.stderr):
        loaded = cloudpickle.loads(command)
finally:
    sys.stdout.flush()
    os.dup2(saved_stdout_fd, 1)
    os.close(saved_stdout_fd)
function = loaded[0] if isinstance(loaded, tuple) else loaded
# Groups arrive one after another, each after a b"G"; b"E" or EOF ends.
while sys.stdin.buffer.read(1) == b"G":
    left_ipc, right_ipc, key_ipc, schema_ipc = (read_frame() for _ in range(4))

    def table_from(data):
        reader = pa.ipc.open_stream(data)
        batches = list(reader)
        return pa.Table.from_batches(batches, schema=reader.schema)

    left, right, key_table = map(table_from, (left_ipc, right_ipc, key_ipc))
    def key_value(column):
        scalar = column[0]
        if eval_type == 210: return scalar
        if not scalar.is_valid: return None
        value = scalar.as_py()
        try: return np.asarray(value, dtype=column.type.to_pandas_dtype())[()]
        except (TypeError, ValueError, NotImplementedError): return value
    key = tuple(key_value(column) for column in key_table.columns)
    if eval_type == 206:
        left_input, right_input = left.to_pandas(), right.to_pandas()
    elif eval_type == 210:
        left_input, right_input = left, right
    else:
        raise RuntimeError(f"unsupported cogroup eval type {eval_type}")
    output_schema = pa.ipc.open_stream(schema_ipc).schema
    try: arity = len(inspect.signature(function).parameters)
    except (TypeError, ValueError): arity = 2

    def normalize(frame):
        if not isinstance(frame, pd.DataFrame):
            raise TypeError(f"cogroup function returned {type(frame).__name__}; expected pandas.DataFrame")
        batch = pa.RecordBatch.from_arrays([c.combine_chunks() for c in pa.Table.from_pandas(frame, schema=output_schema, preserve_index=False).columns], schema=output_schema)
        batch = batch.replace_schema_metadata(output_schema.metadata)
        if not batch.schema.equals(output_schema, check_metadata=True):
            raise TypeError(f"cogroup function returned schema {batch.schema}; expected {output_schema}")
        return batch

    def normalize_arrow(table):
        if not isinstance(table, pa.Table):
            raise TypeError(f"cogroup function returned {type(table).__name__}; expected pyarrow.Table")
        if len(table.column_names) != len(output_schema) or set(table.column_names) != set(output_schema.names):
            raise TypeError(f"cogroup function returned columns {table.column_names}; expected {output_schema.names}")
        try:
            return table.select(output_schema.names).cast(output_schema, safe=True)
        except (pa.ArrowInvalid, pa.ArrowNotImplementedError) as error:
            raise TypeError(f"cogroup function returned schema {table.schema}; expected safe conversion to {output_schema}: {error}") from error

    output = io.BytesIO()
    output_bytes = 0
    saved_stdout_fd = os.dup(1)
    os.dup2(2, 1)
    try:
        with contextlib.redirect_stdout(sys.stderr):
            with pa.ipc.new_stream(output, output_schema) as writer:
                result = function(key, left_input, right_input) if arity >= 3 else function(left_input, right_input)
                if eval_type == 206:
                    batch = normalize(result)
                    output_bytes += batch.nbytes
                    if output_bytes > max_bytes: raise RuntimeError(f"cogroup output exceeds local limit of {max_bytes} bytes")
                    writer.write_batch(batch)
                elif eval_type == 210:
                    table = normalize_arrow(result)
                    output_bytes += table.nbytes
                    if output_bytes > max_bytes: raise RuntimeError(f"cogroup output exceeds local limit of {max_bytes} bytes")
                    writer.write_table(table)
                else:
                    raise RuntimeError(f"unsupported cogroup eval type {eval_type}")
    finally:
        os.dup2(saved_stdout_fd, 1)
        os.close(saved_stdout_fd)
    _payload = output.getvalue()
    sys.stdout.buffer.write(struct.pack(">Q", len(_payload)) + _payload)
    # Flushed before the next group points fd 1 at stderr again.
    sys.stdout.buffer.flush()
"#;

pub(super) async fn execute(
    session: &ConnectSession,
    plan: &proto::CoGroupMap,
) -> Result<NativeQuery, ConnectError> {
    if !plan.input_sorting_expressions.is_empty() || !plan.other_sorting_expressions.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "CoGroupMap sorting expressions are not supported by the local Python worker".into(),
        ));
    }
    if plan.input_grouping_expressions.is_empty()
        || plan.input_grouping_expressions.len() != plan.other_grouping_expressions.len()
    {
        return Err(ConnectError::UnsupportedPlan(
            "CoGroupMap requires the same non-zero number of grouping expressions on both inputs"
                .into(),
        ));
    }
    let left_relation = plan
        .input
        .as_deref()
        .ok_or_else(|| ConnectError::UnsupportedPlan("CoGroupMap has no input relation".into()))?;
    let right_relation = plan
        .other
        .as_deref()
        .ok_or_else(|| ConnectError::UnsupportedPlan("CoGroupMap has no other relation".into()))?;
    let function = plan
        .func
        .as_ref()
        .ok_or_else(|| ConnectError::UnsupportedPlan("CoGroupMap has no inline function".into()))?;
    if function.is_distinct || !function.arguments.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "CoGroupMap does not accept distinct or scalar arguments".into(),
        ));
    }
    let Some(proto::common_inline_user_defined_function::Function::PythonUdf(python)) =
        function.function.as_ref()
    else {
        return Err(ConnectError::UnsupportedPlan(
            "PandasCogroupedOps.applyInPandas supports Python callbacks only; JVM UDFs remain in the postponed plugin".into(),
        ));
    };
    if python.eval_type != SQL_COGROUPED_MAP_PANDAS_UDF
        && python.eval_type != SQL_COGROUPED_MAP_ARROW_UDF
    {
        return Err(ConnectError::UnsupportedPlan(format!(
            "PandasCogroupedOps supports eval types {SQL_COGROUPED_MAP_PANDAS_UDF} (Pandas) and {SQL_COGROUPED_MAP_ARROW_UDF} (Arrow), received {}",
            python.eval_type
        )));
    }
    if !python.additional_includes.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "CoGroupMap additional_includes are not supported by the local worker".into(),
        ));
    }
    if python.command.len() > MAX_COMMAND_BYTES {
        return Err(ConnectError::UnsupportedPlan(format!(
            "CoGroupMap command exceeds local limit of {MAX_COMMAND_BYTES} bytes"
        )));
    }
    let output_type = python.output_type.as_ref().ok_or_else(|| {
        ConnectError::UnsupportedPlan("CoGroupMap function has no output schema".into())
    })?;
    let output_type = connect_data_type(output_type)?;
    let DataType::Struct(fields) = output_type else {
        return Err(ConnectError::UnsupportedPlan(
            "PandasCogroupedOps.applyInPandas output type must be a StructType".into(),
        ));
    };
    let output_schema = Arc::new(Schema::new(fields));

    let left = session.plan_relation(left_relation).await?;
    let right = session.plan_relation(right_relation).await?;
    let left_schema = left.arrow_schema();
    let right_schema = right.arrow_schema();
    let left_exprs = plan
        .input_grouping_expressions
        .iter()
        .map(|e| connect_expression(e, &session.sql))
        .collect::<Result<Vec<_>, _>>()?;
    let right_exprs = plan
        .other_grouping_expressions
        .iter()
        .map(|e| connect_expression(e, &session.sql))
        .collect::<Result<Vec<_>, _>>()?;
    // The right keys take the left key types, so both sort alike.
    let (left_sorted, key_types) = sorted_by_key(&left, left_exprs, None)?;
    let (right_sorted, _) = sorted_by_key(&right, right_exprs, Some(&key_types))?;
    let left_streams = left_sorted.execute_stream_partitioned().await?;
    let right_streams = right_sorted.execute_stream_partitioned().await?;
    let pool = GroupPool::new(
        session,
        PYTHON_COGROUP_MAP_SCRIPT,
        Layout::Cogroup,
        function.function_name.clone(),
        python,
        vec![Arc::clone(&left_schema), Arc::clone(&right_schema)],
        Arc::clone(&output_schema),
    )?;
    let runtime = tokio::runtime::Handle::current();
    let output_batches = tokio::task::spawn_blocking(move || {
        let left = SortedGroups::new(left_streams, left_schema, &key_types, runtime.clone())?;
        let right = SortedGroups::new(right_streams, right_schema, &key_types, runtime)?;
        pool.run(cogroups(left, right))
    })
    .await
    .map_err(|error| ConnectError::UnsupportedPlan(format!("CoGroupMap workers panicked: {error}")))??;
    session
        .sql
        .read_batches(output_schema, vec![output_batches])
        .map_err(ConnectError::Sql)
}

/// The full outer merge of two key-sorted group streams: each key with its
/// rows on both sides (none on a side without it).
fn cogroups(
    left: SortedGroups,
    right: SortedGroups,
) -> impl Iterator<Item = Result<(Vec<ScalarValue>, Vec<Vec<RecordBatch>>), ConnectError>> {
    use std::cmp::Ordering;
    let (mut left, mut right) = (left.peekable(), right.peekable());
    std::iter::from_fn(move || {
        let order = match (left.peek(), right.peek()) {
            (None, None) => return None,
            (Some(Err(_)), _) => return left.next()?.err().map(Err),
            (_, Some(Err(_))) => return right.next()?.err().map(Err),
            (Some(Ok(l)), Some(Ok(r))) => l.0.cmp(&r.0),
            (Some(Ok(_)), None) => Ordering::Less,
            (None, Some(Ok(_))) => Ordering::Greater,
        };
        let take = |side: &mut std::iter::Peekable<SortedGroups>| -> Option<SortedGroup> { side.next()?.ok() };
        Some(Ok(match order {
            Ordering::Less => {
                let (_, key, rows) = take(&mut left)?;
                (key, vec![rows, Vec::new()])
            }
            Ordering::Greater => {
                let (_, key, rows) = take(&mut right)?;
                (key, vec![Vec::new(), rows])
            }
            Ordering::Equal => {
                let (_, key, l) = take(&mut left)?;
                let (_, _, r) = take(&mut right)?;
                (key, vec![l, r])
            }
        }))
    })
}
