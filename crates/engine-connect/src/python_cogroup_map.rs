//! Local CPython execution for Spark Connect `PandasCogroupedOps`.
//!
//! Rust performs both grouping passes and the full outer cogroup. Python runs
//! only the bounded callback for each key present on either side.

use super::python_group_map::{
    GroupKey, decode_group, encode_group, encode_group_key, encode_schema, group_record_batches,
    normalize_group_key,
};
use super::{
    ConnectError, ConnectSession, NativeQuery, connect_data_type, connect_expression, proto,
};
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use std::collections::HashMap;
use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::Arc;

const SQL_COGROUPED_MAP_PANDAS_UDF: i32 = 206;
const SQL_COGROUPED_MAP_ARROW_UDF: i32 = 210;
const MAX_COMMAND_BYTES: usize = 64 * 1024 * 1024;
const MAX_ROWS: usize = 1_000_000;
const MAX_BATCHES: usize = 100_000;
const MAX_ARROW_BYTES: usize = 128 * 1024 * 1024;
const MAX_GROUPS: usize = 4_096;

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
left_ipc, right_ipc, key_ipc, schema_ipc = (read_frame() for _ in range(4))
if sys.stdin.buffer.read(1): raise RuntimeError("unexpected trailing bytes in cogroup input")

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
sys.stdout.buffer.write(output.getvalue())
"#;

#[derive(Default)]
struct CogroupRows {
    key: Vec<ScalarValue>,
    left: Vec<(usize, usize)>,
    right: Vec<(usize, usize)>,
}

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
    let left_batches = left
        .collect_partitioned()
        .await?
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    let right_batches = right
        .collect_partitioned()
        .await?
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    check_input_limits(&left_batches)?;
    check_input_limits(&right_batches)?;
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
    let left_keys = project_keys(&left, left_exprs).await?;
    let right_keys = project_keys(&right, right_exprs).await?;

    let mut groups = Vec::<CogroupRows>::new();
    let mut indexes = HashMap::<GroupKey, usize>::new();
    add_side(&left_batches, &left_keys, true, &mut groups, &mut indexes)?;
    add_side(
        &right_batches,
        &right_keys,
        false,
        &mut groups,
        &mut indexes,
    )?;

    let mut output_batches = Vec::new();
    let (mut rows, mut bytes, mut batches) = (0_usize, 0_usize, 0_usize);
    for group in groups {
        let left_group = group_record_batches(&left_schema, &left_batches, &group.left)?;
        let right_group = group_record_batches(&right_schema, &right_batches, &group.right)?;
        let left_ipc = encode_group(&left_schema, &left_group)?.0;
        let right_ipc = encode_group(&right_schema, &right_group)?.0;
        let key_ipc = encode_group_key(&group.key)?;
        let schema_ipc = encode_schema(&output_schema)?;
        let output_ipc = run_worker(
            &function.function_name,
            &python.command,
            &python.python_ver,
            python.eval_type,
            &left_ipc,
            &right_ipc,
            &key_ipc,
            &schema_ipc,
        )?;
        for batch in decode_group(&function.function_name, &output_schema, &output_ipc)? {
            rows = rows.saturating_add(batch.num_rows());
            bytes = bytes.saturating_add(batch.get_array_memory_size());
            batches = batches.saturating_add(1);
            if rows > MAX_ROWS || bytes > MAX_ARROW_BYTES || batches > MAX_BATCHES {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "CoGroupMap output exceeds local limit ({MAX_ROWS} rows, {MAX_BATCHES} batches, {MAX_ARROW_BYTES} Arrow bytes)"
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

async fn project_keys(
    query: &NativeQuery,
    expressions: Vec<engine_sql::Expr>,
) -> Result<Vec<RecordBatch>, ConnectError> {
    Ok(query
        .select(expressions)
        .map_err(ConnectError::Sql)?
        .collect_partitioned()
        .await?
        .into_iter()
        .flatten()
        .collect())
}

fn check_input_limits(batches: &[RecordBatch]) -> Result<(), ConnectError> {
    let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
    let bytes = batches
        .iter()
        .map(RecordBatch::get_array_memory_size)
        .sum::<usize>();
    if rows > MAX_ROWS || batches.len() > MAX_BATCHES || bytes > MAX_ARROW_BYTES {
        return Err(ConnectError::UnsupportedPlan(format!(
            "CoGroupMap input exceeds local limit ({MAX_ROWS} rows, {MAX_BATCHES} batches, {MAX_ARROW_BYTES} Arrow bytes)"
        )));
    }
    Ok(())
}

fn add_side(
    batches: &[RecordBatch],
    key_batches: &[RecordBatch],
    is_left: bool,
    groups: &mut Vec<CogroupRows>,
    indexes: &mut HashMap<GroupKey, usize>,
) -> Result<(), ConnectError> {
    let input_rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
    let key_rows = key_batches.iter().map(RecordBatch::num_rows).sum::<usize>();
    if input_rows != key_rows {
        return Err(ConnectError::UnsupportedPlan(
            "CoGroupMap key projection changed the number of input rows".into(),
        ));
    }
    let mut keys = Vec::with_capacity(key_rows);
    for batch in key_batches {
        for row in 0..batch.num_rows() {
            keys.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| ScalarValue::try_from_array(column, row))
                    .collect::<datafusion::common::Result<Vec<_>>>()?
                    .into_iter()
                    .map(normalize_group_key)
                    .collect::<Vec<_>>(),
            );
        }
    }
    let mut key_index = 0;
    for (batch_index, batch) in batches.iter().enumerate() {
        for row in 0..batch.num_rows() {
            let values = keys.get(key_index).ok_or_else(|| {
                ConnectError::UnsupportedPlan(
                    "CoGroupMap key projection ended before input rows".into(),
                )
            })?;
            key_index += 1;
            let key = GroupKey(values.clone());
            let index = if let Some(index) = indexes.get(&key) {
                *index
            } else {
                if groups.len() >= MAX_GROUPS {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "CoGroupMap exceeds local limit of {MAX_GROUPS} groups"
                    )));
                }
                let index = groups.len();
                groups.push(CogroupRows {
                    key: values.clone(),
                    ..Default::default()
                });
                indexes.insert(key, index);
                index
            };
            let target = if is_left {
                &mut groups[index].left
            } else {
                &mut groups[index].right
            };
            target.push((batch_index, row));
        }
    }
    Ok(())
}

fn run_worker(
    name: &str,
    command: &[u8],
    version: &str,
    eval_type: i32,
    left: &[u8],
    right: &[u8],
    key: &[u8],
    schema: &[u8],
) -> Result<Vec<u8>, ConnectError> {
    let executable =
        std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|| "python3".into());
    let mut child = crate::python_udf::worker_command(&executable)
        .arg("-c")
        .arg(PYTHON_COGROUP_MAP_SCRIPT)
        .arg(version)
        .arg(eval_type.to_string())
        .arg(MAX_ARROW_BYTES.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| {
            ConnectError::UnsupportedPlan(format!(
                "could not start Python CoGroupMap worker for {name}: {e}"
            ))
        })?;
    let mut stdin = child.stdin.take().ok_or_else(|| {
        ConnectError::UnsupportedPlan("Python CoGroupMap worker has no stdin".into())
    })?;
    write_hex(&mut stdin, command)
        .and_then(|_| stdin.write_all(b"\n"))
        .and_then(|_| write_frame(&mut stdin, left))
        .and_then(|_| write_frame(&mut stdin, right))
        .and_then(|_| write_frame(&mut stdin, key))
        .and_then(|_| write_frame(&mut stdin, schema))
        .map_err(|e| {
            ConnectError::UnsupportedPlan(format!(
                "could not write Python CoGroupMap input for {name}: {e}"
            ))
        })?;
    drop(stdin);
    let output = child.wait_with_output().map_err(|e| {
        ConnectError::UnsupportedPlan(format!(
            "could not wait for Python CoGroupMap worker {name}: {e}"
        ))
    })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(ConnectError::UnsupportedPlan(crate::python_udf::python_exception(&stderr).unwrap_or_else(|| format!(
            "Python CoGroupMap worker {name} failed: {}",
            stderr.trim()
        ))));
    }
    if output.stdout.len() > MAX_ARROW_BYTES {
        return Err(ConnectError::UnsupportedPlan(format!(
            "Python CoGroupMap output exceeds local limit of {MAX_ARROW_BYTES} bytes"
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
        writer.write_all(&[HEX[(byte >> 4) as usize], HEX[(byte & 15) as usize]])?;
    }
    Ok(())
}
