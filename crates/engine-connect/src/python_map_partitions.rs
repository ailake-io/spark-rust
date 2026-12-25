//! Local Python iterator workers for Spark Connect `MapPartitions` relations.
//!
//! The DataFrame plan and Arrow input/output stay in Rust. A bounded CPython
//! subprocess runs the user iterator for each local partition; no JVM is used.

use super::{ConnectError, ConnectSession, NativeQuery, connect_data_type, proto};
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use std::io::{Cursor, Write};
use std::process::{Command, Stdio};
use std::sync::Arc;

const MAP_PANDAS_ITER_UDF: i32 = 205;
const MAP_ARROW_ITER_UDF: i32 = 207;
const MAX_COMMAND_BYTES: usize = 64 * 1024 * 1024;
const MAX_PARTITION_ARROW_BYTES: usize = 128 * 1024 * 1024;
const MAX_PARTITION_ROWS: usize = 1_000_000;
const MAX_PARTITION_BATCHES: usize = 100_000;
const MAX_RELATION_ARROW_BYTES: usize = 128 * 1024 * 1024;
const MAX_RELATION_ROWS: usize = 1_000_000;
const MAX_RELATION_BATCHES: usize = 100_000;

const PYTHON_MAP_PARTITIONS_SCRIPT: &str = r#"
import contextlib
import io
import json
import os
import struct
import sys
from collections.abc import Iterator

expected = sys.argv[1]
eval_type = int(sys.argv[2])
max_bytes = int(sys.argv[3])
max_control_bytes = int(sys.argv[4])
actual = f"{sys.version_info.major}.{sys.version_info.minor}"
if actual != expected:
    raise RuntimeError(f"Python version mismatch: client uses {expected}, worker uses {actual}")
try:
    import cloudpickle
except ImportError as error:
    raise RuntimeError("cloudpickle is required to execute Spark Connect Python mapInArrow/mapInPandas") from error
try:
    import pyarrow as pa
except ImportError as error:
    raise RuntimeError("PyArrow is required to execute Spark Connect Python mapInArrow/mapInPandas") from error
if eval_type == 205:
    try:
        import pandas as pd
    except ImportError as error:
        raise RuntimeError("pandas is required for Spark Connect DataFrame.mapInPandas") from error

def read_frame(stream):
    header = stream.read(8)
    if len(header) != 8:
        raise RuntimeError("truncated mapInBatch Arrow frame header")
    length = struct.unpack(">Q", header)[0]
    if length > max_bytes:
        raise RuntimeError(f"mapInBatch Arrow frame exceeds local limit of {max_bytes} bytes")
    payload = stream.read(length)
    if len(payload) != length:
        raise RuntimeError("truncated mapInBatch Arrow frame payload")
    return payload

command = bytes.fromhex(sys.stdin.buffer.readline().rstrip(b"\n").decode("ascii"))
_meta_line = sys.stdin.buffer.readline()
try:
    scalar_args = json.loads(_meta_line).get("scalar_args", []) if _meta_line.strip() else []
except Exception:
    scalar_args = []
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
input_ipc = read_frame(sys.stdin.buffer)
schema_ipc = read_frame(sys.stdin.buffer)
if sys.stdin.buffer.read(1):
    raise RuntimeError("unexpected trailing bytes in mapInBatch input")
input_reader = pa.ipc.open_stream(input_ipc)
output_schema = pa.ipc.open_stream(schema_ipc).schema

def input_batches():
    for batch in input_reader:
        if eval_type == 205:
            yield batch.to_pandas()
        else:
            yield batch

saved_stdout_fd = os.dup(1)
os.dup2(2, 1)
try:
    with contextlib.redirect_stdout(sys.stderr):
        result = function(input_batches(), *scalar_args)
        if not isinstance(result, Iterator):
            raise TypeError("mapInArrow/mapInPandas function must return an iterator")
        output = io.BytesIO()
        output_bytes = 0
        accumulator_updates = []
        control_bytes = 0
        with pa.ipc.new_stream(output, output_schema) as writer:
            for item in result:
                if eval_type == 205:
                    if not isinstance(item, pd.DataFrame):
                        raise TypeError(f"mapInPandas iterator returned {type(item).__name__}; expected pandas.DataFrame")
                    controls = item.attrs.get("_spark_rust_rdd_updates")
                    if controls is not None:
                        if len(item.index) != 0 or list(item.columns) != output_schema.names or not isinstance(controls, list) or not all(isinstance(value, str) for value in controls):
                            raise TypeError("invalid private RDD accumulator control frame")
                        control_bytes += sum(len(value.encode('utf-8')) for value in controls)
                        if control_bytes > max_control_bytes:
                            raise RuntimeError("RDD accumulator controls exceed local limit")
                        accumulator_updates.extend(controls)
                        continue
                    batch = pa.RecordBatch.from_arrays([c.combine_chunks() for c in pa.Table.from_pandas(item, schema=output_schema, preserve_index=False).columns], schema=output_schema)
                    # `from_pandas` attaches a pandas metadata blob even when the
                    # declared Spark schema has no metadata. Return the schema
                    # declared by Connect, including its metadata, on the batch.
                    batch = batch.replace_schema_metadata(output_schema.metadata)
                else:
                    if not isinstance(item, pa.RecordBatch):
                        raise TypeError(f"mapInArrow iterator returned {type(item).__name__}; expected pyarrow.RecordBatch")
                    batch = item
                    # Spark ignores nullability and metadata differences here.
                    if (batch.schema.names == output_schema.names
                            and batch.schema.types == output_schema.types):
                        batch = pa.RecordBatch.from_arrays(batch.columns, schema=output_schema)
                if not batch.schema.equals(output_schema, check_metadata=True):
                    raise TypeError(f"mapInBatch returned schema {batch.schema}; expected {output_schema}")
                output_bytes += batch.nbytes
                if output_bytes > max_bytes:
                    raise RuntimeError(f"mapInBatch output exceeds local limit of {max_bytes} bytes")
                writer.write_batch(batch)
                if output.tell() > max_bytes:
                    raise RuntimeError(f"mapInBatch output exceeds local limit of {max_bytes} bytes")
finally:
    os.dup2(saved_stdout_fd, 1)
    os.close(saved_stdout_fd)
sys.stdout.buffer.write(output.getvalue())
controls = json.dumps(accumulator_updates).encode('utf-8')
if len(controls) > max_control_bytes:
    raise RuntimeError("RDD accumulator control frame exceeds local limit")
sys.stdout.buffer.write(controls)
sys.stdout.buffer.write(len(controls).to_bytes(8, 'big'))
sys.stdout.buffer.write(b'SRACUPD1')
"#;

pub(super) async fn execute(
    session: &ConnectSession,
    plan: &proto::MapPartitions,
) -> Result<NativeQuery, ConnectError> {
    if plan.is_barrier.unwrap_or(false) {
        return Err(ConnectError::UnsupportedPlan(
            "MapPartitions barrier execution is not supported by the local Rust scheduler".into(),
        ));
    }
    if plan.profile_id.is_some() {
        return Err(ConnectError::UnsupportedPlan(
            "MapPartitions ResourceProfile is not supported by the local Rust scheduler".into(),
        ));
    }
    let input_relation = plan.input.as_deref().ok_or_else(|| {
        ConnectError::UnsupportedPlan("MapPartitions has no input relation".into())
    })?;
    let function = plan.func.as_ref().ok_or_else(|| {
        ConnectError::UnsupportedPlan("MapPartitions has no inline function".into())
    })?;
    if function.is_distinct {
        return Err(ConnectError::UnsupportedPlan(
            "MapPartitions distinct execution is not supported by the local worker yet".into(),
        ));
    }
    let Some(proto::common_inline_user_defined_function::Function::PythonUdf(python)) =
        function.function.as_ref()
    else {
        return Err(ConnectError::UnsupportedPlan(
            "MapPartitions supports Python functions only; JVM UDFs remain in the postponed plugin"
                .into(),
        ));
    };
    if !matches!(python.eval_type, MAP_PANDAS_ITER_UDF | MAP_ARROW_ITER_UDF) {
        return Err(ConnectError::UnsupportedPlan(format!(
            "MapPartitions supports SQL_MAP_PANDAS_ITER_UDF (205) and SQL_MAP_ARROW_ITER_UDF (207), received eval_type {}",
            python.eval_type
        )));
    }
    // For arrow/pandas iterator UDFs the proto `arguments` are schema
    // binding column references, not values to pass to the function
    // (Spark calls func(iterator) only); skip scalar validation.
    let scalar_args: Vec<serde_json::Value> = Vec::new();
    if !python.additional_includes.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "MapPartitions additional_includes are not supported by the local worker".into(),
        ));
    }
    let output_type = python.output_type.as_ref().ok_or_else(|| {
        ConnectError::UnsupportedPlan("MapPartitions function has no output schema".into())
    })?;
    let output_type = connect_data_type(output_type)?;
    let DataType::Struct(fields) = output_type else {
        return Err(ConnectError::UnsupportedPlan(
            "MapPartitions output type must be a StructType".into(),
        ));
    };
    let output_schema = Arc::new(Schema::new(fields));

    let input = session.plan_relation(input_relation).await?;
    let input_schema = input.arrow_schema();
    let input_partitions = input.collect_partitioned().await?;
    let mut output_partitions = Vec::with_capacity(input_partitions.len());
    let mut accumulator_updates = Vec::with_capacity(input_partitions.len());
    let mut total_input_rows = 0_usize;
    let mut total_input_bytes = 0_usize;
    let mut total_input_batches = 0_usize;
    let mut total_output_rows = 0_usize;
    let mut total_output_bytes = 0_usize;
    let mut total_output_batches = 0_usize;
    if python.command.len() > MAX_COMMAND_BYTES {
        return Err(ConnectError::UnsupportedPlan(format!(
            "MapPartitions command exceeds local limit of {MAX_COMMAND_BYTES} bytes"
        )));
    }
    let mut inputs = Vec::with_capacity(input_partitions.len());
    for partition in &input_partitions {
        let (input_ipc, rows, arrow_bytes) = encode_partition(&input_schema, partition)?;
        total_input_rows = total_input_rows.saturating_add(rows);
        total_input_bytes = total_input_bytes.saturating_add(arrow_bytes);
        total_input_batches = total_input_batches.saturating_add(partition.len());
        if total_input_rows > MAX_RELATION_ROWS
            || total_input_bytes > MAX_RELATION_ARROW_BYTES
            || total_input_batches > MAX_RELATION_BATCHES
        {
            return Err(ConnectError::UnsupportedPlan(format!(
                "MapPartitions input relation exceeds local limit ({MAX_RELATION_ROWS} rows, {MAX_RELATION_BATCHES} batches, {MAX_RELATION_ARROW_BYTES} Arrow bytes)"
            )));
        }
        inputs.push(input_ipc);
    }
    drop(input_partitions);
    let schema_ipc = encode_schema(&output_schema)?;
    // Partitions run on a bounded pool of worker processes, as Spark's local
    // executor runs tasks on its cores (a barrier stage needs them together).
    let results = run_workers_concurrently(inputs.len(), |partition_id| {
        run_worker(
            &function.function_name,
            &python.command,
            &python.python_ver,
            python.eval_type,
            partition_id,
            &inputs[partition_id],
            &schema_ipc,
            &scalar_args,
        )
    });
    for result in results {
        let (output_ipc, controls) = result?;
        let output_partition =
            decode_partition(&function.function_name, &output_schema, &output_ipc)?;
        for batch in &output_partition {
            total_output_rows = total_output_rows.saturating_add(batch.num_rows());
            total_output_bytes = total_output_bytes.saturating_add(batch.get_array_memory_size());
        }
        total_output_batches = total_output_batches.saturating_add(output_partition.len());
        if total_output_rows > MAX_RELATION_ROWS
            || total_output_bytes > MAX_RELATION_ARROW_BYTES
            || total_output_batches > MAX_RELATION_BATCHES
        {
            return Err(ConnectError::UnsupportedPlan(format!(
                "MapPartitions output relation exceeds local limit ({MAX_RELATION_ROWS} rows, {MAX_RELATION_BATCHES} batches, {MAX_RELATION_ARROW_BYTES} Arrow bytes)"
            )));
        }
        output_partitions.push(output_partition);
        accumulator_updates.push(controls);
    }
    if accumulator_updates.iter().any(|updates| !updates.is_empty()) {
        crate::rdd_accumulator_updates::query(session,output_schema,output_partitions,accumulator_updates)
    } else {
    session
        .sql
        .read_batches(output_schema, output_partitions)
        .map_err(ConnectError::Sql)
    }
}

fn encode_partition(
    schema: &SchemaRef,
    batches: &[RecordBatch],
) -> Result<(Vec<u8>, usize, usize), ConnectError> {
    let mut rows = 0_usize;
    let mut bytes = 0_usize;
    if batches.len() > MAX_PARTITION_BATCHES {
        return Err(ConnectError::UnsupportedPlan(format!(
            "MapPartitions input has more than {MAX_PARTITION_BATCHES} batches in one local partition"
        )));
    }
    let mut output = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut output, schema.as_ref())?;
        for batch in batches {
            if batch.schema().as_ref() != schema.as_ref() {
                return Err(ConnectError::UnsupportedPlan(
                    "MapPartitions input batch schema changed within a partition".into(),
                ));
            }
            rows = rows.saturating_add(batch.num_rows());
            bytes = bytes.saturating_add(batch.get_array_memory_size());
            if rows > MAX_PARTITION_ROWS || bytes > MAX_PARTITION_ARROW_BYTES {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "MapPartitions input partition exceeds local limit ({MAX_PARTITION_ROWS} rows, {MAX_PARTITION_ARROW_BYTES} Arrow bytes)"
                )));
            }
            writer.write(batch)?;
        }
        writer.finish()?;
    }
    if output.len() > MAX_PARTITION_ARROW_BYTES {
        return Err(ConnectError::UnsupportedPlan(format!(
            "MapPartitions input IPC partition exceeds local limit of {MAX_PARTITION_ARROW_BYTES} bytes"
        )));
    }
    Ok((output, rows, bytes))
}

fn encode_schema(schema: &Schema) -> Result<Vec<u8>, ConnectError> {
    let mut output = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut output, schema)?;
        writer.finish()?;
    }
    Ok(output)
}

fn decode_partition(
    name: &str,
    schema: &SchemaRef,
    bytes: &[u8],
) -> Result<Vec<RecordBatch>, ConnectError> {
    if bytes.len() > MAX_PARTITION_ARROW_BYTES {
        return Err(ConnectError::UnsupportedPlan(format!(
            "MapPartitions output exceeds local limit of {MAX_PARTITION_ARROW_BYTES} Arrow bytes"
        )));
    }
    let mut reader = StreamReader::try_new(Cursor::new(bytes), None)?;
    if reader.schema().as_ref() != schema.as_ref() {
        return Err(ConnectError::UnsupportedPlan(format!(
            "MapPartitions {name} output schema does not match the declared Spark schema"
        )));
    }
    let mut batches = Vec::new();
    let mut rows = 0_usize;
    let mut array_bytes = 0_usize;
    while let Some(batch) = reader.next() {
        let batch = batch?;
        rows = rows.saturating_add(batch.num_rows());
        array_bytes = array_bytes.saturating_add(batch.get_array_memory_size());
        if rows > MAX_PARTITION_ROWS
            || batches.len() >= MAX_PARTITION_BATCHES
            || array_bytes > MAX_PARTITION_ARROW_BYTES
        {
            return Err(ConnectError::UnsupportedPlan(format!(
                "MapPartitions output partition exceeds local limit ({MAX_PARTITION_ROWS} rows, {MAX_PARTITION_BATCHES} batches, {MAX_PARTITION_ARROW_BYTES} Arrow bytes)"
            )));
        }
        for (field, column) in schema.fields().iter().zip(batch.columns()) {
            if !field.is_nullable() && column.null_count() > 0 {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "MapPartitions {name} returned NULL for non-nullable field {:?}",
                    field.name()
                )));
            }
        }
        batches.push(batch);
    }
    Ok(batches)
}

/// Python worker processes running at once (`SPARK_RUST_PYTHON_WORKERS`,
/// default the cores, at most 4, at least 2).
pub(crate) fn python_worker_concurrency() -> usize {
    std::env::var("SPARK_RUST_PYTHON_WORKERS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or_else(|| {
            std::thread::available_parallelism().map_or(2, |n| n.get()).clamp(2, 4)
        })
}

/// `run(i)` for i in 0..count on up to [`python_worker_concurrency`]
/// threads; results in index order.
fn run_workers_concurrently<T: Send>(
    count: usize,
    run: impl Fn(usize) -> Result<T, ConnectError> + Sync,
) -> Vec<Result<T, ConnectError>> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let next = AtomicUsize::new(0);
    let slots: Vec<std::sync::Mutex<Option<Result<T, ConnectError>>>> =
        (0..count).map(|_| std::sync::Mutex::new(None)).collect();
    std::thread::scope(|scope| {
        for _ in 0..python_worker_concurrency().min(count) {
            scope.spawn(|| loop {
                let index = next.fetch_add(1, Ordering::Relaxed);
                if index >= count {
                    break;
                }
                let result = run(index);
                if let Ok(mut slot) = slots[index].lock() {
                    *slot = Some(result);
                }
            });
        }
    });
    slots
        .into_iter()
        .map(|slot| {
            slot.into_inner().ok().flatten().unwrap_or_else(|| {
                Err(ConnectError::UnsupportedPlan("Python worker thread panicked".into()))
            })
        })
        .collect()
}

fn run_worker(
    name: &str,
    command: &[u8],
    python_version: &str,
    eval_type: i32,
    partition_id: usize,
    input_ipc: &[u8],
    schema_ipc: &[u8],
    scalar_args: &[serde_json::Value],
) -> Result<(Vec<u8>, Vec<String>), ConnectError> {
    let executable =
        std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|| "python3".into());
    let mut child = crate::python_udf::worker_command(&executable)
        .arg("-c")
        .arg(PYTHON_MAP_PARTITIONS_SCRIPT)
        .arg(python_version)
        .arg(eval_type.to_string())
        .arg(MAX_PARTITION_ARROW_BYTES.to_string())
        .arg(crate::rdd_accumulator_updates::MAX_CONTROL_BYTES.to_string())
        .env("SPARK_RUST_PARTITION_ID", partition_id.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "could not start Python mapInBatch worker for {name} using {executable:?}: {error}"
            ))
        })?;
    let stdin = child.stdin.take().ok_or_else(|| {
        ConnectError::UnsupportedPlan(format!(
            "Python mapInBatch worker stdin unavailable for {name}"
        ))
    })?;
    // Send input concurrently with draining stdout/stderr. A worker can fail
    // before consuming its Arrow frames (for example, on a Python version or
    // import error). Waiting for all stdin writes first can then return only a
    // broken-pipe error and hide the Python exception that Spark users need.
    let (output, input_result) = std::thread::scope(|scope| {
        let input_writer = scope.spawn(move || -> Result<(), String> {
            let mut stdin = stdin;
            for byte in command {
                write!(stdin, "{byte:02x}").map_err(|error| {
                    format!("could not send Python mapInBatch command: {error}")
                })?;
            }
            writeln!(stdin).map_err(|error| {
                format!("could not terminate Python mapInBatch command: {error}")
            })?;
            writeln!(
                stdin,
                "{}",
                serde_json::json!({ "scalar_args": scalar_args })
            )
            .map_err(|error| {
                format!("could not send Python mapInBatch scalar arguments: {error}")
            })?;
            write_frame(&mut stdin, input_ipc, name).map_err(|error| error.to_string())?;
            write_frame(&mut stdin, schema_ipc, name).map_err(|error| error.to_string())?;
            Ok(())
        });
        let output = child.wait_with_output().map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "could not wait for Python mapInBatch worker {name}: {error}"
            ))
        })?;
        let input_result = input_writer.join().map_err(|_| {
            ConnectError::UnsupportedPlan(format!(
                "Python mapInBatch worker input thread panicked for {name}"
            ))
        })?;
        Ok::<_, ConnectError>((output, input_result))
    })?;
    if !output.status.success() {
        let input_detail = input_result
            .err()
            .map(|error| format!("; input delivery also failed: {error}"))
            .unwrap_or_default();
        return Err(ConnectError::UnsupportedPlan(format!(
            "Python mapInBatch worker {name} failed ({}): {}{}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim(),
            input_detail
        )));
    }
    input_result.map_err(|error| {
        ConnectError::UnsupportedPlan(format!(
            "could not send input to Python mapInBatch worker {name}: {error}"
        ))
    })?;
    decode_worker_output(&output.stdout)
}

fn decode_worker_output(bytes:&[u8]) -> Result<(Vec<u8>,Vec<String>),ConnectError> {
    let invalid=||ConnectError::UnsupportedPlan("invalid Python mapInBatch control trailer".into());
    if bytes.len()<16 || &bytes[bytes.len()-8..]!=b"SRACUPD1" {return Err(invalid());}
    let length=u64::from_be_bytes(bytes[bytes.len()-16..bytes.len()-8].try_into().map_err(|_|invalid())?);
    let length=usize::try_from(length).map_err(|_|invalid())?;
    if length>crate::rdd_accumulator_updates::MAX_CONTROL_BYTES {return Err(invalid());}
    let boundary=bytes.len().checked_sub(16).and_then(|len|len.checked_sub(length)).ok_or_else(invalid)?;
    if boundary>MAX_PARTITION_ARROW_BYTES {return Err(ConnectError::UnsupportedPlan("Python mapInBatch output exceeds local IPC limit".into()));}
    let updates=serde_json::from_slice::<Vec<String>>(&bytes[boundary..bytes.len()-16]).map_err(|error|ConnectError::UnsupportedPlan(format!("invalid Python mapInBatch controls: {error}")))?;
    Ok((bytes[..boundary].to_vec(),updates))
}

fn write_frame(output: &mut impl Write, bytes: &[u8], name: &str) -> Result<(), ConnectError> {
    let length = u64::try_from(bytes.len()).map_err(|_| {
        ConnectError::UnsupportedPlan(format!(
            "Python mapInBatch worker {name} input frame is too large"
        ))
    })?;
    output.write_all(&length.to_be_bytes()).map_err(|error| {
        ConnectError::UnsupportedPlan(format!(
            "could not write Python mapInBatch frame for {name}: {error}"
        ))
    })?;
    output.write_all(bytes).map_err(|error| {
        ConnectError::UnsupportedPlan(format!(
            "could not write Python mapInBatch payload for {name}: {error}"
        ))
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::run_worker;

    #[test]
    fn rdd_accumulator_trailer_preserves_ipc_and_rejects_corruption() {
        let controls=br#"["control"]"#;
        let mut bytes=b"ipc".to_vec();bytes.extend_from_slice(controls);bytes.extend_from_slice(&(controls.len() as u64).to_be_bytes());bytes.extend_from_slice(b"SRACUPD1");
        let (ipc,updates)=super::decode_worker_output(&bytes).unwrap();
        assert_eq!(ipc,b"ipc");assert_eq!(updates,vec!["control"]);
        assert!(super::decode_worker_output(b"truncated").is_err());
        let len=bytes.len();bytes[len-16..len-8].copy_from_slice(&u64::MAX.to_be_bytes());
        assert!(super::decode_worker_output(&bytes).is_err());
    }

    #[test]
    fn reports_python_worker_startup_error_instead_of_broken_pipe() {
        // The worker exits immediately on the deliberate version mismatch,
        // while the Rust side still has a large Arrow frame to send. Preserve
        // the Python traceback even if the pipe writer observes EPIPE.
        let error = run_worker(
            "early_exit",
            b"invalid cloudpickle payload",
            "0.0",
            207,
            0,
            &vec![0; 8 * 1024 * 1024],
            &[],
            &[],
        )
        .expect_err("deliberate worker version mismatch should fail");
        let message = error.to_string();
        assert!(message.contains("Python mapInBatch worker early_exit failed"));
        assert!(message.contains("Python version mismatch"));
    }
}

fn scalar_to_json_value(
    value: &datafusion::common::ScalarValue,
) -> Result<serde_json::Value, ConnectError> {
    use datafusion::common::ScalarValue;
    Ok(match value {
        ScalarValue::Null
        | ScalarValue::Boolean(None)
        | ScalarValue::Int8(None)
        | ScalarValue::Int16(None)
        | ScalarValue::Int32(None)
        | ScalarValue::Int64(None)
        | ScalarValue::UInt8(None)
        | ScalarValue::UInt16(None)
        | ScalarValue::UInt32(None)
        | ScalarValue::UInt64(None)
        | ScalarValue::Float32(None)
        | ScalarValue::Float64(None)
        | ScalarValue::Utf8(None)
        | ScalarValue::Utf8View(None)
        | ScalarValue::LargeUtf8(None) => serde_json::Value::Null,
        ScalarValue::Boolean(Some(v)) => serde_json::Value::Bool(*v),
        ScalarValue::Int8(Some(v)) => serde_json::json!(*v),
        ScalarValue::Int16(Some(v)) => serde_json::json!(*v),
        ScalarValue::Int32(Some(v)) => serde_json::json!(*v),
        ScalarValue::Int64(Some(v)) => serde_json::json!(*v),
        ScalarValue::UInt8(Some(v)) => serde_json::json!(*v),
        ScalarValue::UInt16(Some(v)) => serde_json::json!(*v),
        ScalarValue::UInt32(Some(v)) => serde_json::json!(*v),
        ScalarValue::UInt64(Some(v)) => serde_json::json!(*v),
        ScalarValue::Float32(Some(v)) => serde_json::Number::from_f64(f64::from(*v))
            .map_or(serde_json::Value::Null, serde_json::Value::Number),
        ScalarValue::Float64(Some(v)) => serde_json::Number::from_f64(*v)
            .map_or(serde_json::Value::Null, serde_json::Value::Number),
        ScalarValue::Utf8(Some(v))
        | ScalarValue::Utf8View(Some(v))
        | ScalarValue::LargeUtf8(Some(v)) => serde_json::Value::String(v.clone()),
        other => {
            return Err(ConnectError::UnsupportedPlan(format!(
                "MapPartitions scalar argument type {:?} is not supported yet",
                other.data_type()
            )));
        }
    })
}
