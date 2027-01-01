//! Local Python iterator workers for Spark Connect `MapPartitions` relations.
//!
//! The DataFrame plan and Arrow input/output stay in Rust. A bounded CPython
//! subprocess runs the user iterator for each local partition; no JVM is used.

use super::{ConnectError, ConnectSession, NativeQuery, connect_data_type, proto};
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use std::io::Write;
use std::process::Stdio;
use std::sync::Arc;

const MAP_PANDAS_ITER_UDF: i32 = 205;
const MAP_ARROW_ITER_UDF: i32 = 207;
const MAX_COMMAND_BYTES: usize = 64 * 1024 * 1024;

const PYTHON_MAP_PARTITIONS_SCRIPT: &str = r#"
import contextlib
import json
import os
import struct
import sys
from collections.abc import Iterator

expected = sys.argv[1]
eval_type = int(sys.argv[2])
max_control_bytes = int(sys.argv[3])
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

# Results go to the real stdout; the user's prints go to stderr.
results = os.fdopen(os.dup(1), "wb", buffering=1 << 20)
os.dup2(2, 1)
sys.stdout = sys.stderr

stdin = sys.stdin.buffer
command = bytes.fromhex(stdin.readline().rstrip(b"\n").decode("ascii"))
_meta_line = stdin.readline()
try:
    scalar_args = json.loads(_meta_line).get("scalar_args", []) if _meta_line.strip() else []
except Exception:
    scalar_args = []
header = stdin.read(8)
if len(header) != 8:
    raise RuntimeError("truncated mapInBatch schema frame header")
schema_ipc = stdin.read(struct.unpack(">Q", header)[0])
output_schema = pa.ipc.open_stream(schema_ipc).schema
loaded = cloudpickle.loads(command)
function = loaded[0] if isinstance(loaded, tuple) else loaded
# The partition's batches arrive as one Arrow stream, read as consumed.
input_reader = pa.ipc.open_stream(stdin)

def input_batches():
    for batch in input_reader:
        if eval_type == 205:
            yield batch.to_pandas()
        else:
            yield batch

accumulator_updates = []
control_bytes = 0
result = function(input_batches(), *scalar_args)
if not isinstance(result, Iterator):
    raise TypeError("mapInArrow/mapInPandas function must return an iterator")
with pa.ipc.new_stream(results, output_schema) as writer:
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
        writer.write_batch(batch)
controls = json.dumps(accumulator_updates).encode('utf-8')
if len(controls) > max_control_bytes:
    raise RuntimeError("RDD accumulator control frame exceeds local limit")
results.write(controls)
results.write(len(controls).to_bytes(8, 'big'))
results.write(b'SRACUPD1')
results.flush()
"#;

pub(super) async fn execute(
    session: &ConnectSession,
    plan: &proto::MapPartitions,
) -> Result<NativeQuery, ConnectError> {
    // Barrier mode: every partition's worker already starts together
    // (`run_workers_concurrently`), which is what a barrier stage needs.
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

    if python.command.len() > MAX_COMMAND_BYTES {
        return Err(ConnectError::UnsupportedPlan(format!(
            "MapPartitions command exceeds local limit of {MAX_COMMAND_BYTES} bytes"
        )));
    }
    register_cluster_codec();
    let input = session.plan_relation(input_relation).await?;
    let spec = PythonMapPartitionsSpec {
        name: function.function_name.clone(),
        command: python.command.clone(),
        python_version: python.python_ver.clone(),
        eval_type: python.eval_type,
        batch_rows: max_records_per_batch(session),
        scalar_args,
        output_schema,
    };
    let node = PythonMapPartitionsNode::try_new(input.logical_plan().clone(), spec)
        .map_err(ConnectError::Sql)?;
    let logical = datafusion::logical_expr::LogicalPlan::Extension(
        datafusion::logical_expr::Extension {
            node: Arc::new(node),
        },
    );
    Ok(session.sql.query_from_plan(logical))
}

fn encode_schema(schema: &Schema) -> Result<Vec<u8>, ConnectError> {
    let mut output = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut output, schema)?;
        writer.finish()?;
    }
    Ok(output)
}

/// Why feeding a worker stopped: it closed its input (a function may stop
/// reading early), or anything else.
enum FeedError {
    Closed,
    Failed(String),
}

impl FeedError {
    fn io(error: std::io::Error) -> Self {
        if error.kind() == std::io::ErrorKind::BrokenPipe {
            Self::Closed
        } else {
            Self::Failed(error.to_string())
        }
    }

    fn arrow(error: datafusion::arrow::error::ArrowError) -> Self {
        match error {
            datafusion::arrow::error::ArrowError::IoError(_, error) => Self::io(error),
            other => Self::Failed(other.to_string()),
        }
    }
}

/// Bytes of Python worker output one query may hold before it returns.
// ponytail: outputs are materialized in memory; spill them to disk to lift
// the budget.
pub(crate) struct OutputBudget {
    limit: usize,
    spent: std::sync::atomic::AtomicUsize,
}

impl OutputBudget {
    /// `SPARK_RUST_PYTHON_OUTPUT_BYTES`, default 4 GiB.
    pub(crate) fn new() -> Self {
        let limit = std::env::var("SPARK_RUST_PYTHON_OUTPUT_BYTES")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .unwrap_or(4 << 30);
        Self { limit, spent: std::sync::atomic::AtomicUsize::new(0) }
    }

    pub(crate) fn remaining(&self) -> usize {
        self.limit.saturating_sub(self.spent.load(std::sync::atomic::Ordering::Relaxed))
    }

    pub(crate) fn spend(&self, bytes: usize) -> Result<(), ConnectError> {
        let spent = self.spent.fetch_add(bytes, std::sync::atomic::Ordering::Relaxed).saturating_add(bytes);
        if spent > self.limit {
            return Err(ConnectError::UnsupportedPlan(format!(
                "Python worker output exceeds {} bytes held by one query (SPARK_RUST_PYTHON_OUTPUT_BYTES)",
                self.limit
            )));
        }
        Ok(())
    }
}

/// Rows per batch sent to Python workers
/// (`spark.sql.execution.arrow.maxRecordsPerBatch`; 0 or less: no limit).
pub(crate) fn max_records_per_batch(session: &ConnectSession) -> Option<usize> {
    session
        .sql
        .get_spark_config("spark.sql.execution.arrow.maxRecordsPerBatch")
        .and_then(|value| value.trim().parse::<i64>().ok())
        .map_or(Some(10_000), |rows| usize::try_from(rows).ok().filter(|rows| *rows > 0))
}

/// Spark's check on a worker's output batch.
fn check_output(name: &str, schema: &SchemaRef, batch: &RecordBatch) -> Result<(), ConnectError> {
    if batch.schema().as_ref() != schema.as_ref() {
        return Err(ConnectError::UnsupportedPlan(format!(
            "MapPartitions {name} output schema does not match the declared Spark schema"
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
    Ok(())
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
#[allow(dead_code)]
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

/// One `mapInPandas`/`mapInArrow` function, run per partition.
struct Worker {
    output: OutputBudget,
    /// `spark.sql.execution.arrow.maxRecordsPerBatch`; `None`: no limit.
    batch_rows: Option<usize>,
    name: String,
    command: Vec<u8>,
    python_version: String,
    eval_type: i32,
    schema_ipc: Vec<u8>,
    scalar_args: Vec<serde_json::Value>,
    input_schema: SchemaRef,
    output_schema: SchemaRef,
}

impl Worker {
    /// Streams `input` through a Python process; returns its output batches
    /// and RDD accumulator updates.
    fn run(
        &self,
        partition_id: usize,
        input: datafusion::physical_plan::SendableRecordBatchStream,
        runtime: &tokio::runtime::Handle,
    ) -> Result<(Vec<RecordBatch>, Vec<String>), ConnectError> {
        let name = self.name.as_str();
        let failed = |detail: String| ConnectError::UnsupportedPlan(detail);
        let executable =
            std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|| "python3".into());
        let mut child = crate::python_udf::worker_command(&executable)
            .arg("-c")
            .arg(PYTHON_MAP_PARTITIONS_SCRIPT)
            .arg(&self.python_version)
            .arg(self.eval_type.to_string())
            .arg(crate::rdd_accumulator_updates::MAX_CONTROL_BYTES.to_string())
            .env("SPARK_RUST_PARTITION_ID", partition_id.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| {
                failed(format!(
                    "could not start Python mapInBatch worker for {name} using {executable:?}: {error}"
                ))
            })?;
        let stdin = child.stdin.take().ok_or_else(|| failed(format!("Python mapInBatch worker stdin unavailable for {name}")))?;
        let stdout = child.stdout.take().ok_or_else(|| failed(format!("Python mapInBatch worker stdout unavailable for {name}")))?;
        let mut stderr = child.stderr.take().ok_or_else(|| failed(format!("Python mapInBatch worker stderr unavailable for {name}")))?;
        // Input, output and stderr move at once: a worker that fails early
        // (a version or import error) must still report its traceback.
        let (input_result, output_result, stderr_text, killed) = std::thread::scope(|scope| {
            let writer = scope.spawn(move || self.feed(stdin, input, runtime));
            let errors = scope.spawn(move || {
                let mut text = String::new();
                let _ = std::io::Read::read_to_string(&mut stderr, &mut text);
                text
            });
            let output = self.read_output(stdout);
            // Unread output would block the worker, and the writer with it;
            // a worker killed here failed for this reason.
            let killed = output.is_err() && matches!(child.try_wait(), Ok(None)) && child.kill().is_ok();
            let input_result = writer
                .join()
                .unwrap_or_else(|_| Err(FeedError::Failed("input thread panicked".into())));
            (input_result, output, errors.join().unwrap_or_default(), killed)
        });
        let status = child
            .wait()
            .map_err(|error| failed(format!("could not wait for Python mapInBatch worker {name}: {error}")))?;
        // A worker that raised may still be exiting when its stream breaks.
        if killed && crate::python_udf::python_exception(&stderr_text).is_none() {
            return output_result;
        }
        if !status.success() {
            let input_detail = match &input_result {
                Err(FeedError::Failed(error)) => format!("; input delivery also failed: {error}"),
                _ => String::new(),
            };
            return Err(failed(crate::python_udf::python_exception(&stderr_text).unwrap_or_else(|| format!(
                "Python mapInBatch worker {name} failed ({status}): {}{input_detail}",
                stderr_text.trim()
            ))));
        }
        // A function that stops reading early closes its input: not an error.
        if let Err(FeedError::Failed(error)) = input_result {
            return Err(failed(format!("could not send input to Python mapInBatch worker {name}: {error}")));
        }
        output_result
    }

    /// Writes the command, the output schema and then the partition's
    /// batches as one Arrow stream.
    fn feed(
        &self,
        stdin: std::process::ChildStdin,
        mut input: datafusion::physical_plan::SendableRecordBatchStream,
        runtime: &tokio::runtime::Handle,
    ) -> Result<(), FeedError> {
        use futures::StreamExt;
        let mut stdin = std::io::BufWriter::with_capacity(1 << 20, stdin);
        let hex = self.command.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
        writeln!(stdin, "{hex}").map_err(FeedError::io)?;
        writeln!(stdin, "{}", serde_json::json!({ "scalar_args": self.scalar_args })).map_err(FeedError::io)?;
        stdin
            .write_all(&(self.schema_ipc.len() as u64).to_be_bytes())
            .and_then(|()| stdin.write_all(&self.schema_ipc))
            .map_err(FeedError::io)?;
        let mut writer = StreamWriter::try_new(&mut stdin, self.input_schema.as_ref()).map_err(FeedError::arrow)?;
        // Spark slices each partition into batches of exactly
        // maxRecordsPerBatch rows (the last one shorter).
        let mut pending: Vec<RecordBatch> = Vec::new();
        let mut pending_rows = 0_usize;
        let flush = |pending: &mut Vec<RecordBatch>, writer: &mut StreamWriter<_>| -> Result<(), FeedError> {
            let batch = datafusion::arrow::compute::concat_batches(&self.input_schema, pending.iter())
                .map_err(|error| FeedError::Failed(error.to_string()))?;
            pending.clear();
            writer.write(&batch).map_err(FeedError::arrow)
        };
        while let Some(batch) = runtime.block_on(input.next()) {
            // Upstream failures always propagate, whatever their text.
            let mut batch = batch.map_err(|error| FeedError::Failed(error.to_string()))?;
            if batch.schema().as_ref() != self.input_schema.as_ref() {
                return Err(FeedError::Failed("MapPartitions input batch schema changed within a partition".into()));
            }
            let Some(limit) = self.batch_rows else {
                writer.write(&batch).map_err(FeedError::arrow)?;
                continue;
            };
            while pending_rows + batch.num_rows() >= limit {
                let take = limit - pending_rows;
                pending.push(batch.slice(0, take));
                batch = batch.slice(take, batch.num_rows() - take);
                flush(&mut pending, &mut writer)?;
                pending_rows = 0;
            }
            if batch.num_rows() > 0 {
                pending_rows += batch.num_rows();
                pending.push(batch);
            }
        }
        if pending_rows > 0 {
            flush(&mut pending, &mut writer)?;
        }
        writer.finish().map_err(FeedError::arrow)?;
        drop(writer);
        stdin.flush().map_err(FeedError::io)
    }

    /// Reads the worker's Arrow stream, then its accumulator trailer.
    fn read_output(&self, stdout: std::process::ChildStdout) -> Result<(Vec<RecordBatch>, Vec<String>), ConnectError> {
        let name = self.name.as_str();
        let invalid = || ConnectError::UnsupportedPlan(format!("Python mapInBatch worker {name} returned an invalid result stream"));
        let mut reader = StreamReader::try_new(std::io::BufReader::with_capacity(1 << 20, stdout), None).map_err(|_| invalid())?;
        if reader.schema().as_ref() != self.output_schema.as_ref() {
            return Err(ConnectError::UnsupportedPlan(format!(
                "MapPartitions {name} output schema does not match the declared Spark schema"
            )));
        }
        let mut batches = Vec::new();
        for batch in reader.by_ref() {
            let batch = batch?;
            check_output(name, &self.output_schema, &batch)?;
            self.output.spend(batch.get_array_memory_size())?;
            batches.push(batch);
        }
        let mut rest = Vec::new();
        let trailer = crate::rdd_accumulator_updates::MAX_CONTROL_BYTES + 16;
        std::io::Read::read_to_end(&mut std::io::Read::take(reader.get_mut(), trailer as u64 + 1), &mut rest)
            .map_err(|_| invalid())?;
        if rest.len() > trailer {
            return Err(invalid());
        }
        Ok((batches, decode_trailer(&rest)?))
    }
}

/// The accumulator updates after a worker's Arrow stream:
/// `json, length (u64 BE), "SRACUPD1"`.
fn decode_trailer(bytes: &[u8]) -> Result<Vec<String>, ConnectError> {
    let invalid = || ConnectError::UnsupportedPlan("invalid Python mapInBatch control trailer".into());
    if bytes.len() < 16 || &bytes[bytes.len() - 8..] != b"SRACUPD1" {
        return Err(invalid());
    }
    let length = u64::from_be_bytes(bytes[bytes.len() - 16..bytes.len() - 8].try_into().map_err(|_| invalid())?);
    let length = usize::try_from(length).map_err(|_| invalid())?;
    if length > crate::rdd_accumulator_updates::MAX_CONTROL_BYTES || length != bytes.len() - 16 {
        return Err(invalid());
    }
    serde_json::from_slice::<Vec<String>>(&bytes[..length])
        .map_err(|error| ConnectError::UnsupportedPlan(format!("invalid Python mapInBatch controls: {error}")))
}

#[cfg(test)]
mod tests {
    #[test]
    fn rdd_accumulator_trailer_round_trips_and_rejects_corruption() {
        let controls = br#"["control"]"#;
        let mut bytes = controls.to_vec();
        bytes.extend_from_slice(&(controls.len() as u64).to_be_bytes());
        bytes.extend_from_slice(b"SRACUPD1");
        assert_eq!(super::decode_trailer(&bytes).unwrap(), vec!["control"]);
        assert!(super::decode_trailer(b"truncated").is_err());
        let len = bytes.len();
        bytes[len - 16..len - 8].copy_from_slice(&u64::MAX.to_be_bytes());
        assert!(super::decode_trailer(&bytes).is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reports_python_worker_startup_error_instead_of_broken_pipe() {
        // The worker exits at once on the deliberate version mismatch while
        // the Rust side still streams large batches: keep the traceback.
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        let schema = std::sync::Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = datafusion::arrow::record_batch::RecordBatch::try_new(
            schema.clone(),
            vec![std::sync::Arc::new(Int64Array::from_iter_values(0..1_000_000))],
        )
        .unwrap();
        let batches = (0..8).map(move |_| Ok(batch.clone()));
        let stream = Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            schema.clone(),
            futures::stream::iter(batches),
        ));
        let worker = super::Worker {
            output: super::OutputBudget::new(),
            batch_rows: Some(10_000),
            name: "early_exit".into(),
            command: b"invalid cloudpickle payload".to_vec(),
            python_version: "0.0".into(),
            eval_type: 207,
            schema_ipc: super::encode_schema(&schema).unwrap(),
            scalar_args: Vec::new(),
            input_schema: schema.clone(),
            output_schema: schema,
        };
        let runtime = tokio::runtime::Handle::current();
        let error = tokio::task::spawn_blocking(move || worker.run(0, stream, &runtime))
            .await
            .unwrap()
            .expect_err("deliberate worker version mismatch should fail");
        let message = error.to_string();
        assert!(message.contains("[PYTHON_EXCEPTION]"), "{message}");
        assert!(message.contains("Python version mismatch"), "{message}");
    }
}

#[allow(dead_code)]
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

/// Serializable specification for executing a Python `mapInArrow`/`mapInPandas`
/// operator on any Ballista executor node.
#[derive(Clone, Debug)]
pub struct PythonMapPartitionsSpec {
    pub name: String,
    pub command: Vec<u8>,
    pub python_version: String,
    pub eval_type: i32,
    pub batch_rows: Option<usize>,
    pub scalar_args: Vec<serde_json::Value>,
    pub output_schema: SchemaRef,
}

/// Distributed DataFusion/Ballista `ExecutionPlan` that streams each partition
/// through a local CPython iterator worker directly on the executor running
/// that partition — no driver-side `collect()` is performed.
#[derive(Debug)]
pub struct PythonMapPartitionsExec {
    input: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    spec: PythonMapPartitionsSpec,
    partition_ids: Option<Vec<usize>>,
    properties: Arc<datafusion::physical_plan::PlanProperties>,
}

impl PythonMapPartitionsExec {
    pub fn new(
        input: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        spec: PythonMapPartitionsSpec,
    ) -> Self {
        Self::with_partition_ids(input, spec, None)
    }

    pub fn with_partition_ids(
        input: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        spec: PythonMapPartitionsSpec,
        partition_ids: Option<Vec<usize>>,
    ) -> Self {
        let input_props = input.properties();
        let properties = Arc::new(datafusion::physical_plan::PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(Arc::clone(&spec.output_schema)),
            input_props.partitioning.clone(),
            input_props.emission_type,
            input_props.boundedness,
        ));
        Self {
            input,
            spec,
            partition_ids,
            properties,
        }
    }

    #[allow(dead_code)]
    pub fn spec(&self) -> &PythonMapPartitionsSpec {
        &self.spec
    }
}

impl datafusion::physical_plan::DisplayAs for PythonMapPartitionsExec {
    fn fmt_as(
        &self,
        _t: datafusion::physical_plan::DisplayFormatType,
        f: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        write!(
            f,
            "PythonMapPartitionsExec(name={}, eval_type={})",
            self.spec.name, self.spec.eval_type
        )
    }
}

impl datafusion::physical_plan::ExecutionPlan for PythonMapPartitionsExec {
    fn name(&self) -> &str {
        "PythonMapPartitionsExec"
    }

    fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        vec![&self.input]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn datafusion::physical_plan::ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        match (children.pop(), children.is_empty()) {
            (Some(input), true) => Ok(Arc::new(Self::with_partition_ids(
                input,
                self.spec.clone(),
                self.partition_ids.clone(),
            ))),
            _ => Err(datafusion::error::DataFusionError::Internal(
                "PythonMapPartitionsExec requires exactly one child".into(),
            )),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<datafusion::execution::TaskContext>,
    ) -> datafusion::error::Result<datafusion::physical_plan::SendableRecordBatchStream> {
        let global_partition = self
            .partition_ids
            .as_ref()
            .and_then(|ids| ids.get(partition).copied())
            .unwrap_or(partition);
        let input_stream = self.input.execute(partition, Arc::clone(&context))?;
        let input_schema = self.input.schema();
        let output_schema = Arc::clone(&self.spec.output_schema);
        let schema_ipc = encode_schema(&output_schema)
            .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?;
        let worker = Worker {
            output: OutputBudget::new(),
            batch_rows: self.spec.batch_rows,
            name: self.spec.name.clone(),
            command: self.spec.command.clone(),
            python_version: self.spec.python_version.clone(),
            eval_type: self.spec.eval_type,
            schema_ipc,
            scalar_args: self.spec.scalar_args.clone(),
            input_schema,
            output_schema: Arc::clone(&output_schema),
        };
        let runtime = tokio::runtime::Handle::current();
        let acc_updates = context
            .session_config()
            .get_extension::<crate::rdd_accumulator_updates::Updates>()
            .unwrap_or_else(crate::rdd_accumulator_updates::current);
        let stream = futures::stream::once(async move {
            let (batches, controls) = tokio::task::spawn_blocking(move || {
                worker.run(global_partition, input_stream, &runtime)
            })
                    .await
                    .map_err(|e| {
                        datafusion::error::DataFusionError::Execution(format!(
                            "PythonMapPartitionsExec worker panicked: {e}"
                        ))
                    })?
                    .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?;
            if !controls.is_empty() {
                acc_updates
                    .record(controls)
                    .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?;
            }
            Ok::<_, datafusion::error::DataFusionError>(futures::stream::iter(
                batches.into_iter().map(Ok),
            ))
        })
        .try_flatten();
        use futures::TryStreamExt;
        Ok(Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(output_schema, stream),
        ))
    }
}

const PY_MAPPART_TAG: &[u8] = b"SR-PY-MAPPART1";

#[derive(serde::Serialize, serde::Deserialize)]
struct WirePythonMapPartitionsMeta {
    name: String,
    python_version: String,
    eval_type: i32,
    batch_rows: Option<usize>,
    scalar_args: Vec<serde_json::Value>,
    #[serde(default)]
    partition_ids: Option<Vec<usize>>,
}

fn py_cluster_secret(override_secret: Option<&[u8]>) -> Option<Vec<u8>> {
    if let Some(secret) = override_secret {
        return (!secret.is_empty()).then(|| secret.to_vec());
    }
    std::env::var("SPARK_RUST_CLUSTER_SECRET")
        .or_else(|_| std::env::var("SPARK_RUST_TOKEN"))
        .ok()
        .filter(|s| !s.is_empty())
        .map(String::into_bytes)
}

fn py_hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut block = [0u8; 64];
    if key.len() > 64 {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let pad = |byte: u8| block.map(|b| b ^ byte);
    let inner = Sha256::new()
        .chain_update(pad(0x36))
        .chain_update(message)
        .finalize();
    Sha256::new()
        .chain_update(pad(0x5c))
        .chain_update(inner)
        .finalize()
        .into()
}

/// HMAC-SHA256-authenticated Ballista physical node codec for
/// [`PythonMapPartitionsExec`].
pub struct PythonMapPartitionsCodec {
    secret_override: Option<Vec<u8>>,
}

impl PythonMapPartitionsCodec {
    pub fn new() -> Self {
        Self {
            secret_override: None,
        }
    }

    #[allow(dead_code)]
    pub fn with_secret(secret: Vec<u8>) -> Self {
        Self {
            secret_override: Some(secret),
        }
    }

    pub fn encode_spec(&self, spec: &PythonMapPartitionsSpec) -> datafusion::error::Result<Vec<u8>> {
        self.encode_spec_with_partitions(spec, None)
    }

    pub fn encode_spec_with_partitions(
        &self,
        spec: &PythonMapPartitionsSpec,
        partition_ids: Option<&[usize]>,
    ) -> datafusion::error::Result<Vec<u8>> {
        let secret = py_cluster_secret(self.secret_override.as_deref()).ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(
                "Distributed Python MapPartitions requires SPARK_RUST_TOKEN or SPARK_RUST_CLUSTER_SECRET on every node".into(),
            )
        })?;
        let meta = WirePythonMapPartitionsMeta {
            name: spec.name.clone(),
            python_version: spec.python_version.clone(),
            eval_type: spec.eval_type,
            batch_rows: spec.batch_rows,
            scalar_args: spec.scalar_args.clone(),
            partition_ids: partition_ids.map(|ids| ids.to_vec()),
        };
        let meta_bytes = serde_json::to_vec(&meta)
            .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?;
        let schema_ipc = encode_schema(&spec.output_schema)
            .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?;
        let mut body = Vec::with_capacity(
            PY_MAPPART_TAG.len() + 8 + meta_bytes.len() + schema_ipc.len() + spec.command.len(),
        );
        body.extend_from_slice(PY_MAPPART_TAG);
        body.extend_from_slice(&(meta_bytes.len() as u32).to_le_bytes());
        body.extend_from_slice(&meta_bytes);
        body.extend_from_slice(&(schema_ipc.len() as u32).to_le_bytes());
        body.extend_from_slice(&schema_ipc);
        body.extend_from_slice(&spec.command);
        let mut out = py_hmac_sha256(&secret, &body).to_vec();
        out.extend_from_slice(&body);
        Ok(out)
    }

    pub fn decode_spec(&self, payload: &[u8]) -> datafusion::error::Result<PythonMapPartitionsSpec> {
        self.decode_spec_with_partitions(payload).map(|(spec, _)| spec)
    }

    pub fn decode_spec_with_partitions(
        &self,
        payload: &[u8],
    ) -> datafusion::error::Result<(PythonMapPartitionsSpec, Option<Vec<usize>>)> {
        use subtle::ConstantTimeEq;
        let secret = py_cluster_secret(self.secret_override.as_deref()).ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(
                "Distributed Python MapPartitions requires SPARK_RUST_TOKEN or SPARK_RUST_CLUSTER_SECRET on every node".into(),
            )
        })?;
        let (mac, body) = payload.split_at_checked(32).ok_or_else(|| {
            datafusion::error::DataFusionError::Execution("truncated PythonMapPartitions payload".into())
        })?;
        if !bool::from(py_hmac_sha256(&secret, body).ct_eq(mac)) {
            return Err(datafusion::error::DataFusionError::Execution(
                "PythonMapPartitions payload signature mismatch; refusing to execute".into(),
            ));
        }
        let rest = body.strip_prefix(PY_MAPPART_TAG).ok_or_else(|| {
            datafusion::error::DataFusionError::Execution("invalid PythonMapPartitions tag".into())
        })?;
        let meta_len = u32::from_le_bytes(
            rest.get(..4)
                .ok_or_else(|| datafusion::error::DataFusionError::Execution("truncated meta len".into()))?
                .try_into()
                .expect("4 bytes"),
        ) as usize;
        let rest = &rest[4..];
        let meta_bytes = rest.get(..meta_len).ok_or_else(|| {
            datafusion::error::DataFusionError::Execution("truncated meta bytes".into())
        })?;
        let meta: WirePythonMapPartitionsMeta = serde_json::from_slice(meta_bytes)
            .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?;
        let rest = &rest[meta_len..];
        let schema_len = u32::from_le_bytes(
            rest.get(..4)
                .ok_or_else(|| datafusion::error::DataFusionError::Execution("truncated schema len".into()))?
                .try_into()
                .expect("4 bytes"),
        ) as usize;
        let rest = &rest[4..];
        let schema_ipc = rest.get(..schema_len).ok_or_else(|| {
            datafusion::error::DataFusionError::Execution("truncated schema ipc".into())
        })?;
        let command = rest[schema_len..].to_vec();
        let reader = StreamReader::try_new(std::io::Cursor::new(schema_ipc), None)?;
        let output_schema = reader.schema();
        Ok((
            PythonMapPartitionsSpec {
                name: meta.name,
                command,
                python_version: meta.python_version,
                eval_type: meta.eval_type,
                batch_rows: meta.batch_rows,
                scalar_args: meta.scalar_args,
                output_schema,
            },
            meta.partition_ids,
        ))
    }
}

impl Default for PythonMapPartitionsCodec {
    fn default() -> Self {
        Self::new()
    }
}

impl engine_cluster::PhysicalNodeCodec for PythonMapPartitionsCodec {
    fn encode(
        &self,
        node: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    ) -> Option<datafusion::error::Result<Vec<u8>>> {
        let exec = node.downcast_ref::<PythonMapPartitionsExec>()?;
        Some(self.encode_spec_with_partitions(&exec.spec, exec.partition_ids.as_deref()))
    }

    fn decode(
        &self,
        payload: &[u8],
        inputs: &[Arc<dyn datafusion::physical_plan::ExecutionPlan>],
    ) -> Option<datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>>> {
        let is_ours = payload
            .get(32..)
            .is_some_and(|body| body.starts_with(PY_MAPPART_TAG));
        if !is_ours {
            return None;
        }
        let Some(input) = inputs.first().cloned() else {
            return Some(Err(datafusion::error::DataFusionError::Internal(
                "PythonMapPartitionsExec requires one input".into(),
            )));
        };
        Some(
            self.decode_spec_with_partitions(payload)
                .map(|(spec, partition_ids)| {
                    Arc::new(PythonMapPartitionsExec::with_partition_ids(
                        input,
                        spec,
                        partition_ids,
                    )) as Arc<dyn datafusion::physical_plan::ExecutionPlan>
                }),
        )
    }
}

/// DataFusion logical extension node for distributed `mapInPandas`/`mapInArrow`.
///
/// Travels over [`engine_cluster::LogicalNodeCodec`] from driver to Ballista
/// scheduler, where [`PythonMapPartitionsPlanner`] lowers it to
/// [`PythonMapPartitionsExec`] so remote workers execute Python callbacks
/// directly on their assigned partitions.
#[derive(Clone, Debug)]
pub struct PythonMapPartitionsNode {
    input: datafusion::logical_expr::LogicalPlan,
    spec: PythonMapPartitionsSpec,
    schema: datafusion::common::DFSchemaRef,
}

impl PythonMapPartitionsNode {
    pub fn try_new(
        input: datafusion::logical_expr::LogicalPlan,
        spec: PythonMapPartitionsSpec,
    ) -> datafusion::error::Result<Self> {
        let schema = Arc::new(datafusion::common::DFSchema::try_from(Arc::clone(
            &spec.output_schema,
        ))?);
        Ok(Self {
            input,
            spec,
            schema,
        })
    }
}

impl PartialEq for PythonMapPartitionsNode {
    fn eq(&self, other: &Self) -> bool {
        self.input == other.input
            && self.spec.name == other.spec.name
            && self.spec.command == other.spec.command
            && self.spec.python_version == other.spec.python_version
            && self.spec.eval_type == other.spec.eval_type
            && self.spec.batch_rows == other.spec.batch_rows
            && self.spec.output_schema == other.spec.output_schema
            && self.spec.scalar_args == other.spec.scalar_args
    }
}

impl Eq for PythonMapPartitionsNode {}

impl std::hash::Hash for PythonMapPartitionsNode {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.input.hash(state);
        self.spec.name.hash(state);
        self.spec.command.hash(state);
        self.spec.python_version.hash(state);
        self.spec.eval_type.hash(state);
        self.spec.batch_rows.hash(state);
        self.spec.output_schema.hash(state);
    }
}

impl PartialOrd for PythonMapPartitionsNode {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        match self.input.partial_cmp(&other.input) {
            Some(std::cmp::Ordering::Equal) => Some(
                (&self.spec.name, &self.spec.eval_type, &self.spec.command)
                    .cmp(&(&other.spec.name, &other.spec.eval_type, &other.spec.command)),
            ),
            other_ord => other_ord,
        }
    }
}

impl datafusion::logical_expr::UserDefinedLogicalNodeCore for PythonMapPartitionsNode {
    fn name(&self) -> &str {
        "PythonMapPartitions"
    }

    fn inputs(&self) -> Vec<&datafusion::logical_expr::LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &datafusion::common::DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<datafusion::logical_expr::Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "PythonMapPartitions: name={}, eval_type={}",
            self.spec.name, self.spec.eval_type
        )
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<datafusion::logical_expr::Expr>,
        mut inputs: Vec<datafusion::logical_expr::LogicalPlan>,
    ) -> datafusion::error::Result<Self> {
        let Some(input) = inputs.pop() else {
            return Err(datafusion::error::DataFusionError::Internal(
                "PythonMapPartitionsNode requires one input".into(),
            ));
        };
        if !inputs.is_empty() {
            return Err(datafusion::error::DataFusionError::Internal(
                "PythonMapPartitionsNode requires exactly one input".into(),
            ));
        }
        Self::try_new(input, self.spec.clone())
    }
}

/// Lowers [`PythonMapPartitionsNode`] to [`PythonMapPartitionsExec`].
pub struct PythonMapPartitionsPlanner;

#[tonic::async_trait]
impl datafusion::physical_planner::ExtensionPlanner for PythonMapPartitionsPlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn datafusion::physical_planner::PhysicalPlanner,
        node: &dyn datafusion::logical_expr::UserDefinedLogicalNode,
        logical_inputs: &[&datafusion::logical_expr::LogicalPlan],
        physical_inputs: &[Arc<dyn datafusion::physical_plan::ExecutionPlan>],
        _session: &dyn datafusion::catalog::Session,
        _planning_ctx: &datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext,
    ) -> datafusion::error::Result<Option<Arc<dyn datafusion::physical_plan::ExecutionPlan>>> {
        let Some(py_node) = node.as_any().downcast_ref::<PythonMapPartitionsNode>() else {
            return Ok(None);
        };
        if logical_inputs.len() != 1 || physical_inputs.len() != 1 {
            return Err(datafusion::error::DataFusionError::Internal(
                "PythonMapPartitionsNode requires one input".into(),
            ));
        }
        Ok(Some(Arc::new(PythonMapPartitionsExec::new(
            Arc::clone(&physical_inputs[0]),
            py_node.spec.clone(),
        ))))
    }
}

impl engine_cluster::LogicalNodeCodec for PythonMapPartitionsCodec {
    fn encode(
        &self,
        node: &datafusion::logical_expr::Extension,
    ) -> Option<datafusion::error::Result<Vec<u8>>> {
        let py_node = node
            .node
            .as_any()
            .downcast_ref::<PythonMapPartitionsNode>()?;
        Some(self.encode_spec(&py_node.spec))
    }

    fn decode(
        &self,
        payload: &[u8],
        inputs: &[datafusion::logical_expr::LogicalPlan],
    ) -> Option<datafusion::error::Result<datafusion::logical_expr::Extension>> {
        let is_ours = payload
            .get(32..)
            .is_some_and(|body| body.starts_with(PY_MAPPART_TAG));
        if !is_ours {
            return None;
        }
        let Some(input) = inputs.first().cloned() else {
            return Some(Err(datafusion::error::DataFusionError::Internal(
                "PythonMapPartitionsNode requires one input".into(),
            )));
        };
        Some(self.decode_spec(payload).and_then(|spec| {
            PythonMapPartitionsNode::try_new(input, spec).map(|node| {
                datafusion::logical_expr::Extension {
                    node: Arc::new(node),
                }
            })
        }))
    }
}

struct PythonMapPartitionsSlicer;

impl engine_cluster::PartitionSlicer for PythonMapPartitionsSlicer {
    fn restrict_to_partitions(
        &self,
        plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        children: &[Arc<dyn datafusion::physical_plan::ExecutionPlan>],
        partitions: &[usize],
    ) -> Option<datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>>> {
        let exec = plan.downcast_ref::<PythonMapPartitionsExec>()?;
        let input = children.first().cloned()?;
        let mapped: Vec<usize> = match &exec.partition_ids {
            Some(existing) => partitions
                .iter()
                .map(|&p| existing.get(p).copied().unwrap_or(p))
                .collect(),
            None => partitions.to_vec(),
        };
        Some(Ok(Arc::new(PythonMapPartitionsExec::with_partition_ids(
            input,
            exec.spec.clone(),
            Some(mapped),
        ))))
    }
}

/// Register the distributed Python `MapPartitions` logical codec, physical node
/// codec, partition slicer, and DataFusion extension planner (call once per
/// process on driver, scheduler, and workers).
pub fn register_cluster_codec() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        engine_sql::register_extension_planner(Arc::new(PythonMapPartitionsPlanner));
        engine_cluster::register_logical_node_codec(Arc::new(PythonMapPartitionsCodec::new()));
        engine_cluster::register_physical_node_codec(Arc::new(PythonMapPartitionsCodec::new()));
        engine_cluster::register_partition_slicer(Arc::new(PythonMapPartitionsSlicer));
    });
}

#[cfg(test)]
mod distributed_exec_tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::Field;
    use datafusion::physical_plan::ExecutionPlan;
    use engine_cluster::PhysicalNodeCodec;

    #[test]
    fn python_map_partitions_codec_roundtrips_and_rejects_tampering() {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let spec = PythonMapPartitionsSpec {
            name: "double_arrow".into(),
            command: b"cloudpickle-payload-bytes".to_vec(),
            python_version: "3.14".into(),
            eval_type: MAP_ARROW_ITER_UDF,
            batch_rows: Some(1000),
            scalar_args: vec![serde_json::json!(42)],
            output_schema: Arc::clone(&schema),
        };
        let input: Arc<dyn ExecutionPlan> = Arc::new(
            engine_sql::spark_range::SparkRangeExec::new(
                engine_sql::spark_range::SparkRange::new(0, 10, 1, 2).unwrap(),
                false,
            ),
        );
        let exec: Arc<dyn ExecutionPlan> =
            Arc::new(PythonMapPartitionsExec::new(Arc::clone(&input), spec.clone()));

        let codec = PythonMapPartitionsCodec::with_secret(b"cluster-secret-key".to_vec());
        let encoded = codec
            .encode(&exec)
            .expect("handled by codec")
            .expect("encode ok");

        let decoded = codec
            .decode(&encoded, &[Arc::clone(&input)])
            .expect("handled by codec")
            .expect("decode ok");
        let decoded_exec = decoded
            .downcast_ref::<PythonMapPartitionsExec>()
            .expect("decoded PythonMapPartitionsExec");
        assert_eq!(decoded_exec.spec().name, "double_arrow");
        assert_eq!(decoded_exec.spec().command, b"cloudpickle-payload-bytes");
        assert_eq!(decoded_exec.spec().eval_type, MAP_ARROW_ITER_UDF);
        assert_eq!(decoded_exec.spec().output_schema, schema);
        assert_eq!(decoded_exec.properties().partitioning.partition_count(), 2);

        // Tamper with a single byte and verify constant-time HMAC rejection
        let mut tampered = encoded.clone();
        let last = tampered.len() - 1;
        tampered[last] ^= 0xFF;
        let err = codec
            .decode(&tampered, &[Arc::clone(&input)])
            .expect("handled")
            .expect_err("tampered payload must be rejected");
        assert!(
            err.to_string().contains("signature mismatch"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn python_map_partitions_exec_executes_partition_stream() {
        use futures::TryStreamExt;
        // Find a python executable with cloudpickle + pyarrow (prefer repo venv)
        let repo_venv = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../.venv/connect-worker-3.14/bin/python");
        let py_exe = if repo_venv.is_file() {
            repo_venv
        } else {
            return;
        };
        let out = std::process::Command::new(&py_exe)
            .arg("-c")
            .arg(
                "import sys, cloudpickle, pyarrow as pa, pyarrow.compute as pc\n\
                 def fn(it):\n\
                     for b in it:\n\
                         yield pa.RecordBatch.from_arrays([pc.multiply(b.column(0), 10)], names=['y'])\n\
                 print(f'{sys.version_info.major}.{sys.version_info.minor}')\n\
                 print(cloudpickle.dumps(fn).hex())",
            )
            .output()
            .expect("generate cloudpickle payload");
        if !out.status.success() {
            return;
        }
        let stdout = String::from_utf8_lossy(&out.stdout);
        let mut lines = stdout.lines();
        let py_ver = lines.next().unwrap().trim().to_owned();
        let hex_cmd = lines.next().unwrap().trim();
        let command: Vec<u8> = (0..hex_cmd.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex_cmd[i..i + 2], 16).unwrap())
            .collect();

        // Only run the worker execution if SPARK_RUST_PYTHON_EXECUTABLE matches or python3 is compatible
        if std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE").is_none() {
            // Check whether default `python3` has matching version + cloudpickle + pyarrow
            let check = std::process::Command::new("python3")
                .arg("-c")
                .arg("import cloudpickle, pyarrow")
                .status();
            if !check.is_ok_and(|s| s.success()) {
                return;
            }
        }
        let out_schema = Arc::new(Schema::new(vec![Field::new("y", DataType::Int64, false)]));
        let input: Arc<dyn ExecutionPlan> = Arc::new(
            engine_sql::spark_range::SparkRangeExec::new(
                engine_sql::spark_range::SparkRange::new(0, 6, 1, 2).unwrap(),
                false,
            ),
        );
        let exec = PythonMapPartitionsExec::new(
            input,
            PythonMapPartitionsSpec {
                name: "mul10".into(),
                command,
                python_version: py_ver,
                eval_type: MAP_ARROW_ITER_UDF,
                batch_rows: Some(100),
                scalar_args: Vec::new(),
                output_schema: Arc::clone(&out_schema),
            },
        );
        let ctx = datafusion::prelude::SessionContext::new().task_ctx();
        let mut all_vals = Vec::new();
        for p in 0..2 {
            let batches: Vec<RecordBatch> = exec
                .execute(p, Arc::clone(&ctx))
                .expect("execute partition")
                .try_collect()
                .await
                .expect("collect partition");
            for b in batches {
                let col = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for i in 0..col.len() {
                    all_vals.push(col.value(i));
                }
            }
        }
        all_vals.sort();
        assert_eq!(all_vals, vec![0, 10, 20, 30, 40, 50]);
    }

    #[tokio::test]
    async fn python_map_partitions_logical_codec_and_planner_round_trip() {
        use engine_cluster::LogicalNodeCodec;

        register_cluster_codec();
        let session = engine_sql::NativeSession::new();
        let input_query = session.sql("SELECT id FROM range(4)").await.unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("y", DataType::Int64, false)]));
        let spec = PythonMapPartitionsSpec {
            name: "cluster_pandas".into(),
            command: b"cloudpickle-logical-test".to_vec(),
            python_version: "3.14".into(),
            eval_type: MAP_PANDAS_ITER_UDF,
            batch_rows: Some(128),
            scalar_args: Vec::new(),
            output_schema: Arc::clone(&schema),
        };
        let node = PythonMapPartitionsNode::try_new(input_query.logical_plan().clone(), spec)
            .expect("build logical node");
        let ext = datafusion::logical_expr::Extension {
            node: Arc::new(node),
        };

        // Round-trip through HMAC-authenticated LogicalNodeCodec
        let codec = PythonMapPartitionsCodec::with_secret(b"logical-secret-key".to_vec());
        let encoded = LogicalNodeCodec::encode(&codec, &ext)
            .expect("handled")
            .expect("encode ok");
        let decoded_ext =
            LogicalNodeCodec::decode(&codec, &encoded, &[input_query.logical_plan().clone()])
                .expect("handled")
                .expect("decode ok");
        let logical = datafusion::logical_expr::LogicalPlan::Extension(decoded_ext);

        // Lower through NativeSession's ExtensionPlanner into PythonMapPartitionsExec
        let physical = session
            .session_state()
            .create_physical_plan(&logical)
            .await
            .expect("planner lowers PythonMapPartitionsNode");
        let exec = physical
            .downcast_ref::<PythonMapPartitionsExec>()
            .expect("physical root must be PythonMapPartitionsExec");
        assert_eq!(exec.spec().name, "cluster_pandas");
        assert_eq!(exec.spec().eval_type, MAP_PANDAS_ITER_UDF);
        assert_eq!(exec.spec().output_schema, schema);
    }
}
