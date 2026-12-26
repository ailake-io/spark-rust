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
    let input = session.plan_relation(input_relation).await?;
    let input_schema = input.arrow_schema();
    // Each partition streams through its worker batch by batch, as Spark's
    // Python runner feeds an executor task: nothing is collected first.
    let streams = input.execute_stream_partitioned().await?;
    let schema_ipc = encode_schema(&output_schema)?;
    let runtime = tokio::runtime::Handle::current();
    let worker = Worker {
        output: OutputBudget::new(),
        batch_rows: max_records_per_batch(session),
        name: function.function_name.clone(),
        command: python.command.clone(),
        python_version: python.python_ver.clone(),
        eval_type: python.eval_type,
        schema_ipc,
        scalar_args,
        input_schema,
        output_schema: Arc::clone(&output_schema),
    };
    let streams = streams.into_iter().map(|stream| std::sync::Mutex::new(Some(stream))).collect::<Vec<_>>();
    let results = tokio::task::spawn_blocking(move || {
        // Partitions run on a bounded pool of worker processes, as Spark's
        // local executor runs tasks on its cores.
        run_workers_concurrently(streams.len(), |partition_id| {
            let stream = streams[partition_id].lock().ok().and_then(|mut slot| slot.take()).ok_or_else(|| {
                ConnectError::UnsupportedPlan("MapPartitions partition stream taken twice".into())
            })?;
            worker.run(partition_id, stream, &runtime)
        })
    })
    .await
    .map_err(|error| ConnectError::UnsupportedPlan(format!("MapPartitions workers panicked: {error}")))?;
    let mut output_partitions = Vec::with_capacity(results.len());
    let mut accumulator_updates = Vec::with_capacity(results.len());
    for result in results {
        let (output_partition, controls) = result?;
        output_partitions.push(output_partition);
        accumulator_updates.push(controls);
    }
    if accumulator_updates.iter().any(|updates| !updates.is_empty()) {
        crate::rdd_accumulator_updates::query(session, output_schema, output_partitions, accumulator_updates)
    } else {
        session
            .sql
            .read_batches(output_schema, output_partitions)
            .map_err(ConnectError::Sql)
    }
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
