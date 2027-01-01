//! Local structured-streaming runtime for Spark Connect
//! (`readStream`/`writeStream`): rate, file and table-snapshot sources,
//! processing-time/available-now triggers, memory/console/file/table
//! sinks, watermark + dropDuplicatesWithinWatermark state, and the
//! StreamingQuery/StreamingQueryManager command surface.
//!
//! Deliberate simplifications versus Spark semantics (documented):
//! append-mode aggregations support direct grouping by the raw watermarked
//! event-time key or one fixed tumbling window, to the memory sink;
//! other aggregate plans are rejected. Table sources diff append-only snapshots
//! by row multiplicity and reject updates/deletes; Python foreach callbacks
//! execute in local subprocesses, while Scala callbacks are rejected. Update mode supports only unwatermarked aggregate queries to
//! the memory sink, which emits the groups touched by each trigger, including
//! unchanged aggregate values. Decomposable aggregates (count/sum/min/max/avg)
//! keep per-group partial state; other aggregates retain their input rows.

use super::{ConnectError, ConnectSession, encode_batches, proto};
use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD as BASE64, URL_SAFE_NO_PAD};
use datafusion::arrow::array::{ArrayRef, Int64Array, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use prost::Message;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::io::Cursor;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::Notify;

/// A session's streaming listener bus: present while a client listens
/// (StreamingQueryListenerBusCommand), fed with the session's query events.
pub(crate) type ListenerBus =
    Arc<std::sync::Mutex<Option<tokio::sync::broadcast::Sender<proto::StreamingQueryListenerEvent>>>>;

#[derive(Debug)]
pub(crate) struct StreamingQueryHandle {
    pub id: String,
    pub run_id: String,
    pub name: Option<String>,
    listener_bus: ListenerBus,
    stopped: AtomicBool,
    force_cycle: AtomicBool,
    status: std::sync::RwLock<String>,
    /// `StreamingQueryStatus.message`.
    message: std::sync::RwLock<String>,
    exception: std::sync::RwLock<Option<String>>,
    progress: std::sync::RwLock<Vec<String>>,
    cycles_completed: AtomicU64,
    /// The query's input relation, which `explain()` plans as a batch.
    input: std::sync::RwLock<Option<proto::Relation>>,
    /// processAllAvailable requests, and the latest request a cycle that
    /// started after it found nothing left to run for.
    drain_requested: AtomicU64,
    drained: AtomicU64,
    wake: Arc<Notify>,
    #[allow(dead_code)]
    cycle_done: Arc<Notify>,
    terminated: Arc<Notify>,
    /// A continuous-trigger query: Spark reports no progress for it and
    /// its status stays "Running".
    continuous: AtomicBool,
    /// Continuous queries: start and checkpoint interval (ms), the epochs
    /// the status names.
    epochs: std::sync::RwLock<Option<(std::time::Instant, u128)>>,
}

impl StreamingQueryHandle {
    fn new(id: String, run_id: String, name: Option<String>, listener_bus: ListenerBus) -> Self {
        Self {
            id,
            run_id,
            name,
            listener_bus,
            stopped: AtomicBool::new(false),
            force_cycle: AtomicBool::new(false),
            status: std::sync::RwLock::new("ACTIVE".to_string()),
            message: std::sync::RwLock::new("Initializing sources".to_string()),
            exception: std::sync::RwLock::new(None),
            progress: std::sync::RwLock::new(Vec::new()),
            cycles_completed: AtomicU64::new(0),
            input: std::sync::RwLock::new(None),
            drain_requested: AtomicU64::new(0),
            drained: AtomicU64::new(0),
            wake: Arc::new(Notify::new()),
            cycle_done: Arc::new(Notify::new()),
            terminated: Arc::new(Notify::new()),
            continuous: AtomicBool::new(false),
            epochs: std::sync::RwLock::new(None),
        }
    }

    pub(crate) fn instance_id(&self) -> proto::StreamingQueryInstanceId {
        proto::StreamingQueryInstanceId {
            id: self.id.clone(),
            run_id: self.run_id.clone(),
        }
    }

    pub(crate) fn manager_instance(
        &self,
    ) -> proto::streaming_query_manager_command_result::StreamingQueryInstance {
        proto::streaming_query_manager_command_result::StreamingQueryInstance {
            id: Some(self.instance_id()),
            name: self.name.clone(),
        }
    }

    fn set_status(&self, status: &str) {
        let terminated_now = status == "TERMINATED" && !self.is_terminated();
        if let Ok(mut guard) = self.status.write() {
            *guard = status.to_string();
        }
        if terminated_now {
            // Spark's QueryTerminatedEvent.
            let json = serde_json::json!({
                "id": self.id,
                "runId": self.run_id,
                "exception": self.exception_message(),
                "errorClassOnException": serde_json::Value::Null,
            });
            self.emit(proto::StreamingQueryEventType::QueryTerminatedEvent, json.to_string());
        }
    }

    /// Posts an event to the session's listener bus, when a client listens.
    fn emit(&self, kind: proto::StreamingQueryEventType, json: String) {
        if let Some(bus) = self.listener_bus.lock().ok().and_then(|bus| bus.clone()) {
            let _ = bus.send(proto::StreamingQueryListenerEvent { event_json: json, event_type: kind as i32 });
        }
    }

    /// Spark's QueryStartedEvent of this query.
    fn started_event_json(&self) -> String {
        let now_millis = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as i64);
        serde_json::json!({
            "id": self.id,
            "runId": self.run_id,
            "name": self.name,
            "timestamp": format_iso8601_z(now_millis),
            "jobTags": [],
        })
        .to_string()
    }

    fn set_message(&self, message: &str) {
        let continuous = self.continuous.load(std::sync::atomic::Ordering::Relaxed);
        if let Ok(mut guard) = self.message.write() {
            *guard = if continuous { "Running".to_string() } else { message.to_string() };
        }
    }

    fn status_string(&self) -> String {
        self.status
            .read()
            .map(|g| g.clone())
            .unwrap_or_else(|_| "UNKNOWN".into())
    }

    fn is_terminated(&self) -> bool {
        self.status_string() == "TERMINATED"
    }

    fn exception_message(&self) -> Option<String> {
        self.exception.read().ok().and_then(|guard| guard.clone())
    }

    /// Spark's error for blocking calls on a query that failed.
    fn failure(&self) -> Option<ConnectError> {
        if !self.is_terminated() {
            return None;
        }
        self.exception_message().map(|message| {
            ConnectError::UnsupportedPlan(format!(
                "[STREAM_FAILED] Query [id = {}, runId = {}] terminated with exception: {message} SQLSTATE: XXKST",
                self.id, self.run_id
            ))
        })
    }

    fn push_progress(&self, json: String) {
        if self.continuous.load(std::sync::atomic::Ordering::Relaxed) {
            return;
        }
        // Spark's QueryProgressEvent: {"progress": <StreamingQueryProgress>}.
        self.emit(proto::StreamingQueryEventType::QueryProgressEvent, format!("{{\"progress\":{json}}}"));
        if let Ok(mut progress) = self.progress.write() {
            progress.push(json);
            if progress.len() > 100 {
                progress.remove(0);
            }
        }
    }
}

enum SourceKind {
    /// `rate-micro-batch`: `rows_per_batch` rows per trigger, the batch's
    /// timestamp advancing `advance_ms` from `start_ms`.
    RateMicroBatch {
        rows_per_batch: u64,
        start_ms: i64,
        advance_ms: i64,
        batches: u64,
    },
    Rate {
        rows_per_second: f64,
        start: std::time::Instant,
        generated: u64,
    },
    Files {
        format: String,
        options: HashMap<String, String>,
        paths: Vec<String>,
        schema: Option<String>,
        seen: HashSet<std::path::PathBuf>,
        /// Files of the last trigger, cleaned (`cleanSource`) once committed.
        to_clean: Vec<std::path::PathBuf>,
        /// Add the file tags `input_file_name()`/`_metadata` read.
        tag_files: bool,
    },
    TableSnapshot {
        relation: proto::Relation,
        emitted: usize,
        previous_snapshot: Option<RecordBatch>,
    },
    Cdc {
        identifier: String,
        options: HashMap<String, String>,
        root: Option<std::path::PathBuf>,
        last_version: Option<u64>,
    },
    PythonDataSource {
        ds: crate::python_datasource::RegisteredPythonDataSource,
        options: HashMap<String, String>,
        explicit_schema: Option<String>,
        current_offset_json: Option<String>,
        pending_commit_offset_json: Option<String>,
    },
    StreamJoin(Box<StreamJoinSource>),
    Union(Box<UnionSource>),
    /// A batch side of a streaming union (only the one an `exceptAll`
    /// rewrite builds): read whole in every micro-batch.
    Static,
}

const STREAMING_CHECKPOINT_VERSION: u64 = 1;
const MAX_STREAMING_CHECKPOINT_BYTES: u64 = 512 * 1024 * 1024;

struct RestoredCheckpoint {
    batch_id: u64,
    dedup_state: HashMap<String, i64>,
    accumulated_rows: Vec<RecordBatch>,
    watermark_ms: Option<i64>,
}

struct StreamingCheckpoint {
    // Keep the advisory OS lock alive for the entire query. Never unlink the
    // lock file: replacing its inode would permit another writer to lock it.
    _lock: Option<std::fs::File>,
    /// The state object of a checkpoint on object storage (`s3a://...`).
    remote_state: Option<String>,
    directory: std::path::PathBuf,
    state_path: std::path::PathBuf,
    fingerprint: String,
}

impl StreamingCheckpoint {
    fn new(location: &str, fingerprint: String) -> Result<Self, ConnectError> {
        if engine_sql::is_object_store_path(location.trim()) {
            // ponytail: object stores have no locks; like Spark, one writer
            // per checkpointLocation is the caller's responsibility.
            return Ok(Self {
                _lock: None,
                remote_state: Some(format!(
                    "{}/_spark_rust_streaming_checkpoint.json",
                    location.trim().trim_end_matches('/')
                )),
                directory: std::path::PathBuf::new(),
                state_path: std::path::PathBuf::new(),
                fingerprint,
            });
        }
        let path = local_checkpoint_path(location)?;
        std::fs::create_dir_all(&path).map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "cannot create local streaming checkpoint directory {}: {error}",
                path.display()
            ))
        })?;
        let directory = std::fs::canonicalize(&path).map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "cannot resolve local streaming checkpoint directory {}: {error}",
                path.display()
            ))
        })?;
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(directory.join("_spark_rust_streaming_checkpoint.lock"))
            .map_err(|error| checkpoint_error(format!("cannot open checkpoint lock: {error}")))?;
        lock.try_lock().map_err(|error| {
            checkpoint_error(format!(
                "checkpointLocation {} is already in use or cannot be locked: {error}",
                directory.display()
            ))
        })?;
        Ok(Self {
            _lock: Some(lock),
            remote_state: None,
            state_path: directory.join("_spark_rust_streaming_checkpoint.json"),
            directory,
            fingerprint,
        })
    }

    /// Restores a local or object-storage checkpoint.
    async fn restore_from_session(
        &self,
        session: &ConnectSession,
        source: &mut SourceKind,
    ) -> Result<RestoredCheckpoint, ConnectError> {
        let Some(path) = &self.remote_state else {
            return self.restore(source);
        };
        let bytes = session
            .sql
            .object_store_get(path, MAX_STREAMING_CHECKPOINT_BYTES)
            .await
            .map_err(|error| checkpoint_error(format!("cannot read {path}: {error}")))?;
        self.restore_bytes(source, bytes)
    }

    fn restore(&self, source: &mut SourceKind) -> Result<RestoredCheckpoint, ConnectError> {
        if !self.state_path.exists() {
            return self.restore_bytes(source, None);
        }
        let metadata = std::fs::metadata(&self.state_path).map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "cannot inspect streaming checkpoint {}: {error}",
                self.state_path.display()
            ))
        })?;
        if metadata.len() > MAX_STREAMING_CHECKPOINT_BYTES {
            return Err(ConnectError::UnsupportedPlan(format!(
                "streaming checkpoint {} exceeds the {} byte limit",
                self.state_path.display(),
                MAX_STREAMING_CHECKPOINT_BYTES
            )));
        }
        let bytes = std::fs::read(&self.state_path).map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "cannot read streaming checkpoint {}: {error}",
                self.state_path.display()
            ))
        })?;
        self.restore_bytes(source, Some(bytes))
    }

    fn restore_bytes(
        &self,
        source: &mut SourceKind,
        bytes: Option<Vec<u8>>,
    ) -> Result<RestoredCheckpoint, ConnectError> {
        let Some(bytes) = bytes else {
            return Ok(RestoredCheckpoint {
                batch_id: 0,
                dedup_state: HashMap::new(),
                accumulated_rows: Vec::new(),
                watermark_ms: None,
            });
        };
        let state: serde_json::Value = serde_json::from_slice(&bytes).map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "streaming checkpoint {} is invalid JSON: {error}",
                self.state_path.display()
            ))
        })?;
        let version = state.get("version").and_then(serde_json::Value::as_u64);
        if version != Some(STREAMING_CHECKPOINT_VERSION) {
            return Err(ConnectError::UnsupportedPlan(format!(
                "unsupported streaming checkpoint version {version:?} in {}",
                self.state_path.display()
            )));
        }
        let fingerprint = state
            .get("fingerprint")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        if fingerprint != self.fingerprint {
            return Err(ConnectError::UnsupportedPlan(format!(
                "streaming checkpoint {} belongs to a different source, plan, or sink; use a new checkpointLocation",
                self.state_path.display()
            )));
        }
        restore_source_offset(
            source,
            state
                .get("source")
                .ok_or_else(|| checkpoint_error("checkpoint has no source offset"))?,
        )?;
        let dedup_state = state
            .get("dedup_state")
            .and_then(serde_json::Value::as_object)
            .map(|map| {
                map.iter()
                    .filter_map(|(key, value)| value.as_i64().map(|value| (key.clone(), value)))
                    .collect()
            })
            .unwrap_or_default();
        let accumulated_rows = match state
            .get("accumulated_rows_ipc")
            .and_then(serde_json::Value::as_str)
        {
            Some(encoded) if !encoded.is_empty() => {
                let ipc = BASE64.decode(encoded).map_err(|error| {
                    checkpoint_error(format!("invalid accumulated-row encoding: {error}"))
                })?;
                let reader = StreamReader::try_new(Cursor::new(ipc), None)?;
                reader.collect::<Result<Vec<_>, _>>()?
            }
            _ => Vec::new(),
        };
        Ok(RestoredCheckpoint {
            batch_id: state
                .get("batch_id")
                .and_then(serde_json::Value::as_u64)
                .ok_or_else(|| checkpoint_error("checkpoint has no valid batch_id"))?,
            dedup_state,
            accumulated_rows,
            watermark_ms: state
                .get("watermark_ms")
                .and_then(serde_json::Value::as_i64),
        })
    }

    /// Saves to a local or object-storage checkpoint.
    async fn save_to_session(
        &self,
        session: &ConnectSession,
        source: &SourceKind,
        batch_id: u64,
        dedup_state: &HashMap<String, i64>,
        accumulated_rows: &[RecordBatch],
        watermark_ms: Option<i64>,
    ) -> Result<(), ConnectError> {
        let Some(path) = &self.remote_state else {
            return self.save(source, batch_id, dedup_state, accumulated_rows, watermark_ms);
        };
        let bytes = self.state_bytes(source, batch_id, dedup_state, accumulated_rows, watermark_ms)?;
        session
            .sql
            .object_store_put(path, bytes)
            .await
            .map_err(|error| checkpoint_error(format!("cannot write {path}: {error}")))
    }

    fn save(
        &self,
        source: &SourceKind,
        batch_id: u64,
        dedup_state: &HashMap<String, i64>,
        accumulated_rows: &[RecordBatch],
        watermark_ms: Option<i64>,
    ) -> Result<(), ConnectError> {
        let bytes = self.state_bytes(source, batch_id, dedup_state, accumulated_rows, watermark_ms)?;
        self.write_local(&bytes)
    }

    fn state_bytes(
        &self,
        source: &SourceKind,
        batch_id: u64,
        dedup_state: &HashMap<String, i64>,
        accumulated_rows: &[RecordBatch],
        watermark_ms: Option<i64>,
    ) -> Result<Vec<u8>, ConnectError> {
        let accumulated_rows_ipc = if accumulated_rows.is_empty() {
            String::new()
        } else {
            BASE64.encode(raw_ipc(&accumulated_rows[0].schema(), accumulated_rows)?)
        };
        let state = serde_json::json!({
            "version": STREAMING_CHECKPOINT_VERSION,
            "fingerprint": self.fingerprint,
            "batch_id": batch_id,
            "source": source_offset(source)?,
            "dedup_state": dedup_state,
            "accumulated_rows_ipc": accumulated_rows_ipc,
            "watermark_ms": watermark_ms,
        });
        let bytes = serde_json::to_vec(&state).map_err(|error| {
            checkpoint_error(format!("cannot serialize streaming checkpoint: {error}"))
        })?;
        if bytes.len() as u64 > MAX_STREAMING_CHECKPOINT_BYTES {
            return Err(checkpoint_error(format!(
                "streaming checkpoint exceeds the {MAX_STREAMING_CHECKPOINT_BYTES} byte limit"
            )));
        }
        Ok(bytes)
    }

    fn write_local(&self, bytes: &[u8]) -> Result<(), ConnectError> {
        let temporary = self.directory.join(format!(
            "._spark_rust_streaming_checkpoint.{}.tmp",
            uuid::Uuid::new_v4()
        ));
        let write_result = (|| -> std::io::Result<()> {
            use std::io::Write as _;
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temporary)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            std::fs::rename(&temporary, &self.state_path)?;
            std::fs::File::open(&self.directory)?.sync_all()?;
            Ok(())
        })();
        if let Err(error) = write_result {
            let _ = std::fs::remove_file(&temporary);
            return Err(ConnectError::UnsupportedPlan(format!(
                "cannot atomically save streaming checkpoint {}: {error}",
                self.state_path.display()
            )));
        }
        Ok(())
    }
}

/// Arrow IPC keeping the exact types and schema metadata (internal state).
fn raw_ipc(schema: &Schema, batches: &[RecordBatch]) -> Result<Vec<u8>, ConnectError> {
    let mut writer = datafusion::arrow::ipc::writer::StreamWriter::try_new(Vec::new(), schema)?;
    for batch in batches {
        writer.write(batch)?;
    }
    writer.finish()?;
    Ok(writer.into_inner()?)
}

fn checkpoint_error(message: impl std::fmt::Display) -> ConnectError {
    ConnectError::UnsupportedPlan(format!("streaming checkpoint error: {message}"))
}

pub(crate) fn local_checkpoint_path(location: &str) -> Result<std::path::PathBuf, ConnectError> {
    let location = location.trim();
    if location.is_empty() {
        return Err(checkpoint_error("checkpointLocation cannot be empty"));
    }
    let path = if let Some(uri_path) = location.strip_prefix("file://") {
        let uri_path = uri_path.strip_prefix("localhost/").unwrap_or(uri_path);
        if !uri_path.starts_with('/') {
            return Err(checkpoint_error(
                "file checkpointLocation must use an absolute local path",
            ));
        }
        std::path::PathBuf::from(uri_path)
    } else {
        if location.contains("://") {
            return Err(checkpoint_error(format!(
                "checkpointLocation scheme is unsupported without Hadoop; use a local path or file:// URI, got {location:?}"
            )));
        }
        std::path::PathBuf::from(location)
    };
    Ok(path)
}

fn source_offset(source: &SourceKind) -> Result<serde_json::Value, ConnectError> {
    Ok(match source {
        SourceKind::Static => serde_json::json!({"kind": "static"}),
        SourceKind::StreamJoin(join) => {
            let mut sides = Vec::new();
            for side in &join.sides {
                let rows_ipc = match &side.rows {
                    Some(rows) => BASE64.encode(encode_batches(&rows.schema(), std::slice::from_ref(rows))?),
                    None => String::new(),
                };
                let agg_ipc = match side.agg_accumulated.first() {
                    Some(first) => BASE64.encode(raw_ipc(&first.schema(), &side.agg_accumulated)?),
                    None => String::new(),
                };
                sides.push(serde_json::json!({
                    "source": source_offset(&side.source)?,
                    "rows_ipc": rows_ipc,
                    "matched": side.matched,
                    "max_event_ms": side.max_event_ms,
                    "dedup_state": side.dedup_state,
                    "agg_ipc": agg_ipc,
                    "side_max_raw_event_ms": side.side_max_raw_event_ms,
                    "side_watermark_ms": side.side_watermark_ms,
                }));
            }
            serde_json::json!({
                "kind": "stream_join",
                "sides": sides,
                "global_ms": join.global_ms,
                "eviction_ms": join.eviction_ms,
                "next_id": join.next_id,
            })
        }
        SourceKind::Union(union) => {
            let mut sides = Vec::new();
            for side in &union.sides {
                sides.push(serde_json::json!({
                    "source": source_offset(&side.source)?,
                    "max_event_ms": side.max_event_ms,
                }));
            }
            serde_json::json!({"kind": "union", "sides": sides, "global_ms": union.global_ms})
        }
        SourceKind::Rate { generated, .. } => {
            serde_json::json!({"kind": "rate", "generated": generated})
        }
        SourceKind::RateMicroBatch { batches, .. } => {
            serde_json::json!({"kind": "rate_micro_batch", "batches": batches})
        }
        SourceKind::Files { seen, .. } => {
            let mut seen: Vec<_> = seen
                .iter()
                .map(|path| path.to_string_lossy().into_owned())
                .collect();
            seen.sort();
            serde_json::json!({"kind": "files", "seen": seen})
        }
        SourceKind::TableSnapshot {
            emitted,
            previous_snapshot,
            ..
        } => {
            let snapshot_ipc = previous_snapshot
                .as_ref()
                .map(|batch| {
                    encode_batches(&batch.schema(), std::slice::from_ref(batch))
                        .map(|ipc| BASE64.encode(ipc))
                })
                .transpose()?;
            serde_json::json!({"kind": "table", "emitted": emitted, "previous_snapshot_ipc": snapshot_ipc})
        }
        SourceKind::Cdc { last_version, .. } => {
            serde_json::json!({"kind": "cdc", "last_version": last_version})
        }
        SourceKind::PythonDataSource {
            current_offset_json,
            pending_commit_offset_json,
            ..
        } => {
            serde_json::json!({
                "kind": "python_data_source",
                "current_offset_json": current_offset_json,
                "pending_commit_offset_json": pending_commit_offset_json,
            })
        }
    })
}

fn restore_source_offset(
    source: &mut SourceKind,
    value: &serde_json::Value,
) -> Result<(), ConnectError> {
    let kind = value
        .get("kind")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    match (source, kind) {
        (SourceKind::StreamJoin(join), "stream_join") => {
            let sides = value
                .get("sides")
                .and_then(serde_json::Value::as_array)
                .filter(|sides| sides.len() == 2)
                .ok_or_else(|| checkpoint_error("invalid stream-stream join offset"))?;
            for (side, state) in join.sides.iter_mut().zip(sides) {
                restore_source_offset(
                    &mut side.source,
                    state
                        .get("source")
                        .ok_or_else(|| checkpoint_error("join side has no source offset"))?,
                )?;
                side.rows = match state.get("rows_ipc").and_then(serde_json::Value::as_str) {
                    Some(encoded) if !encoded.is_empty() => {
                        let ipc = BASE64.decode(encoded).map_err(|error| {
                            checkpoint_error(format!("invalid join state encoding: {error}"))
                        })?;
                        let reader = StreamReader::try_new(Cursor::new(ipc), None)?;
                        let schema = reader.schema();
                        let batches = reader.collect::<Result<Vec<_>, _>>()?;
                        Some(datafusion::arrow::compute::concat_batches(&schema, &batches)?)
                    }
                    _ => None,
                };
                side.matched = state
                    .get("matched")
                    .and_then(serde_json::Value::as_array)
                    .map(|flags| flags.iter().map(|flag| flag.as_bool() == Some(true)).collect())
                    .unwrap_or_default();
                if side.matched.len() != side.len() {
                    return Err(checkpoint_error("join state rows and match flags differ"));
                }
                side.max_event_ms = state.get("max_event_ms").and_then(serde_json::Value::as_i64);
                side.dedup_state = state
                    .get("dedup_state")
                    .and_then(serde_json::Value::as_object)
                    .map(|obj| {
                        obj.iter()
                            .filter_map(|(k, v)| v.as_i64().map(|ts| (k.clone(), ts)))
                            .collect()
                    })
                    .unwrap_or_default();
                side.agg_accumulated = match state.get("agg_ipc").and_then(serde_json::Value::as_str)
                {
                    Some(encoded) if !encoded.is_empty() => {
                        let ipc = BASE64.decode(encoded).map_err(|error| {
                            checkpoint_error(format!("invalid join agg state encoding: {error}"))
                        })?;
                        let reader = StreamReader::try_new(Cursor::new(ipc), None)?;
                        reader.collect::<Result<Vec<_>, _>>()?
                    }
                    _ => Vec::new(),
                };
                side.side_max_raw_event_ms = state
                    .get("side_max_raw_event_ms")
                    .and_then(serde_json::Value::as_i64);
                side.side_watermark_ms = state
                    .get("side_watermark_ms")
                    .and_then(serde_json::Value::as_i64);
            }
            let number = |key: &str| value.get(key).and_then(serde_json::Value::as_i64).unwrap_or(0);
            join.global_ms = number("global_ms");
            join.eviction_ms = number("eviction_ms");
            join.next_id = number("next_id");
        }
        (SourceKind::Union(union), "union") => {
            let sides = value
                .get("sides")
                .and_then(serde_json::Value::as_array)
                .filter(|sides| sides.len() == union.sides.len())
                .ok_or_else(|| checkpoint_error("invalid streaming union offset"))?;
            for (side, state) in union.sides.iter_mut().zip(sides) {
                restore_source_offset(
                    &mut side.source,
                    state
                        .get("source")
                        .ok_or_else(|| checkpoint_error("union side has no source offset"))?,
                )?;
                side.max_event_ms = state.get("max_event_ms").and_then(serde_json::Value::as_i64);
            }
            union.global_ms = value.get("global_ms").and_then(serde_json::Value::as_i64);
        }
        (SourceKind::RateMicroBatch { batches, .. }, "rate_micro_batch") => {
            *batches = value
                .get("batches")
                .and_then(serde_json::Value::as_u64)
                .ok_or_else(|| checkpoint_error("invalid rate-micro-batch offset"))?;
        }
        (SourceKind::Rate { generated, .. }, "rate") => {
            *generated = value
                .get("generated")
                .and_then(serde_json::Value::as_u64)
                .ok_or_else(|| checkpoint_error("invalid rate source offset"))?;
        }
        (SourceKind::Files { seen, .. }, "files") => {
            let paths = value
                .get("seen")
                .and_then(serde_json::Value::as_array)
                .ok_or_else(|| checkpoint_error("invalid file source offset"))?;
            for path in paths {
                let path = path
                    .as_str()
                    .ok_or_else(|| checkpoint_error("invalid path in file source offset"))?;
                seen.insert(std::path::PathBuf::from(path));
            }
        }
        (
            SourceKind::TableSnapshot {
                emitted,
                previous_snapshot,
                ..
            },
            "table",
        ) => {
            *emitted = value
                .get("emitted")
                .and_then(serde_json::Value::as_u64)
                .and_then(|value| usize::try_from(value).ok())
                .ok_or_else(|| checkpoint_error("invalid table source offset"))?;
            *previous_snapshot = match value
                .get("previous_snapshot_ipc")
                .and_then(serde_json::Value::as_str)
            {
                Some(encoded) => {
                    let ipc = BASE64.decode(encoded).map_err(|error| {
                        checkpoint_error(format!("invalid table snapshot encoding: {error}"))
                    })?;
                    let reader = StreamReader::try_new(Cursor::new(ipc), None)?;
                    let schema = reader.schema();
                    let batches = reader.collect::<Result<Vec<_>, _>>()?;
                    let batch = datafusion::arrow::compute::concat_batches(&schema, &batches)?;
                    if batch.num_rows() != *emitted {
                        return Err(checkpoint_error(
                            "table snapshot row count does not match offset",
                        ));
                    }
                    Some(batch)
                }
                None if *emitted == 0 => None,
                None => {
                    return Err(checkpoint_error(
                        "legacy table checkpoint contains only a row count; cannot safely resume without the prior snapshot; use a new checkpointLocation",
                    ));
                }
            };
        }
        (SourceKind::Static, "static") => {}
        (SourceKind::Cdc { last_version, .. }, "cdc") => {
            *last_version = value
                .get("last_version")
                .and_then(serde_json::Value::as_u64);
        }
        (
            SourceKind::PythonDataSource {
                current_offset_json,
                pending_commit_offset_json,
                ..
            },
            "python_data_source",
        ) => {
            *current_offset_json = value
                .get("current_offset_json")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned);
            *pending_commit_offset_json = value
                .get("pending_commit_offset_json")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned);
        }
        _ => {
            return Err(checkpoint_error(format!(
                "checkpoint source kind {kind:?} does not match the current source"
            )));
        }
    }
    Ok(())
}

/// The plan part of a checkpoint fingerprint. Column references by plan id
/// (`df.col`, e.g. in join conditions) get new ids in every session, so they
/// are renumbered in order of appearance; plans without them keep the
/// original encoding (existing checkpoints stay valid).
pub(crate) fn plan_identity(relation: &proto::Relation) -> String {
    let text = format!("{relation:?}");
    const MARKER: &str = "plan_id: Some(";
    if !text.contains(MARKER) {
        return BASE64.encode(relation.encode_to_vec());
    }
    let mut ids = HashMap::new();
    let mut output = String::with_capacity(text.len());
    let mut rest = text.as_str();
    while let Some(at) = rest.find(MARKER) {
        let after = &rest[at + MARKER.len()..];
        let end = after.find(')').unwrap_or(0);
        let next = ids.len();
        let id = *ids.entry(after[..end].to_owned()).or_insert(next);
        output.push_str(&rest[..at + MARKER.len()]);
        output.push_str(&id.to_string());
        rest = &after[end..];
    }
    output.push_str(rest);
    format!("debug-sha256:{}", BASE64.encode(Sha256::digest(output.as_bytes())))
}

fn checkpoint_fingerprint(
    source: &SourceKind,
    input_relation: &proto::Relation,
    sink_format: &str,
    output_mode: &str,
    query_name: &str,
    sink_path: &str,
    table_name: &Option<String>,
    options: &HashMap<String, String>,
    partitioning: &[String],
    clustering: &[String],
    foreach_batch: &Option<(Vec<u8>, String)>,
    foreach_writer: &Option<(Vec<u8>, String)>,
) -> String {
    let sorted_options = |options: &HashMap<String, String>| {
        let mut entries: Vec<_> = options
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        entries.sort_by(|left, right| left.0.cmp(&right.0));
        entries
    };
    let source_identity = match source {
        SourceKind::Static => serde_json::json!({"kind": "static"}),
        SourceKind::StreamJoin(_) => serde_json::json!({"kind": "stream_join"}),
        SourceKind::Union(_) => serde_json::json!({"kind": "union"}),
        SourceKind::Rate {
            rows_per_second, ..
        } => serde_json::json!({"kind": "rate", "rows_per_second": rows_per_second}),
        SourceKind::RateMicroBatch {
            rows_per_batch,
            start_ms,
            advance_ms,
            ..
        } => serde_json::json!({
            "kind": "rate_micro_batch",
            "rows_per_batch": rows_per_batch,
            "start_ms": start_ms,
            "advance_ms": advance_ms,
        }),
        SourceKind::Files {
            format,
            options,
            paths,
            schema,
            ..
        } => {
            let mut paths = paths.clone();
            paths.sort();
            serde_json::json!({
                "kind": "files",
                "format": format,
                "options": sorted_options(options),
                "paths": paths,
                "schema": schema,
            })
        }
        SourceKind::TableSnapshot { relation, .. } => {
            let table_options = match &relation.rel_type {
                Some(proto::relation::RelType::Read(read)) => match &read.read_type {
                    Some(proto::read::ReadType::NamedTable(table)) => {
                        sorted_options(&table.options)
                    }
                    _ => Vec::new(),
                },
                _ => Vec::new(),
            };
            let mut normalized = relation.clone();
            normalize_relation_for_checkpoint(&mut normalized);
            serde_json::json!({
                "kind": "table",
                "relation": BASE64.encode(normalized.encode_to_vec()),
                "options": table_options,
            })
        }
        SourceKind::Cdc {
            identifier,
            options,
            ..
        } => serde_json::json!({
            "kind": "cdc",
            "identifier": identifier,
            "options": sorted_options(options),
        }),
        SourceKind::PythonDataSource {
            ds,
            options,
            explicit_schema,
            ..
        } => serde_json::json!({
            "kind": "python_data_source",
            "name": ds.name,
            "options": sorted_options(options),
            "explicit_schema": explicit_schema,
        }),
    };
    let mut normalized_relation = input_relation.clone();
    normalize_relation_for_checkpoint(&mut normalized_relation);
    let batch_signature = foreach_batch
        .as_ref()
        .map(|(command, python_ver)| (BASE64.encode(Sha256::digest(command)), python_ver));
    let writer_signature = foreach_writer
        .as_ref()
        .map(|(command, python_ver)| (BASE64.encode(Sha256::digest(command)), python_ver));
    let sink_options = sorted_options(options);
    let identity = serde_json::json!({
        "source": source_identity,
        "plan": plan_identity(&normalized_relation),
        "sink_format": sink_format,
        "output_mode": output_mode,
        "query_name": query_name,
        "sink_path": sink_path,
        "table_name": table_name,
        "sink_options": sink_options,
        "partitioning": partitioning,
        "clustering": clustering,
        "foreach_batch": batch_signature,
        "foreach_writer": writer_signature,
    });
    let mut hasher = Sha256::new();
    hasher.update(identity.to_string().as_bytes());
    BASE64.encode(hasher.finalize())
}

fn normalize_relation_for_checkpoint(relation: &mut proto::Relation) {
    relation.common = None;
    match &mut relation.rel_type {
        Some(proto::relation::RelType::Read(read)) => match &mut read.read_type {
            Some(proto::read::ReadType::DataSource(source)) if read.is_streaming => {
                // The source options are included in the sorted source identity above.
                source.options.clear();
            }
            Some(proto::read::ReadType::NamedTable(table)) if read.is_streaming => {
                table.options.clear();
            }
            _ => {}
        },
        Some(proto::relation::RelType::RelationChanges(changes)) if changes.is_streaming => {
            changes.options.clear();
        }
        Some(proto::relation::RelType::Project(plan)) => {
            if let Some(input) = &mut plan.input {
                normalize_relation_for_checkpoint(input);
            }
        }
        Some(proto::relation::RelType::Filter(plan)) => {
            if let Some(input) = &mut plan.input {
                normalize_relation_for_checkpoint(input);
            }
        }
        Some(proto::relation::RelType::Aggregate(plan)) => {
            if let Some(input) = &mut plan.input {
                normalize_relation_for_checkpoint(input);
            }
        }
        Some(proto::relation::RelType::Join(plan)) => {
            if let Some(input) = &mut plan.left {
                normalize_relation_for_checkpoint(input);
            }
            if let Some(input) = &mut plan.right {
                normalize_relation_for_checkpoint(input);
            }
        }
        Some(proto::relation::RelType::Sort(plan)) => {
            if let Some(input) = &mut plan.input {
                normalize_relation_for_checkpoint(input);
            }
        }
        Some(proto::relation::RelType::Limit(plan)) => {
            if let Some(input) = &mut plan.input {
                normalize_relation_for_checkpoint(input);
            }
        }
        Some(proto::relation::RelType::WithWatermark(plan)) => {
            if let Some(input) = &mut plan.input {
                normalize_relation_for_checkpoint(input);
            }
        }
        Some(proto::relation::RelType::Deduplicate(plan)) => {
            if let Some(input) = &mut plan.input {
                normalize_relation_for_checkpoint(input);
            }
        }
        Some(proto::relation::RelType::Hint(plan)) => {
            if let Some(input) = &mut plan.input {
                normalize_relation_for_checkpoint(input);
            }
        }
        Some(proto::relation::RelType::GroupMap(plan)) => {
            if let Some(input) = &mut plan.input {
                normalize_relation_for_checkpoint(input);
            }
        }
        Some(proto::relation::RelType::ApplyInPandasWithState(plan)) => {
            if let Some(input) = &mut plan.input {
                normalize_relation_for_checkpoint(input);
            }
        }
        Some(proto::relation::RelType::SubqueryAlias(plan)) => {
            if let Some(input) = &mut plan.input {
                normalize_relation_for_checkpoint(input);
            }
        }
        _ => {}
    }
}

#[derive(Clone)]
struct WatermarkSpec {
    event_time_col: String,
    delay: Duration,
}

#[derive(Clone)]
struct AppendAggregateSpec {
    event_time_col: String,
    window: Option<WindowSpec>,
    /// Session windows: the other grouping keys over the watermarked input.
    session_keys: Option<proto::Relation>,
}

#[derive(Clone)]
struct WindowSpec {
    kind: WindowKind,
    grouping_index: usize,
}

#[derive(Clone)]
enum WindowKind {
    /// `window(time, duration[, slide[, startTime]])`.
    Time {
        duration_us: i64,
        slide_us: i64,
        offset_us: i64,
    },
    /// `session_window(time, gap)`.
    Session { gap_us: i64 },
}

/// Column holding each pending row's window in append aggregation state.
const STREAM_WINDOW_COLUMN: &str = "__spark_rust_stream_window";

struct DedupSpec {
    columns: Vec<String>,
    all_columns: bool,
    within_watermark: bool,
}

pub(crate) fn contains_streaming(rel: &proto::Relation) -> bool {
    match &rel.rel_type {
        Some(proto::relation::RelType::Read(read)) => read.is_streaming,
        Some(proto::relation::RelType::RelationChanges(changes)) => changes.is_streaming,
        Some(proto::relation::RelType::Project(p)) => {
            p.input.as_ref().is_some_and(|i| contains_streaming(i))
        }
        Some(proto::relation::RelType::Filter(f)) => {
            f.input.as_ref().is_some_and(|i| contains_streaming(i))
        }
        Some(proto::relation::RelType::Aggregate(a)) => {
            a.input.as_ref().is_some_and(|i| contains_streaming(i))
        }
        Some(proto::relation::RelType::Join(j)) => {
            j.left.as_ref().is_some_and(|i| contains_streaming(i))
                || j.right.as_ref().is_some_and(|i| contains_streaming(i))
        }
        Some(proto::relation::RelType::Sort(s)) => {
            s.input.as_ref().is_some_and(|i| contains_streaming(i))
        }
        Some(proto::relation::RelType::Limit(l)) => {
            l.input.as_ref().is_some_and(|i| contains_streaming(i))
        }
        Some(proto::relation::RelType::WithWatermark(w)) => {
            w.input.as_ref().is_some_and(|i| contains_streaming(i))
        }
        Some(proto::relation::RelType::Deduplicate(d)) => {
            d.input.as_ref().is_some_and(|i| contains_streaming(i))
        }
        Some(proto::relation::RelType::Hint(h)) => {
            h.input.as_ref().is_some_and(|i| contains_streaming(i))
        }
        Some(proto::relation::RelType::GroupMap(g)) => {
            g.input.as_ref().is_some_and(|i| contains_streaming(i))
        }
        Some(proto::relation::RelType::ApplyInPandasWithState(g)) => {
            g.input.as_ref().is_some_and(|i| contains_streaming(i))
        }
        Some(proto::relation::RelType::SubqueryAlias(a)) => {
            a.input.as_ref().is_some_and(|i| contains_streaming(i))
        }
        Some(proto::relation::RelType::WithColumns(x)) => {
            x.input.as_ref().is_some_and(|i| contains_streaming(i))
        }
        Some(proto::relation::RelType::WithColumnsRenamed(x)) => {
            x.input.as_ref().is_some_and(|i| contains_streaming(i))
        }
        Some(proto::relation::RelType::Drop(x)) => {
            x.input.as_ref().is_some_and(|i| contains_streaming(i))
        }
        Some(proto::relation::RelType::ToDf(x)) => {
            x.input.as_ref().is_some_and(|i| contains_streaming(i))
        }
        Some(proto::relation::RelType::SetOp(x)) => {
            x.left_input.as_ref().is_some_and(|i| contains_streaming(i))
                || x.right_input.as_ref().is_some_and(|i| contains_streaming(i))
        }
        Some(proto::relation::RelType::Offset(x)) => {
            x.input.as_ref().is_some_and(|i| contains_streaming(i))
        }
        Some(proto::relation::RelType::Sample(x)) => {
            x.input.as_ref().is_some_and(|i| contains_streaming(i))
        }
        _ => false,
    }
}

fn supports_update_aggregate(rel: &proto::Relation) -> bool {
    match &rel.rel_type {
        Some(proto::relation::RelType::Aggregate(plan)) => {
            plan.group_type == proto::aggregate::GroupType::Groupby as i32
                && plan.grouping_sets.is_empty()
                && plan
                    .input
                    .as_deref()
                    .is_some_and(|input| !contains_aggregate(input))
        }
        _ => false,
    }
}

fn contains_aggregate(rel: &proto::Relation) -> bool {
    use proto::relation::RelType;
    match &rel.rel_type {
        Some(RelType::Aggregate(_)) => true,
        Some(RelType::Project(p)) => p.input.as_deref().is_some_and(contains_aggregate),
        Some(RelType::Filter(p)) => p.input.as_deref().is_some_and(contains_aggregate),
        Some(RelType::Sort(p)) => p.input.as_deref().is_some_and(contains_aggregate),
        Some(RelType::Limit(p)) => p.input.as_deref().is_some_and(contains_aggregate),
        Some(RelType::Hint(p)) => p.input.as_deref().is_some_and(contains_aggregate),
        Some(RelType::WithWatermark(p)) => p.input.as_deref().is_some_and(contains_aggregate),
        Some(RelType::Deduplicate(p)) => p.input.as_deref().is_some_and(contains_aggregate),
        Some(RelType::SubqueryAlias(p)) => p.input.as_deref().is_some_and(contains_aggregate),
        Some(RelType::GroupMap(p)) => p.input.as_deref().is_some_and(contains_aggregate),
        Some(RelType::ApplyInPandasWithState(p)) => p.input.as_deref().is_some_and(contains_aggregate),
        Some(RelType::WithColumns(p)) => p.input.as_deref().is_some_and(contains_aggregate),
        Some(RelType::WithColumnsRenamed(p)) => p.input.as_deref().is_some_and(contains_aggregate),
        Some(RelType::Drop(p)) => p.input.as_deref().is_some_and(contains_aggregate),
        Some(RelType::ToDf(p)) => p.input.as_deref().is_some_and(contains_aggregate),
        Some(RelType::Join(p)) => {
            p.left.as_deref().is_some_and(contains_aggregate)
                || p.right.as_deref().is_some_and(contains_aggregate)
        }
        _ => false,
    }
}

// Finalize whole groups: either a raw event-time key or one tumbling window.
// The source and watermark must remain directly below the aggregate so event
// time can be resolved without losing its lineage through transformations.
fn append_aggregate_watermark(
    input: &proto::Relation,
    _sink: &str,
) -> Result<Option<AppendAggregateSpec>, ConnectError> {
    use proto::relation::RelType;
    if !contains_aggregate(input) {
        return Ok(None);
    }
    let unsupported = || {
        ConnectError::UnsupportedPlan(concat!(
        "streaming append aggregation requires a direct groupBy of the raw watermarked ",
        "event-time column or one time/session window over it, over a streaming read ",
        "with the memory sink; other aggregate plans are unsupported",
    ).into())
    };
    let Some(RelType::Aggregate(aggregate)) = innermost_aggregate(input).and_then(|r| r.rel_type.as_ref())
    else {
        return Err(unsupported());
    };
    // Watermarked event-time columns: the aggregate's watermarked streaming
    // read, or either side of a stream-stream join below it.
    let (event_times, delay) = match aggregate.input.as_deref() {
        Some(proto::Relation {
            rel_type: Some(RelType::WithWatermark(watermark)),
            ..
        }) if matches!(watermark.input.as_ref().and_then(|input| input.rel_type.as_ref()),
            Some(RelType::Read(read)) if read.is_streaming) =>
        {
            (vec![watermark.event_time.clone()], Some(watermark.delay_threshold.clone()))
        }
        // A streaming union's sides: its output rows carry their event times.
        Some(input @ proto::Relation {
            rel_type: Some(RelType::SetOp(_)),
            ..
        }) if stream_union_below(input).is_some_and(|union| std::ptr::eq(union, input)) => {
            fn watermarks(rel: &proto::Relation, out: &mut Vec<String>) {
                if let Some(RelType::WithWatermark(watermark)) = &rel.rel_type {
                    out.push(watermark.event_time.clone());
                }
                for child in relation_children(rel) {
                    watermarks(child, out);
                }
            }
            let mut times = Vec::new();
            watermarks(input, &mut times);
            (times, None)
        }
        Some(input) => {
            let join = stream_join_below(input).ok_or_else(unsupported)?;
            let plan = JoinPlan::new(join);
            let times = [plan.left_watermark, plan.right_watermark]
                .into_iter()
                .flatten()
                .map(|watermark| watermark.event_time_col)
                .collect::<Vec<_>>();
            (times, None)
        }
        None => return Err(unsupported()),
    };
    let mut event_time = None::<String>;
    let mut has_event_key = false;
    let mut window = None;
    for (index, key) in aggregate.grouping_expressions.iter().enumerate() {
        let expression = match &key.expr_type {
            Some(proto::expression::ExprType::Alias(alias)) if alias.name.len() == 1 => {
                alias.expr.as_deref().ok_or_else(unsupported)?
            }
            _ => key,
        };
        match &expression.expr_type {
            Some(proto::expression::ExprType::UnresolvedAttribute(attribute)) => {
                if event_times.contains(&attribute.unparsed_identifier) {
                    has_event_key = true;
                    event_time = Some(attribute.unparsed_identifier.clone());
                }
            }
            Some(proto::expression::ExprType::UnresolvedFunction(function))
                if (function.function_name.eq_ignore_ascii_case("window")
                    && (2..=4).contains(&function.arguments.len())
                    || function.function_name.eq_ignore_ascii_case("session_window")
                        && function.arguments.len() == 2)
                    && !function.is_user_defined_function
                    && !function.is_distinct
                    && window.is_none() =>
            {
                if let Some(proto::expression::ExprType::UnresolvedAttribute(attribute)) =
                    &function.arguments[0].expr_type
                {
                    if event_times.contains(&attribute.unparsed_identifier) {
                        event_time = Some(attribute.unparsed_identifier.clone());
                    }
                }
                if !matches!(&function.arguments[0].expr_type,
                    Some(proto::expression::ExprType::UnresolvedAttribute(attribute))
                    if event_times.contains(&attribute.unparsed_identifier))
                {
                    return Err(unsupported());
                }
                let kind = if function.function_name.eq_ignore_ascii_case("session_window") {
                    WindowKind::Session {
                        gap_us: tumbling_duration_us(&function.arguments[1])?,
                    }
                } else {
                    let duration_us = tumbling_duration_us(&function.arguments[1])?;
                    let slide_us = match function.arguments.get(2) {
                        Some(slide) => tumbling_duration_us(slide)?,
                        None => duration_us,
                    };
                    let offset_us = match function.arguments.get(3) {
                        Some(offset) => signed_duration_us(offset)?,
                        None => 0,
                    };
                    if slide_us > duration_us || offset_us.abs() >= slide_us {
                        return Err(ConnectError::UnsupportedPlan(
                            "window slide must not exceed its duration and |startTime| must be less than the slide".into(),
                        ));
                    }
                    WindowKind::Time {
                        duration_us,
                        slide_us,
                        offset_us,
                    }
                };
                window = Some(WindowSpec {
                    kind,
                    grouping_index: index,
                });
            }
            _ => return Err(unsupported()),
        }
    }
    if aggregate.group_type != proto::aggregate::GroupType::Groupby as i32
        || (!has_event_key && window.is_none())
        || (has_event_key && window.is_some())
        || !aggregate.grouping_sets.is_empty()
    {
        return Err(unsupported());
    }
    let event_time = event_time.ok_or_else(unsupported)?;
    if let Some(delay) = &delay {
        parse_spark_duration(delay)?;
    }
    let session_keys = match &window {
        Some(WindowSpec {
            kind: WindowKind::Session { .. },
            grouping_index,
        }) => Some(proto::Relation {
            common: None,
            rel_type: Some(RelType::Project(Box::new(proto::Project {
                input: aggregate.input.clone(),
                expressions: aggregate
                    .grouping_expressions
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| index != grouping_index)
                    .map(|(_, key)| key.clone())
                    .collect(),
            }))),
        }),
        _ => None,
    };
    // Chained aggregation: each outer aggregate must group by the inner
    // event-time key (window or raw column), which carries the watermark.
    let key = match &window {
        Some(spec) => match &aggregate.grouping_expressions[spec.grouping_index].expr_type {
            Some(proto::expression::ExprType::Alias(alias)) => alias.name.first().cloned(),
            _ => None,
        }
        .unwrap_or_else(|| match spec.kind {
            WindowKind::Time { .. } => "window".into(),
            WindowKind::Session { .. } => "session_window".into(),
        }),
        None => event_time.clone(),
    };
    fn outer_aggregates<'a>(rel: &'a proto::Relation, inner: &proto::Relation, out: &mut Vec<&'a proto::Aggregate>) {
        if std::ptr::eq(rel, inner) {
            return;
        }
        if let Some(RelType::Aggregate(aggregate)) = &rel.rel_type {
            out.push(aggregate);
        }
        for child in relation_children(rel) {
            outer_aggregates(child, inner, out);
        }
    }
    let mut outer = Vec::new();
    if let Some(inner) = innermost_aggregate(input) {
        outer_aggregates(input, inner, &mut outer);
    }
    let groups_by_key = |expression: &proto::Expression| {
        let expression = match &expression.expr_type {
            Some(proto::expression::ExprType::Alias(alias)) => alias.expr.as_deref().unwrap_or(expression),
            _ => expression,
        };
        matches!(&expression.expr_type,
            Some(proto::expression::ExprType::UnresolvedAttribute(attribute))
            if attribute.unparsed_identifier.trim_matches('`').eq_ignore_ascii_case(&key))
    };
    if outer
        .iter()
        .any(|aggregate| !aggregate.grouping_expressions.iter().any(groups_by_key))
    {
        return Err(ConnectError::UnsupportedPlan(
            "[STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION] Invalid streaming output mode: append. This output mode is not supported for streaming aggregations without watermark on streaming DataFrames/DataSets. SQLSTATE: 42KDE".into(),
        ));
    }
    Ok(Some(AppendAggregateSpec {
        event_time_col: event_time,
        window,
        session_keys,
    }))
}

/// A `"<n> <unit>"` duration that may be zero or negative (window startTime).
fn signed_duration_us(expression: &proto::Expression) -> Result<i64, ConnectError> {
    if let Some(proto::expression::ExprType::Literal(proto::expression::Literal {
        literal_type: Some(proto::expression::literal::LiteralType::String(text)),
        ..
    })) = &expression.expr_type
    {
        let trimmed = text.trim();
        if let Some(rest) = trimmed.strip_prefix('-') {
            let positive = proto::Expression {
                common: None,
                expr_type: Some(proto::expression::ExprType::Literal(proto::expression::Literal {
                    literal_type: Some(proto::expression::literal::LiteralType::String(
                        rest.trim().to_owned(),
                    )),
                    ..Default::default()
                })),
            };
            return tumbling_duration_us(&positive).map(|value| -value);
        }
        if trimmed.split_whitespace().next() == Some("0") {
            return Ok(0);
        }
    }
    tumbling_duration_us(expression)
}

fn window_struct_type(timezone: &Option<Arc<str>>) -> datafusion::arrow::datatypes::Fields {
    let timestamp_type = DataType::Timestamp(TimeUnit::Microsecond, timezone.clone());
    datafusion::arrow::datatypes::Fields::from(vec![
        Field::new("start", timestamp_type.clone(), false),
        Field::new("end", timestamp_type, false),
    ])
}

/// `batch` rows at `indices` plus the window column built from `windows`.
fn with_window_column(
    batch: &RecordBatch,
    indices: Vec<u64>,
    windows: Vec<(i64, i64)>,
    timezone: &Option<Arc<str>>,
) -> Result<RecordBatch, ConnectError> {
    let fields = window_struct_type(timezone);
    let (starts, ends): (Vec<i64>, Vec<i64>) = windows.into_iter().unzip();
    let structs = datafusion::arrow::array::StructArray::new(
        fields.clone(),
        vec![
            Arc::new(TimestampMicrosecondArray::from(starts).with_timezone_opt(timezone.clone()))
                as ArrayRef,
            Arc::new(TimestampMicrosecondArray::from(ends).with_timezone_opt(timezone.clone()))
                as ArrayRef,
        ],
        None,
    );
    let indices = datafusion::arrow::array::UInt64Array::from(indices);
    let schema = batch.schema();
    let mut columns = Vec::with_capacity(batch.num_columns() + 1);
    let mut output_fields = Vec::with_capacity(batch.num_columns() + 1);
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        if field.name() == STREAM_WINDOW_COLUMN {
            continue;
        }
        output_fields.push(Arc::clone(field));
        columns.push(
            datafusion::arrow::compute::take(column, &indices, None)
                .map_err(ConnectError::Arrow)?,
        );
    }
    output_fields.push(Arc::new(Field::new(
        STREAM_WINDOW_COLUMN,
        DataType::Struct(fields),
        false,
    )));
    columns.push(Arc::new(structs));
    RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(output_fields, schema.metadata().clone())),
        columns,
    )
    .map_err(ConnectError::Arrow)
}

fn event_column(
    batch: &RecordBatch,
    event_column: &str,
) -> Result<(usize, Option<Arc<str>>), ConnectError> {
    let index = batch
        .schema()
        .index_of(event_column)
        .map_err(ConnectError::Arrow)?;
    match batch.column(index).data_type() {
        DataType::Timestamp(_, timezone) => Ok((index, timezone.clone())),
        _ => Err(ConnectError::UnsupportedPlan(
            "append aggregate event-time column must have timestamp type".into(),
        )),
    }
}

/// Spark's TimeWindowing: one row per window containing the event (rows
/// with a null event time form no window).
fn explode_time_windows(
    batches: Vec<RecordBatch>,
    event: &str,
    duration_us: i64,
    slide_us: i64,
    offset_us: i64,
) -> Result<Vec<RecordBatch>, ConnectError> {
    let count = (duration_us + slide_us - 1) / slide_us;
    let mut output = Vec::new();
    for batch in batches {
        if batch.schema().index_of(STREAM_WINDOW_COLUMN).is_ok() {
            output.push(batch);
            continue;
        }
        let (index, timezone) = event_column(&batch, event)?;
        let mut indices = Vec::new();
        let mut windows = Vec::new();
        for row in 0..batch.num_rows() {
            let Some(time) = timestamp_ns(batch.column(index), row)? else {
                continue;
            };
            let time = i64::try_from(time.div_euclid(1_000)).map_err(|_| {
                ConnectError::UnsupportedPlan("window timestamp overflow".into())
            })?;
            let last_start = time - (time - offset_us).rem_euclid(slide_us);
            for i in 0..count {
                let start = last_start - i * slide_us;
                let end = start + duration_us;
                if start <= time && time < end {
                    indices.push(row as u64);
                    windows.push((start, end));
                }
            }
        }
        if !indices.is_empty() {
            output.push(with_window_column(&batch, indices, windows, &timezone)?);
        }
    }
    Ok(output)
}

/// Splits rows into (finalized, open) by the time their group closes: the
/// window end for windowed rows, `time + gap` for a session's single event,
/// else the event time. Rows without a time stay open.
fn split_by_close_time(
    batches: Vec<RecordBatch>,
    event: &str,
    watermark_ms: Option<i64>,
    gap_us: i64,
) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>), ConnectError> {
    let mut ready = Vec::new();
    let mut pending = Vec::new();
    for batch in batches {
        let window = batch.schema().index_of(STREAM_WINDOW_COLUMN).ok();
        let mut ready_indices = Vec::new();
        let mut pending_indices = Vec::new();
        let ends = match window {
            Some(window) => {
                let structs = batch
                    .column(window)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::StructArray>()
                    .ok_or_else(|| ConnectError::UnsupportedPlan("invalid window state".into()))?;
                Some(Arc::clone(structs.column(1)))
            }
            None => None,
        };
        // Windowed aggregation state has no event-time column.
        let index = match ends {
            Some(_) => None,
            None => Some(event_column(&batch, event)?.0),
        };
        for row in 0..batch.num_rows() {
            let close_ns = match (&ends, index) {
                (Some(ends), _) => timestamp_ns(ends, row)?,
                (None, Some(index)) => timestamp_ns(batch.column(index), row)?
                    .map(|time| time + i128::from(gap_us) * 1_000),
                (None, None) => None,
            };
            if close_ns
                .zip(watermark_ms)
                .is_some_and(|(time, watermark)| time <= i128::from(watermark) * 1_000_000)
            {
                ready_indices.push(row as u64);
            } else {
                pending_indices.push(row as u64);
            }
        }
        for (indices, output) in [(ready_indices, &mut ready), (pending_indices, &mut pending)] {
            if indices.is_empty() {
                continue;
            }
            let indices = datafusion::arrow::array::UInt64Array::from(indices);
            let columns = batch
                .columns()
                .iter()
                .map(|column| {
                    datafusion::arrow::compute::take(column, &indices, None)
                        .map_err(ConnectError::Arrow)
                })
                .collect::<Result<Vec<_>, _>>()?;
            output
                .push(RecordBatch::try_new(batch.schema(), columns).map_err(ConnectError::Arrow)?);
        }
    }
    Ok((ready, pending))
}

/// Session windows over the pending rows: per key, events merge while an
/// event starts no later than the session end (`max time + gap`). Rows of
/// sessions ending at or before the watermark are returned with their
/// session; the rest stay pending.
async fn split_sessions(
    session: &ConnectSession,
    keys: &proto::Relation,
    batches: Vec<RecordBatch>,
    event: &str,
    gap_us: i64,
    watermark_ms: Option<i64>,
) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>), ConnectError> {
    let Some(first) = batches.first() else {
        return Ok((Vec::new(), Vec::new()));
    };
    let Some(watermark_ms) = watermark_ms else {
        return Ok((Vec::new(), batches));
    };
    let Some(proto::relation::RelType::Project(project)) = &keys.rel_type else {
        return Err(ConnectError::UnsupportedPlan("invalid session keys".into()));
    };
    if project.expressions.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "Global aggregation with session window in streaming query is not supported.".into(),
        ));
    }
    let batch = datafusion::arrow::compute::concat_batches(&first.schema(), &batches)
        .map_err(ConnectError::Arrow)?;
    let key_batches = execute_remainder(session, keys, vec![batch.clone()]).await?;
    let key_batch = match key_batches.first() {
        Some(first) => datafusion::arrow::compute::concat_batches(&first.schema(), &key_batches)
            .map_err(ConnectError::Arrow)?,
        None => return Ok((Vec::new(), vec![batch])),
    };
    if key_batch.num_rows() != batch.num_rows() {
        return Err(ConnectError::UnsupportedPlan(
            "session window keys changed the row count".into(),
        ));
    }
    let (index, timezone) = event_column(&batch, event)?;
    let mut groups: HashMap<Vec<ScalarValue>, Vec<(i64, usize)>> = HashMap::new();
    for row in 0..batch.num_rows() {
        let Some(time) = timestamp_ns(batch.column(index), row)? else {
            continue;
        };
        let time = i64::try_from(time.div_euclid(1_000))
            .map_err(|_| ConnectError::UnsupportedPlan("session timestamp overflow".into()))?;
        let key = key_batch
            .columns()
            .iter()
            .map(|column| {
                ScalarValue::try_from_array(column, row)
                    .map(super::canonicalize_set_operation_value)
                    .map_err(ConnectError::Sql)
            })
            .collect::<Result<Vec<_>, _>>()?;
        groups.entry(key).or_default().push((time, row));
    }
    let watermark_us = i128::from(watermark_ms) * 1_000;
    let mut ready_rows = Vec::new();
    let mut ready_windows = Vec::new();
    let mut is_ready = vec![false; batch.num_rows()];
    for (_, mut events) in groups {
        events.sort_unstable();
        let mut start = 0;
        while start < events.len() {
            let mut end = events[start].0 + gap_us;
            let mut next = start + 1;
            while next < events.len() && events[next].0 <= end {
                end = end.max(events[next].0 + gap_us);
                next += 1;
            }
            if i128::from(end) <= watermark_us {
                for &(_, row) in &events[start..next] {
                    is_ready[row] = true;
                    ready_rows.push(row as u64);
                    ready_windows.push((events[start].0, end));
                }
            }
            start = next;
        }
    }
    let ready = if ready_rows.is_empty() {
        Vec::new()
    } else {
        vec![with_window_column(&batch, ready_rows, ready_windows, &timezone)?]
    };
    // Rows with a null event time form no session and are dropped.
    let pending_rows = (0..batch.num_rows())
        .filter(|&row| !is_ready[row] && batch.column(index).is_valid(row))
        .map(|row| row as u64)
        .collect::<Vec<_>>();
    let pending = if pending_rows.is_empty() {
        Vec::new()
    } else {
        let indices = datafusion::arrow::array::UInt64Array::from(pending_rows);
        let columns = batch
            .columns()
            .iter()
            .map(|column| {
                datafusion::arrow::compute::take(column, &indices, None)
                    .map_err(ConnectError::Arrow)
            })
            .collect::<Result<Vec<_>, _>>()?;
        vec![RecordBatch::try_new(batch.schema(), columns).map_err(ConnectError::Arrow)?]
    };
    Ok((ready, pending))
}

impl AppendAggregateSpec {
    /// Adds each new row's windows (time windows) before lateness filtering.
    fn prepare(&self, batches: Vec<RecordBatch>) -> Result<Vec<RecordBatch>, ConnectError> {
        match &self.window {
            Some(WindowSpec {
                kind:
                    WindowKind::Time {
                        duration_us,
                        slide_us,
                        offset_us,
                    },
                ..
            }) => explode_time_windows(
                batches,
                &self.event_time_col,
                *duration_us,
                *slide_us,
                *offset_us,
            ),
            _ => Ok(batches),
        }
    }

    fn gap_us(&self) -> i64 {
        match &self.window {
            Some(WindowSpec {
                kind: WindowKind::Session { gap_us },
                ..
            }) => *gap_us,
            _ => 0,
        }
    }

    /// Drops rows whose group was already finalized by `watermark_ms`.
    fn drop_late(
        &self,
        batches: Vec<RecordBatch>,
        watermark_ms: Option<i64>,
    ) -> Result<Vec<RecordBatch>, ConnectError> {
        let batches = self.prepare(batches)?;
        Ok(split_by_close_time(batches, &self.event_time_col, watermark_ms, self.gap_us())?.1)
    }

    /// (rows of groups finalized by `watermark_ms`, rows still open).
    async fn finalize(
        &self,
        session: &ConnectSession,
        batches: Vec<RecordBatch>,
        watermark_ms: Option<i64>,
    ) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>), ConnectError> {
        match &self.session_keys {
            Some(keys) => {
                split_sessions(
                    session,
                    keys,
                    batches,
                    &self.event_time_col,
                    self.gap_us(),
                    watermark_ms,
                )
                .await
            }
            None => {
                let batches = self.prepare(batches)?;
                split_by_close_time(batches, &self.event_time_col, watermark_ms, 0)
            }
        }
    }
}

/// Schema metadata of partial aggregation state: the aggregate's output
/// schema, so a restored state can be finished without new input.
const PARTIAL_OUTPUT_SCHEMA_KEY: &str = "spark_rust.partial_aggregate_output";

enum FinalAggregate {
    /// The partial column at this index, cast to the output type.
    Column(usize),
    /// `sum / count` of two partial columns.
    Average(usize, usize),
}

/// Incremental aggregation state: per-group partials of decomposable
/// aggregates (count/sum/min/max/avg) replace the retained input rows.
/// Other aggregates and session windows keep the input rows.
struct PartialAggregate {
    aggregate: proto::Relation,
    partial: proto::Relation,
    merges: Vec<&'static str>,
    finals: Vec<FinalAggregate>,
    groups: usize,
    /// Nullable partial columns, with the output schema as metadata.
    state_schema: Option<SchemaRef>,
    output: Option<SchemaRef>,
    disabled: bool,
    /// Groups the last trigger updated, and the state rows after merging.
    last_updated: usize,
    last_merged: usize,
}

fn unaliased(expression: &proto::Expression) -> &proto::Expression {
    match &expression.expr_type {
        Some(proto::expression::ExprType::Alias(alias)) => {
            alias.expr.as_deref().map_or(expression, unaliased)
        }
        _ => expression,
    }
}

fn aliased(expression: proto::Expression, name: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Alias(Box::new(
            proto::expression::Alias {
                expr: Some(Box::new(expression)),
                name: vec![name.into()],
                metadata: None,
            },
        ))),
    }
}

fn function_call(name: &str, arguments: Vec<proto::Expression>) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.into(),
                arguments,
                ..Default::default()
            },
        )),
    }
}

impl PartialAggregate {
    fn new(aggregate_rel: &proto::Relation, spec: Option<&AppendAggregateSpec>) -> Option<Self> {
        use proto::expression::ExprType;
        let mut partial = aggregate_rel.clone();
        let Some(proto::relation::RelType::Aggregate(aggregate)) = &mut partial.rel_type else {
            return None;
        };
        if aggregate.group_type != proto::aggregate::GroupType::Groupby as i32
            || !aggregate.grouping_sets.is_empty()
            || aggregate.pivot.is_some()
            || spec.is_some_and(|spec| {
                spec.session_keys.is_some()
                    || matches!(
                        spec.window,
                        Some(WindowSpec { kind: WindowKind::Session { .. }, .. })
                    )
            })
        {
            return None;
        }
        // Watermarked state keeps each group's window (or raw event time)
        // under the column `split_by_close_time` reads.
        let mut event_key = false;
        for (index, key) in aggregate.grouping_expressions.iter_mut().enumerate() {
            let name = match spec {
                Some(AppendAggregateSpec { window: Some(window), .. })
                    if window.grouping_index == index =>
                {
                    STREAM_WINDOW_COLUMN.to_owned()
                }
                Some(spec)
                    if spec.window.is_none()
                        && matches!(&unaliased(key).expr_type,
                            Some(ExprType::UnresolvedAttribute(a))
                                if a.unparsed_identifier == spec.event_time_col
                                    || a.unparsed_identifier.ends_with(&format!(".{}", spec.event_time_col))) =>
                {
                    event_key = true;
                    spec.event_time_col.clone()
                }
                _ => format!("__spark_rust_partial_g{index}"),
            };
            *key = aliased(unaliased(key).clone(), &name);
        }
        if spec.is_some_and(|spec| spec.window.is_none()) && !event_key {
            return None;
        }
        let mut partials = Vec::new();
        let mut merges = Vec::new();
        let mut finals = Vec::new();
        let mut push = |expression, merge| {
            let index = partials.len();
            partials.push(aliased(expression, &format!("__spark_rust_partial_p{index}")));
            merges.push(merge);
            index
        };
        for expression in &aggregate.aggregate_expressions {
            let expression = unaliased(expression);
            let Some(ExprType::UnresolvedFunction(function)) = &expression.expr_type else {
                return None;
            };
            if function.is_distinct
                || function.is_user_defined_function
                || function.arguments.len() != 1
            {
                return None;
            }
            match function.function_name.to_ascii_lowercase().as_str() {
                "count" | "sum" => finals.push(FinalAggregate::Column(push(expression.clone(), "sum"))),
                "min" => finals.push(FinalAggregate::Column(push(expression.clone(), "min"))),
                "max" => finals.push(FinalAggregate::Column(push(expression.clone(), "max"))),
                "avg" | "mean" => {
                    let argument = function.arguments[0].clone();
                    let as_double = proto::Expression {
                        common: None,
                        expr_type: Some(ExprType::Cast(Box::new(proto::expression::Cast {
                            expr: Some(Box::new(argument.clone())),
                            cast_to_type: Some(proto::expression::cast::CastToType::TypeStr(
                                "double".into(),
                            )),
                            ..Default::default()
                        }))),
                    };
                    let sum = push(function_call("sum", vec![as_double]), "sum");
                    let count = push(function_call("count", vec![argument]), "sum");
                    finals.push(FinalAggregate::Average(sum, count));
                }
                _ => return None,
            }
        }
        let groups = aggregate.grouping_expressions.len();
        aggregate.aggregate_expressions = partials;
        Some(Self {
            aggregate: aggregate_rel.clone(),
            partial,
            merges,
            finals,
            groups,
            state_schema: None,
            output: None,
            disabled: false,
            last_updated: 0,
            last_merged: 0,
        })
    }

    async fn run(
        session: &ConnectSession,
        relation: &proto::Relation,
        batches: Vec<RecordBatch>,
        spec: Option<&AppendAggregateSpec>,
    ) -> Result<Vec<RecordBatch>, ConnectError> {
        match spec {
            Some(spec) => execute_append_aggregate(session, relation, batches, spec).await,
            None => execute_remainder(session, relation, batches).await,
        }
    }

    /// Casts `batches` to the state schema.
    fn conform(&self, batches: Vec<RecordBatch>) -> Result<Vec<RecordBatch>, ConnectError> {
        let Some(schema) = &self.state_schema else {
            return Ok(Vec::new());
        };
        batches
            .into_iter()
            .filter(|batch| batch.num_rows() > 0)
            .map(|batch| {
                let columns = schema
                    .fields()
                    .iter()
                    .zip(batch.columns())
                    .map(|(field, column)| {
                        datafusion::arrow::compute::cast(column, field.data_type())
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                RecordBatch::try_new(Arc::clone(schema), columns).map_err(ConnectError::Arrow)
            })
            .collect()
    }

    /// The state after adding `rows` (new input rows) to `state`, or `None`
    /// when the input rows must be kept instead (`state` is then input rows).
    async fn absorb(
        &mut self,
        session: &ConnectSession,
        spec: Option<&AppendAggregateSpec>,
        state: &[RecordBatch],
        rows: &[RecordBatch],
    ) -> Result<Option<Vec<RecordBatch>>, ConnectError> {
        if self.disabled {
            return Ok(None);
        }
        self.last_updated = 0;
        self.last_merged = state.iter().map(RecordBatch::num_rows).sum();
        if self.state_schema.is_none() {
            if let Some(encoded) = state
                .first()
                .and_then(|batch| batch.schema().metadata().get(PARTIAL_OUTPUT_SCHEMA_KEY).cloned())
            {
                let ipc = BASE64.decode(encoded).map_err(|error| {
                    checkpoint_error(format!("invalid aggregate state schema: {error}"))
                })?;
                self.output = Some(StreamReader::try_new(Cursor::new(ipc), None)?.schema());
                self.state_schema = Some(state[0].schema());
            }
        }
        // Input rows kept before (a raw checkpoint) become partials too.
        let (previous, raw): (Vec<RecordBatch>, Vec<RecordBatch>) = if self.state_schema.is_some() {
            (state.to_vec(), rows.to_vec())
        } else {
            (Vec::new(), state.iter().chain(rows).cloned().collect())
        };
        let raw: Vec<RecordBatch> = raw.into_iter().filter(|batch| batch.num_rows() > 0).collect();
        if raw.is_empty() {
            return Ok(self.state_schema.is_some().then_some(previous));
        }
        if self.output.is_none() {
            let output = Self::run(session, &self.aggregate, raw.clone(), spec).await?;
            let output = output
                .first()
                .map(RecordBatch::schema)
                .ok_or_else(|| ConnectError::UnsupportedPlan("aggregate returned no schema".into()))?;
            let averages_are_double = self.finals.iter().enumerate().all(|(index, kind)| {
                !matches!(kind, FinalAggregate::Average(..))
                    || output
                        .fields()
                        .get(self.groups + index)
                        .is_some_and(|field| field.data_type() == &DataType::Float64)
            });
            if output.fields().len() != self.groups + self.finals.len() || !averages_are_double {
                self.disabled = true;
                return Ok(None);
            }
            self.output = Some(output);
        }
        let partials = Self::run(session, &self.partial, raw, spec).await?;
        self.last_updated = partials.iter().map(RecordBatch::num_rows).sum();
        if self.state_schema.is_none() {
            let (Some(first), Some(output)) = (partials.first(), &self.output) else {
                return Ok(None);
            };
            let fields = first
                .schema()
                .fields()
                .iter()
                .map(|field| field.as_ref().clone().with_nullable(true))
                .collect::<Vec<_>>();
            let encoded = BASE64.encode(raw_ipc(output, &[])?);
            self.state_schema = Some(Arc::new(Schema::new_with_metadata(
                fields,
                HashMap::from([(PARTIAL_OUTPUT_SCHEMA_KEY.to_owned(), encoded)]),
            )));
        }
        let all = self.conform(previous.into_iter().chain(partials).collect())?;
        let Some(schema) = all.first().map(RecordBatch::schema) else {
            return Ok(Some(Vec::new()));
        };
        let names = schema.fields().iter().map(|field| field.name().clone()).collect::<Vec<_>>();
        let merge = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Aggregate(Box::new(proto::Aggregate {
                input: Some(Box::new(local_relation(&schema, &all, None)?)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                grouping_expressions: names[..self.groups].iter().map(|name| attribute(name)).collect(),
                aggregate_expressions: self
                    .merges
                    .iter()
                    .zip(&names[self.groups..])
                    .map(|(merge, name)| aliased(function_call(merge, vec![attribute(name)]), name))
                    .collect(),
                ..Default::default()
            }))),
        };
        let merged = session
            .execute_plan_batches(&proto::ExecutePlanRequest {
                plan: Some(proto::Plan {
                    op_type: Some(proto::plan::OpType::Root(merge)),
                }),
                ..Default::default()
            })
            .await?;
        let merged = self.conform(merged)?;
        self.last_merged = merged.iter().map(RecordBatch::num_rows).sum();
        Ok(Some(merged))
    }

    /// The aggregate's output rows for state rows.
    fn finish(&self, state: &[RecordBatch]) -> Result<Vec<RecordBatch>, ConnectError> {
        use datafusion::arrow::compute::cast;
        let Some(output) = &self.output else {
            return Ok(Vec::new());
        };
        let output = Arc::new(Schema::new(output.fields().clone()));
        state
            .iter()
            .filter(|batch| batch.num_rows() > 0)
            .map(|batch| {
                let mut columns = (0..self.groups)
                    .map(|index| cast(batch.column(index), output.field(index).data_type()))
                    .collect::<Result<Vec<_>, _>>()?;
                for (index, kind) in self.finals.iter().enumerate() {
                    let target = output.field(self.groups + index).data_type();
                    let partial = |at: usize| batch.column(self.groups + at);
                    columns.push(match kind {
                        FinalAggregate::Column(at) => cast(partial(*at), target)?,
                        FinalAggregate::Average(sum, count) => {
                            let average = datafusion::arrow::compute::kernels::numeric::div(
                                &cast(partial(*sum), &DataType::Float64)?,
                                &cast(partial(*count), &DataType::Float64)?,
                            )?;
                            cast(&average, target)?
                        }
                    });
                }
                RecordBatch::try_new(Arc::clone(&output), columns).map_err(ConnectError::Arrow)
            })
            .collect()
    }
}

fn tumbling_duration_us(expression: &proto::Expression) -> Result<i64, ConnectError> {
    let invalid = || {
        ConnectError::UnsupportedPlan(
        "tumbling window duration requires a positive integer string in microseconds, milliseconds, seconds, minutes, hours or days".into(),
    )
    };
    let Some(proto::expression::ExprType::Literal(proto::expression::Literal {
        literal_type: Some(proto::expression::literal::LiteralType::String(text)),
        ..
    })) = &expression.expr_type
    else {
        return Err(invalid());
    };
    let mut parts = text.split_whitespace();
    let number = parts
        .next()
        .and_then(|text| text.parse::<i64>().ok())
        .ok_or_else(invalid)?;
    let unit = parts.next().ok_or_else(invalid)?.to_ascii_lowercase();
    let multiplier = match unit.strip_suffix('s').unwrap_or(&unit) {
        "microsecond" => 1,
        "millisecond" => 1_000,
        "second" => 1_000_000,
        "minute" => 60_000_000,
        "hour" => 3_600_000_000,
        "day" => 86_400_000_000,
        _ => return Err(invalid()),
    };
    if parts.next().is_some() || number <= 0 {
        return Err(invalid());
    }
    number.checked_mul(multiplier).ok_or_else(invalid)
}

fn timestamp_ns(column: &ArrayRef, row: usize) -> Result<Option<i128>, ConnectError> {
    Ok(
        match ScalarValue::try_from_array(column, row).map_err(ConnectError::Sql)? {
            ScalarValue::TimestampSecond(Some(value), _) => Some(i128::from(value) * 1_000_000_000),
            ScalarValue::TimestampMillisecond(Some(value), _) => {
                Some(i128::from(value) * 1_000_000)
            }
            ScalarValue::TimestampMicrosecond(Some(value), _) => Some(i128::from(value) * 1_000),
            ScalarValue::TimestampNanosecond(Some(value), _) => Some(i128::from(value)),
            _ => None,
        },
    )
}

/// Spark's `UnsupportedOperationChecker` errors (no error class).
/// The first operator (children first) Spark's continuous processing
/// refuses, by its Catalyst name: only projections and filters over the
/// rate source run continuously.
fn continuous_unsupported_node(rel: &proto::Relation) -> Option<&'static str> {
    use proto::relation::RelType as R;
    if let Some(node) = relation_children(rel).into_iter().find_map(continuous_unsupported_node) {
        return Some(node);
    }
    match &rel.rel_type {
        Some(R::Read(read)) if read.is_streaming => match &read.read_type {
            Some(proto::read::ReadType::DataSource(source))
                if matches!(source.format.as_deref().map(str::to_ascii_lowercase).as_deref(), Some("rate" | "rate-micro-batch" | "socket" | "kafka")) =>
            {
                None
            }
            _ => Some("StreamingRelation"),
        },
        Some(R::Read(_)) => Some("LogicalRelation"),
        Some(R::Aggregate(_)) => Some("Aggregate"),
        Some(R::Deduplicate(_)) => Some("Deduplicate"),
        Some(R::Sort(_)) => Some("Sort"),
        Some(R::Limit(_)) => Some("LocalLimit"),
        Some(R::Offset(_)) => Some("Offset"),
        Some(R::Join(_)) => Some("Join"),
        Some(R::SetOp(_)) => Some("Union"),
        Some(R::Sample(_)) => Some("Sample"),
        Some(R::Range(_)) => Some("Range"),
        Some(R::LocalRelation(_)) => Some("LocalRelation"),
        Some(R::Repartition(_)) => Some("Repartition"),
        Some(R::RepartitionByExpression(_)) => Some("RepartitionByExpression"),
        Some(R::MapPartitions(_)) => Some("MapInPandas"),
        Some(R::GroupMap(_)) => Some("FlatMapGroupsInPandas"),
        Some(R::ApplyInPandasWithState(_)) => Some("FlatMapGroupsInPandasWithState"),
        Some(R::WithWatermark(_)) => Some("EventTimeWatermark"),
        _ => None,
    }
}

/// The format of the first streaming read under `rel`.
fn first_streaming_format(rel: &proto::Relation) -> Option<String> {
    if let Some(proto::relation::RelType::Read(read)) = &rel.rel_type {
        if read.is_streaming {
            return match &read.read_type {
                Some(proto::read::ReadType::DataSource(source)) => source.format.as_deref().map(str::to_ascii_lowercase),
                _ => None,
            };
        }
    }
    relation_children(rel).into_iter().find_map(first_streaming_format)
}

/// An AnalysisException with `message` as is.
fn unsupported_streaming_plain(message: &str) -> ConnectError {
    ConnectError::UnsupportedPlan(format!("{}{message}", super::UNCLASSIFIED_ANALYSIS_ERROR))
}

fn unsupported_streaming(message: &str) -> ConnectError {
    ConnectError::UnsupportedPlan(format!("{}{message};", super::UNCLASSIFIED_ANALYSIS_ERROR))
}

/// Whether `rel` runs `applyInPandasWithState` (per-group state with timeouts).
fn contains_group_state(rel: &proto::Relation) -> bool {
    let here = match &rel.rel_type {
        Some(proto::relation::RelType::ApplyInPandasWithState(_)) => true,
        Some(proto::relation::RelType::GroupMap(map)) => map.transform_with_state_info.is_some(),
        _ => false,
    };
    here || relation_children(rel).into_iter().any(contains_group_state)
}

pub(crate) fn relation_children(rel: &proto::Relation) -> Vec<&proto::Relation> {
    use proto::relation::RelType as R;
    let children = match &rel.rel_type {
        Some(R::Join(x)) => vec![&x.left, &x.right],
        Some(R::SetOp(x)) => vec![&x.left_input, &x.right_input],
        Some(R::Aggregate(x)) => vec![&x.input],
        Some(R::Sort(x)) => vec![&x.input],
        Some(R::Limit(x)) => vec![&x.input],
        Some(R::Offset(x)) => vec![&x.input],
        Some(R::Tail(x)) => vec![&x.input],
        Some(R::Sample(x)) => vec![&x.input],
        Some(R::WithWatermark(x)) => vec![&x.input],
        Some(R::Deduplicate(x)) => vec![&x.input],
        Some(R::GroupMap(x)) => vec![&x.input],
        Some(R::ApplyInPandasWithState(x)) => vec![&x.input],
        _ => return stateless_input(rel).into_iter().collect(),
    };
    children.into_iter().filter_map(|child| child.as_deref()).collect()
}

fn has_distinct_function(expression: &proto::Expression) -> bool {
    use proto::expression::ExprType;
    match &expression.expr_type {
        Some(ExprType::UnresolvedFunction(function)) => {
            function.is_distinct || function.arguments.iter().any(has_distinct_function)
        }
        Some(ExprType::Alias(alias)) => alias.expr.as_deref().is_some_and(has_distinct_function),
        Some(ExprType::Cast(cast)) => cast.expr.as_deref().is_some_and(has_distinct_function),
        _ => false,
    }
}

/// Operators Spark rejects in a streaming query, bottom-up as Spark checks.
/// Spark's `rate-micro-batch` option checks (IllegalArgumentException).
fn check_rate_micro_batch_options(rel: &proto::Relation) -> Result<(), ConnectError> {
    let Some(proto::relation::RelType::Read(proto::Read {
        is_streaming: true,
        read_type: Some(proto::read::ReadType::DataSource(source)),
        ..
    })) = &rel.rel_type
    else {
        return Ok(());
    };
    if !source.format.as_deref().is_some_and(|f| f.eq_ignore_ascii_case("rate-micro-batch")) {
        return Ok(());
    }
    for (name, default, positive) in [
        ("rowsPerBatch", "0", true),
        ("startTimestamp", "0", false),
        ("advanceMillisPerBatch", "1000", false),
    ] {
        let raw = source
            .options
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map_or(default, |(_, value)| value.as_str());
        let value: i64 = raw.trim().parse().map_err(|_| {
            ConnectError::UnsupportedPlan(format!("For input string: \"{raw}\""))
        })?;
        if (positive && value <= 0) || value < 0 {
            let rule = if positive { "positive" } else { "non-negative" };
            return Err(ConnectError::UnsupportedPlan(format!(
                "Invalid value '{raw}'. The option '{name}' must be {rule}"
            )));
        }
    }
    Ok(())
}

/// Plan id of the stream-static union an `exceptAll` rewrite builds.
const EXCEPT_ALL_UNION: i64 = -0x5ea7_e7ce_a11;

fn check_streaming_operators(rel: &proto::Relation, output_mode: &str) -> Result<(), ConnectError> {
    use proto::relation::RelType as R;
    for child in relation_children(rel) {
        check_streaming_operators(child, output_mode)?;
    }
    check_rate_micro_batch_options(rel)?;
    if !contains_streaming(rel) {
        return Ok(());
    }
    let complete = output_mode.eq_ignore_ascii_case("complete");
    let update = output_mode.eq_ignore_ascii_case("update");
    let streaming = |side: &Option<Box<proto::Relation>>| side.as_deref().is_some_and(contains_streaming);
    match &rel.rel_type {
        Some(R::Sort(sort)) if !(complete && sort.input.as_deref().is_some_and(contains_aggregate)) => {
            Err(unsupported_streaming(
                "Sorting is not supported on streaming DataFrames/Datasets, unless it is on aggregated DataFrame/Dataset in Complete output mode",
            ))
        }
        Some(R::Limit(_)) if update => Err(unsupported_streaming(
            "Limits are not supported on streaming DataFrames/Datasets in Update output mode",
        )),
        Some(R::Aggregate(aggregate)) => {
            if aggregate.aggregate_expressions.iter().any(has_distinct_function) {
                return Err(unsupported_streaming(
                    "Distinct aggregations are not supported on streaming DataFrames/Datasets. Consider using approx_count_distinct() instead.",
                ));
            }
            if !output_mode.eq_ignore_ascii_case("append")
                && aggregate.input.as_deref().is_some_and(contains_aggregate)
            {
                return Err(unsupported_streaming(
                    "Detected pattern of possible 'correctness' issue due to global watermark. The query contains stateful operation which can emit rows older than the current watermark plus allowed late record delay, which are \"late rows\" in downstream stateful operations and these rows can be discarded. Please refer the programming guide doc for more details. If you understand the possible risk of correctness issue and still need to run the query, you can disable this check by setting the config `spark.sql.streaming.statefulOperator.checkCorrectness.enabled` to false.",
                ));
            }
            Ok(())
        }
        Some(R::Join(join)) => {
            use proto::join::JoinType;
            let (left, right) = (streaming(&join.left), streaming(&join.right));
            let message = match (JoinType::try_from(join.join_type), left, right) {
                (Ok(JoinType::RightOuter), true, false) => "RightOuter join with a streaming DataFrame/Dataset on the left and a static DataFrame/DataSet on the right not supported",
                (Ok(JoinType::FullOuter), true, false) => "FullOuter joins with streaming DataFrames/Datasets on the left and a static DataFrame/Dataset on the right is not supported",
                (Ok(JoinType::FullOuter), false, true) => "FullOuter joins with streaming DataFrames/Datasets on the right and a static DataFrame/Dataset on the left is not supported",
                (Ok(JoinType::LeftOuter), false, true) => "LeftOuter join with a streaming DataFrame/Dataset on the right and a static DataFrame/Dataset on the left is not supported",
                (Ok(JoinType::LeftSemi), false, true) => "LeftSemi join with a streaming DataFrame/Dataset on the right and a static DataFrame/Dataset on the left is not supported",
                (Ok(JoinType::LeftAnti), false, true) => "LeftAnti joins with a streaming DataFrame/Dataset on the right are not supported",
                _ => return Ok(()),
            };
            Err(unsupported_streaming(message))
        }
        Some(R::SetOp(set)) => {
            use proto::set_operation::SetOpType;
            let (left, right) = (streaming(&set.left_input), streaming(&set.right_input));
            match SetOpType::try_from(set.set_op_type) {
                Ok(SetOpType::Intersect) => Err(unsupported_streaming(
                    "Intersect of streaming DataFrames/Datasets is not supported",
                )),
                Ok(SetOpType::Except) if right => Err(unsupported_streaming(
                    "Except on a streaming DataFrame/Dataset on the right is not supported",
                )),
                Ok(SetOpType::Union)
                    if left != right
                        && rel.common.as_ref().and_then(|common| common.plan_id) != Some(EXCEPT_ALL_UNION) =>
                {
                    Err(unsupported_streaming(
                    "Union between streaming and batch DataFrames/Datasets is not supported",
                    ))
                }
                _ => Ok(()),
            }
        }
        _ => Ok(()),
    }
}

/// File sinks append only (`FileStreamSink`).
const STREAMING_FILE_SINKS: [&str; 7] = ["parquet", "orc", "json", "csv", "text", "avro", "xml"];

/// Sinks Spark runs with a temporary checkpoint when none is given.
const TEMPORARY_CHECKPOINT_SINKS: [&str; 5] = ["memory", "console", "noop", "foreach", "foreachBatch"];

/// Update mode works with any non-file sink (file sinks fail earlier).
fn validate_update_mode(input: &proto::Relation) -> Result<(), ConnectError> {
    if let Ok(Some(AppendAggregateSpec {
        window:
            Some(WindowSpec {
                kind: WindowKind::Session { .. },
                ..
            }),
        ..
    })) = append_aggregate_watermark(input, "memory")
    {
        return Err(ConnectError::UnsupportedPlan(
            "[STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION] Invalid streaming output mode: update. This output mode is not supported for session window streaming aggregations on streaming DataFrames/DataSets. SQLSTATE: 42KDE".into(),
        ));
    }
    if innermost_aggregate(input).is_some_and(supports_update_aggregate) || !contains_aggregate(input) {
        Ok(())
    } else {
        Err(ConnectError::UnsupportedPlan(
            "streaming update mode currently requires a direct GROUPBY aggregate (no nested aggregates)".into(),
        ))
    }
}

fn update_rows(
    batches: Vec<RecordBatch>,
    touched: &[RecordBatch],
    group_columns: usize,
) -> Result<Vec<RecordBatch>, ConnectError> {
    let key = |batch: &RecordBatch, row| {
        (0..group_columns)
            .map(|column| {
                ScalarValue::try_from_array(batch.column(column), row)
                    .map(super::canonicalize_set_operation_value)
                    .map_err(ConnectError::Sql)
            })
            .collect::<Result<Vec<_>, _>>()
    };
    let mut touched_groups = HashSet::new();
    for batch in touched {
        for row in 0..batch.num_rows() {
            touched_groups.insert(key(batch, row)?);
        }
    }
    let mut output = Vec::new();
    for batch in batches {
        let mut indices = Vec::new();
        for row in 0..batch.num_rows() {
            if touched_groups.contains(&key(&batch, row)?) {
                indices.push(row as u64);
            }
        }
        if !indices.is_empty() {
            let indices = datafusion::arrow::array::UInt64Array::from(indices);
            let columns = batch
                .columns()
                .iter()
                .map(|column| {
                    datafusion::arrow::compute::take(column, &indices, None)
                        .map_err(ConnectError::Arrow)
                })
                .collect::<Result<Vec<_>, _>>()?;
            output
                .push(RecordBatch::try_new(batch.schema(), columns).map_err(ConnectError::Arrow)?);
        }
    }
    Ok(output)
}

fn parse_spark_duration(text: &str) -> Result<Duration, ConnectError> {
    let trimmed = text.trim();
    // ISO-8601 subset produced by Java Duration.toString: PT#H#M#S(.f)
    if let Some(rest) = trimmed
        .strip_prefix("PT")
        .or_else(|| trimmed.strip_prefix("P"))
    {
        let mut total = Duration::ZERO;
        let mut current = String::new();
        let mut in_time = trimmed.starts_with("PT");
        for ch in rest.chars() {
            match ch {
                'T' => {
                    in_time = true;
                }
                'H' if in_time => {
                    total += Duration::from_secs(current.parse::<u64>().unwrap_or(0) * 3600);
                    current.clear();
                }
                'M' if in_time => {
                    total += Duration::from_secs(current.parse::<u64>().unwrap_or(0) * 60);
                    current.clear();
                }
                'S' if in_time => {
                    if current.contains('.') {
                        let secs: f64 = current.parse().unwrap_or(0.0);
                        total += Duration::from_secs_f64(secs);
                    } else {
                        total += Duration::from_secs(current.parse::<u64>().unwrap_or(0));
                    }
                    current.clear();
                }
                'D' if !in_time => {
                    total += Duration::from_secs(current.parse::<u64>().unwrap_or(0) * 86400);
                    current.clear();
                }
                _ => current.push(ch),
            }
        }
        return Ok(total);
    }
    let mut parts = trimmed.split_whitespace();
    let value: f64 = parts
        .next()
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| ConnectError::UnsupportedPlan(format!("invalid duration {text:?}")))?;
    let unit = parts.next().unwrap_or("seconds").to_ascii_lowercase();
    let factor = match unit.as_str() {
        "microseconds" | "microsecond" | "micros" => Duration::from_micros(1),
        "milliseconds" | "millisecond" | "millis" => Duration::from_millis(1),
        "seconds" | "second" | "secs" | "sec" | "s" => Duration::from_secs(1),
        "minutes" | "minute" | "mins" | "min" => Duration::from_secs(60),
        "hours" | "hour" => Duration::from_secs(3600),
        "days" | "day" => Duration::from_secs(86400),
        other => {
            return Err(ConnectError::UnsupportedPlan(format!(
                "unsupported duration unit {other:?} in {text:?}"
            )));
        }
    };
    Ok(factor.mul_f64(value.max(0.0)))
}

#[allow(dead_code)]
fn detect_source(rel: &proto::Relation) -> Option<SourceKind> {
    detect_source_with_session(None, rel)
}

fn detect_source_with_session(
    session: Option<&ConnectSession>,
    rel: &proto::Relation,
) -> Option<SourceKind> {
    match &rel.rel_type {
        Some(proto::relation::RelType::Read(read)) if read.is_streaming => match &read.read_type {
            Some(proto::read::ReadType::DataSource(source)) => {
                let format = source
                    .format
                    .as_deref()
                    .unwrap_or("parquet")
                    .to_ascii_lowercase();
                if let Some(py_ds) = session
                    .and_then(|s| s.lookup_python_data_source(&format).ok())
                    .flatten()
                {
                    let mut opts = source.options.clone();
                    if source.paths.len() == 1
                        && !opts.keys().any(|k| k.eq_ignore_ascii_case("path"))
                    {
                        opts.insert("path".to_owned(), source.paths[0].clone());
                    }
                    return Some(SourceKind::PythonDataSource {
                        ds: py_ds,
                        options: opts,
                        explicit_schema: source
                            .schema
                            .clone()
                            .filter(|s| !s.trim().is_empty()),
                        current_offset_json: None,
                        pending_commit_offset_json: None,
                    });
                }
                if format == "rate" {
                    let rows_per_second = source
                        .options
                        .iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case("rowsPerSecond"))
                        .and_then(|(_, v)| v.parse::<f64>().ok())
                        .unwrap_or(1.0);
                    Some(SourceKind::Rate {
                        rows_per_second,
                        start: std::time::Instant::now(),
                        generated: 0,
                    })
                } else if format == "rate-micro-batch" {
                    let option = |name: &str| {
                        source
                            .options
                            .iter()
                            .find(|(key, _)| key.eq_ignore_ascii_case(name))
                            .and_then(|(_, value)| value.trim().parse::<i64>().ok())
                    };
                    Some(SourceKind::RateMicroBatch {
                        rows_per_batch: option("rowsPerBatch").unwrap_or(0).max(0) as u64,
                        start_ms: option("startTimestamp").unwrap_or(0),
                        advance_ms: option("advanceMillisPerBatch").unwrap_or(1000),
                        batches: 0,
                    })
                } else if format == "memory" {
                    None
                } else {
                    Some(SourceKind::Files {
                        format,
                        options: source.options.clone(),
                        paths: source.paths.clone(),
                        schema: source.schema.clone(),
                        seen: HashSet::new(),
                        to_clean: Vec::new(),
                        tag_files: false,
                    })
                }
            }
            Some(proto::read::ReadType::NamedTable(_)) => Some(SourceKind::TableSnapshot {
                relation: rel.clone(),
                emitted: 0,
                previous_snapshot: None,
            }),
            _ => None,
        },
        Some(proto::relation::RelType::RelationChanges(changes)) if changes.is_streaming => {
            Some(SourceKind::Cdc {
                identifier: changes.unparsed_identifier.clone(),
                options: changes.options.clone(),
                root: None,
                last_version: None,
            })
        }
        Some(proto::relation::RelType::Project(p)) => {
            p.input.as_ref().and_then(|i| detect_source_with_session(session, i))
        }
        Some(proto::relation::RelType::Filter(f)) => {
            f.input.as_ref().and_then(|i| detect_source_with_session(session, i))
        }
        Some(proto::relation::RelType::Aggregate(a)) => {
            a.input.as_ref().and_then(|i| detect_source_with_session(session, i))
        }
        Some(proto::relation::RelType::Join(j)) => j
            .left
            .as_ref()
            .and_then(|i| detect_source_with_session(session, i))
            .or_else(|| j.right.as_ref().and_then(|i| detect_source_with_session(session, i))),
        Some(proto::relation::RelType::Sort(s)) => s.input.as_ref().and_then(|i| detect_source_with_session(session, i)),
        Some(proto::relation::RelType::Limit(l)) => l.input.as_ref().and_then(|i| detect_source_with_session(session, i)),
        Some(proto::relation::RelType::WithWatermark(w)) => {
            w.input.as_ref().and_then(|i| detect_source_with_session(session, i))
        }
        Some(proto::relation::RelType::Deduplicate(d)) => {
            d.input.as_ref().and_then(|i| detect_source_with_session(session, i))
        }
        Some(proto::relation::RelType::Hint(h)) => h.input.as_ref().and_then(|i| detect_source_with_session(session, i)),
        Some(proto::relation::RelType::GroupMap(g)) => {
            g.input.as_ref().and_then(|i| detect_source_with_session(session, i))
        }
        Some(proto::relation::RelType::ApplyInPandasWithState(g)) => {
            g.input.as_ref().and_then(|i| detect_source_with_session(session, i))
        }
        Some(proto::relation::RelType::SubqueryAlias(a)) => {
            a.input.as_ref().and_then(|i| detect_source_with_session(session, i))
        }
        Some(proto::relation::RelType::WithColumns(x)) => {
            x.input.as_ref().and_then(|i| detect_source_with_session(session, i))
        }
        Some(proto::relation::RelType::WithColumnsRenamed(x)) => {
            x.input.as_ref().and_then(|i| detect_source_with_session(session, i))
        }
        Some(proto::relation::RelType::Drop(x)) => x.input.as_ref().and_then(|i| detect_source_with_session(session, i)),
        Some(proto::relation::RelType::ToDf(x)) => x.input.as_ref().and_then(|i| detect_source_with_session(session, i)),
        _ => None,
    }
}

/// True when some Join has a streaming source on both sides.
fn has_stream_stream_join(rel: &proto::Relation) -> bool {
    if let Some(proto::relation::RelType::Join(join)) = &rel.rel_type {
        // ponytail: Debug scan finds a streaming read under any node type.
        let streams = |side: &Option<Box<proto::Relation>>| {
            side.as_deref()
                .is_some_and(|side| format!("{side:?}").contains("is_streaming: true"))
        };
        if streams(&join.left) && streams(&join.right) {
            return true;
        }
    }
    use proto::relation::RelType as R;
    let input = match &rel.rel_type {
        Some(R::Join(j)) => {
            return [&j.left, &j.right]
                .into_iter()
                .any(|side| side.as_deref().is_some_and(has_stream_stream_join));
        }
        Some(R::Project(x)) => &x.input,
        Some(R::Filter(x)) => &x.input,
        Some(R::Aggregate(x)) => &x.input,
        Some(R::Sort(x)) => &x.input,
        Some(R::Limit(x)) => &x.input,
        Some(R::WithWatermark(x)) => &x.input,
        Some(R::Deduplicate(x)) => &x.input,
        Some(R::Hint(x)) => &x.input,
        Some(R::GroupMap(x)) => &x.input,
        Some(R::ApplyInPandasWithState(x)) => &x.input,
        Some(R::SubqueryAlias(x)) => &x.input,
        Some(R::WithColumns(x)) => &x.input,
        Some(R::WithColumnsRenamed(x)) => &x.input,
        Some(R::Drop(x)) => &x.input,
        Some(R::ToDf(x)) => &x.input,
        _ => return false,
    };
    input.as_deref().is_some_and(has_stream_stream_join)
}

fn output_mode_text(start: &proto::WriteStreamOperationStart) -> String {
    if start.output_mode.is_empty() {
        "append".into()
    } else {
        start.output_mode.clone()
    }
}

/// The input of a relation that only reshapes rows (no state).
fn stateless_input_mut(rel: &mut proto::Relation) -> Option<&mut proto::Relation> {
    use proto::relation::RelType as R;
    let input = match &mut rel.rel_type {
        Some(R::Project(x)) => &mut x.input,
        Some(R::Filter(x)) => &mut x.input,
        Some(R::Hint(x)) => &mut x.input,
        Some(R::SubqueryAlias(x)) => &mut x.input,
        Some(R::WithColumns(x)) => &mut x.input,
        Some(R::WithColumnsRenamed(x)) => &mut x.input,
        Some(R::Drop(x)) => &mut x.input,
        Some(R::ToDf(x)) => &mut x.input,
        _ => return None,
    };
    input.as_deref_mut()
}

/// Immutable [`stateless_input_mut`].
fn stateless_input(rel: &proto::Relation) -> Option<&proto::Relation> {
    use proto::relation::RelType as R;
    let input = match &rel.rel_type {
        Some(R::Project(x)) => &x.input,
        Some(R::Filter(x)) => &x.input,
        Some(R::Hint(x)) => &x.input,
        Some(R::SubqueryAlias(x)) => &x.input,
        Some(R::WithColumns(x)) => &x.input,
        Some(R::WithColumnsRenamed(x)) => &x.input,
        Some(R::Drop(x)) => &x.input,
        Some(R::ToDf(x)) => &x.input,
        _ => return None,
    };
    input.as_deref()
}

/// The Aggregate reached from `rel` through stateless operators (a
/// projection or filter over a streaming aggregation).
fn aggregate_below(rel: &proto::Relation) -> Option<&proto::Relation> {
    if matches!(rel.rel_type, Some(proto::relation::RelType::Aggregate(_))) {
        return Some(rel);
    }
    stateless_input(rel).and_then(aggregate_below)
}

/// The streaming aggregate first fed by the source: through stateless
/// operators, sorts, limits, outer aggregates (chained append aggregation)
/// and the streaming side of a stream-static join.
fn innermost_aggregate(rel: &proto::Relation) -> Option<&proto::Relation> {
    use proto::relation::RelType;
    match &rel.rel_type {
        Some(RelType::Aggregate(x)) => match x.input.as_deref() {
            Some(input) if contains_aggregate(input) => innermost_aggregate(input),
            _ => Some(rel),
        },
        Some(RelType::Sort(x)) => x.input.as_deref().and_then(innermost_aggregate),
        Some(RelType::Limit(x)) => x.input.as_deref().and_then(innermost_aggregate),
        Some(RelType::Deduplicate(x)) => x.input.as_deref().and_then(innermost_aggregate),
        Some(RelType::Join(x)) => [&x.left, &x.right]
            .into_iter()
            .filter_map(|side| side.as_deref())
            .find(|side| contains_streaming(side))
            .and_then(innermost_aggregate),
        _ => stateless_input(rel).and_then(innermost_aggregate),
    }
}

fn innermost_aggregate_mut(rel: &mut proto::Relation) -> Option<&mut proto::Relation> {
    use proto::relation::RelType;
    let descend = match &rel.rel_type {
        Some(RelType::Aggregate(x)) => x.input.as_deref().is_some_and(contains_aggregate),
        _ => true,
    };
    if !descend {
        return Some(rel);
    }
    if !matches!(
        rel.rel_type,
        Some(
            RelType::Aggregate(_)
                | RelType::Sort(_)
                | RelType::Limit(_)
                | RelType::Join(_)
                | RelType::Deduplicate(_)
        )
    ) {
        return stateless_input_mut(rel).and_then(innermost_aggregate_mut);
    }
    match &mut rel.rel_type {
        Some(RelType::Aggregate(x)) => x.input.as_deref_mut().and_then(innermost_aggregate_mut),
        Some(RelType::Sort(x)) => x.input.as_deref_mut().and_then(innermost_aggregate_mut),
        Some(RelType::Limit(x)) => x.input.as_deref_mut().and_then(innermost_aggregate_mut),
        Some(RelType::Deduplicate(x)) => x.input.as_deref_mut().and_then(innermost_aggregate_mut),
        Some(RelType::Join(x)) => {
            let left_streams = x.left.as_deref().is_some_and(contains_streaming);
            let side = if left_streams { &mut x.left } else { &mut x.right };
            side.as_deref_mut().and_then(innermost_aggregate_mut)
        }
        _ => None,
    }
}

/// Runs the operators above the query's aggregate over aggregated `rows`.
async fn execute_above_aggregate(
    session: &ConnectSession,
    relation: &proto::Relation,
    rows: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, ConnectError> {
    if innermost_aggregate(relation).is_some_and(|inner| std::ptr::eq(inner, relation)) {
        return Ok(rows);
    }
    let Some(first) = rows.first() else {
        return Ok(Vec::new());
    };
    let local = local_relation(&first.schema(), &rows, None)?;
    let mut rewritten = relation.clone();
    if let Some(aggregate) = innermost_aggregate_mut(&mut rewritten) {
        *aggregate = keep_plan_id(aggregate, local);
    }
    session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(rewritten)),
            }),
            ..Default::default()
        })
        .await
}

/// The stream-stream Join reached from `rel` through stateless operators.
#[allow(dead_code)]
fn stream_join_mut(rel: &mut proto::Relation) -> Option<&mut proto::Join> {
    if matches!(rel.rel_type, Some(proto::relation::RelType::Join(_))) {
        return match &mut rel.rel_type {
            Some(proto::relation::RelType::Join(join)) => Some(join),
            _ => None,
        };
    }
    stateless_input_mut(rel).and_then(stream_join_mut)
}

/// Validates a stream-stream join and returns one source per side.
fn validate_stream_join(input: &proto::Relation, output_mode: &str) -> Result<(), ConnectError> {
    let join = stream_join_below(input).ok_or_else(|| {
        ConnectError::UnsupportedPlan(
            "stream-stream joins are supported below stateless operators and one aggregate only"
                .into(),
        )
    })?;
    use proto::join::JoinType;
    let join_type = JoinType::try_from(join.join_type).unwrap_or(JoinType::Inner);
    let name = match join_type {
        JoinType::LeftOuter => "LeftOuter",
        JoinType::RightOuter => "RightOuter",
        JoinType::FullOuter => "FullOuter",
        JoinType::LeftSemi => "LeftSemi",
        JoinType::LeftAnti => "LeftAnti",
        JoinType::Cross => "Cross",
        _ => "Inner",
    };
    let mode = output_mode.to_ascii_lowercase();
    let inner = matches!(join_type, JoinType::Inner | JoinType::Unspecified);
    if mode == "complete" || (mode == "update" && !inner) {
        let mode_name = if mode == "complete" { "Complete" } else { "Update" };
        let allowed = if inner { "Append and Update output modes" } else { "Append output mode" };
        return Err(ConnectError::UnsupportedPlan(format!(
            "{name} join between two streaming DataFrames/Datasets is not supported in {mode_name} output mode, only in {allowed}"
        )));
    }
    if has_aggregate_above_stream_join(input)
        && mode == "append"
        && !matches!(append_aggregate_watermark(input, "memory"), Ok(Some(_)))
    {
        return Err(ConnectError::UnsupportedPlan(format!(
            "[STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION] Invalid streaming output mode: {mode}. This output mode is not supported for streaming aggregations without watermark on streaming DataFrames/DataSets. SQLSTATE: 42KDE"
        )));
    }
    let plan = JoinPlan::new(join);
    let missing = match join_type {
        JoinType::LeftOuter | JoinType::LeftSemi => plan.left_offset_us.is_none(),
        JoinType::RightOuter => plan.right_offset_us.is_none(),
        JoinType::FullOuter => plan.left_offset_us.is_none() || plan.right_offset_us.is_none(),
        JoinType::LeftAnti | JoinType::Cross => true,
        _ => false,
    };
    if missing {
        return Err(ConnectError::UnsupportedPlan(format!(
            "Stream-stream {name} join between two streaming DataFrame/Datasets is not supported without a watermark in the join keys, or a watermark on the nullable side and an appropriate range condition"
        )));
    }
    // Spark 4.3.0 accepts deduplication (with or without watermark) and
    // watermarked append-mode aggregations on stream-stream join inputs, while
    // rejecting non-watermarked aggregations in append mode.
    for side in [&join.left, &join.right] {
        if let Some(side) = side.as_deref() {
            if contains_aggregate(side)
                && !matches!(append_aggregate_watermark(side, "memory"), Ok(Some(_)))
            {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "[STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION] Invalid streaming output mode: {mode}. This output mode is not supported for streaming aggregations without watermark on streaming DataFrames/DataSets. SQLSTATE: 42KDE"
                )));
            }
        }
    }
    Ok(())
}

/// The stream-stream Join below `rel`'s stateless operators and aggregate.
/// A union of streaming inputs reached from `rel` (both sides streaming).
fn stream_union_below(rel: &proto::Relation) -> Option<&proto::Relation> {
    if let Some(proto::relation::RelType::SetOp(set)) = &rel.rel_type {
        if set.set_op_type == proto::set_operation::SetOpType::Union as i32 {
            return contains_streaming(rel).then_some(rel);
        }
    }
    relation_children(rel).into_iter().find_map(stream_union_below)
}

/// Latest event time (ms) of `column` in `batches`.
fn max_event_ms(batches: &[RecordBatch], column: &str) -> Result<Option<i64>, ConnectError> {
    let mut max = None;
    for batch in batches {
        let Ok(index) = batch.schema().index_of(column) else {
            continue;
        };
        for row in 0..batch.num_rows() {
            if let Some(ns) = timestamp_ns(batch.column(index), row)? {
                let ms = i64::try_from(ns.div_euclid(1_000_000)).unwrap_or(i64::MAX);
                max = Some(max.map_or(ms, |current: i64| current.max(ms)));
            }
        }
    }
    Ok(max)
}

type SourceFuture<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<T, ConnectError>> + Send + 'a>>;

/// Union of streaming inputs: each side reads its own source; a trigger
/// runs each side over its new rows and unions the outputs. The watermark
/// is the minimum of the sides' watermarks (Spark's default policy).
struct UnionSource {
    set: proto::Relation,
    sides: Vec<UnionSide>,
    global_ms: Option<i64>,
}

struct UnionSide {
    relation: proto::Relation,
    source: SourceKind,
    schema: SchemaRef,
    watermark: Option<WatermarkSpec>,
    max_event_ms: Option<i64>,
}

impl UnionSource {
    fn new<'a>(session: &'a ConnectSession, set: &'a proto::Relation) -> SourceFuture<'a, Self> {
        Box::pin(async move {
            let Some(proto::relation::RelType::SetOp(op)) = &set.rel_type else {
                return Err(ConnectError::UnsupportedPlan("streaming union not found".into()));
            };
            let mut sides = Vec::new();
            for side in [&op.left_input, &op.right_input] {
                let relation = side.as_deref().cloned().ok_or_else(|| {
                    ConnectError::UnsupportedPlan("streaming union side is missing".into())
                })?;
                let source = match stream_union_below(&relation) {
                    Some(inner) => SourceKind::Union(Box::new(UnionSource::new(session, inner).await?)),
                    None if !contains_streaming(&relation) => SourceKind::Static,
                    None if has_stream_stream_join(&relation) => {
                        return Err(ConnectError::UnsupportedPlan(
                            "stream-stream joins under a streaming union are not supported".into(),
                        ));
                    }
                    None => detect_source_with_session(Some(session), &relation).ok_or_else(|| {
                        ConnectError::UnsupportedPlan(
                            "streaming union side has no supported source".into(),
                        )
                    })?,
                };
                let schema = session
                    .analyze_plan_schema(&proto::Plan {
                        op_type: Some(proto::plan::OpType::Root(relation.clone())),
                    })
                    .await?;
                let watermark = extract_plan_specs(&relation).0;
                sides.push(UnionSide {
                    relation,
                    source,
                    schema,
                    watermark,
                    max_event_ms: None,
                });
            }
            Ok(Self {
                set: set.clone(),
                sides,
                global_ms: None,
            })
        })
    }

    fn step<'a>(
        &'a mut self,
        session: &'a ConnectSession,
    ) -> SourceFuture<'a, (Vec<RecordBatch>, bool)> {
        Box::pin(async move {
            let mut exhausted = true;
            let mut inputs = Vec::new();
            for side in &mut self.sides {
                if matches!(side.source, SourceKind::Static) {
                    inputs.push(Vec::new());
                    continue;
                }
                let (rows, done) = collect_trigger(session, &mut side.source).await?;
                exhausted &= done;
                if let Some(spec) = &side.watermark {
                    if let Some(ms) = max_event_ms(&rows, &spec.event_time_col)? {
                        side.max_event_ms = Some(side.max_event_ms.map_or(ms, |max| max.max(ms)));
                    }
                }
                let rows: Vec<RecordBatch> =
                    rows.into_iter().filter(|batch| batch.num_rows() > 0).collect();
                let output = if rows.is_empty() {
                    Vec::new()
                } else {
                    execute_remainder(session, &side.relation, rows).await?
                };
                let output: Vec<RecordBatch> =
                    output.into_iter().filter(|batch| batch.num_rows() > 0).collect();
                inputs.push(output);
            }
            let watermarks = self.sides.iter().filter_map(|side| {
                Some(side.max_event_ms? - side.watermark.as_ref()?.delay.as_millis() as i64)
            });
            if let Some(minimum) = watermarks.min().filter(|minimum| *minimum > 0) {
                self.global_ms = Some(self.global_ms.map_or(minimum, |ms| ms.max(minimum)));
            }
            if inputs.iter().all(Vec::is_empty) {
                return Ok((Vec::new(), exhausted));
            }
            // A batch side joins every micro-batch that has streaming rows.
            for (side, input) in self.sides.iter().zip(inputs.iter_mut()) {
                if matches!(side.source, SourceKind::Static) {
                    *input = session
                        .execute_plan_batches(&proto::ExecutePlanRequest {
                            plan: Some(proto::Plan {
                                op_type: Some(proto::plan::OpType::Root(side.relation.clone())),
                            }),
                            ..Default::default()
                        })
                        .await?
                        .into_iter()
                        .filter(|batch| batch.num_rows() > 0)
                        .collect();
                }
            }
            let mut set = self.set.clone();
            let Some(proto::relation::RelType::SetOp(op)) = &mut set.rel_type else {
                return Err(ConnectError::UnsupportedPlan("streaming union not found".into()));
            };
            let mut locals = Vec::new();
            for (side, rows) in self.sides.iter().zip(&inputs) {
                let rows = if rows.is_empty() {
                    vec![RecordBatch::new_empty(Arc::clone(&side.schema))]
                } else {
                    rows.clone()
                };
                let local = local_relation(&rows[0].schema(), &rows, None)?;
                locals.push(Box::new(keep_plan_id(&side.relation, local)));
            }
            op.right_input = locals.pop();
            op.left_input = locals.pop();
            let rows = session
                .execute_plan_batches(&proto::ExecutePlanRequest {
                    plan: Some(proto::Plan {
                        op_type: Some(proto::plan::OpType::Root(set)),
                    }),
                    ..Default::default()
                })
                .await?;
            Ok((rows, exhausted))
        })
    }

    fn watermark_ms(&self) -> Option<i64> {
        self.global_ms
    }
}

fn stream_join_below(rel: &proto::Relation) -> Option<&proto::Join> {
    fn find(rel: &proto::Relation) -> Option<&proto::Join> {
        match &rel.rel_type {
            Some(proto::relation::RelType::Join(join)) => Some(join),
            _ => stateless_input(rel).and_then(find),
        }
    }
    let below = aggregate_below(rel)
        .and_then(|aggregate| match &aggregate.rel_type {
            Some(proto::relation::RelType::Aggregate(aggregate)) => aggregate.input.as_deref(),
            _ => None,
        })
        .unwrap_or(rel);
    find(below)
}

/// Event-time handling of a stream-stream join: each side's watermark and
/// how far behind the global watermark its state rows can be evicted.
struct JoinPlan {
    left_watermark: Option<WatermarkSpec>,
    right_watermark: Option<WatermarkSpec>,
    /// Left state rows with `time <= watermark + offset` can match no future
    /// right row (from the join condition's bounds on `left - right`).
    left_offset_us: Option<i64>,
    right_offset_us: Option<i64>,
}

#[derive(Clone, Copy, PartialEq)]
enum JoinSideName {
    Left,
    Right,
}

impl JoinPlan {
    fn new(join: &proto::Join) -> Self {
        let left_watermark = join.left.as_deref().and_then(|side| extract_plan_specs(side).0);
        let right_watermark = join.right.as_deref().and_then(|side| extract_plan_specs(side).0);
        let mut plan = JoinPlan {
            left_watermark,
            right_watermark,
            left_offset_us: None,
            right_offset_us: None,
        };
        let (Some(left_time), Some(right_time)) = (
            plan.left_watermark.as_ref().map(|w| w.event_time_col.clone()),
            plan.right_watermark.as_ref().map(|w| w.event_time_col.clone()),
        ) else {
            return plan;
        };
        let left_ids = relation_plan_ids(join.left.as_deref());
        let right_ids = relation_plan_ids(join.right.as_deref());
        // Bounds on `left_time - right_time` implied by the condition.
        let mut lower: Option<i64> = None;
        let mut upper: Option<i64> = None;
        let mut bound = |op: &str, constant: i64| {
            if matches!(op, ">=" | ">" | "=" | "==") {
                lower = Some(lower.map_or(constant, |c: i64| c.max(constant)));
            }
            if matches!(op, "<=" | "<" | "=" | "==") {
                upper = Some(upper.map_or(constant, |c: i64| c.min(constant)));
            }
        };
        if join.using_columns.contains(&left_time) && left_time == right_time {
            bound("==", 0);
        }
        let side_of = |name: &str, plan_id: Option<i64>| -> Option<JoinSideName> {
            let last = name.rsplit('.').next().unwrap_or(name);
            let left = last == left_time
                && plan_id.is_none_or(|id| left_ids.contains(&id) || !right_ids.contains(&id));
            let right = last == right_time
                && plan_id.is_none_or(|id| right_ids.contains(&id) || !left_ids.contains(&id));
            match (left, right) {
                (true, false) => Some(JoinSideName::Left),
                (false, true) => Some(JoinSideName::Right),
                (true, true) => match plan_id {
                    Some(id) if left_ids.contains(&id) => Some(JoinSideName::Left),
                    Some(id) if right_ids.contains(&id) => Some(JoinSideName::Right),
                    _ => None,
                },
                _ => None,
            }
        };
        let mut comparisons = Vec::new();
        if let Some(condition) = &join.join_condition {
            collect_time_comparisons(condition, &side_of, &mut comparisons);
        }
        for (a, op, b) in comparisons {
            // a.time + a.offset  op  b.time + b.offset
            let (op, constant) = match (a.0, b.0) {
                (JoinSideName::Left, JoinSideName::Right) => (op, b.1 - a.1),
                (JoinSideName::Right, JoinSideName::Left) => (flip_comparison(op), a.1 - b.1),
                _ => continue,
            };
            bound(op, constant);
        }
        plan.left_offset_us = lower;
        plan.right_offset_us = upper.map(|upper| -upper);
        plan
    }

    fn evicts(&self) -> bool {
        self.left_offset_us.is_some() || self.right_offset_us.is_some()
    }
}

fn flip_comparison(op: &str) -> &str {
    match op {
        ">" => "<",
        ">=" => "<=",
        "<" => ">",
        "<=" => ">=",
        other => other,
    }
}

/// Plan ids under a relation (ponytail: read from the Debug form, which
/// covers every relation type; a typed walk would need one arm per type).
fn relation_plan_ids(relation: Option<&proto::Relation>) -> HashSet<i64> {
    let text = format!("{relation:?}");
    text.match_indices("plan_id: Some(")
        .filter_map(|(at, pattern)| {
            let rest = &text[at + pattern.len()..];
            rest[..rest.find(')')?].parse().ok()
        })
        .collect()
}

/// `"<n> <unit>"` pairs (optionally after `interval` and in quotes) in µs.
fn interval_text_us(text: &str) -> Option<i64> {
    let text = text.trim();
    let text = text
        .strip_prefix("interval")
        .or_else(|| text.strip_prefix("INTERVAL"))
        .unwrap_or(text)
        .trim()
        .trim_matches(|c| c == '\'' || c == '"');
    let parts = text.split_whitespace().collect::<Vec<_>>();
    if parts.is_empty() || parts.len() % 2 != 0 {
        return None;
    }
    let mut total = 0_i64;
    for pair in parts.chunks(2) {
        let number = pair[0].parse::<i64>().ok()?;
        let unit = pair[1].to_ascii_lowercase();
        let multiplier = match unit.strip_suffix('s').unwrap_or(&unit) {
            "microsecond" => 1,
            "millisecond" => 1_000,
            "second" => 1_000_000,
            "minute" => 60_000_000,
            "hour" => 3_600_000_000,
            "day" => 86_400_000_000,
            _ => return None,
        };
        total = total.checked_add(number.checked_mul(multiplier)?)?;
    }
    Some(total)
}

type TimeTerm = (JoinSideName, i64);

fn time_term(
    expression: &proto::Expression,
    side_of: &dyn Fn(&str, Option<i64>) -> Option<JoinSideName>,
) -> Option<TimeTerm> {
    use proto::expression::ExprType;
    match &expression.expr_type {
        Some(ExprType::UnresolvedAttribute(attribute)) => {
            side_of(&attribute.unparsed_identifier, attribute.plan_id).map(|side| (side, 0))
        }
        Some(ExprType::UnresolvedFunction(function))
            if matches!(function.function_name.as_str(), "+" | "-")
                && function.arguments.len() == 2 =>
        {
            let (side, offset) = time_term(&function.arguments[0], side_of)?;
            let interval = interval_us(&function.arguments[1])?;
            let sign = if function.function_name == "-" { -1 } else { 1 };
            Some((side, offset + sign * interval))
        }
        Some(ExprType::ExpressionString(text)) => time_term_text(&text.expression, side_of),
        _ => None,
    }
}

fn interval_us(expression: &proto::Expression) -> Option<i64> {
    use proto::expression::{ExprType, literal::LiteralType};
    match &expression.expr_type {
        Some(ExprType::ExpressionString(text)) => interval_text_us(&text.expression),
        Some(ExprType::Literal(literal)) => match &literal.literal_type {
            Some(LiteralType::DayTimeInterval(micros)) => Some(*micros),
            Some(LiteralType::CalendarInterval(interval)) if interval.months == 0 => Some(
                i64::from(interval.days) * 86_400_000_000 + interval.microseconds,
            ),
            _ => None,
        },
        _ => None,
    }
}

/// `name [(+|-) interval ...]` in SQL text.
fn time_term_text(
    text: &str,
    side_of: &dyn Fn(&str, Option<i64>) -> Option<JoinSideName>,
) -> Option<TimeTerm> {
    let text = text.trim().trim_matches(|c| c == '(' || c == ')').trim();
    let split = text.find(['+', '-']);
    let (name, rest) = match split {
        Some(at) => (text[..at].trim(), Some((&text[at..at + 1], text[at + 1..].trim()))),
        None => (text, None),
    };
    let side = side_of(name.trim_matches('`'), None)?;
    let offset = match rest {
        Some((sign, interval)) => {
            let value = interval_text_us(interval)?;
            if sign == "-" { -value } else { value }
        }
        None => 0,
    };
    Some((side, offset))
}

fn collect_time_comparisons(
    expression: &proto::Expression,
    side_of: &dyn Fn(&str, Option<i64>) -> Option<JoinSideName>,
    out: &mut Vec<(TimeTerm, &'static str, TimeTerm)>,
) {
    use proto::expression::ExprType;
    const OPS: [&str; 6] = [">=", "<=", "==", ">", "<", "="];
    match &expression.expr_type {
        Some(ExprType::UnresolvedFunction(function)) => {
            let name = function.function_name.to_ascii_lowercase();
            if name == "and" {
                for argument in &function.arguments {
                    collect_time_comparisons(argument, side_of, out);
                }
            } else if let Some(op) = OPS.iter().find(|op| **op == name) {
                if let [a, b] = function.arguments.as_slice() {
                    if let (Some(a), Some(b)) = (time_term(a, side_of), time_term(b, side_of)) {
                        out.push((a, op, b));
                    }
                }
            }
        }
        Some(ExprType::ExpressionString(text)) => {
            let lowered = text.expression.to_ascii_lowercase();
            let mut start = 0;
            let mut parts = Vec::new();
            for (at, _) in lowered.match_indices(" and ") {
                parts.push(&text.expression[start..at]);
                start = at + 5;
            }
            parts.push(&text.expression[start..]);
            for part in parts {
                let found = OPS
                    .iter()
                    .filter_map(|op| part.find(op).map(|at| (at, *op)))
                    .min_by_key(|(at, op)| (*at, std::cmp::Reverse(op.len())));
                if let Some((at, op)) = found {
                    let (a, b) = (&part[..at], &part[at + op.len()..]);
                    if let (Some(a), Some(b)) =
                        (time_term_text(a, side_of), time_term_text(b, side_of))
                    {
                        out.push((a, op, b));
                    }
                }
            }
        }
        _ => {}
    }
}

/// Registers the memory sink's rows as a view over a local relation, which
/// (unlike a table) keeps duplicate column names, as Spark's memory sink.
async fn register_memory_table(
    session: &ConnectSession,
    name: &str,
    schema: &SchemaRef,
    batches: &[RecordBatch],
) -> Result<(), ConnectError> {
    let query = session
        .plan_relation_with_cache(&local_relation(schema, batches, None)?, false)
        .await?;
    let _ = session.sql.deregister_table(name);
    session.sql.register_view(name, &query, true).map_err(ConnectError::Sql)
}

fn local_relation(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    common: Option<proto::RelationCommon>,
) -> Result<proto::Relation, ConnectError> {
    Ok(proto::Relation {
        common,
        rel_type: Some(proto::relation::RelType::LocalRelation(proto::LocalRelation {
            data: Some(encode_batches(schema, batches)?),
            schema: None,
        })),
    })
}

/// `side`'s chain of nodes down to its streaming read, rebuilt over `rows`
/// (the side's output): aliases are kept and each plan id stays on a `*`
/// projection, so `df.col` references and qualifiers of the side resolve.
fn wrap_side(side: &proto::Relation, rows: proto::Relation) -> proto::Relation {
    let mut chain = Vec::new();
    let mut current = Some(side);
    while let Some(node) = current {
        chain.push(node);
        current = match &node.rel_type {
            Some(proto::relation::RelType::WithWatermark(w)) => w.input.as_deref(),
            Some(proto::relation::RelType::Deduplicate(d)) => d.input.as_deref(),
            _ => stateless_input(node),
        };
    }
    chain.into_iter().rev().fold(rows, |inner, node| match &node.rel_type {
        Some(proto::relation::RelType::SubqueryAlias(alias)) => proto::Relation {
            common: node.common.clone(),
            rel_type: Some(proto::relation::RelType::SubqueryAlias(Box::new(
                proto::SubqueryAlias {
                    input: Some(Box::new(inner)),
                    alias: alias.alias.clone(),
                    qualifier: alias.qualifier.clone(),
                },
            ))),
        },
        _ => keep_plan_id(node, inner),
    })
}

fn attribute(name: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
            proto::expression::UnresolvedAttribute {
                unparsed_identifier: name.into(),
                ..Default::default()
            },
        )),
    }
}

/// `(left id, right id)` of the `left` and `right` side rows (each with its
/// id column) that satisfy the join condition.
async fn execute_join_pairs(
    session: &ConnectSession,
    join: &proto::Join,
    left: RecordBatch,
    right: RecordBatch,
) -> Result<Vec<(i64, i64)>, ConnectError> {
    let mut pairs = join.clone();
    pairs.join_type = proto::join::JoinType::Inner as i32;
    for (side, rows) in [(&mut pairs.left, left), (&mut pairs.right, right)] {
        let original = side.as_deref().cloned().ok_or_else(|| {
            ConnectError::UnsupportedPlan("stream-stream join side is missing".into())
        })?;
        let local = local_relation(&rows.schema(), std::slice::from_ref(&rows), None)?;
        *side = Some(Box::new(wrap_side(&original, local)));
    }
    let root = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(proto::Project {
            input: Some(Box::new(proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::Join(Box::new(pairs))),
            })),
            expressions: JOIN_ROW_ID.iter().map(|name| attribute(name)).collect(),
        }))),
    };
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(root)),
            }),
            ..Default::default()
        })
        .await?;
    let mut output = Vec::new();
    for batch in batches {
        let ids = |column: usize| {
            batch
                .column(column)
                .as_any()
                .downcast_ref::<Int64Array>()
                .cloned()
                .ok_or_else(|| ConnectError::UnsupportedPlan("invalid join row ids".into()))
        };
        let (left, right) = (ids(0)?, ids(1)?);
        output.extend(left.values().iter().copied().zip(right.values().iter().copied()));
    }
    Ok(output)
}

/// One side of a stream-stream join: its source, optional per-side dedup/append
/// aggregation state, watermark and buffered join state rows (with whether each
/// has matched a row of the other side).
struct JoinSide {
    source: SourceKind,
    rows: Option<RecordBatch>,
    matched: Vec<bool>,
    max_event_ms: Option<i64>,
    side_watermark: Option<WatermarkSpec>,
    dedup: Option<DedupSpec>,
    dedup_state: HashMap<String, i64>,
    append_agg: Option<AppendAggregateSpec>,
    agg_accumulated: Vec<RecordBatch>,
    side_max_raw_event_ms: Option<i64>,
    side_watermark_ms: Option<i64>,
}

const JOIN_ROW_ID: [&str; 2] = ["__spark_rust_join_left_id", "__spark_rust_join_right_id"];
/// The id column shared by both sides of a USING join replacement.
const JOIN_ROW_KEY: &str = "__spark_rust_join_row";

impl JoinSide {
    fn len(&self) -> usize {
        self.rows.as_ref().map_or(0, RecordBatch::num_rows)
    }

    fn state(&self) -> Vec<RecordBatch> {
        self.rows.iter().cloned().collect()
    }

    fn append(&mut self, batches: &[RecordBatch]) -> Result<(), ConnectError> {
        let Some(first) = batches.first() else {
            return Ok(());
        };
        let schema = first.schema();
        let mut all = self.state();
        all.extend(batches.iter().cloned());
        let merged = datafusion::arrow::compute::concat_batches(&schema, &all)
            .map_err(ConnectError::Arrow)?;
        self.matched.resize(merged.num_rows(), false);
        self.rows = Some(merged);
        Ok(())
    }

    /// State rows `range` with a row-id column, for match detection.
    fn with_ids(
        &self,
        range: std::ops::Range<usize>,
        id: &str,
    ) -> Result<Option<RecordBatch>, ConnectError> {
        let Some(rows) = &self.rows else {
            return Ok(None);
        };
        if range.is_empty() {
            return Ok(None);
        }
        let slice = rows.slice(range.start, range.len());
        let ids = Int64Array::from_iter_values(range.map(|row| row as i64));
        let mut fields = slice.schema().fields().iter().cloned().collect::<Vec<_>>();
        fields.push(Arc::new(Field::new(id, DataType::Int64, false)));
        let mut columns = slice.columns().to_vec();
        columns.push(Arc::new(ids));
        Ok(Some(
            RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
                .map_err(ConnectError::Arrow)?,
        ))
    }

    fn take(&self, rows: &[u64]) -> Result<Vec<RecordBatch>, ConnectError> {
        let Some(state) = &self.rows else {
            return Ok(Vec::new());
        };
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let indices = datafusion::arrow::array::UInt64Array::from(rows.to_vec());
        let columns = state
            .columns()
            .iter()
            .map(|column| {
                datafusion::arrow::compute::take(column, &indices, None)
                    .map_err(ConnectError::Arrow)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(vec![
            RecordBatch::try_new(state.schema(), columns).map_err(ConnectError::Arrow)?,
        ])
    }

    /// Removes rows whose event time is at or before `threshold_ms`;
    /// returns the removed rows that never matched.
    fn evict(
        &mut self,
        event: &str,
        threshold_us: i64,
    ) -> Result<Vec<RecordBatch>, ConnectError> {
        let Some(state) = &self.rows else {
            return Ok(Vec::new());
        };
        let index = state.schema().index_of(event).map_err(ConnectError::Arrow)?;
        let mut keep = Vec::new();
        let mut unmatched = Vec::new();
        for row in 0..state.num_rows() {
            let expired = timestamp_ns(state.column(index), row)?
                .is_some_and(|time| time.div_euclid(1_000) <= i128::from(threshold_us));
            if !expired {
                keep.push(row as u64);
            } else if !self.matched[row] {
                unmatched.push(row as u64);
            }
        }
        let removed = self.take(&unmatched)?;
        let matched = keep.iter().map(|&row| self.matched[row as usize]).collect();
        let kept = self.take(&keep)?;
        self.rows = kept.into_iter().next();
        self.matched = matched;
        Ok(removed)
    }
}

/// Drops rows whose event time is at or before `watermark_ms` and records
/// the side's maximum event time (over all rows, as Spark's watermark).
fn filter_late_rows(
    batches: Vec<RecordBatch>,
    watermark: Option<&WatermarkSpec>,
    late_ms: Option<i64>,
    max_event_ms: &mut Option<i64>,
) -> Result<Vec<RecordBatch>, ConnectError> {
    let Some(watermark) = watermark else {
        return Ok(batches);
    };
    let mut output = Vec::new();
    for batch in batches {
        let index = batch
            .schema()
            .index_of(&watermark.event_time_col)
            .map_err(ConnectError::Arrow)?;
        let mut keep = Vec::new();
        for row in 0..batch.num_rows() {
            let time_ms = timestamp_ns(batch.column(index), row)?
                .map(|time| i64::try_from(time.div_euclid(1_000_000)).unwrap_or(i64::MAX));
            if let Some(time) = time_ms {
                *max_event_ms = Some(max_event_ms.map_or(time, |max| max.max(time)));
            }
            let late = time_ms
                .zip(late_ms)
                .is_some_and(|(time, watermark)| watermark > 0 && time <= watermark);
            if !late {
                keep.push(row as u64);
            }
        }
        if keep.len() == batch.num_rows() {
            output.push(batch);
        } else if !keep.is_empty() {
            let indices = datafusion::arrow::array::UInt64Array::from(keep);
            let columns = batch
                .columns()
                .iter()
                .map(|column| {
                    datafusion::arrow::compute::take(column, &indices, None)
                        .map_err(ConnectError::Arrow)
                })
                .collect::<Result<Vec<_>, _>>()?;
            output
                .push(RecordBatch::try_new(batch.schema(), columns).map_err(ConnectError::Arrow)?);
        }
    }
    Ok(output)
}

/// A stream-stream join as the query's source (Spark's symmetric hash
/// join). Each side keeps its output rows that can still match; a trigger
/// joins new left rows with the earlier right rows, then all left rows with
/// the new right rows. Inputs at or before the previous batch's watermark
/// are dropped, and state rows the join condition puts beyond the watermark
/// are evicted (outer joins emit evicted rows that never matched).
///
/// A trigger yields "combined" rows: left columns, left id, right columns,
/// right id (ids null for a missing side). Planning replaces the Join node
/// with a join of those rows on the ids ([`stream_join_replacement`]), so
/// everything above the join runs unchanged.
struct StreamJoinSource {
    join: proto::Join,
    plan: JoinPlan,
    join_type: proto::join::JoinType,
    sides: [JoinSide; 2],
    schemas: [SchemaRef; 2],
    global_ms: i64,
    eviction_ms: i64,
    next_id: i64,
}

impl StreamJoinSource {
    async fn new(session: &ConnectSession, input: &proto::Relation) -> Result<Self, ConnectError> {
        let join = stream_join_below(input)
            .cloned()
            .ok_or_else(|| ConnectError::UnsupportedPlan("stream-stream join not found".into()))?;
        let mut sides = Vec::new();
        let mut schemas = Vec::new();
        for side in [&join.left, &join.right] {
            let side = side.as_deref().ok_or_else(|| {
                ConnectError::UnsupportedPlan("stream-stream join side is missing".into())
            })?;
            let source = detect_source_with_session(Some(session), side).ok_or_else(|| {
                ConnectError::UnsupportedPlan(
                    "stream-stream join side has no supported source".into(),
                )
            })?;
            let (side_watermark, dedup) = extract_plan_specs(side);
            let append_agg = if contains_aggregate(side) {
                append_aggregate_watermark(side, "memory")?
            } else {
                None
            };
            sides.push(JoinSide {
                source,
                rows: None,
                matched: Vec::new(),
                max_event_ms: None,
                side_watermark,
                dedup,
                dedup_state: HashMap::new(),
                append_agg,
                agg_accumulated: Vec::new(),
                side_max_raw_event_ms: None,
                side_watermark_ms: None,
            });
            let schema = session
                .analyze_plan_schema(&proto::Plan {
                    op_type: Some(proto::plan::OpType::Root(side.clone())),
                })
                .await?;
            let fields = schema
                .fields()
                .iter()
                .map(|field| Arc::new(field.as_ref().clone().with_nullable(true)))
                .collect::<Vec<_>>();
            schemas.push(Arc::new(Schema::new(fields)));
        }
        let right_side = sides.pop().expect("two sides");
        let left_side = sides.pop().expect("two sides");
        let right_schema = schemas.pop().expect("two sides");
        let left_schema = schemas.pop().expect("two sides");
        Ok(StreamJoinSource {
            plan: JoinPlan::new(&join),
            join_type: proto::join::JoinType::try_from(join.join_type)
                .unwrap_or(proto::join::JoinType::Inner),
            join,
            sides: [left_side, right_side],
            schemas: [left_schema, right_schema],
            global_ms: 0,
            eviction_ms: 0,
            next_id: 0,
        })
    }

    fn watermark_ms(&self) -> Option<i64> {
        (self.global_ms > 0).then_some(self.global_ms)
    }

    /// Spark runs a no-data batch when the watermark moved and state can be
    /// evicted.
    fn pending_eviction(&self) -> bool {
        self.plan.evicts() && self.global_ms > self.eviction_ms
    }

    fn combined_schema(&self) -> SchemaRef {
        let mut fields = self.schemas[0].fields().iter().cloned().collect::<Vec<_>>();
        fields.push(Arc::new(Field::new(JOIN_ROW_ID[0], DataType::Int64, true)));
        fields.extend(self.schemas[1].fields().iter().cloned());
        fields.push(Arc::new(Field::new(JOIN_ROW_ID[1], DataType::Int64, true)));
        Arc::new(Schema::new(fields))
    }

    /// Combined rows from `rows` left and right side rows (a missing side is
    /// null); `right_present` gives right ids without right rows (semi).
    fn combine(
        &mut self,
        rows: usize,
        left: Option<&RecordBatch>,
        right: Option<&RecordBatch>,
        right_present: bool,
    ) -> Result<RecordBatch, ConnectError> {
        let ids = Arc::new(Int64Array::from_iter_values(
            (0..rows as i64).map(|row| self.next_id + row),
        )) as ArrayRef;
        self.next_id += rows as i64;
        let part = |schema: &SchemaRef, batch: Option<&RecordBatch>| -> Vec<ArrayRef> {
            match batch {
                Some(batch) => batch.columns().to_vec(),
                None => schema
                    .fields()
                    .iter()
                    .map(|field| datafusion::arrow::array::new_null_array(field.data_type(), rows))
                    .collect(),
            }
        };
        let null_ids = datafusion::arrow::array::new_null_array(&DataType::Int64, rows);
        let mut columns = part(&self.schemas[0], left);
        columns.push(if left.is_some() { ids.clone() } else { null_ids.clone() });
        columns.extend(part(&self.schemas[1], right));
        columns.push(if right.is_some() || right_present { ids } else { null_ids });
        RecordBatch::try_new(self.combined_schema(), columns).map_err(ConnectError::Arrow)
    }

    async fn step(
        &mut self,
        session: &ConnectSession,
    ) -> Result<(Vec<RecordBatch>, bool), ConnectError> {
        use proto::join::JoinType;
        let mut new_rows: [Vec<RecordBatch>; 2] = [Vec::new(), Vec::new()];
        let mut done = [false, false];
        for index in 0..2 {
            let (batches, exhausted) =
                collect_plain_trigger(session, &mut self.sides[index].source).await?;
            done[index] = exhausted;
            let raw_batches = batches.into_iter().filter(|b| b.num_rows() > 0).collect::<Vec<_>>();
            let side = [&self.join.left, &self.join.right][index]
                .as_deref()
                .ok_or_else(|| ConnectError::UnsupportedPlan("join side is missing".into()))?;
            let side_state = &mut self.sides[index];
            let produced = if let Some(agg_spec) = side_state.append_agg.clone() {
                // Watermarked append-mode aggregation feeding this join side.
                let prev_wm = side_state.side_watermark_ms;
                if let Some(wm_spec) = &side_state.side_watermark {
                    if let Some(max_ev) = max_event_ms(&raw_batches, &wm_spec.event_time_col)? {
                        side_state.side_max_raw_event_ms = Some(
                            side_state
                                .side_max_raw_event_ms
                                .map_or(max_ev, |cur| cur.max(max_ev)),
                        );
                        let cand = max_ev.saturating_sub(wm_spec.delay.as_millis() as i64);
                        side_state.side_watermark_ms =
                            Some(side_state.side_watermark_ms.map_or(cand, |cur| cur.max(cand)));
                    }
                }
                let filtered = if raw_batches.is_empty() {
                    Vec::new()
                } else {
                    apply_watermark_dedup(
                        raw_batches,
                        side_state.side_watermark.as_ref(),
                        side_state.dedup.as_ref(),
                        &mut side_state.dedup_state,
                        prev_wm,
                        side_state.side_watermark_ms,
                    )?
                };
                side_state.agg_accumulated.extend(filtered);
                if side_state.agg_accumulated.is_empty() {
                    Vec::new()
                } else {
                    let finalization_wm = side_state.side_watermark_ms;
                    let (ready, pending) = agg_spec
                        .finalize(
                            session,
                            std::mem::take(&mut side_state.agg_accumulated),
                            finalization_wm,
                        )
                        .await?;
                    side_state.agg_accumulated = pending;
                    if ready.is_empty() {
                        Vec::new()
                    } else {
                        execute_append_aggregate(session, side, ready, &agg_spec).await?
                    }
                }
            } else if raw_batches.is_empty() {
                Vec::new()
            } else if side_state.dedup.is_some() {
                // Per-side deduplication before feeding into symmetric hash join.
                let prev_wm = side_state.side_watermark_ms;
                if let Some(wm_spec) = &side_state.side_watermark {
                    if let Some(max_ev) = max_event_ms(&raw_batches, &wm_spec.event_time_col)? {
                        side_state.side_max_raw_event_ms = Some(
                            side_state
                                .side_max_raw_event_ms
                                .map_or(max_ev, |cur| cur.max(max_ev)),
                        );
                        let cand = max_ev.saturating_sub(wm_spec.delay.as_millis() as i64);
                        side_state.side_watermark_ms =
                            Some(side_state.side_watermark_ms.map_or(cand, |cur| cur.max(cand)));
                    }
                }
                let deduped = apply_watermark_dedup(
                    raw_batches,
                    side_state.side_watermark.as_ref(),
                    side_state.dedup.as_ref(),
                    &mut side_state.dedup_state,
                    prev_wm,
                    side_state.side_watermark_ms,
                )?;
                if deduped.is_empty() {
                    Vec::new()
                } else {
                    execute_remainder(session, side, deduped).await?
                }
            } else {
                execute_remainder(session, side, raw_batches).await?
            };
            // State keeps the side's output rows (after its own operators).
            for batch in produced {
                if batch.num_rows() > 0 {
                    new_rows[index].push(
                        RecordBatch::try_new(self.schemas[index].clone(), batch.columns().to_vec())
                            .map_err(ConnectError::Arrow)?,
                    );
                }
            }
        }
        let exhausted = done[0] && done[1];
        let input_rows: usize = new_rows.iter().flatten().map(RecordBatch::num_rows).sum();
        if input_rows == 0 && !self.pending_eviction() {
            return Ok((Vec::new(), exhausted));
        }
        let late_ms = self.eviction_ms;
        self.eviction_ms = self.global_ms;
        let watermarks = [self.plan.left_watermark.clone(), self.plan.right_watermark.clone()];
        for index in 0..2 {
            let batches = std::mem::take(&mut new_rows[index]);
            let active_wm = watermarks[index]
                .as_ref()
                .filter(|w| self.schemas[index].index_of(&w.event_time_col).is_ok());
            new_rows[index] = filter_late_rows(
                batches,
                active_wm,
                Some(late_ms),
                &mut self.sides[index].max_event_ms,
            )?;
        }
        let old = [self.sides[0].len(), self.sides[1].len()];
        self.sides[0].append(&new_rows[0])?;
        self.sides[1].append(&new_rows[1])?;
        let total = [self.sides[0].len(), self.sides[1].len()];
        let mut pairs = Vec::new();
        for (left_range, right_range) in [(old[0]..total[0], 0..old[1]), (0..total[0], old[1]..total[1])] {
            let (Some(left_ids), Some(right_ids)) = (
                self.sides[0].with_ids(left_range, JOIN_ROW_ID[0])?,
                self.sides[1].with_ids(right_range, JOIN_ROW_ID[1])?,
            ) else {
                continue;
            };
            pairs.extend(execute_join_pairs(session, &self.join, left_ids, right_ids).await?);
        }
        let matched_before = self.sides[0].matched.clone();
        for &(left, right) in &pairs {
            self.sides[0].matched[left as usize] = true;
            self.sides[1].matched[right as usize] = true;
        }
        let mut output = Vec::new();
        if self.join_type == JoinType::LeftSemi {
            let newly = (0..total[0])
                .filter(|&row| {
                    self.sides[0].matched[row] && !matched_before.get(row).copied().unwrap_or(false)
                })
                .map(|row| row as u64)
                .collect::<Vec<_>>();
            if let Some(rows) = self.sides[0].take(&newly)?.into_iter().next() {
                output.push(self.combine(rows.num_rows(), Some(&rows), None, true)?);
            }
        } else if !pairs.is_empty() {
            let left_rows = self.sides[0].take(&pairs.iter().map(|p| p.0 as u64).collect::<Vec<_>>())?;
            let right_rows = self.sides[1].take(&pairs.iter().map(|p| p.1 as u64).collect::<Vec<_>>())?;
            output.push(self.combine(pairs.len(), left_rows.first(), right_rows.first(), false)?);
        }
        if self.eviction_ms > 0 {
            let offsets = [self.plan.left_offset_us, self.plan.right_offset_us];
            for index in 0..2 {
                let (Some(offset), Some(watermark)) = (offsets[index], watermarks[index].as_ref())
                else {
                    continue;
                };
                if self.schemas[index].index_of(&watermark.event_time_col).is_err() {
                    continue;
                }
                let threshold = self.eviction_ms.saturating_mul(1_000).saturating_add(offset);
                let unmatched = self.sides[index].evict(&watermark.event_time_col, threshold)?;
                let emits = match self.join_type {
                    JoinType::LeftOuter => index == 0,
                    JoinType::RightOuter => index == 1,
                    JoinType::FullOuter => true,
                    _ => false,
                };
                for rows in unmatched.iter().filter(|_| emits) {
                    let (left, right) = if index == 0 { (Some(rows), None) } else { (None, Some(rows)) };
                    output.push(self.combine(rows.num_rows(), left, right, false)?);
                }
            }
        }
        // Global watermark: the minimum over watermarked sides (a side without
        // data counts as 0); it never moves back.
        let candidate = (0..2)
            .filter_map(|index| {
                watermarks[index].as_ref().map(|watermark| {
                    self.sides[index].max_event_ms.map_or(0, |max| {
                        max.saturating_sub(watermark.delay.as_millis() as i64)
                    })
                })
            })
            .min();
        if let Some(candidate) = candidate {
            self.global_ms = self.global_ms.max(candidate);
        }
        if output.is_empty() {
            // An empty batch still counts as a run (no-data batch).
            output.push(RecordBatch::new_empty(self.combined_schema()));
        }
        Ok((output, exhausted && !self.pending_eviction()))
    }
}

/// The Join node replaced by a join of `replacement`'s combined rows (see
/// [`StreamJoinSource`]) on their ids, keeping the join type, the sides'
/// aliases and plan ids, and USING columns.
fn stream_join_replacement(
    rel: &proto::Relation,
    join: &proto::Join,
    replacement: &proto::Relation,
) -> Result<proto::Relation, ConnectError> {
    let Some(proto::relation::RelType::LocalRelation(local)) = &replacement.rel_type else {
        return Err(ConnectError::UnsupportedPlan("stream-stream join rows are missing".into()));
    };
    let data = local
        .data
        .as_ref()
        .ok_or_else(|| ConnectError::UnsupportedPlan("stream-stream join rows are missing".into()))?;
    let reader = StreamReader::try_new(Cursor::new(data), None)?;
    let schema = reader.schema();
    let batches = reader.collect::<Result<Vec<_>, _>>()?;
    let batch = datafusion::arrow::compute::concat_batches(&schema, &batches)?;
    let left_id = schema.index_of(JOIN_ROW_ID[0])?;
    let right_id = schema.index_of(JOIN_ROW_ID[1])?;
    let using = !join.using_columns.is_empty();
    let semi = join.join_type == proto::join::JoinType::LeftSemi as i32;
    let side = |columns: Vec<usize>, id: usize, name: &str| -> Result<RecordBatch, ConnectError> {
        let mut fields = columns
            .iter()
            .map(|&column| schema.fields()[column].clone())
            .collect::<Vec<_>>();
        fields.push(Arc::new(Field::new(name, DataType::Int64, true)));
        let mut arrays = columns
            .iter()
            .map(|&column| batch.column(column).clone())
            .collect::<Vec<_>>();
        arrays.push(batch.column(id).clone());
        let rows = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?;
        let present = datafusion::arrow::compute::is_not_null(batch.column(id))?;
        Ok(datafusion::arrow::compute::filter_record_batch(&rows, &present)?)
    };
    let names = if using { [JOIN_ROW_KEY; 2] } else { JOIN_ROW_ID };
    // Columns after the right id (e.g. a window column) travel with the left.
    let left_columns = (0..left_id).chain(right_id + 1..schema.fields().len()).collect();
    let left = side(left_columns, left_id, names[0])?;
    let right = side((left_id + 1..right_id).collect(), right_id, names[1])?;
    let mut replaced = join.clone();
    for (target, original, rows) in [
        (&mut replaced.left, &join.left, left),
        (&mut replaced.right, &join.right, right),
    ] {
        let original = original.as_deref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("stream-stream join side is missing".into())
        })?;
        let local = local_relation(&rows.schema(), std::slice::from_ref(&rows), None)?;
        *target = Some(Box::new(wrap_side(original, local)));
    }
    // Ids are dropped as columns of their side (by plan id): dropping by
    // name would lose the sides' qualifiers that `df.col` references need.
    let side_id = |side: &Option<Box<proto::Relation>>, name: &str| {
        let mut expression = attribute(name);
        if let Some(proto::expression::ExprType::UnresolvedAttribute(attribute)) =
            &mut expression.expr_type
        {
            attribute.plan_id = side
                .as_deref()
                .and_then(|side| side.common.as_ref())
                .and_then(|common| common.plan_id);
        }
        expression
    };
    let mut columns = Vec::new();
    let dropped = if using {
        replaced.using_columns.push(JOIN_ROW_KEY.into());
        vec![JOIN_ROW_KEY.to_owned()]
    } else {
        columns.push(side_id(&join.left, JOIN_ROW_ID[0]));
        if !semi {
            columns.push(side_id(&join.right, JOIN_ROW_ID[1]));
        }
        replaced.join_condition = Some(proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
                proto::expression::UnresolvedFunction {
                    function_name: "==".into(),
                    arguments: vec![attribute(JOIN_ROW_ID[0]), attribute(JOIN_ROW_ID[1])],
                    ..Default::default()
                },
            )),
        });
        Vec::new()
    };
    Ok(proto::Relation {
        common: rel.common.clone(),
        rel_type: Some(proto::relation::RelType::Drop(Box::new(proto::Drop {
            input: Some(Box::new(proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::Join(Box::new(replaced))),
            })),
            columns,
            column_names: dropped,
        }))),
    })
}

/// `replaced` standing in for `original`, keeping the plan id that
/// `df.col` references of `original` carry.
fn keep_plan_id(original: &proto::Relation, mut replaced: proto::Relation) -> proto::Relation {
    let Some(common) = original.common.clone().filter(|c| c.plan_id.is_some()) else {
        return replaced;
    };
    if replaced.common.as_ref().is_none_or(|c| c.plan_id.is_none()) {
        replaced.common = Some(common);
        return replaced;
    }
    proto::Relation {
        common: Some(common),
        rel_type: Some(proto::relation::RelType::Project(Box::new(proto::Project {
            input: Some(Box::new(replaced)),
            expressions: vec![proto::Expression {
                common: None,
                expr_type: Some(proto::expression::ExprType::UnresolvedStar(
                    proto::expression::UnresolvedStar::default(),
                )),
            }],
        }))),
    }
}

fn rewrite_source(
    rel: &proto::Relation,
    replacement: &proto::Relation,
    watermark: &mut Option<WatermarkSpec>,
    dedup: &mut Option<DedupSpec>,
) -> proto::Relation {
    if let Some(proto::relation::RelType::Join(join)) = &rel.rel_type {
        if has_stream_stream_join(rel) {
            return stream_join_replacement(rel, join, replacement).unwrap_or_else(|_| rel.clone());
        }
    }
    let mut out = rel.clone();
    match &mut out.rel_type {
        // Keep the leaf's plan id so `df.col` references still resolve.
        Some(proto::relation::RelType::Read(read)) if read.is_streaming => {
            let mut replaced = replacement.clone();
            replaced.common = rel.common.clone();
            return replaced;
        }
        Some(proto::relation::RelType::RelationChanges(changes)) if changes.is_streaming => {
            let mut replaced = replacement.clone();
            replaced.common = rel.common.clone();
            return replaced;
        }
        // A streaming union's rows come from its `UnionSource`.
        Some(proto::relation::RelType::SetOp(_)) if contains_streaming(rel) => {
            let mut replaced = replacement.clone();
            replaced.common = rel.common.clone();
            return replaced;
        }
        Some(proto::relation::RelType::Project(p)) => {
            if let Some(input) = &p.input {
                p.input = Some(Box::new(rewrite_source(
                    input,
                    replacement,
                    watermark,
                    dedup,
                )));
            }
        }
        Some(proto::relation::RelType::Filter(f)) => {
            if let Some(input) = &f.input {
                f.input = Some(Box::new(rewrite_source(
                    input,
                    replacement,
                    watermark,
                    dedup,
                )));
            }
        }
        Some(proto::relation::RelType::Aggregate(a)) => {
            if let Some(input) = &a.input {
                a.input = Some(Box::new(rewrite_source(
                    input,
                    replacement,
                    watermark,
                    dedup,
                )));
            }
        }
        Some(proto::relation::RelType::Join(j)) => {
            if let Some(left) = &j.left {
                let left = left.clone();
                j.left = Some(Box::new(rewrite_source(
                    &left,
                    replacement,
                    watermark,
                    dedup,
                )));
            }
            if let Some(right) = &j.right {
                let right = right.clone();
                j.right = Some(Box::new(rewrite_source(
                    &right,
                    replacement,
                    watermark,
                    dedup,
                )));
            }
        }
        Some(proto::relation::RelType::Sort(s)) => {
            if let Some(input) = &s.input {
                let input = input.clone();
                s.input = Some(Box::new(rewrite_source(
                    &input,
                    replacement,
                    watermark,
                    dedup,
                )));
            }
        }
        Some(proto::relation::RelType::Limit(l)) => {
            if let Some(input) = &l.input {
                let input = input.clone();
                l.input = Some(Box::new(rewrite_source(
                    &input,
                    replacement,
                    watermark,
                    dedup,
                )));
            }
        }
        Some(proto::relation::RelType::WithWatermark(w)) => {
            if watermark.is_none() {
                let delay = parse_spark_duration(&w.delay_threshold).ok();
                if let Some(delay) = delay {
                    *watermark = Some(WatermarkSpec {
                        event_time_col: w.event_time.clone(),
                        delay,
                    });
                }
            }
            if let Some(input) = &w.input {
                let input = input.clone();
                return keep_plan_id(rel, rewrite_source(&input, replacement, watermark, dedup));
            }
        }
        Some(proto::relation::RelType::Deduplicate(d)) => {
            if dedup.is_none() {
                *dedup = Some(DedupSpec {
                    columns: d.column_names.clone(),
                    all_columns: d.all_columns_as_keys.unwrap_or(false),
                    within_watermark: d.within_watermark.unwrap_or(false),
                });
            }
            if let Some(input) = &d.input {
                let input = input.clone();
                return keep_plan_id(rel, rewrite_source(&input, replacement, watermark, dedup));
            }
        }
        Some(proto::relation::RelType::Hint(h)) => {
            if let Some(input) = &h.input {
                let input = input.clone();
                h.input = Some(Box::new(rewrite_source(
                    &input,
                    replacement,
                    watermark,
                    dedup,
                )));
            }
        }
        Some(proto::relation::RelType::GroupMap(g)) => {
            if let Some(input) = &g.input {
                let input = input.clone();
                g.input = Some(Box::new(rewrite_source(
                    &input,
                    replacement,
                    watermark,
                    dedup,
                )));
            }
        }
        Some(proto::relation::RelType::ApplyInPandasWithState(g)) => {
            if let Some(input) = &g.input {
                let input = input.clone();
                g.input = Some(Box::new(rewrite_source(
                    &input,
                    replacement,
                    watermark,
                    dedup,
                )));
            }
        }
        Some(proto::relation::RelType::SubqueryAlias(a)) => {
            if let Some(input) = &a.input {
                let input = input.clone();
                a.input = Some(Box::new(rewrite_source(
                    &input,
                    replacement,
                    watermark,
                    dedup,
                )));
            }
        }
        _ => {
            use proto::relation::RelType as R;
            let input = match &mut out.rel_type {
                Some(R::WithColumns(x)) => &mut x.input,
                Some(R::WithColumnsRenamed(x)) => &mut x.input,
                Some(R::Drop(x)) => &mut x.input,
                Some(R::ToDf(x)) => &mut x.input,
                _ => return out,
            };
            if let Some(current) = input.as_deref() {
                *input = Some(Box::new(rewrite_source(
                    current,
                    replacement,
                    watermark,
                    dedup,
                )));
            }
        }
    }
    out
}

pub(crate) fn rate_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        Field::new("value", DataType::Int64, false),
    ]))
}

fn collect_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if path.file_name().is_some_and(|n| {
                n == "_delta_log" || n == ".spark" || n.to_string_lossy().starts_with('.')
            }) {
                continue;
            }
            collect_files(&path, out);
        } else if path
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|ext| {
                matches!(
                    ext.to_ascii_lowercase().as_str(),
                    "parquet" | "json" | "csv" | "txt" | "orc" | "avro"
                )
            })
        {
            out.push(path);
        }
    }
}

impl ConnectSession {
    #[allow(dead_code)]
    pub(crate) fn streaming_registry(
        &self,
    ) -> &Arc<std::sync::RwLock<HashMap<String, Arc<StreamingQueryHandle>>>> {
        &self.streaming_queries
    }

    pub(crate) async fn start_streaming_query(
        &self,
        start: &proto::WriteStreamOperationStart,
    ) -> Result<proto::WriteStreamOperationStartResult, ConnectError> {
        let foreach_batch = start
            .foreach_batch
            .as_ref()
            .and_then(|f| match &f.function {
                Some(proto::streaming_foreach_function::Function::PythonFunction(py)) => {
                    Some((py.command.clone(), py.python_ver.clone()))
                }
                // JVM clients' functions run on the JVM bridge.
                Some(proto::streaming_foreach_function::Function::ScalaFunction(scala)) => {
                    Some((scala.payload.clone(), SCALA_FUNCTION.to_owned()))
                }
                _ => None,
            });
        let foreach_writer = start
            .foreach_writer
            .as_ref()
            .and_then(|f| match &f.function {
                Some(proto::streaming_foreach_function::Function::PythonFunction(py)) => {
                    Some((py.command.clone(), py.python_ver.clone()))
                }
                Some(proto::streaming_foreach_function::Function::ScalaFunction(scala)) => {
                    Some((scala.payload.clone(), SCALA_FUNCTION.to_owned()))
                }
                _ => None,
            });
        if (start.foreach_batch.is_some() && foreach_batch.is_none())
            || (start.foreach_writer.is_some() && foreach_writer.is_none())
        {
            return Err(ConnectError::UnsupportedPlan(
                "only Python foreachBatch/foreach functions are supported by the native engine yet (Scala foreach functions are not)"
                    .into(),
            ));
        }
        let input = start.input.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("streaming query has no input relation".into())
        })?;
        let mode_text = output_mode_text(start).to_ascii_lowercase();
        if STREAMING_FILE_SINKS.contains(&start.format.to_ascii_lowercase().as_str())
            && foreach_batch.is_none()
            && foreach_writer.is_none()
            && mode_text != "append"
        {
            return Err(ConnectError::UnsupportedPlan(format!(
                "[STREAMING_OUTPUT_MODE.UNSUPPORTED_DATASOURCE] Invalid streaming output mode: {mode_text}. This output mode is not supported in Data Source {}. SQLSTATE: 42KDE",
                start.format
            )));
        }
        let checkpoint_conf = self
            .sql
            .get_spark_config("spark.sql.streaming.checkpointLocation")
            .filter(|location| !location.is_empty());
        let temporary_checkpoint = foreach_batch.is_some()
            || foreach_writer.is_some()
            || TEMPORARY_CHECKPOINT_SINKS
                .iter()
                .any(|sink| sink.eq_ignore_ascii_case(&start.format))
            || (start.format.is_empty()
                && !matches!(
                    start.sink_destination,
                    Some(proto::write_stream_operation_start::SinkDestination::TableName(_))
                ));
        if !temporary_checkpoint
            && checkpoint_conf.is_none()
            && !start.options.keys().any(|key| key.eq_ignore_ascii_case("checkpointLocation"))
        {
            return Err(ConnectError::UnsupportedPlan(
                "[_LEGACY_ERROR_TEMP_1298] checkpointLocation must be specified either through option(\"checkpointLocation\", ...) or SparkSession.conf.set(\"spark.sql.streaming.checkpointLocation\", ...).".into(),
            ));
        }
        if output_mode_text(start).eq_ignore_ascii_case("complete")
            && !contains_aggregate(input)
            && !matches!(input.rel_type, Some(proto::relation::RelType::GroupMap(_)))
        {
            return Err(ConnectError::UnsupportedPlan(
                "[STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION] Invalid streaming output mode: complete. This output mode is not supported for no streaming aggregations on streaming DataFrames/DataSets. SQLSTATE: 42KDE".into(),
            ));
        }
        // Spark plans a stream-static except as a join plus an
        // aggregation over every column.
        let set_op_input = self.rewrite_stream_set_op(input, mode_text == "append").await?;
        let from_set_op = set_op_input.is_some();
        let owned_input = set_op_input.unwrap_or_else(|| input.clone());
        // input_file_name()/_metadata read tags the file source adds.
        let file_tagged = crate::input_file::rewrite_streaming(&owned_input);
        let tag_files = file_tagged.is_some();
        let owned_input = file_tagged.unwrap_or(owned_input);
        let input = &owned_input;
        check_streaming_operators(input, &mode_text)?;
        let stream_join = has_stream_stream_join(input);
        if stream_join {
            validate_stream_join(input, &output_mode_text(start))?;
        }
        let detected = if stream_join {
            Some(SourceKind::StreamJoin(Box::new(StreamJoinSource::new(self, input).await?)))
        } else if let Some(set) = stream_union_below(input) {
            Some(SourceKind::Union(Box::new(UnionSource::new(self, set).await?)))
        } else {
            detect_source_with_session(Some(self), input)
        };
        let mut source = detected.ok_or_else(|| {
            ConnectError::UnsupportedPlan(
                "streaming input has no supported streaming source (rate, file, or table snapshot; streaming reads must set is_streaming)"
                    .into(),
            )
        })?;
        if let SourceKind::Files { tag_files: tag, .. } = &mut source {
            *tag = tag_files;
        }
        let (sink_path_text, sink_table_name) = match &start.sink_destination {
            Some(proto::write_stream_operation_start::SinkDestination::Path(path)) => {
                (path.clone(), None)
            }
            Some(proto::write_stream_operation_start::SinkDestination::TableName(name)) => {
                (String::new(), Some(name.clone()))
            }
            None => (String::new(), None),
        };
        let format = start.format.to_ascii_lowercase();
        let sink_format = if foreach_batch.is_some() {
            "foreachBatch".to_string()
        } else if foreach_writer.is_some() {
            "foreach".to_string()
        } else if format.is_empty() {
            if sink_table_name.is_some() {
                "table".to_string()
            } else {
                "memory".to_string()
            }
        } else {
            format
        };
        if sink_format == "memory" && start.query_name.is_empty() && sink_table_name.is_none() {
            return Err(ConnectError::UnsupportedPlan(
                "memory streaming sink requires a queryName".into(),
            ));
        }
        let trigger_failure = self.check_trigger_mode(start, input, &source, &sink_format, &output_mode_text(start))?;
        // Spark's memory sink table exists (empty) as soon as the query starts.
        if sink_format == "memory" && !start.query_name.is_empty() {
            let plan = proto::Plan {
                op_type: Some(proto::plan::OpType::Root(input.clone())),
            };
            if let Ok(schema) = self.analyze_plan_schema(&plan).await {
                if self.sql.table(&start.query_name).await.is_err() {
                    let _ = register_memory_table(self, &start.query_name, &schema, &[]).await;
                }
            }
        }
        let trigger_interval = match &start.trigger {
            Some(proto::write_stream_operation_start::Trigger::ProcessingTimeInterval(text)) => {
                Some(parse_spark_duration(text)?)
            }
            Some(proto::write_stream_operation_start::Trigger::AvailableNow(_))
            | Some(proto::write_stream_operation_start::Trigger::Once(_)) => None,
            Some(proto::write_stream_operation_start::Trigger::ContinuousCheckpointInterval(_))
            | Some(proto::write_stream_operation_start::Trigger::RealTimeBatchDuration(_))
            | None => None,
        };
        let available_now = matches!(
            start.trigger,
            Some(
                proto::write_stream_operation_start::Trigger::AvailableNow(_)
                    | proto::write_stream_operation_start::Trigger::Once(_)
            )
        );
        let query_name = start.query_name.clone();
        let output_mode = if start.output_mode.is_empty() {
            "append".to_string()
        } else {
            start.output_mode.clone()
        };
        if output_mode.eq_ignore_ascii_case("update") {
            validate_update_mode(input)?;
        }
        // Spark fails that aggregation in append mode once the query runs.
        let mut deferred_error = trigger_failure;
        if output_mode.eq_ignore_ascii_case("append")
            && (!stream_join || has_aggregate_above_stream_join(input))
        {
            match append_aggregate_watermark(input, &sink_format) {
                Err(_) if from_set_op => {
                    deferred_error = Some(
                        "[UNSUPPORTED_STREAMING_OPERATOR_WITHOUT_WATERMARK] Append output mode not supported for aggregations on streaming DataFrames/DataSets without watermark. SQLSTATE: 0A000".to_owned(),
                    );
                }
                other => {
                    other?;
                }
            }
        }
        let mut options = start.options.clone();
        let checkpoint_keys: Vec<_> = options
            .keys()
            .filter(|key| key.eq_ignore_ascii_case("checkpointLocation"))
            .cloned()
            .collect();
        // Without the option, Spark checkpoints under the session's
        // `spark.sql.streaming.checkpointLocation`/<query name or id>.
        let checkpoint_location = checkpoint_keys
            .into_iter()
            .find_map(|key| options.remove(&key))
            .or_else(|| {
                checkpoint_conf.map(|root| {
                    let name = if start.query_name.is_empty() {
                        uuid::Uuid::new_v4().to_string()
                    } else {
                        start.query_name.clone()
                    };
                    format!("{}/{name}", root.trim_end_matches('/'))
                })
            });
        let checkpoint_location_text = checkpoint_location.clone().unwrap_or_default();

        let partitioning = start.partitioning_column_names.clone();
        let clustering = start.clustering_column_names.clone();
        let checkpoint = if let Some(location) = checkpoint_location {
            let fingerprint = checkpoint_fingerprint(
                &source,
                input,
                &sink_format,
                &output_mode,
                &query_name,
                &sink_path_text,
                &sink_table_name,
                &options,
                &partitioning,
                &clustering,
                &foreach_batch,
                &foreach_writer,
            );
            Some(StreamingCheckpoint::new(&location, fingerprint)?)
        } else {
            None
        };
        let restored = if let Some(checkpoint) = &checkpoint {
            Some(checkpoint.restore_from_session(self, &mut source).await?)
        } else {
            None
        };
        // Spark's memory sink recovers only in complete mode. (Unit tests
        // restart memory sinks to observe the restored state.)
        if cfg!(not(test))
            && sink_format == "memory"
            && !output_mode.eq_ignore_ascii_case("complete")
            && restored.as_ref().is_some_and(|restored| restored.batch_id > 0)
        {
            return Err(ConnectError::UnsupportedPlan(format!(
                "[_LEGACY_ERROR_TEMP_1299] This query does not support recovering from checkpoint location. Delete {}/offsets to start over.",
                checkpoint_location_text.trim_end_matches('/')
            )));
        }
        let id = uuid::Uuid::new_v4().to_string();
        let run_id = uuid::Uuid::new_v4().to_string();
        let name = if start.query_name.is_empty() {
            None
        } else {
            Some(start.query_name.clone())
        };
        let handle = Arc::new(StreamingQueryHandle::new(
            id.clone(),
            run_id.clone(),
            name.clone(),
            self.listener_bus.clone(),
        ));
        use proto::write_stream_operation_start::Trigger;
        handle.continuous.store(
            matches!(start.trigger, Some(Trigger::ContinuousCheckpointInterval(_))),
            std::sync::atomic::Ordering::Relaxed,
        );
        if let Some(Trigger::ContinuousCheckpointInterval(interval)) = &start.trigger {
            handle.set_message("Running");
            if let Ok(mut epochs) = handle.epochs.write() {
                *epochs = Some((std::time::Instant::now(), parse_spark_duration(interval)?.as_millis()));
            }
        }
        let started_event_json = handle.started_event_json();
        if let Ok(mut slot) = handle.input.write() {
            *slot = Some(input.clone());
        }
        self.streaming_queries
            .write()
            .map_err(|_| {
                ConnectError::UnsupportedPlan("streaming registry lock is poisoned".into())
            })?
            .insert(id.clone(), handle.clone());
        let session = self.clone();
        let sink_path = sink_path_text;
        let table_name = sink_table_name;
        let input_relation = input.clone();
        let loop_handle = handle.clone();
        let result_instance_id = handle.instance_id();
        if let Some(message) = deferred_error {
            if let Ok(mut slot) = handle.exception.write() {
                *slot = Some(message);
            }
            handle.set_status("TERMINATED");
            handle.terminated.notify_waiters();
            return Ok(proto::WriteStreamOperationStartResult {
                query_id: Some(result_instance_id),
                name: name.clone().unwrap_or_default(),
                query_started_event_json: Some(started_event_json),
            });
        }
        tokio::spawn(async move {
            run_streaming_loop(
                session,
                loop_handle,
                source,
                input_relation,
                sink_format,
                output_mode,
                query_name,
                sink_path,
                table_name,
                partitioning,
                clustering,
                options,
                trigger_interval,
                available_now,
                checkpoint,
                restored,
                foreach_batch,
                foreach_writer,
            )
            .await;
            handle.terminated.notify_waiters();
        });
        Ok(proto::WriteStreamOperationStartResult {
            query_id: Some(result_instance_id),
            name: name.clone().unwrap_or_default(),
            // The client posts it to its own listeners (Spark 4 clients).
            query_started_event_json: Some(started_event_json),
        })
    }

    /// Spark's checks for the continuous and real-time triggers, which this
    /// engine runs as micro-batches: errors at start, or (`Ok(Some)`) the
    /// failure the query terminates with once it runs.
    fn check_trigger_mode(
        &self,
        start: &proto::WriteStreamOperationStart,
        input: &proto::Relation,
        source: &SourceKind,
        sink_format: &str,
        output_mode: &str,
    ) -> Result<Option<String>, ConnectError> {
        use proto::write_stream_operation_start::Trigger;
        let file_sink = sink_format == "table" || STREAMING_FILE_SINKS.contains(&sink_format);
        match &start.trigger {
            Some(Trigger::ContinuousCheckpointInterval(interval)) => {
                if let Some(node) = continuous_unsupported_node(input) {
                    return Err(unsupported_streaming(&format!(
                        "Continuous processing does not support {node} operations."
                    )));
                }
                if let SourceKind::RateMicroBatch { .. } = source {
                    return Err(ConnectError::UnsupportedPlan(
                        "[_JVM_EXCEPTION:java.lang.UnsupportedOperationException] Data source rate-micro-batch does not support continuous processing.".into(),
                    ));
                }
                if sink_format == "foreachBatch" {
                    return Err(unsupported_streaming_plain("'foreachBatch' is not supported with continuous trigger."));
                }
                // Spark's V1 sinks run micro-batches, which reject the trigger.
                if file_sink {
                    let millis = parse_spark_duration(interval)?.as_millis();
                    return Ok(Some(format!("Unknown type of trigger: ContinuousTrigger({millis})")));
                }
                Ok(None)
            }
            Some(Trigger::RealTimeBatchDuration(duration)) => {
                let allowlist = self
                    .sql
                    .get_spark_config("spark.sql.streaming.realTimeMode.allowlistCheck")
                    .is_none_or(|value| !value.eq_ignore_ascii_case("false"));
                let sink_class = match sink_format {
                    "memory" => Some("org.apache.spark.sql.execution.streaming.sources.MemorySink"),
                    "noop" => Some("org.apache.spark.sql.execution.datasources.noop.NoopTable$"),
                    "foreachBatch" => Some("org.apache.spark.sql.execution.streaming.sources.ForeachBatchSink"),
                    _ if file_sink => Some("org.apache.spark.sql.execution.streaming.sinks.FileStreamSink"),
                    _ => None,
                };
                if let (true, Some(class)) = (allowlist, sink_class) {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[_JVM_EXCEPTION:java.lang.IllegalArgumentException] [STREAMING_REAL_TIME_MODE.OPERATOR_OR_SINK_NOT_IN_ALLOWLIST] Streaming real-time mode has the following limitation: The sink(s): {class} is not in the sink allowlist for Real-Time Mode. To bypass this check, set spark.sql.streaming.realTimeMode.allowlistCheck to false. By changing this, you agree to run the query at your own risk. SQLSTATE: 0A000"
                    )));
                }
                let interval = parse_spark_duration(duration)?.as_millis();
                let minimum = self
                    .sql
                    .get_spark_config("spark.sql.streaming.realTimeMode.minBatchDuration")
                    .and_then(|value| {
                        value.trim().parse::<u128>().ok().or_else(|| parse_spark_duration(&value).ok().map(|d| d.as_millis()))
                    })
                    .unwrap_or(5000);
                if interval < minimum {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[_JVM_EXCEPTION:java.lang.IllegalArgumentException] [INVALID_STREAMING_REAL_TIME_MODE_TRIGGER_INTERVAL] The real-time trigger interval is set to {interval} ms. This is less than the {minimum} ms minimum specified by spark.sql.streaming.realTimeMode.minBatchDuration. SQLSTATE: 22023"
                    )));
                }
                if !output_mode.eq_ignore_ascii_case("update") {
                    let mode = if output_mode.eq_ignore_ascii_case("complete") { "Complete" } else { "Append" };
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[_JVM_EXCEPTION:org.apache.spark.sql.AnalysisException] [STREAMING_REAL_TIME_MODE.OUTPUT_MODE_NOT_SUPPORTED] Streaming real-time mode has the following limitation: The output mode {mode} is not supported. To work around this limitation, set the output mode to Update. In the future, Append may be supported. SQLSTATE: 0A000"
                    )));
                }
                // Real-time mode reads only Kafka, which this engine has no
                // native source for.
                let stream = match first_streaming_format(input).as_deref() {
                    Some("rate") => "org.apache.spark.sql.execution.streaming.sources.RateStreamMicroBatchStream",
                    Some("rate-micro-batch") => "org.apache.spark.sql.execution.streaming.sources.RatePerMicroBatchStream",
                    Some("socket") => "org.apache.spark.sql.execution.streaming.sources.TextSocketMicroBatchStream",
                    _ => "org.apache.spark.sql.execution.streaming.runtime.FileStreamSource",
                };
                Ok(Some(format!(
                    "[STREAMING_REAL_TIME_MODE.INPUT_STREAM_NOT_SUPPORTED] Streaming real-time mode has the following limitation: The input stream {stream} is not supported in Real-time Mode. SQLSTATE: 0A000"
                )))
            }
            _ => Ok(None),
        }
    }

    /// A stream-static `except` (distinct) at the root or below stateless
    /// operators, as Spark plans it: an anti join on every column
    /// (null-safe) under a group-by of every column.
    async fn rewrite_stream_set_op(
        &self,
        input: &proto::Relation,
        append: bool,
    ) -> Result<Option<proto::Relation>, ConnectError> {
        use proto::set_operation::SetOpType;
        let mut rewritten = input.clone();
        let mut node = &mut rewritten;
        loop {
            if matches!(node.rel_type, Some(proto::relation::RelType::SetOp(_))) {
                break;
            }
            match stateless_input_mut(node) {
                Some(next) => node = next,
                None => return Ok(None),
            }
        }
        let Some(proto::relation::RelType::SetOp(set)) = &node.rel_type else {
            return Ok(None);
        };
        let op = SetOpType::try_from(set.set_op_type).unwrap_or(SetOpType::Unspecified);
        let (Some(left), Some(right)) = (set.left_input.as_deref(), set.right_input.as_deref()) else {
            return Ok(None);
        };
        let join_type = match op {
            SetOpType::Except if contains_streaming(left) && !contains_streaming(right) => {
                proto::join::JoinType::LeftAnti
            }
            _ => return Ok(None),
        };
        let except_all = set.is_all == Some(true);
        let (left_plan, right_plan) = (
            left.common.as_ref().map(|common| common.plan_id),
            right.common.as_ref().map(|common| common.plan_id),
        );
        let (Some(left_plan), Some(right_plan)) = (left_plan.flatten(), right_plan.flatten()) else {
            return Ok(None);
        };
        let schema = self
            .analyze_plan_schema(&proto::Plan {
                op_type: Some(proto::plan::OpType::Root(left.clone())),
            })
            .await?;
        let column = |name: &str, plan_id: Option<i64>| proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
                proto::expression::UnresolvedAttribute {
                    unparsed_identifier: crate::quote_sql_identifier(name),
                    plan_id,
                    is_metadata_column: None,
                },
            )),
        };
        let call = |name: &str, arguments: Vec<proto::Expression>| proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
                proto::expression::UnresolvedFunction {
                    function_name: name.into(),
                    arguments,
                    ..Default::default()
                },
            )),
        };
        if except_all && !append {
            // Spark's RewriteExceptAll: each left row counts +1 and each
            // right row -1 (the static side again in every micro-batch),
            // summed per row value in state; a positive count comes out
            // that many times.
            const COUNT: &str = "__spark_except_all_n";
            const SIGN: &str = "__spark_except_all_v";
            let literal = |value: i32| proto::Expression {
                common: None,
                expr_type: Some(proto::expression::ExprType::Literal(proto::expression::Literal {
                    literal_type: Some(proto::expression::literal::LiteralType::Integer(value)),
                    data_type: None,
                })),
            };
            let alias = |expr: proto::Expression, name: &str| proto::Expression {
                common: None,
                expr_type: Some(proto::expression::ExprType::Alias(Box::new(
                    proto::expression::Alias {
                        expr: Some(Box::new(expr)),
                        name: vec![name.to_owned()],
                        metadata: None,
                    },
                ))),
            };
            let names = schema.fields().iter().map(|field| field.name().clone()).collect::<Vec<_>>();
            let project = |input: proto::Relation, expressions: Vec<proto::Expression>| proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::Project(Box::new(proto::Project {
                    input: Some(Box::new(input)),
                    expressions,
                }))),
            };
            let signed = |input: &proto::Relation, sign: i32, plan: i64| {
                let mut expressions = names.iter().map(|name| column(name, Some(plan))).collect::<Vec<_>>();
                expressions.push(alias(literal(sign), SIGN));
                project(input.clone(), expressions)
            };
            let union = proto::Relation {
                common: Some(proto::RelationCommon { plan_id: Some(EXCEPT_ALL_UNION), ..Default::default() }),
                rel_type: Some(proto::relation::RelType::SetOp(Box::new(proto::SetOperation {
                    left_input: Some(Box::new(signed(left, 1, left_plan))),
                    right_input: Some(Box::new(signed(right, -1, right_plan))),
                    set_op_type: SetOpType::Union as i32,
                    is_all: Some(true),
                    ..Default::default()
                }))),
            };
            let aggregate = proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::Aggregate(Box::new(proto::Aggregate {
                    input: Some(Box::new(union)),
                    group_type: proto::aggregate::GroupType::Groupby as i32,
                    grouping_expressions: names.iter().map(|name| column(name, None)).collect(),
                    aggregate_expressions: vec![alias(call("sum", vec![column(SIGN, None)]), COUNT)],
                    ..Default::default()
                }))),
            };
            let positive = proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::Filter(Box::new(proto::Filter {
                    input: Some(Box::new(aggregate)),
                    condition: Some(call(">", vec![column(COUNT, None), literal(0)])),
                }))),
            };
            let mut expressions = names.iter().map(|name| column(name, None)).collect::<Vec<_>>();
            expressions.push(alias(
                call("explode", vec![call("array_repeat", vec![literal(0), proto::Expression {
                    common: None,
                    expr_type: Some(proto::expression::ExprType::Cast(Box::new(proto::expression::Cast {
                        expr: Some(Box::new(column(COUNT, None))),
                        eval_mode: 0,
                        cast_to_type: Some(proto::expression::cast::CastToType::TypeStr("int".into())),
                    }))),
                }])]),
                "__spark_except_all_r",
            ));
            let replicated = project(positive, expressions);
            let common = node.common.clone();
            let mut output = project(replicated, names.iter().map(|name| column(name, None)).collect());
            output.common = common;
            *node = output;
            return Ok(Some(rewritten));
        }
        let condition = schema
            .fields()
            .iter()
            .map(|field| {
                call(
                    "<=>",
                    vec![column(field.name(), Some(left_plan)), column(field.name(), Some(right_plan))],
                )
            })
            .reduce(|left, right| call("and", vec![left, right]));
        let join = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Join(Box::new(proto::Join {
                left: Some(Box::new(left.clone())),
                right: Some(Box::new(right.clone())),
                join_condition: condition,
                join_type: join_type as i32,
                ..Default::default()
            }))),
        };
        let common = node.common.clone();
        *node = proto::Relation {
            common,
            rel_type: Some(proto::relation::RelType::Aggregate(Box::new(proto::Aggregate {
                input: Some(Box::new(join)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                grouping_expressions: schema
                    .fields()
                    .iter()
                    .map(|field| column(field.name(), Some(left_plan)))
                    .collect(),
                ..Default::default()
            }))),
        };
        Ok(Some(rewritten))
    }

    pub(crate) async fn execute_streaming_query_command(
        &self,
        command: &proto::StreamingQueryCommand,
    ) -> Result<proto::StreamingQueryCommandResult, ConnectError> {
        let query_id = command.query_id.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("streaming query command has no query_id".into())
        })?;
        let handle = self
            .streaming_queries
            .read()
            .map_err(|_| {
                ConnectError::UnsupportedPlan("streaming registry lock is poisoned".into())
            })?
            .get(&query_id.id)
            .cloned()
            .ok_or_else(|| {
                ConnectError::UnsupportedPlan(format!(
                    "unknown streaming query id {:?}",
                    query_id.id
                ))
            })?;
        let result_type = match &command.command {
            Some(proto::streaming_query_command::Command::Status(_)) => {
                Some(proto::streaming_query_command_result::ResultType::Status(
                    proto::streaming_query_command_result::StatusResult {
                        status_message: match handle.exception_message() {
                            Some(message) if handle.is_terminated() => {
                                format!("Terminated with exception: {message}")
                            }
                            _ if handle.is_terminated() => "Stopped".into(),
                            // Spark commits an epoch every checkpoint interval.
                            _ if handle.continuous.load(std::sync::atomic::Ordering::Relaxed) => {
                                match handle.epochs.read().ok().and_then(|epochs| *epochs) {
                                    Some((started, interval)) if interval > 0 && started.elapsed().as_millis() >= interval => {
                                        format!("Committing epoch {}", started.elapsed().as_millis() / interval)
                                    }
                                    _ => "Running".into(),
                                }
                            }
                            _ => handle.message.read().map(|m| m.clone()).unwrap_or_default(),
                        },
                        is_data_available: handle
                            .message
                            .read()
                            .is_ok_and(|m| m.as_str() == "Processing new data"),
                        is_trigger_active: handle
                            .message
                            .read()
                            .is_ok_and(|m| m.as_str() == "Processing new data"),
                        is_active: !handle.is_terminated(),
                    },
                ))
            }
            Some(proto::streaming_query_command::Command::LastProgress(_)) => {
                let last = handle
                    .progress
                    .read()
                    .map(|p| p.last().cloned())
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                Some(
                    proto::streaming_query_command_result::ResultType::RecentProgress(
                        proto::streaming_query_command_result::RecentProgressResult {
                            recent_progress_json: if last.is_empty() {
                                Vec::new()
                            } else {
                                vec![last]
                            },
                        },
                    ),
                )
            }
            Some(proto::streaming_query_command::Command::RecentProgress(_)) => {
                let recent = handle
                    .progress
                    .read()
                    .map(|p| p.clone())
                    .unwrap_or_default();
                Some(
                    proto::streaming_query_command_result::ResultType::RecentProgress(
                        proto::streaming_query_command_result::RecentProgressResult {
                            recent_progress_json: recent,
                        },
                    ),
                )
            }
            Some(proto::streaming_query_command::Command::Stop(_)) => {
                handle.stopped.store(true, Ordering::SeqCst);
                handle.wake.notify_waiters();
                None
            }
            Some(proto::streaming_query_command::Command::ProcessAllAvailable(_)) => {
                // Spark blocks until the data available now and the batches it
                // makes necessary (watermark-advancing no-data batches) ran.
                let request = handle.drain_requested.fetch_add(1, Ordering::SeqCst) + 1;
                handle.force_cycle.store(true, Ordering::SeqCst);
                handle.wake.notify_waiters();
                let deadline = std::time::Instant::now() + Duration::from_secs(600);
                while handle.drained.load(Ordering::SeqCst) < request
                    && !handle.is_terminated()
                    && std::time::Instant::now() < deadline
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                if let Some(error) = handle.failure() {
                    return Err(error);
                }
                None
            }
            Some(proto::streaming_query_command::Command::Explain(explain)) => {
                let batches = handle.cycles_completed.load(Ordering::SeqCst);
                let result = if batches == 0 {
                    "No physical plan. Waiting for data.".to_string()
                } else {
                    let header = format!("WriteToDataSourceV2 MicroBatchWrite[epoch: {}]", batches - 1);
                    // The query's plan as a batch over its sources (the plan
                    // bodies are DataFusion's, as in batch explain), under the
                    // micro-batch write.
                    let input = handle.input.read().ok().and_then(|input| input.clone());
                    let planned = match input {
                        Some(input) => match self.plan_relation(&input).await {
                            Ok(query) => query
                                .spark_explain_string(if explain.extended { 2 } else { 1 })
                                .await
                                .ok(),
                            Err(_) => None,
                        },
                        None => None,
                    };
                    match planned {
                        Some(text) => under_write(&text, &header),
                        None => format!("== Physical Plan ==\n{header}\n"),
                    }
                };
                Some(proto::streaming_query_command_result::ResultType::Explain(
                    proto::streaming_query_command_result::ExplainResult { result },
                ))
            }
            Some(proto::streaming_query_command::Command::Exception(_)) => {
                let (exception_message, error_class, stack_trace) =
                    match handle.exception.read().ok().and_then(|g| g.clone()) {
                        Some(message) => (
                            Some(format!(
                                "[STREAM_FAILED] Query [id = {}, runId = {}] terminated with exception: {message}",
                                handle.id, handle.run_id
                            )),
                            Some("STREAM_FAILED".to_string()),
                            Some(message),
                        ),
                        None => (None, None, None),
                    };
                Some(
                    proto::streaming_query_command_result::ResultType::Exception(
                        proto::streaming_query_command_result::ExceptionResult {
                            exception_message,
                            error_class,
                            stack_trace,
                        },
                    ),
                )
            }
            Some(proto::streaming_query_command::Command::AwaitTermination(await_termination)) => {
                let timeout_ms = await_termination.timeout_ms;
                let terminated = wait_terminated(&handle, timeout_ms).await;
                if let Some(error) = handle.failure() {
                    return Err(error);
                }
                Some(
                    proto::streaming_query_command_result::ResultType::AwaitTermination(
                        proto::streaming_query_command_result::AwaitTerminationResult {
                            terminated,
                        },
                    ),
                )
            }
            _ => None,
        };
        Ok(proto::StreamingQueryCommandResult {
            query_id: Some(handle.instance_id()),
            result_type,
        })
    }

    pub(crate) async fn execute_streaming_query_manager_command(
        &self,
        command: &proto::StreamingQueryManagerCommand,
    ) -> Result<proto::StreamingQueryManagerCommandResult, ConnectError> {
        let result_type = match &command.command {
            Some(proto::streaming_query_manager_command::Command::Active(_)) => {
                let registry = self
                    .streaming_queries
                    .read()
                    .map_err(|_| ConnectError::UnsupportedPlan("streaming registry lock is poisoned".into()))?;
                let active = registry
                    .values()
                    .filter(|h| !h.is_terminated())
                    .map(|h| h.manager_instance())
                    .collect();
                Some(proto::streaming_query_manager_command_result::ResultType::Active(
                    proto::streaming_query_manager_command_result::ActiveResult {
                        active_queries: active,
                    },
                ))
            }
            Some(proto::streaming_query_manager_command::Command::GetQuery(id)) => {
                let registry = self
                    .streaming_queries
                    .read()
                    .map_err(|_| ConnectError::UnsupportedPlan("streaming registry lock is poisoned".into()))?;
                match registry.get(id) {
                    Some(handle) => {
                        Some(proto::streaming_query_manager_command_result::ResultType::Query(
                            handle.manager_instance(),
                        ))
                    }
                    None => None,
                }
            }
            Some(proto::streaming_query_manager_command::Command::AwaitAnyTermination(await_any)) => {
                let timeout_ms = await_any.timeout_ms;
                let deadline = timeout_ms.map(|ms| std::time::Instant::now() + Duration::from_millis(ms.max(0) as u64));
                let terminated = loop {
                    let any_terminated = {
                        let registry = self.streaming_queries.read().map_err(|_| {
                            ConnectError::UnsupportedPlan("streaming registry lock is poisoned".into())
                        })?;
                        registry.values().any(|h| h.is_terminated())
                    };
                    if any_terminated {
                        break true;
                    }
                    if let Some(deadline) = deadline {
                        if std::time::Instant::now() >= deadline {
                            break false;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                };
                Some(proto::streaming_query_manager_command_result::ResultType::AwaitAnyTermination(
                    proto::streaming_query_manager_command_result::AwaitAnyTerminationResult { terminated },
                ))
            }
            Some(proto::streaming_query_manager_command::Command::ResetTerminated(_)) => {
                let mut registry = self
                    .streaming_queries
                    .write()
                    .map_err(|_| ConnectError::UnsupportedPlan("streaming registry lock is poisoned".into()))?;
                registry.retain(|_, handle| !handle.is_terminated());
                Some(proto::streaming_query_manager_command_result::ResultType::ResetTerminated(true))
            }
            Some(
                proto::streaming_query_manager_command::Command::AddListener(_)
                | proto::streaming_query_manager_command::Command::RemoveListener(_),
            ) => {
                return Err(ConnectError::UnsupportedPlan(
                    "streaming query listeners are not supported by the native engine yet".into(),
                ));
            }
            Some(proto::streaming_query_manager_command::Command::ListListeners(_)) => {
                Some(proto::streaming_query_manager_command_result::ResultType::ListListeners(
                    proto::streaming_query_manager_command_result::ListStreamingQueryListenerResult {
                        listener_ids: Vec::new(),
                    },
                ))
            }
            _ => None,
        };
        Ok(proto::StreamingQueryManagerCommandResult { result_type })
    }
}

async fn wait_terminated(handle: &Arc<StreamingQueryHandle>, timeout_ms: Option<i64>) -> bool {
    if handle.is_terminated() {
        return true;
    }
    match timeout_ms {
        Some(ms) => {
            let duration = Duration::from_millis(ms.max(0) as u64);
            tokio::time::timeout(duration, handle.terminated.notified())
                .await
                .is_ok()
                && handle.is_terminated()
        }
        None => {
            handle.terminated.notified().await;
            handle.is_terminated()
        }
    }
}

async fn run_streaming_loop(
    session: ConnectSession,
    handle: Arc<StreamingQueryHandle>,
    mut source: SourceKind,
    input_relation: proto::Relation,
    sink_format: String,
    output_mode: String,
    query_name: String,
    sink_path: String,
    table_name: Option<String>,
    partitioning: Vec<String>,
    clustering: Vec<String>,
    options: HashMap<String, String>,
    trigger_interval: Option<Duration>,
    available_now: bool,
    checkpoint: Option<StreamingCheckpoint>,
    restored: Option<RestoredCheckpoint>,
    foreach_batch: Option<(Vec<u8>, String)>,
    foreach_writer: Option<(Vec<u8>, String)>,
) {
    if let Ok(mut guard) = session.current_tws_query_id.lock() {
        *guard = Some(handle.id.clone());
    }
    let restored = restored.unwrap_or(RestoredCheckpoint {
        batch_id: 0,
        dedup_state: HashMap::new(),
        accumulated_rows: Vec::new(),
        watermark_ms: None,
    });
    let mut batch_id = restored.batch_id;
    let mut accumulated_rows = restored.accumulated_rows;
    let mut dedup_state = restored.dedup_state;
    let mut checkpoint_watermark_ms = restored.watermark_ms;
    if let Ok(mut guard) = session.current_tws_watermark_ms.lock() {
        *guard = checkpoint_watermark_ms;
    }
    handle.cycles_completed.store(batch_id, Ordering::SeqCst);
    let is_stream_join = matches!(source, SourceKind::StreamJoin(_));
    let top_has_agg = if is_stream_join {
        has_aggregate_above_stream_join(&input_relation)
    } else {
        contains_aggregate(&input_relation)
    };
    let complete_mode = output_mode.eq_ignore_ascii_case("complete");
    // Update mode without an aggregate emits each row once, as append.
    let update_snapshot_mode = output_mode.eq_ignore_ascii_case("update") && top_has_agg;
    // Update mode tracks the aggregate's rows; operators above it run on the
    // updated rows.
    let update_relation = if update_snapshot_mode {
        innermost_aggregate(&input_relation)
            .cloned()
            .unwrap_or_else(|| input_relation.clone())
    } else {
        input_relation.clone()
    };
    let above_aggregate = update_snapshot_mode
        && !innermost_aggregate(&input_relation).is_some_and(|inner| std::ptr::eq(inner, &input_relation));
    let interval = trigger_interval.unwrap_or(Duration::from_millis(500));
    let result: Result<(), ConnectError> = async {
        let append_watermark = if output_mode.eq_ignore_ascii_case("append") && top_has_agg {
            append_aggregate_watermark(&input_relation, &sink_format)?
        } else {
            None
        };
        // Update mode over an event-time key (raw or window): late rows are
        // dropped and finalized groups leave the state, as in append.
        let update_watermark = if update_snapshot_mode {
            append_aggregate_watermark(&input_relation, "memory")
                .ok()
                .flatten()
        } else {
            None
        };
        // Spark calls foreachBatch for every micro-batch, empty ones included,
        // and a complete-mode batch without rows empties the sink.
        let mut foreach_schema = match &foreach_batch {
            _ if foreach_batch.is_some() || complete_mode => session
                .analyze_plan_schema(&proto::Plan {
                    op_type: Some(proto::plan::OpType::Root(input_relation.clone())),
                })
                .await
                .ok(),
            _ => None,
        };
        let (plan_watermark, plan_dedup) = if is_stream_join {
            extract_plan_specs_above_stream_join(&input_relation)
        } else {
            extract_plan_specs(&input_relation)
        };
        let stateful_watermark = plan_watermark.is_some()
            && (plan_dedup.is_some()
                || top_has_agg && !complete_mode
                || contains_group_state(&input_relation));
        let mut batch_watermark_ms = checkpoint_watermark_ms;
        let group_state = contains_group_state(&input_relation);
        let mut source_schema: Option<SchemaRef> = None;
        let mut data_batches: u64 = 0;
        let mut partial = if complete_mode || update_snapshot_mode || append_watermark.is_some() {
            innermost_aggregate(&input_relation).and_then(|aggregate| {
                PartialAggregate::new(
                    aggregate,
                    append_watermark.as_ref().or(update_watermark.as_ref()),
                )
            })
        } else {
            None
        };
        // Complete any source offset commit that was checkpointed right before
        // a previous crash/restart, before reading the next micro-batch.
        if has_pending_source_commits(&source) {
            commit_source_offsets(&session, &mut source).await?;
            if let Some(checkpoint) = &checkpoint {
                checkpoint
                    .save_to_session(
                        &session,
                        &source,
                        batch_id,
                        &dedup_state,
                        &accumulated_rows,
                        checkpoint_watermark_ms,
                    )
                    .await?;
            }
        }
        loop {
            if handle.stopped.load(Ordering::SeqCst) {
                break;
            }
            let drain_request = handle.drain_requested.load(Ordering::SeqCst);
            let watermark_before = checkpoint_watermark_ms;
            let trigger_started = std::time::Instant::now();
            let mut output_rows = 0usize;
            // Collect new source rows for this trigger.
            let (new_batches, exhausted) = collect_trigger(&session, &mut source).await?;
            if let Some(batch) = new_batches.first() {
                source_schema = Some(batch.schema());
            }
            // A stream-stream join's watermark (the minimum over its sides)
            // moves with each join step, even one without output rows.
            let previous_watermark_ms = checkpoint_watermark_ms;
            if let Some(watermark) = composite_watermark_ms(&source) {
                checkpoint_watermark_ms = watermark;
                if let Ok(mut guard) = session.current_tws_watermark_ms.lock() {
                    *guard = checkpoint_watermark_ms;
                }
            }
            let idle = new_batches.iter().map(|b| b.num_rows()).sum::<usize>() == 0;
            let input_rows_total: usize = new_batches.iter().map(|b| b.num_rows()).sum();
            // Spark performs a no-data microbatch after watermark advancement
            // to finalize remaining eligible groups, including AvailableNow.
            let idle_ready = if idle {
                if let Some(spec) = &append_watermark {
                    let (ready, _) = spec
                        .finalize(&session, accumulated_rows.clone(), checkpoint_watermark_ms)
                        .await?;
                    !ready.is_empty()
                } else {
                    false
                }
            } else {
                false
            };
            // Spark runs a no-data batch once the watermark moves past the
            // last batch's while a stateful operator can evict or finalize.
            let idle_ready = idle_ready
                || idle
                    && stateful_watermark
                    && !matches!(source, SourceKind::StreamJoin(_))
                    && checkpoint_watermark_ms > batch_watermark_ms;
            let ran = !idle || idle_ready;
            if ran {
                handle.set_message("Processing new data");
                // Watermark/dedup extraction from the plan shape.
                let (watermark, dedup) = if is_stream_join {
                    extract_plan_specs_above_stream_join(&input_relation)
                } else {
                    extract_plan_specs(&input_relation)
                };
                let filtering_watermark_ms = previous_watermark_ms;
                batch_watermark_ms = filtering_watermark_ms;
                let event_time = match &watermark {
                    Some(spec) => event_time_stats(&new_batches, &spec.event_time_col)?,
                    None => None,
                };
                if let Some(spec) = &watermark {
                    let mut max_event_ms: Option<i64> = None;
                    for batch in &new_batches {
                        if let Ok(idx) = batch.schema().index_of(&spec.event_time_col) {
                            for row in 0..batch.num_rows() {
                                if let Ok(scalar) =
                                    ScalarValue::try_from_array(batch.column(idx), row)
                                {
                                    let ms = match scalar {
                                        ScalarValue::TimestampMicrosecond(Some(v), _) => {
                                            Some(v / 1000)
                                        }
                                        ScalarValue::TimestampMillisecond(Some(v), _) => Some(v),
                                        ScalarValue::TimestampSecond(Some(v), _) => Some(v * 1000),
                                        ScalarValue::TimestampNanosecond(Some(v), _) => {
                                            Some(v / 1_000_000)
                                        }
                                        _ => None,
                                    };
                                    if let Some(ms) = ms {
                                        max_event_ms =
                                            Some(max_event_ms.map_or(ms, |cur| cur.max(ms)));
                                    }
                                }
                            }
                        }
                    }
                    checkpoint_watermark_ms =
                        advance_watermark_ms(checkpoint_watermark_ms, max_event_ms, spec.delay);
                    // Stateful Python callbacks see the watermark this batch
                    // started with, 0 in the first, as Spark's.
                    if let Ok(mut guard) = session.current_tws_watermark_ms.lock() {
                        *guard = Some(filtering_watermark_ms.unwrap_or(0));
                    }
                }
                if let Some(watermark) = composite_watermark_ms(&source) {
                    checkpoint_watermark_ms = watermark;
                }
                // Only a stateful operator keyed by event time drops late
                // rows: deduplication on the event time (or within the
                // watermark). Stateless queries, complete mode and other
                // keys keep them.
                let drops_late = dedup.as_ref().is_some_and(|dedup| {
                    dedup.within_watermark
                        || dedup.all_columns
                        || watermark.as_ref().is_some_and(|watermark| {
                            dedup.columns.contains(&watermark.event_time_col)
                        })
                });
                let deduplicated = apply_watermark_dedup(
                    new_batches,
                    watermark.as_ref(),
                    dedup.as_ref(),
                    &mut dedup_state,
                    filtering_watermark_ms.filter(|_| drops_late),
                    checkpoint_watermark_ms,
                )?;
                let deduplicated_rows: usize = deduplicated.iter().map(RecordBatch::num_rows).sum();
                let mut filtered = if let Some(spec) = append_watermark.as_ref().or(update_watermark.as_ref()) {
                    // Previously finalized event keys must never be reopened,
                    // including events exactly equal to the watermark.
                    spec.drop_late(deduplicated, filtering_watermark_ms)?
                } else {
                    deduplicated
                };
                // A no-data batch still runs a group-state operator, for its
                // timeouts: on an empty batch of the source's rows.
                if let Some(schema) = source_schema.as_ref().filter(|_| filtered.is_empty() && group_state) {
                    filtered.push(RecordBatch::new_empty(Arc::clone(schema)));
                }
                let append_batch_committed = match checkpoint.as_ref() {
                    None => false,
                    Some(checkpoint) => if let Some(output_root) = local_partitioned_file_batch_output_root(
                        Some(&checkpoint.fingerprint),
                        &output_mode,
                        &sink_format,
                        &sink_path,
                        &table_name,
                        &partitioning,
                        &clustering,
                        &options,
                    ) {
                        local_partitioned_file_batch_is_committed(
                            &checkpoint.fingerprint,
                            &output_root,
                            batch_id,
                        )?
                    } else {
                        local_file_batch_output_path(
                            Some(&checkpoint.fingerprint),
                            &output_mode,
                            &sink_format,
                            &sink_path,
                            &table_name,
                            &partitioning,
                            &clustering,
                            &options,
                            batch_id,
                        )
                        .map(|path| {
                            local_file_batch_is_committed(&checkpoint.fingerprint, &path, batch_id)
                        })
                        .transpose()?
                        .unwrap_or(false)
                    },
                };
                if let Some(spec) = &append_watermark {
                    let finalization_watermark = if idle {
                        checkpoint_watermark_ms
                    } else {
                        filtering_watermark_ms
                    };
                    let state = match &mut partial {
                        Some(partial) => {
                            partial
                                .absorb(&session, Some(spec), &accumulated_rows, &filtered)
                                .await?
                        }
                        None => None,
                    };
                    let output = match (state, &partial) {
                        (Some(state), Some(partial)) => {
                            let (ready, pending) =
                                spec.finalize(&session, state, finalization_watermark).await?;
                            accumulated_rows = pending;
                            let rows = partial.finish(&ready)?;
                            execute_above_aggregate(&session, &input_relation, rows).await?
                        }
                        _ => {
                            accumulated_rows.extend(filtered);
                            let (ready, pending) = spec
                                .finalize(
                                    &session,
                                    std::mem::take(&mut accumulated_rows),
                                    finalization_watermark,
                                )
                                .await?;
                            accumulated_rows = pending;
                            execute_append_aggregate(&session, &input_relation, ready, spec)
                                .await?
                        }
                    };
                    let output = apply_output_dedup(&input_relation, &mut dedup_state, output)?;
                    let output = apply_streaming_limit(&input_relation, &mut dedup_state, output)?;
                    output_rows = output.iter().map(RecordBatch::num_rows).sum();
                    if foreach_schema.is_none() && (foreach_batch.is_some() || complete_mode) {
                        foreach_schema = output.first().map(RecordBatch::schema);
                    }
                    let output = with_empty_batch(output, &foreach_schema);
                    write_sink(
                        &session,
                        &sink_format,
                        &output_mode,
                        &query_name,
                        &sink_path,
                        &table_name,
                        &partitioning,
                        &clustering,
                        &options,
                        output,
                        false,
                        &foreach_batch,
                        &foreach_writer,
                        batch_id,
                        checkpoint
                            .as_ref()
                            .map(|checkpoint| checkpoint.fingerprint.as_str()),
                    )
                    .await?;
                } else if complete_mode || update_snapshot_mode {
                    if let Ok(mut guard) = session.current_tws_replay.lock() {
                        *guard = true;
                    }
                    let mut touched_relation = update_relation.clone();
                    let group_columns = if update_snapshot_mode {
                        let Some(proto::relation::RelType::Aggregate(aggregate)) =
                            &mut touched_relation.rel_type
                        else {
                            return Err(ConnectError::UnsupportedPlan(
                                "update requires a direct aggregate".into(),
                            ));
                        };
                        // Only discover touched keys: evaluating aggregate
                        // expressions on one trigger could fail even when the
                        // expression is valid over the accumulated input.
                        aggregate.aggregate_expressions.clear();
                        aggregate.grouping_expressions.len()
                    } else {
                        0
                    };
                    let output = if let Some(spec) = &update_watermark {
                        // State rows carry their window; finalized groups are
                        // evicted after the trigger's updates are emitted.
                        let touched_output =
                            execute_append_aggregate(&session, &touched_relation, filtered.clone(), spec)
                                .await?;
                        let state = match &mut partial {
                            Some(partial) => {
                                partial
                                    .absorb(&session, Some(spec), &accumulated_rows, &filtered)
                                    .await?
                            }
                            None => None,
                        };
                        let output = match (state, &partial) {
                            (Some(state), Some(partial)) => {
                                accumulated_rows = state;
                                partial.finish(&accumulated_rows)?
                            }
                            _ => {
                                accumulated_rows.extend(filtered.clone());
                                execute_append_aggregate(
                                    &session,
                                    &update_relation,
                                    accumulated_rows.clone(),
                                    spec,
                                )
                                .await?
                            }
                        };
                        let finalization_watermark = if idle {
                            checkpoint_watermark_ms
                        } else {
                            filtering_watermark_ms
                        };
                        accumulated_rows = spec
                            .finalize(
                                &session,
                                std::mem::take(&mut accumulated_rows),
                                finalization_watermark,
                            )
                            .await?
                            .1;
                        update_rows(output, &touched_output, group_columns)?
                    } else {
                        let touched_output = if update_snapshot_mode && group_columns != 0 {
                            execute_remainder(&session, &touched_relation, filtered.clone()).await?
                        } else {
                            Vec::new()
                        };
                        let state = match &mut partial {
                            Some(partial) => {
                                partial.absorb(&session, None, &accumulated_rows, &filtered).await?
                            }
                            None => None,
                        };
                        let mut output = match (state, &partial) {
                            (Some(state), Some(partial)) => {
                                accumulated_rows = state;
                                let rows = partial.finish(&accumulated_rows)?;
                                execute_above_aggregate(&session, &update_relation, rows).await?
                            }
                            _ => {
                                accumulated_rows.extend(filtered.clone());
                                let exec_batches = accumulated_rows.clone();
                                execute_remainder(&session, &update_relation, exec_batches).await?
                            }
                        };
                        if update_snapshot_mode && group_columns != 0 {
                            output = update_rows(output, &touched_output, group_columns)?;
                        }
                        output
                    };
                    let output = if above_aggregate {
                        execute_above_aggregate(&session, &input_relation, output).await?
                    } else {
                        output
                    };
                    let output = apply_output_dedup(&input_relation, &mut dedup_state, output)?;
                    output_rows = output.iter().map(RecordBatch::num_rows).sum();
                    if foreach_schema.is_none() && (foreach_batch.is_some() || complete_mode) {
                        foreach_schema = output.first().map(RecordBatch::schema);
                    }
                    let output = with_empty_batch(output, &foreach_schema);
                    write_sink(
                        &session,
                        &sink_format,
                        &output_mode,
                        &query_name,
                        &sink_path,
                        &table_name,
                        &partitioning,
                        &clustering,
                        &options,
                        output,
                        complete_mode,
                        &foreach_batch,
                        &foreach_writer,
                        batch_id,
                        checkpoint
                            .as_ref()
                            .map(|checkpoint| checkpoint.fingerprint.as_str()),
                    )
                    .await?;
                    if let Ok(mut guard) = session.current_tws_replay.lock() {
                        *guard = false;
                    }
                } else {
                    if let Ok(mut guard) = session.current_tws_replay.lock() {
                        *guard = false;
                    }
                    if !append_batch_committed {
                        let output = execute_remainder(&session, &input_relation, filtered).await?;
                        let output = apply_output_dedup(&input_relation, &mut dedup_state, output)?;
                        let output = apply_streaming_limit(&input_relation, &mut dedup_state, output)?;
                        output_rows = output.iter().map(RecordBatch::num_rows).sum();
                    if foreach_schema.is_none() && (foreach_batch.is_some() || complete_mode) {
                        foreach_schema = output.first().map(RecordBatch::schema);
                    }
                    let output = with_empty_batch(output, &foreach_schema);
                        write_sink(
                            &session,
                            &sink_format,
                            &output_mode,
                            &query_name,
                            &sink_path,
                            &table_name,
                            &partitioning,
                            &clustering,
                            &options,
                            output,
                            false,
                            &foreach_batch,
                            &foreach_writer,
                            batch_id,
                            checkpoint
                                .as_ref()
                                .map(|checkpoint| checkpoint.fingerprint.as_str()),
                        )
                        .await?;
                    }
                }
                let state_rows = accumulated_rows.iter().map(RecordBatch::num_rows).sum::<usize>();
                let state = if contains_aggregate(&input_relation) {
                    Some(StateProgress {
                        name: "stateStoreSave",
                        total: state_rows,
                        updated: partial.as_ref().map_or(0, |partial| partial.last_updated),
                        removed: partial
                            .as_ref()
                            .map_or(0, |partial| partial.last_merged.saturating_sub(state_rows)),
                        memory: accumulated_rows.iter().map(RecordBatch::get_array_memory_size).sum(),
                    })
                } else {
                    dedup.as_ref().map(|dedup| StateProgress {
                        name: if dedup.within_watermark { "dedupeWithinWatermark" } else { "dedupe" },
                        total: dedup_state.keys().filter(|key| *key != STREAM_LIMIT_KEY).count(),
                        updated: deduplicated_rows,
                        removed: 0,
                        memory: 0,
                    })
                };
                if input_rows_total > 0 {
                    data_batches += 1;
                }
                handle.push_progress(progress_json(
                    &handle,
                    &BatchProgress {
                        batch_id,
                        duration_ms: trigger_started.elapsed().as_millis() as u64,
                        input_rows: input_rows_total,
                        output_rows,
                        event_time,
                        watermark_ms: watermark.as_ref().map(|_| filtering_watermark_ms.unwrap_or(0)),
                        state,
                        sources: source_descriptions(&source),
                        log_offsets: (
                            data_batches.checked_sub(if input_rows_total > 0 { 2 } else { 1 }),
                            data_batches.saturating_sub(1),
                        ),
                        sink: sink_description(&sink_format, &sink_path, &table_name),
                    },
                ));
                batch_id += 1;
                handle.cycles_completed.store(batch_id, Ordering::SeqCst);
                handle.set_message("Waiting for data to arrive");
            }
            let had_pending_commits = has_pending_source_commits(&source);
            if let Some(checkpoint) = &checkpoint {
                checkpoint
                    .save_to_session(
                        &session,
                        &source,
                        batch_id,
                        &dedup_state,
                        &accumulated_rows,
                        checkpoint_watermark_ms,
                    )
                    .await?;
            }
            commit_source_offsets(&session, &mut source).await?;
            if had_pending_commits {
                if let Some(checkpoint) = &checkpoint {
                    checkpoint
                        .save_to_session(
                            &session,
                            &source,
                            batch_id,
                            &dedup_state,
                            &accumulated_rows,
                            checkpoint_watermark_ms,
                        )
                        .await?;
                }
            }
            if handle.stopped.load(Ordering::SeqCst) {
                break;
            }
            if available_now && exhausted {
                break;
            }
            if available_now {
                continue;
            }
            if !ran {
                handle.drained.fetch_max(drain_request, Ordering::SeqCst);
                if drain_request == handle.drain_requested.load(Ordering::SeqCst) {
                    handle.force_cycle.store(false, Ordering::SeqCst);
                }
            } else if handle.force_cycle.load(Ordering::SeqCst)
                || ((append_watermark.is_some() || stateful_watermark)
                    && checkpoint_watermark_ms != watermark_before)
                || matches!(&source, SourceKind::StreamJoin(join) if join.pending_eviction())
            {
                // Spark runs the next batch at once while data is pending or a
                // watermark advance can finalize state (no-data batch).
                continue;
            }
            // Sleep until next trigger or a force-cycle request.
            let sleep_fut = tokio::time::sleep(interval);
            tokio::select! {
                _ = sleep_fut => {}
                _ = handle.wake.notified() => {}
            }
        }
        Ok(())
    }
    .await;
    match result {
        Ok(()) => {}
        Err(error) => {
            let message = match error {
                ConnectError::UnsupportedPlan(message) => message,
                other => other.to_string(),
            };
            if let Ok(mut slot) = handle.exception.write() {
                *slot = Some(message);
            }
        }
    }
    if let Ok(mut guard) = session.current_tws_query_id.lock() {
        *guard = None;
    }
    // A caller observing termination must be able to reopen the checkpoint.
    drop(checkpoint);
    handle.set_status("TERMINATED");
    handle.terminated.notify_waiters();
}

/// True when an `Aggregate` exists strictly *above* the stream-stream `Join`
/// (ignoring aggregations inside the join's individual streaming inputs).
fn has_aggregate_above_stream_join(rel: &proto::Relation) -> bool {
    use proto::relation::RelType;
    match &rel.rel_type {
        Some(RelType::Join(join))
            if join.left.as_deref().is_some_and(contains_streaming)
                && join.right.as_deref().is_some_and(contains_streaming) =>
        {
            false
        }
        Some(RelType::Aggregate(_)) => true,
        _ => relation_children(rel)
            .into_iter()
            .any(has_aggregate_above_stream_join),
    }
}

/// Extract watermark and dedup specs strictly *above* a stream-stream `Join`
/// (leaving per-side specs inside the join's inputs to `StreamJoinSource`).
fn extract_plan_specs_above_stream_join(
    rel: &proto::Relation,
) -> (Option<WatermarkSpec>, Option<DedupSpec>) {
    use proto::relation::RelType;
    let mut wm = None;
    let mut dd = None;
    fn walk(
        rel: &proto::Relation,
        wm: &mut Option<WatermarkSpec>,
        dd: &mut Option<DedupSpec>,
    ) {
        match &rel.rel_type {
            Some(RelType::Join(join))
                if join.left.as_deref().is_some_and(contains_streaming)
                    && join.right.as_deref().is_some_and(contains_streaming) => {}
            Some(RelType::WithWatermark(w)) => {
                if wm.is_none() {
                    if let Ok(delay) = parse_spark_duration(&w.delay_threshold) {
                        *wm = Some(WatermarkSpec {
                            event_time_col: w.event_time.clone(),
                            delay,
                        });
                    }
                }
                if let Some(i) = &w.input {
                    walk(i, wm, dd);
                }
            }
            Some(RelType::Deduplicate(d)) => {
                if dd.is_none() {
                    *dd = Some(DedupSpec {
                        columns: d.column_names.clone(),
                        all_columns: d.all_columns_as_keys.unwrap_or(false),
                        within_watermark: d.within_watermark.unwrap_or(false),
                    });
                }
                if let Some(i) = &d.input {
                    walk(i, wm, dd);
                }
            }
            _ => {
                for child in relation_children(rel) {
                    walk(child, wm, dd);
                }
            }
        }
    }
    walk(rel, &mut wm, &mut dd);
    (wm, dd)
}

fn extract_plan_specs(rel: &proto::Relation) -> (Option<WatermarkSpec>, Option<DedupSpec>) {
    let mut watermark = None;
    let mut dedup = None;
    fn walk(
        rel: &proto::Relation,
        watermark: &mut Option<WatermarkSpec>,
        dedup: &mut Option<DedupSpec>,
    ) {
        match &rel.rel_type {
            Some(proto::relation::RelType::WithWatermark(w)) => {
                if watermark.is_none() {
                    if let Ok(delay) = parse_spark_duration(&w.delay_threshold) {
                        *watermark = Some(WatermarkSpec {
                            event_time_col: w.event_time.clone(),
                            delay,
                        });
                    }
                }
                if let Some(input) = &w.input {
                    walk(input, watermark, dedup);
                }
            }
            Some(proto::relation::RelType::Deduplicate(d)) => {
                // Above an aggregate it dedups the aggregate's output instead
                // (see `apply_output_dedup`).
                if dedup.is_none() && !d.input.as_deref().is_some_and(contains_aggregate) {
                    *dedup = Some(DedupSpec {
                        columns: d.column_names.clone(),
                        all_columns: d.all_columns_as_keys.unwrap_or(false),
                        within_watermark: d.within_watermark.unwrap_or(false),
                    });
                }
                if let Some(input) = &d.input {
                    walk(input, watermark, dedup);
                }
            }
            Some(proto::relation::RelType::Project(p)) => {
                if let Some(i) = &p.input {
                    walk(i, watermark, dedup)
                }
            }
            Some(proto::relation::RelType::Filter(f)) => {
                if let Some(i) = &f.input {
                    walk(i, watermark, dedup)
                }
            }
            Some(proto::relation::RelType::Aggregate(a)) => {
                if let Some(i) = &a.input {
                    walk(i, watermark, dedup)
                }
            }
            Some(proto::relation::RelType::Join(j)) => {
                if let Some(i) = &j.left {
                    walk(i, watermark, dedup);
                }
                if let Some(i) = &j.right {
                    walk(i, watermark, dedup);
                }
            }
            Some(proto::relation::RelType::Sort(s)) => {
                if let Some(i) = &s.input {
                    walk(i, watermark, dedup)
                }
            }
            Some(proto::relation::RelType::Limit(l)) => {
                if let Some(i) = &l.input {
                    walk(i, watermark, dedup)
                }
            }
            Some(proto::relation::RelType::Hint(h)) => {
                if let Some(i) = &h.input {
                    walk(i, watermark, dedup)
                }
            }
            Some(proto::relation::RelType::SubqueryAlias(a)) => {
                if let Some(i) = &a.input {
                    walk(i, watermark, dedup)
                }
            }
            // Stateful Python operators keep the watermark below them.
            Some(proto::relation::RelType::ApplyInPandasWithState(a)) => {
                if let Some(i) = &a.input {
                    walk(i, watermark, dedup)
                }
            }
            Some(proto::relation::RelType::GroupMap(g)) => {
                if let Some(i) = &g.input {
                    walk(i, watermark, dedup)
                }
            }
            // A union's sides keep their own watermark and dedup state
            // (`UnionSource`); only the watermark is visible above it.
            Some(proto::relation::RelType::SetOp(set)) => {
                let mut ignored = None;
                for side in [&set.left_input, &set.right_input].into_iter().flatten() {
                    walk(side, watermark, &mut ignored);
                }
            }
            _ => {}
        }
    }
    walk(rel, &mut watermark, &mut dedup);
    (watermark, dedup)
}

fn apply_watermark_dedup(
    batches: Vec<RecordBatch>,
    watermark: Option<&WatermarkSpec>,
    dedup: Option<&DedupSpec>,
    dedup_state: &mut HashMap<String, i64>,
    filtering_watermark_ms: Option<i64>,
    watermark_ms: Option<i64>,
) -> Result<Vec<RecordBatch>, ConnectError> {
    if watermark.is_none() && dedup.is_none() {
        return Ok(batches);
    }
    let mut out = Vec::new();
    for batch in batches {
        let schema = batch.schema();
        let event_index = watermark.and_then(|w| schema.index_of(&w.event_time_col).ok());
        let event_times: Vec<Option<i64>> = match event_index {
            Some(idx) => (0..batch.num_rows())
                .map(
                    |row| match ScalarValue::try_from_array(batch.column(idx), row) {
                        Ok(ScalarValue::TimestampMicrosecond(Some(v), _)) => Some(v),
                        Ok(ScalarValue::TimestampMillisecond(Some(v), _)) => Some(v * 1000),
                        Ok(ScalarValue::TimestampSecond(Some(v), _)) => Some(v * 1_000_000),
                        Ok(ScalarValue::TimestampNanosecond(Some(v), _)) => Some(v / 1000),
                        _ => None,
                    },
                )
                .collect(),
            None => vec![None; batch.num_rows()],
        };
        let filtering_watermark_micros =
            filtering_watermark_ms.map(|value| value.saturating_mul(1000));
        let watermark_micros = watermark_ms.map(|value| value.saturating_mul(1000));
        let key_indices: Vec<usize> = match dedup {
            Some(spec) if !spec.all_columns => spec
                .columns
                .iter()
                .filter_map(|c| schema.index_of(c).ok())
                .collect(),
            Some(_) => (0..batch.num_columns()).collect(),
            None => Vec::new(),
        };
        let mut keep = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let event_time = event_times[row];
            if let (Some(wm), Some(et)) = (filtering_watermark_micros, event_time) {
                // Spark drops events at or before the watermark.
                if et <= wm {
                    continue;
                }
            }
            if dedup.is_some() {
                let mut key = String::new();
                for &idx in &key_indices {
                    key.push_str(
                        &ScalarValue::try_from_array(batch.column(idx), row)
                            .map(|v| v.to_string())
                            .unwrap_or_default(),
                    );
                    key.push('\u{1f}');
                }
                let seen_at = dedup_state.get(&key).copied();
                let expired = match (seen_at, watermark_micros, dedup.map(|d| d.within_watermark)) {
                    (Some(seen), Some(wm), Some(true)) => seen < wm,
                    _ => false,
                };
                if seen_at.is_some() && !expired {
                    continue;
                }
                dedup_state.insert(key, event_time.unwrap_or(0));
            }
            keep.push(row as u32);
        }
        // Keys at or before the watermark can never recur (later rows with
        // that event time are late): evict them, as Spark does.
        let keyed_by_event_time = dedup.is_some_and(|d| {
            d.within_watermark
                || event_index.is_some()
                    && (d.all_columns
                        || watermark.is_some_and(|w| d.columns.contains(&w.event_time_col)))
        });
        if let (Some(wm), true) = (watermark_micros, keyed_by_event_time) {
            dedup_state.retain(|key, seen| key == STREAM_LIMIT_KEY || *seen >= wm);
        }
        if keep.len() == batch.num_rows() {
            out.push(batch);
        } else if !keep.is_empty() {
            let index_array = datafusion::arrow::array::UInt32Array::from(keep);
            let columns: Vec<ArrayRef> = batch
                .columns()
                .iter()
                .map(|col| {
                    datafusion::arrow::compute::take(col.as_ref(), &index_array, None)
                        .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))
                })
                .collect::<Result<Vec<_>, _>>()?;
            out.push(
                RecordBatch::try_new(schema, columns)
                    .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))?,
            );
        }
    }
    Ok(out)
}

/// An empty batch of `schema` (foreachBatch output) when `output` has no rows.
fn with_empty_batch(output: Vec<RecordBatch>, schema: &Option<SchemaRef>) -> Vec<RecordBatch> {
    match schema {
        Some(schema) if output.iter().all(|batch| batch.num_rows() == 0) => {
            vec![RecordBatch::new_empty(Arc::clone(schema))]
        }
        _ => output,
    }
}

/// Rows an append query's limit has emitted, kept with the dedup state.
const STREAM_LIMIT_KEY: &str = "\u{0}spark_rust_stream_limit_emitted";

/// Spark's streaming global limit: `limit(n)` in append mode emits at most
/// `n` rows over the whole query. Only a limit under projections counts.
/// `dropDuplicates` above an aggregate: Spark keeps its keys across
/// batches, so an aggregate row whose key was emitted before is dropped.
fn apply_output_dedup(
    relation: &proto::Relation,
    state: &mut HashMap<String, i64>,
    batches: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, ConnectError> {
    let mut current = relation;
    let spec = loop {
        match &current.rel_type {
            Some(proto::relation::RelType::Deduplicate(d))
                if d.input.as_deref().is_some_and(contains_aggregate) =>
            {
                break DedupSpec {
                    columns: d.column_names.clone(),
                    all_columns: d.all_columns_as_keys.unwrap_or(false) || d.column_names.is_empty(),
                    within_watermark: false,
                };
            }
            _ => match stateless_input(current) {
                Some(input) => current = input,
                None => return Ok(batches),
            },
        }
    };
    apply_watermark_dedup(batches, None, Some(&spec), state, None, None)
}

fn apply_streaming_limit(
    relation: &proto::Relation,
    state: &mut HashMap<String, i64>,
    batches: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, ConnectError> {
    use proto::relation::RelType as R;
    let mut current = relation;
    let limit = loop {
        match &current.rel_type {
            Some(R::Limit(limit)) => break i64::from(limit.limit),
            Some(R::Filter(_)) | None => return Ok(batches),
            _ => match stateless_input(current) {
                Some(input) => current = input,
                None => return Ok(batches),
            },
        }
    };
    let emitted = state.get(STREAM_LIMIT_KEY).copied().unwrap_or(0);
    let mut remaining = usize::try_from(limit - emitted).unwrap_or(0);
    let mut output = Vec::new();
    for batch in batches {
        if remaining == 0 {
            break;
        }
        let rows = batch.num_rows().min(remaining);
        remaining -= rows;
        output.push(batch.slice(0, rows));
    }
    let total: usize = output.iter().map(RecordBatch::num_rows).sum();
    state.insert(STREAM_LIMIT_KEY.into(), emitted + total as i64);
    Ok(output)
}

fn advance_watermark_ms(
    previous_watermark_ms: Option<i64>,
    max_event_time_ms: Option<i64>,
    delay: Duration,
) -> Option<i64> {
    // Spark's global watermark starts at 0 and only advances.
    let next = max_event_time_ms
        .map(|max| max - delay.as_millis() as i64)
        .filter(|next| *next > 0);
    match (previous_watermark_ms, next) {
        (Some(previous), Some(next)) => Some(previous.max(next)),
        (previous, next) => previous.or(next),
    }
}

fn append_only_snapshot_rows(
    current: &RecordBatch,
    previous: Option<&RecordBatch>,
) -> Result<RecordBatch, ConnectError> {
    let Some(previous) = previous else {
        return Ok(current.clone());
    };
    if current.schema() != previous.schema() {
        return Err(ConnectError::UnsupportedPlan(
            "streaming table snapshot schema changed; schema evolution is not supported".into(),
        ));
    }
    let mut remaining = HashMap::<Vec<ScalarValue>, usize>::new();
    for row in 0..previous.num_rows() {
        *remaining
            .entry(super::set_operation_row_key(previous, row)?)
            .or_default() += 1;
    }
    let mut inserted = Vec::new();
    for row in 0..current.num_rows() {
        let key = super::set_operation_row_key(current, row)?;
        if let Some(count) = remaining.get_mut(&key).filter(|count| **count != 0) {
            *count -= 1;
        } else {
            inserted.push(row as u64);
        }
    }
    if remaining.values().any(|count| *count != 0) {
        return Err(ConnectError::UnsupportedPlan(
            "streaming table snapshot is not append-only: previously emitted rows were updated or deleted; use an explicit change-data source for mutations".into(),
        ));
    }
    let indices = datafusion::arrow::array::UInt64Array::from(inserted);
    let columns = current
        .columns()
        .iter()
        .map(|column| {
            datafusion::arrow::compute::take(column, &indices, None).map_err(ConnectError::Arrow)
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(current.schema(), columns).map_err(ConnectError::Arrow)
}

/// The watermark a join or union source tracks over its sides.
fn composite_watermark_ms(source: &SourceKind) -> Option<Option<i64>> {
    match source {
        SourceKind::StreamJoin(join) => Some(join.watermark_ms()),
        SourceKind::Union(union) => Some(union.watermark_ms()),
        _ => None,
    }
}

async fn collect_trigger(
    session: &ConnectSession,
    source: &mut SourceKind,
) -> Result<(Vec<RecordBatch>, bool), ConnectError> {
    match source {
        SourceKind::StreamJoin(join) => join.step(session).await,
        SourceKind::Union(union) => union.step(session).await,
        other => collect_plain_trigger(session, other).await,
    }
}

async fn collect_plain_trigger(
    session: &ConnectSession,
    source: &mut SourceKind,
) -> Result<(Vec<RecordBatch>, bool), ConnectError> {
    match source {
        SourceKind::Static => Ok((Vec::new(), true)),
        SourceKind::StreamJoin(_) => Err(ConnectError::UnsupportedPlan(
            "nested stream-stream joins are not supported".into(),
        )),
        SourceKind::Union(_) => Err(ConnectError::UnsupportedPlan(
            "streaming unions under a stream-stream join are not supported".into(),
        )),
        SourceKind::RateMicroBatch {
            rows_per_batch,
            start_ms,
            advance_ms,
            batches,
        } => {
            // One batch per trigger; AvailableNow stops after it, as Spark's
            // latest offset at the start covers one batch.
            let overflow = || ConnectError::UnsupportedPlan("rate-micro-batch offset overflows".into());
            let base = batches.checked_mul(*rows_per_batch).ok_or_else(overflow)?;
            let end = base.checked_add(*rows_per_batch).filter(|end| *end <= i64::MAX as u64).ok_or_else(overflow)?;
            let time_micros = i64::try_from(*batches)
                .ok()
                .and_then(|batches| batches.checked_mul(*advance_ms))
                .and_then(|advance| advance.checked_add(*start_ms))
                .and_then(|ms| ms.checked_mul(1000))
                .ok_or_else(overflow)?;
            *batches += 1;
            let values: Vec<i64> = (base..end).map(|i| i as i64).collect();
            let batch = RecordBatch::try_new(
                rate_schema(),
                vec![
                    Arc::new(TimestampMicrosecondArray::from(vec![time_micros; values.len()]).with_timezone("UTC")) as ArrayRef,
                    Arc::new(Int64Array::from(values)) as ArrayRef,
                ],
            )?;
            Ok((vec![batch], true))
        }
        SourceKind::Rate {
            rows_per_second,
            start,
            generated,
        } => {
            let elapsed = start.elapsed().as_secs_f64();
            let target = (elapsed * *rows_per_second).floor() as u64;
            let count = target.saturating_sub(*generated);
            if count == 0 {
                return Ok((Vec::new(), false));
            }
            let base = *generated;
            *generated = target;
            let schema = rate_schema();
            let timestamps: Vec<i64> = (0..count)
                .map(|i| {
                    let offset_micros = ((base + i) as f64 / *rows_per_second * 1_000_000.0) as i64;
                    let start_micros = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_micros() as i64)
                        .unwrap_or(0);
                    start_micros + offset_micros
                })
                .collect();
            let values: Vec<i64> = (base..base + count).map(|i| i as i64).collect();
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(TimestampMicrosecondArray::from(timestamps).with_timezone("UTC")) as ArrayRef,
                    Arc::new(Int64Array::from(values)) as ArrayRef,
                ],
            )
            .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))?;
            Ok((vec![batch], false))
        }
        SourceKind::Files {
            format,
            options,
            paths,
            schema,
            seen,
            to_clean,
            tag_files,
        } => {
            let mut files = Vec::new();
            for root in paths {
                let root_path = std::path::Path::new(root);
                if root_path.is_file() {
                    files.push(root_path.to_path_buf());
                } else {
                    collect_files(root_path, &mut files);
                }
            }
            // Spark's FileStreamSource options; the reader never sees them.
            let option = |name: &str| {
                options
                    .iter()
                    .find(|(key, _)| key.eq_ignore_ascii_case(name))
                    .map(|(_, value)| value.as_str())
            };
            let flag = |name: &str| option(name).is_some_and(|value| value.eq_ignore_ascii_case("true"));
            let max_files = option("maxFilesPerTrigger").and_then(|value| value.trim().parse::<usize>().ok());
            let (latest_first, file_name_only) = (flag("latestFirst"), flag("fileNameOnly"));
            let clean = option("cleanSource").unwrap_or("off").to_ascii_lowercase();
            let archive = option("sourceArchiveDir").map(std::path::PathBuf::from);
            let reader_options: HashMap<String, String> = options
                .iter()
                .filter(|(key, _)| {
                    !STREAMING_FILE_SOURCE_OPTIONS
                        .iter()
                        .any(|name| key.eq_ignore_ascii_case(name))
                })
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            // Oldest first (newest with latestFirst), as Spark orders by
            // modification time.
            let modified = |file: &std::path::PathBuf| {
                std::fs::metadata(file).and_then(|meta| meta.modified()).ok()
            };
            files.sort_by(|left, right| modified(left).cmp(&modified(right)).then(left.cmp(right)));
            if latest_first {
                files.reverse();
            }
            let seen_names: HashSet<_> = if file_name_only {
                seen.iter().filter_map(|file| file.file_name().map(|name| name.to_owned())).collect()
            } else {
                HashSet::new()
            };
            let fresh: Vec<_> = files
                .into_iter()
                .filter(|file| {
                    !seen.contains(file)
                        && !(file_name_only
                            && file.file_name().is_some_and(|name| seen_names.contains(name)))
                })
                .take(max_files.filter(|max| *max > 0).unwrap_or(usize::MAX))
                .collect();
            if fresh.is_empty() {
                return Ok((Vec::new(), true));
            }
            // Spark commits (and cleans) a batch's files when the next data
            // batch starts.
            for file in to_clean.drain(..) {
                // Never delete or move through a symlink swapped in since the read.
                if std::fs::symlink_metadata(&file).map_or(true, |meta| !meta.is_file()) {
                    continue;
                }
                match (clean.as_str(), &archive) {
                    ("delete", _) => {
                        let _ = std::fs::remove_file(&file);
                    }
                    ("archive", Some(archive)) => {
                        let target = archive.join(file.strip_prefix("/").unwrap_or(&file));
                        if let Some(parent) = target.parent() {
                            let _ = std::fs::create_dir_all(parent);
                        }
                        let _ = std::fs::rename(&file, &target);
                    }
                    _ => {}
                }
            }
            if clean != "off" {
                to_clean.extend(fresh.iter().cloned());
            }
            let mut batches = Vec::new();
            for file in &fresh {
                seen.insert(file.clone());
                let query = session
                    .read_data_source(
                        format,
                        &file.to_string_lossy(),
                        &reader_options,
                        schema.as_deref().filter(|text| !text.trim().is_empty()),
                    )
                    .await?;
                let query = if *tag_files {
                    crate::input_file::tag_file(query, file)?
                } else {
                    query
                };
                batches.extend(query.collect().await.map_err(ConnectError::Sql)?);
            }
            Ok((batches, false))
        }
        SourceKind::TableSnapshot {
            relation,
            emitted,
            previous_snapshot,
        } => {
            let query = session.plan_relation(relation).await?;
            let schema = query.arrow_schema();
            let all_batches = query
                .collect()
                .await
                .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))?;
            let batch = datafusion::arrow::compute::concat_batches(&schema, &all_batches)
                .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))?;
            let new_rows = append_only_snapshot_rows(&batch, previous_snapshot.as_ref())?;
            *emitted = batch.num_rows();
            *previous_snapshot = Some(batch);
            if new_rows.num_rows() == 0 {
                return Ok((Vec::new(), true));
            }
            Ok((vec![new_rows], false))
        }
        SourceKind::Cdc {
            identifier,
            options,
            root,
            last_version,
        } => {
            if root.is_none() {
                *root = Some(session.resolve_changes_root(identifier)?);
            }
            let root_path = root.clone().expect("resolved above");
            let mut cdf_options = crate::parse_cdf_options(options)?;
            if let Some(last) = *last_version {
                cdf_options.start_version = Some(last + 1);
                cdf_options.start_ts_ms = None;
            }
            let (_schema, batches, latest) = session
                .sql
                .read_delta_cdf(&root_path.to_string_lossy(), &cdf_options)
                .await
                .map_err(ConnectError::Sql)?;
            *last_version = Some(latest);
            let exhausted = batches.iter().map(|b| b.num_rows()).sum::<usize>() == 0;
            Ok((batches, exhausted))
        }
        SourceKind::PythonDataSource {
            ds,
            options,
            explicit_schema,
            current_offset_json,
            pending_commit_offset_json,
        } => {
            let (end_offset_json, batches, has_data) = session
                .read_python_datasource_stream_batch(
                    ds,
                    options,
                    explicit_schema.as_deref(),
                    current_offset_json.as_deref(),
                )
                .await?;
            if !has_data {
                return Ok((Vec::new(), true));
            }
            *current_offset_json = Some(end_offset_json.clone());
            *pending_commit_offset_json = Some(end_offset_json);
            Ok((batches, false))
        }
    }
}

/// `options` without the streaming file source's own options.
pub(crate) fn without_file_source_options(
    options: &HashMap<String, String>,
) -> HashMap<String, String> {
    options
        .iter()
        .filter(|(key, _)| {
            !STREAMING_FILE_SOURCE_OPTIONS
                .iter()
                .any(|name| name.eq_ignore_ascii_case(key))
        })
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

/// Options of Spark's streaming file source (not passed to the reader).
const STREAMING_FILE_SOURCE_OPTIONS: [&str; 9] = [
    "maxFilesPerTrigger",
    "maxBytesPerTrigger",
    "latestFirst",
    "maxFileAge",
    "fileNameOnly",
    "cleanSource",
    "sourceArchiveDir",
    "maxCachedFiles",
    "discardCachedInputRatio",
];

async fn execute_append_aggregate(
    session: &ConnectSession,
    input_relation: &proto::Relation,
    batches: Vec<RecordBatch>,
    spec: &AppendAggregateSpec,
) -> Result<Vec<RecordBatch>, ConnectError> {
    let Some(window) = &spec.window else {
        return execute_remainder(session, input_relation, batches).await;
    };
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    let internal = STREAM_WINDOW_COLUMN.to_owned();
    let materialized = batches;
    let mut rewritten = input_relation.clone();
    let Some(proto::relation::RelType::Aggregate(aggregate)) =
        innermost_aggregate_mut(&mut rewritten).and_then(|r| r.rel_type.as_mut())
    else {
        return Err(ConnectError::UnsupportedPlan(
            "window requires a direct aggregate".into(),
        ));
    };
    let key = &mut aggregate.grouping_expressions[window.grouping_index];
    let attribute = proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
            proto::expression::UnresolvedAttribute {
                unparsed_identifier: internal,
                ..Default::default()
            },
        )),
    };
    if let Some(proto::expression::ExprType::Alias(alias)) = &mut key.expr_type {
        alias.expr = Some(Box::new(attribute));
    } else {
        let name = match window.kind {
            WindowKind::Time { .. } => "window",
            WindowKind::Session { .. } => "session_window",
        };
        key.expr_type = Some(proto::expression::ExprType::Alias(Box::new(
            proto::expression::Alias {
                expr: Some(Box::new(attribute)),
                name: vec![name.into()],
                metadata: None,
            },
        )));
    }
    execute_remainder(session, &rewritten, materialized).await
}

async fn execute_remainder(
    session: &ConnectSession,
    input_relation: &proto::Relation,
    batches: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, ConnectError> {
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    let schema = batches[0].schema();
    let local = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::LocalRelation(
            proto::LocalRelation {
                data: Some(encode_batches(&schema, &batches)?),
                schema: None,
            },
        )),
    };
    let mut watermark = None;
    let mut dedup = None;
    let rewritten = rewrite_source(input_relation, &local, &mut watermark, &mut dedup);
    session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(rewritten)),
            }),
            ..Default::default()
        })
        .await
}

async fn write_sink(
    session: &ConnectSession,
    sink_format: &str,
    _output_mode: &str,
    query_name: &str,
    sink_path: &str,
    table_name: &Option<String>,
    partitioning: &[String],
    clustering: &[String],
    options: &HashMap<String, String>,
    batches: Vec<RecordBatch>,
    replace: bool,
    foreach_batch: &Option<(Vec<u8>, String)>,
    foreach_writer: &Option<(Vec<u8>, String)>,
    batch_id: u64,
    checkpoint_fingerprint: Option<&str>,
) -> Result<(), ConnectError> {
    let partitioned_root = local_partitioned_file_batch_output_root(
        checkpoint_fingerprint,
        _output_mode,
        sink_format,
        sink_path,
        table_name,
        partitioning,
        clustering,
        options,
    );
    // Spark's file sink logs a batch without rows too (no file).
    if batches.iter().all(|batch| batch.num_rows() == 0) {
        let file = local_file_batch_output_path(
            checkpoint_fingerprint,
            _output_mode,
            sink_format,
            sink_path,
            table_name,
            partitioning,
            clustering,
            options,
            batch_id,
        );
        let root = partitioned_root
            .clone()
            .or_else(|| file.and_then(|file| file.parent().map(std::path::Path::to_path_buf)));
        if let (Some(root), Some(fingerprint)) = (root, checkpoint_fingerprint) {
            if !sink_log_has_batch(&root, batch_id, fingerprint)? {
                std::fs::create_dir_all(&root).map_err(|error| {
                    ConnectError::UnsupportedPlan(format!(
                        "cannot create streaming sink directory {}: {error}",
                        root.display()
                    ))
                })?;
                write_sink_log(&root, batch_id, &[])?;
            }
            return Ok(());
        }
    }
    if batches.is_empty() {
        return Ok(());
    }
    if let Some((command, python_ver)) = foreach_batch {
        if python_ver == SCALA_FUNCTION {
            return run_scala_foreach(session, "scala_foreach_batch:", command, batch_id, &batches).await;
        }
        return run_foreach_worker(command, python_ver, true, batch_id, &batches).await;
    }
    if let Some((command, python_ver)) = foreach_writer {
        if python_ver == SCALA_FUNCTION {
            return run_scala_foreach(session, "scala_foreach_writer:", command, batch_id, &batches).await;
        }
        return run_foreach_worker(command, python_ver, false, batch_id, &batches).await;
    }
    if let Some(output_root) = partitioned_root {
        return write_checkpointed_local_partitioned_file_batch(
            session,
            sink_format,
            &output_root,
            partitioning,
            options,
            batches,
            batch_id,
            checkpoint_fingerprint.expect("partitioned path requires a checkpoint fingerprint"),
        )
        .await;
    }
    if let Some(output_path) = local_file_batch_output_path(
        checkpoint_fingerprint,
        _output_mode,
        sink_format,
        sink_path,
        table_name,
        partitioning,
        clustering,
        options,
        batch_id,
    ) {
        return write_checkpointed_local_file_batch(
            session,
            sink_format,
            &output_path,
            options,
            batches,
            batch_id,
            checkpoint_fingerprint.expect("path requires a checkpoint fingerprint"),
        )
        .await;
    }
    match sink_format {
        "memory" => {
            if query_name.is_empty() {
                return Err(ConnectError::UnsupportedPlan(
                    "memory streaming sink requires a queryName".into(),
                ));
            }
            // Accumulate across triggers by re-registering the union:
            // read existing temp table batches if present.
            let existing: Vec<RecordBatch> = match session.sql.table(query_name).await {
                Ok(existing_query) => existing_query.collect().await.unwrap_or_default(),
                Err(_) => Vec::new(),
            };
            let mut all = if replace { Vec::new() } else { existing };
            all.extend(batches);
            if let Some(first) = all.first() {
                let schema = first.schema();
                register_memory_table(session, query_name, &schema, &all).await?;
            }
            Ok(())
        }
        "console" => {
            for batch in &batches {
                eprintln!("streaming console batch:\n{batch:?}");
            }
            Ok(())
        }
        // Spark's NoopTable: the batch runs, its rows are dropped.
        "noop" => Ok(()),
        "table" => {
            let table = table_name.as_deref().ok_or_else(|| {
                ConnectError::UnsupportedPlan("table streaming sink requires a table name".into())
            })?;
            let schema = batches[0].schema();
            let local = proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::LocalRelation(
                    proto::LocalRelation {
                        data: Some(encode_batches(&schema, &batches)?),
                        schema: None,
                    },
                )),
            };
            let write = proto::WriteOperation {
                input: Some(local),
                source: Some(String::new()),
                save_type: Some(proto::write_operation::SaveType::Table(
                    proto::write_operation::SaveTable {
                        table_name: table.to_string(),
                        save_method:
                            proto::write_operation::save_table::TableSaveMethod::SaveAsTable as i32,
                    },
                )),
                mode: if replace {
                    proto::write_operation::SaveMode::Overwrite as i32
                } else {
                    proto::write_operation::SaveMode::Append as i32
                },
                partitioning_columns: partitioning.to_vec(),
                clustering_columns: clustering.to_vec(),
                options: crate::ordered_options(options),
                ..Default::default()
            };
            session.execute_write_operation(&write).await
        }
        format => {
            let path = if !sink_path.is_empty() {
                sink_path.to_string()
            } else {
                options
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                    .map(|(_, v)| v.clone())
                    .unwrap_or_default()
            };
            if path.is_empty() {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "streaming sink format {format:?} requires a path"
                )));
            }
            let schema = batches[0].schema();
            let local = proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::LocalRelation(
                    proto::LocalRelation {
                        data: Some(encode_batches(&schema, &batches)?),
                        schema: None,
                    },
                )),
            };
            let write = proto::WriteOperation {
                input: Some(local),
                source: Some(format.to_string()),
                save_type: Some(proto::write_operation::SaveType::Path(path)),
                mode: if replace {
                    proto::write_operation::SaveMode::Overwrite as i32
                } else {
                    proto::write_operation::SaveMode::Append as i32
                },
                partitioning_columns: partitioning.to_vec(),
                clustering_columns: clustering.to_vec(),
                options: crate::ordered_options(options),
                ..Default::default()
            };
            session.execute_write_operation(&write).await
        }
    }
}

fn local_file_batch_output_path(
    checkpoint_fingerprint: Option<&str>,
    output_mode: &str,
    sink_format: &str,
    sink_path: &str,
    table_name: &Option<String>,
    partitioning: &[String],
    clustering: &[String],
    options: &HashMap<String, String>,
    batch_id: u64,
) -> Option<std::path::PathBuf> {
    let fingerprint = checkpoint_fingerprint?;
    if !output_mode.eq_ignore_ascii_case("append")
        || table_name.is_some()
        || !partitioning.is_empty()
        || !clustering.is_empty()
    {
        return None;
    }
    let format = sink_format.to_ascii_lowercase();
    let extension = match format.as_str() {
        "parquet" if options.is_empty() => "snappy.parquet",
        "csv" => "csv",
        "json" if options.is_empty() => "json",
        "orc" if options.is_empty() => "orc",
        "text" => {
            if options.keys().any(|key| {
                !key.eq_ignore_ascii_case("compression") && !key.eq_ignore_ascii_case("lineSep")
            }) {
                return None;
            }
            let compressed = options.iter().any(|(key, value)| {
                key.eq_ignore_ascii_case("compression")
                    && (value.eq_ignore_ascii_case("gzip")
                        || value.eq_ignore_ascii_case("gzipcodec"))
            });
            if compressed { "txt.gz" } else { "txt" }
        }
        _ => return None,
    };
    let sink_path = if sink_path.is_empty() {
        options
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case("path"))
            .map(|(_, value)| value.as_str())?
    } else {
        sink_path
    };
    let local_path = sink_path.strip_prefix("file://").unwrap_or(sink_path);
    if local_path.is_empty() || local_path.contains("://") {
        return None;
    }
    // Spark's name; the uuid comes from the batch, so a replay overwrites.
    let job = sink_batch_uuid(fingerprint, batch_id);
    Some(std::path::Path::new(local_path).join(format!("part-00000-{job}-c000.{extension}")))
}

/// A uuid-shaped id fixed by the query and batch.
fn sink_batch_uuid(fingerprint: &str, batch_id: u64) -> String {
    let digest = Sha256::digest(format!("{fingerprint}\0{batch_id}").as_bytes());
    let hex: String = digest[..16].iter().map(|byte| format!("{byte:02x}")).collect();
    format!("{}-{}-{}-{}-{}", &hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..32])
}

/// Spark's file sink log, `<sink>/_spark_metadata/<batch>`: `v1`, then one
/// JSON entry per file written by the batch. Every tenth batch (9, 19, ...)
/// is `<batch>.compact` and lists every file so far, as Spark reads it.
const SINK_LOG_COMPACT_INTERVAL: u64 = 10;

/// Whether the log records `batch_id` as written by this query (its files
/// carry the batch uuid, or it wrote none). A plain entry for the batch
/// listing only other files is an error: the sink directory is shared.
/// ponytail: a `.compact` entry also lists earlier batches, so it is taken
/// as ours; per-batch ownership would need a marker Spark does not write.
fn sink_log_has_batch(
    root: &std::path::Path,
    batch_id: u64,
    fingerprint: &str,
) -> Result<bool, ConnectError> {
    let Some(entries) = sink_log_entries(root, batch_id)? else {
        return Ok(false);
    };
    let job = format!("-{}", sink_batch_uuid(fingerprint, batch_id));
    let compact = (batch_id + 1) % SINK_LOG_COMPACT_INTERVAL == 0;
    if compact || entries.is_empty() || entries.iter().any(|line| line.contains(&job)) {
        return Ok(true);
    }
    Err(ConnectError::UnsupportedPlan(format!(
        "streaming sink log {} already holds batch {batch_id} of another query",
        root.join("_spark_metadata").display()
    )))
}

/// The entries of a logged batch; `None` when the batch has no log file.
fn sink_log_entries(
    root: &std::path::Path,
    batch_id: u64,
) -> Result<Option<Vec<String>>, ConnectError> {
    let dir = root.join("_spark_metadata");
    let name = if (batch_id + 1) % SINK_LOG_COMPACT_INTERVAL == 0 {
        format!("{batch_id}.compact")
    } else {
        batch_id.to_string()
    };
    let text = match std::fs::read_to_string(dir.join(&name)) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(ConnectError::UnsupportedPlan(format!(
                "cannot read streaming sink log {name}: {error}"
            )));
        }
    };
    let mut lines = text.lines();
    if lines.next() != Some("v1") {
        return Err(ConnectError::UnsupportedPlan(format!(
            "streaming sink log {name} is not a v1 log"
        )));
    }
    Ok(Some(lines.filter(|line| !line.is_empty()).map(str::to_owned).collect()))
}

fn write_sink_log(
    root: &std::path::Path,
    batch_id: u64,
    files: &[std::path::PathBuf],
) -> Result<(), ConnectError> {
    let error = |what: &str, error: std::io::Error| {
        ConnectError::UnsupportedPlan(format!("cannot {what} streaming sink log: {error}"))
    };
    let mut lines = Vec::new();
    let compact = (batch_id + 1) % SINK_LOG_COMPACT_INTERVAL == 0;
    if compact {
        let first = batch_id + 1 - SINK_LOG_COMPACT_INTERVAL;
        // From the latest compaction point present (normally the previous
        // one; batches the query never ran leave gaps), then every batch.
        let mut start = 0;
        let mut point = first;
        while point >= SINK_LOG_COMPACT_INTERVAL {
            point -= SINK_LOG_COMPACT_INTERVAL;
            if let Some(previous) = sink_log_entries(root, point + SINK_LOG_COMPACT_INTERVAL - 1)? {
                lines.extend(previous);
                start = point + SINK_LOG_COMPACT_INTERVAL;
                break;
            }
        }
        for batch in start..batch_id {
            if (batch + 1) % SINK_LOG_COMPACT_INTERVAL != 0 {
                lines.extend(sink_log_entries(root, batch)?.unwrap_or_default());
            }
        }
    }
    for file in files {
        let path = std::fs::canonicalize(file).map_err(|e| error("resolve", e))?;
        let meta = std::fs::metadata(&path).map_err(|e| error("stat", e))?;
        let modified = meta
            .modified()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0, |time| time.as_millis());
        let url = serde_json::Value::String(format!("file://{}", path.display()));
        lines.push(format!(
            r#"{{"path":{url},"size":{},"isDir":false,"modificationTime":{modified},"blockReplication":1,"blockSize":33554432,"action":"add"}}"#,
            meta.len()
        ));
    }
    let dir = root.join("_spark_metadata");
    std::fs::create_dir_all(&dir).map_err(|e| error("create", e))?;
    let name = if compact { format!("{batch_id}.compact") } else { batch_id.to_string() };
    let temporary = dir.join(format!(".{name}.{}.tmp", uuid::Uuid::new_v4()));
    let mut text = String::from("v1");
    for line in &lines {
        text.push('\n');
        text.push_str(line);
    }
    let result = (|| -> std::io::Result<()> {
        use std::io::Write as _;
        let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(&temporary)?;
        file.write_all(text.as_bytes())?;
        file.sync_all()?;
        // No clobber: an entry already there (another query) stays.
        std::fs::hard_link(&temporary, dir.join(&name))?;
        std::fs::remove_file(&temporary)?;
        std::fs::File::open(&dir)?.sync_all()
    })();
    if let Err(e) = result {
        let _ = std::fs::remove_file(&temporary);
        return Err(error("write", e));
    }
    Ok(())
}

fn local_partitioned_file_batch_output_root(
    checkpoint_fingerprint: Option<&str>,
    output_mode: &str,
    sink_format: &str,
    sink_path: &str,
    table_name: &Option<String>,
    partitioning: &[String],
    clustering: &[String],
    options: &HashMap<String, String>,
) -> Option<std::path::PathBuf> {
    if checkpoint_fingerprint.is_none() {
        return None;
    }
    if !output_mode.eq_ignore_ascii_case("append")
        || table_name.is_some()
        || partitioning.is_empty()
        || !clustering.is_empty()
    {
        return None;
    }
    match sink_format.to_ascii_lowercase().as_str() {
        "parquet" if options.is_empty() => {}
        "json" => {
            super::spark_json_writer_options(options, "UTC".to_owned()).ok()?;
        }
        "csv" => {
            super::spark_csv_writer_options(options, "UTC".to_owned()).ok()?;
        }
        // The native ORC and text writers currently reject partition columns.
        _ => return None,
    }
    let sink_path = if sink_path.is_empty() {
        options
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case("path"))
            .map(|(_, value)| value.as_str())?
    } else {
        sink_path
    };
    let local_path = sink_path.strip_prefix("file://").unwrap_or(sink_path);
    if local_path.is_empty() || local_path.contains("://") {
        return None;
    }
    Some(std::path::PathBuf::from(local_path))
}

fn local_partitioned_file_batch_is_committed(
    checkpoint_fingerprint: &str,
    output_root: &std::path::Path,
    batch_id: u64,
) -> Result<bool, ConnectError> {
    sink_log_has_batch(output_root, batch_id, checkpoint_fingerprint)
}

async fn write_checkpointed_local_partitioned_file_batch(
    session: &ConnectSession,
    sink_format: &str,
    output_root: &std::path::Path,
    partitioning: &[String],
    options: &HashMap<String, String>,
    batches: Vec<RecordBatch>,
    batch_id: u64,
    checkpoint_fingerprint: &str,
) -> Result<(), ConnectError> {
    if local_partitioned_file_batch_is_committed(checkpoint_fingerprint, output_root, batch_id)? {
        return Ok(());
    }
    let parent = output_root
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."));
    std::fs::create_dir_all(parent).map_err(|error| {
        ConnectError::UnsupportedPlan(format!(
            "cannot create parent of streaming output {}: {error}",
            output_root.display()
        ))
    })?;
    std::fs::create_dir_all(output_root).map_err(|error| {
        ConnectError::UnsupportedPlan(format!(
            "cannot create partitioned streaming output {}: {error}",
            output_root.display()
        ))
    })?;
    let stream_key = URL_SAFE_NO_PAD.encode(Sha256::digest(checkpoint_fingerprint.as_bytes()));
    let job = sink_batch_uuid(checkpoint_fingerprint, batch_id);
    let staging_root = parent.join(format!(
        ".spark-rust-stream-{stream_key}-{batch_id:020}.partitioned.staging"
    ));
    if staging_root.exists() {
        std::fs::remove_dir_all(&staging_root).map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "cannot remove incomplete partitioned streaming batch {}: {error}",
                staging_root.display()
            ))
        })?;
    }
    let schema = batches[0].schema();
    let local = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::LocalRelation(
            proto::LocalRelation {
                data: Some(encode_batches(&schema, &batches)?),
                schema: None,
            },
        )),
    };
    let write = proto::WriteOperation {
        input: Some(local),
        source: Some(sink_format.to_string()),
        save_type: Some(proto::write_operation::SaveType::Path(
            staging_root.to_string_lossy().into_owned(),
        )),
        mode: proto::write_operation::SaveMode::Append as i32,
        partitioning_columns: partitioning.to_vec(),
        options: crate::ordered_options(options),
        ..Default::default()
    };
    if let Err(error) = session.execute_write_operation(&write).await {
        let _ = std::fs::remove_dir_all(&staging_root);
        return Err(error);
    }
    let mut staged_files = Vec::new();
    collect_partitioned_stream_files(&staging_root, &staging_root, &mut staged_files)?;
    staged_files.sort();
    let mut published_relatives = Vec::with_capacity(staged_files.len());
    for (index, staged_file) in staged_files.iter().enumerate() {
        let relative = staged_file.strip_prefix(&staging_root).map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "partitioned streaming staging path escaped its root: {error}"
            ))
        })?;
        if relative.is_absolute()
            || relative
                .components()
                .any(|component| matches!(component, std::path::Component::ParentDir))
        {
            return Err(ConnectError::UnsupportedPlan(
                "partitioned streaming writer produced a path outside its staging directory".into(),
            ));
        }
        let relative_parent = relative
            .parent()
            .unwrap_or_else(|| std::path::Path::new(""));
        // The batch writer's `...c000.<codec>.<format>` suffix, kept.
        let extension = staged_file
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| {
                name.split_once("c000.")
                    .or_else(|| name.rsplit_once('.'))
                    .map(|(_, extension)| extension)
            })
            .unwrap_or("data");
        let filename = format!("part-{index:05}-{job}.c000.{extension}");
        let output_relative = relative_parent.join(filename);
        let destination = output_root.join(&output_relative);
        if let Some(directory) = destination.parent() {
            std::fs::create_dir_all(directory).map_err(|error| {
                ConnectError::UnsupportedPlan(format!(
                    "cannot create partition directory {}: {error}",
                    directory.display()
                ))
            })?;
        }
        std::fs::File::open(staged_file)
            .and_then(|file| file.sync_all())
            .map_err(|error| {
                ConnectError::UnsupportedPlan(format!(
                    "cannot sync staged partitioned streaming file {}: {error}",
                    staged_file.display()
                ))
            })?;
        std::fs::rename(staged_file, &destination).map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "cannot atomically publish partitioned streaming file {}: {error}",
                destination.display()
            ))
        })?;
        if let Some(directory) = destination.parent() {
            std::fs::File::open(directory)
                .and_then(|directory| directory.sync_all())
                .map_err(|error| {
                    ConnectError::UnsupportedPlan(format!(
                        "cannot sync partition directory {}: {error}",
                        directory.display()
                    ))
                })?;
        }
        published_relatives.push(output_relative.to_string_lossy().into_owned());
    }
    remove_stale_partitioned_batch_files(output_root, &format!("-{job}."), &published_relatives)?;
    std::fs::File::open(output_root)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "cannot sync partitioned streaming output {}: {error}",
                output_root.display()
            ))
        })?;
    let published: Vec<_> = published_relatives.iter().map(|relative| output_root.join(relative)).collect();
    write_sink_log(output_root, batch_id, &published)?;
    let _ = std::fs::remove_dir_all(&staging_root);
    Ok(())
}

fn collect_partitioned_stream_files(
    root: &std::path::Path,
    directory: &std::path::Path,
    files: &mut Vec<std::path::PathBuf>,
) -> Result<(), ConnectError> {
    let entries = std::fs::read_dir(directory).map_err(|error| {
        ConnectError::UnsupportedPlan(format!(
            "cannot list partitioned streaming directory {}: {error}",
            directory.display()
        ))
    })?;
    for entry in entries {
        let entry = entry.map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "cannot read partitioned streaming directory {}: {error}",
                directory.display()
            ))
        })?;
        let path = entry.path();
        let file_type = entry.file_type().map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "cannot inspect staged streaming path {}: {error}",
                path.display()
            ))
        })?;
        if file_type.is_dir() {
            if path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with('_') || name.starts_with('.'))
            {
                continue;
            }
            collect_partitioned_stream_files(root, &path, files)?;
        } else if file_type.is_file()
            && path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| !name.starts_with('_') && !name.starts_with('.'))
        {
            if !path.starts_with(root) {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "staged streaming path escaped {}",
                    root.display()
                )));
            }
            files.push(path);
        }
    }
    Ok(())
}

/// Removes files of this batch (`marker` in the name) left by an earlier
/// attempt and not in `keep`.
fn remove_stale_partitioned_batch_files(
    output_root: &std::path::Path,
    marker: &str,
    keep: &[String],
) -> Result<(), ConnectError> {
    let mut files = Vec::new();
    collect_partitioned_stream_files(output_root, output_root, &mut files)?;
    for file in files {
        let Some(name) = file.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if name.starts_with("part-") && name.contains(marker) {
            let relative = file.strip_prefix(output_root).map_err(|error| {
                ConnectError::UnsupportedPlan(format!(
                    "cannot resolve partition output path: {error}"
                ))
            })?;
            if !keep
                .iter()
                .any(|path| std::path::Path::new(path) == relative)
            {
                std::fs::remove_file(&file).map_err(|error| {
                    ConnectError::UnsupportedPlan(format!(
                        "cannot remove stale streaming batch file {}: {error}",
                        file.display()
                    ))
                })?;
            }
        }
    }
    Ok(())
}

async fn write_checkpointed_local_file_batch(
    session: &ConnectSession,
    sink_format: &str,
    output_path: &std::path::Path,
    options: &HashMap<String, String>,
    batches: Vec<RecordBatch>,
    batch_id: u64,
    checkpoint_fingerprint: &str,
) -> Result<(), ConnectError> {
    if local_file_batch_is_committed(checkpoint_fingerprint, output_path, batch_id)? {
        return Ok(());
    }
    let output_dir = output_path.parent().ok_or_else(|| {
        ConnectError::UnsupportedPlan("streaming sink path must have a parent directory".into())
    })?;
    std::fs::create_dir_all(output_dir).map_err(|error| {
        ConnectError::UnsupportedPlan(format!(
            "cannot create streaming sink directory {}: {error}",
            output_dir.display()
        ))
    })?;
    let stream_key = URL_SAFE_NO_PAD.encode(Sha256::digest(checkpoint_fingerprint.as_bytes()));
    let stem = format!(".spark-rust-stream-{stream_key}-{batch_id:020}.staging");
    let local_relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::LocalRelation(
            proto::LocalRelation {
                data: Some(encode_batches(&batches[0].schema(), &batches)?),
                schema: None,
            },
        )),
    };
    let result: Result<std::path::PathBuf, ConnectError> = async {
        let query = session.plan_relation(&local_relation).await?;
        let format = sink_format.to_ascii_lowercase();
        if format == "text" {
            let staging_dir = output_dir.join(&stem);
            if staging_dir.exists() {
                std::fs::remove_dir_all(&staging_dir).map_err(|error| {
                    ConnectError::UnsupportedPlan(format!(
                        "cannot remove incomplete streaming text batch {}: {error}",
                        staging_dir.display()
                    ))
                })?;
            }
            let line_sep = options
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case("lineSep"))
                .map(|(_, value)| value.as_str())
                .unwrap_or("\n");
            let compression = options
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case("compression"))
                .map(|(_, value)| value.as_str());
            query
                .write_text_with_options(&staging_dir.to_string_lossy(), line_sep, compression)
                .await?;
            let file_name = output_path
                .file_name()
                .and_then(|value| value.to_str())
                .unwrap_or("part.txt");
            let extension = if file_name.ends_with(".txt.gz") {
                "txt.gz"
            } else {
                "txt"
            };
            let staged_file = engine_sql::text_part_file(&staging_dir)
                .unwrap_or_else(|| staging_dir.join(format!("part-00000.{extension}")));
            if !staged_file.is_file() {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "streaming text writer did not create {}",
                    staged_file.display()
                )));
            }
            Ok(staged_file)
        } else {
            let extension = output_path
                .file_name()
                .and_then(|value| value.to_str())
                .and_then(|value| value.rsplit_once('.').map(|(_, extension)| extension))
                .unwrap_or("data");
            let staging_file = output_dir.join(format!("{stem}.{extension}"));
            if staging_file.exists() {
                std::fs::remove_file(&staging_file).map_err(|error| {
                    ConnectError::UnsupportedPlan(format!(
                        "cannot remove incomplete streaming batch {}: {error}",
                        staging_file.display()
                    ))
                })?;
            }
            match format.as_str() {
                "parquet" | "csv" | "json" => {
                    let session_tz = session
                        .sql
                        .get_spark_config("spark.sql.session.timeZone")
                        .unwrap_or_else(|| "UTC".to_owned());
                    let spark_csv = if format == "csv" {
                        Some(super::spark_csv_writer_options(options, session_tz.clone())?)
                    } else {
                        None
                    };
                    let spark_json = if format == "json" {
                        Some(super::spark_json_writer_options(options, session_tz)?)
                    } else {
                        None
                    };
                    query
                        .write_single_file_to_path_with_spark_options(
                            &format,
                            &staging_file.to_string_lossy(),
                            spark_csv.as_ref(),
                            spark_json.as_ref(),
                        )
                        .await?;
                }
                "orc" => {
                    query.write_orc(&staging_file.to_string_lossy()).await?;
                }
                _ => unreachable!("format checked before selecting transactional sink"),
            }
            if !staging_file.is_file() {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "streaming {format} writer did not create {}",
                    staging_file.display()
                )));
            }
            Ok(staging_file)
        }
    }
    .await;
    let staged_file = match result {
        Ok(path) => path,
        Err(error) => {
            let _ = std::fs::remove_file(output_dir.join(format!("{stem}.parquet")));
            let _ = std::fs::remove_file(output_dir.join(format!("{stem}.csv")));
            let _ = std::fs::remove_file(output_dir.join(format!("{stem}.json")));
            let _ = std::fs::remove_file(output_dir.join(format!("{stem}.orc")));
            let _ = std::fs::remove_dir_all(output_dir.join(&stem));
            return Err(error);
        }
    };
    if local_file_batch_is_committed(checkpoint_fingerprint, output_path, batch_id)? {
        let _ = std::fs::remove_file(&staged_file);
        let _ = std::fs::remove_dir_all(output_dir.join(&stem));
        return Ok(());
    }
    let sync_result = std::fs::File::open(&staged_file).and_then(|file| file.sync_all());
    if let Err(error) = sync_result {
        let _ = std::fs::remove_file(&staged_file);
        let _ = std::fs::remove_dir_all(output_dir.join(&stem));
        return Err(ConnectError::UnsupportedPlan(format!(
            "cannot sync staged streaming batch {}: {error}",
            staged_file.display()
        )));
    }
    if output_path.exists() {
        std::fs::remove_file(output_path).map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "cannot replace uncommitted streaming batch {}: {error}",
                output_path.display()
            ))
        })?;
    }
    std::fs::rename(&staged_file, output_path).map_err(|error| {
        ConnectError::UnsupportedPlan(format!(
            "cannot atomically publish streaming batch {}: {error}",
            output_path.display()
        ))
    })?;
    std::fs::File::open(output_dir)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "cannot sync streaming sink directory {}: {error}",
                output_dir.display()
            ))
        })?;
    write_sink_log(output_dir, batch_id, &[output_path.to_path_buf()])?;
    let _ = std::fs::remove_dir_all(output_dir.join(&stem));
    Ok(())
}

fn local_file_batch_is_committed(
    checkpoint_fingerprint: &str,
    output_path: &std::path::Path,
    batch_id: u64,
) -> Result<bool, ConnectError> {
    match output_path.parent() {
        Some(dir) => sink_log_has_batch(dir, batch_id, checkpoint_fingerprint),
        None => Ok(false),
    }
}

struct StateProgress {
    name: &'static str,
    total: usize,
    updated: usize,
    removed: usize,
    memory: usize,
}

struct BatchProgress {
    batch_id: u64,
    duration_ms: u64,
    input_rows: usize,
    output_rows: usize,
    /// (min, max, avg) event time in ms of the batch's input rows.
    event_time: Option<(i64, i64, i64)>,
    /// The batch's watermark when the plan has one.
    watermark_ms: Option<i64>,
    state: Option<StateProgress>,
    sources: Vec<String>,
    /// File-source log offsets (start, end), as Spark numbers data batches.
    log_offsets: (Option<u64>, u64),
    sink: String,
}

fn event_time_stats(
    batches: &[RecordBatch],
    column: &str,
) -> Result<Option<(i64, i64, i64)>, ConnectError> {
    let (mut min, mut max, mut sum, mut count) = (i64::MAX, i64::MIN, 0i128, 0i128);
    for batch in batches {
        let Ok(index) = batch.schema().index_of(column) else {
            continue;
        };
        for row in 0..batch.num_rows() {
            if let Some(ns) = timestamp_ns(batch.column(index), row)? {
                let ms = i64::try_from(ns.div_euclid(1_000_000)).unwrap_or(i64::MAX);
                (min, max, sum, count) = (min.min(ms), max.max(ms), sum + i128::from(ms), count + 1);
            }
        }
    }
    Ok((count > 0).then(|| (min, max, i64::try_from(sum / count).unwrap_or(0))))
}

/// Spark's source descriptions in `StreamingQueryProgress.sources`.
fn source_descriptions(source: &SourceKind) -> Vec<String> {
    match source {
        SourceKind::Static => Vec::new(),
        SourceKind::StreamJoin(join) => join
            .sides
            .iter()
            .flat_map(|side| source_descriptions(&side.source))
            .collect(),
        SourceKind::Union(union) => union
            .sides
            .iter()
            .flat_map(|side| source_descriptions(&side.source))
            .collect(),
        SourceKind::Files { paths, .. } => paths
            .iter()
            .map(|path| {
                let absolute = std::path::absolute(path)
                    .map(|path| path.to_string_lossy().trim_end_matches('/').to_owned())
                    .unwrap_or_else(|_| path.clone());
                format!("FileStreamSource[file:{absolute}]")
            })
            .collect(),
        SourceKind::Rate {
            rows_per_second, ..
        } => vec![format!(
            "RateStreamV2[rowsPerSecond={}, rampUpTimeSeconds=0, numPartitions=default",
            *rows_per_second as i64
        )],
        SourceKind::RateMicroBatch {
            rows_per_batch,
            start_ms,
            advance_ms,
            ..
        } => vec![format!(
            "RatePerMicroBatchStream[rowsPerBatch={rows_per_batch}, numPartitions=default, startTimestamp={start_ms}, advanceMillisPerBatch={advance_ms}]"
        )],
        SourceKind::TableSnapshot { .. } => vec!["StreamingTableSource".into()],
        SourceKind::Cdc { identifier, .. } => vec![format!("ChangeDataFeed[{identifier}]")],
        SourceKind::PythonDataSource { ds, .. } => {
            vec![format!("PythonDataSourceStream[{}]", ds.name)]
        }
    }
}

fn has_pending_source_commits(source: &SourceKind) -> bool {
    match source {
        SourceKind::PythonDataSource {
            pending_commit_offset_json,
            ..
        } => pending_commit_offset_json.is_some(),
        SourceKind::StreamJoin(join) => join
            .sides
            .iter()
            .any(|side| has_pending_source_commits(&side.source)),
        SourceKind::Union(union) => union
            .sides
            .iter()
            .any(|side| has_pending_source_commits(&side.source)),
        _ => false,
    }
}

/// Commit pending offsets for offset-aware streaming sources (such as Python
/// `DataSourceStreamReader.commit(end)`) once a micro-batch finishes cleanly.
async fn commit_source_offsets(
    session: &ConnectSession,
    source: &mut SourceKind,
) -> Result<(), ConnectError> {
    match source {
        SourceKind::PythonDataSource {
            ds,
            options,
            explicit_schema,
            current_offset_json,
            pending_commit_offset_json,
        } => {
            if let Some(end_offset) = pending_commit_offset_json.clone() {
                session
                    .commit_python_datasource_stream_offset(
                        ds,
                        options,
                        explicit_schema.as_deref(),
                        &end_offset,
                    )
                    .await?;
                *current_offset_json = Some(end_offset);
                *pending_commit_offset_json = None;
            }
        }
        SourceKind::StreamJoin(join) => {
            for side in &mut join.sides {
                Box::pin(commit_source_offsets(session, &mut side.source)).await?;
            }
        }
        SourceKind::Union(union) => {
            for side in &mut union.sides {
                Box::pin(commit_source_offsets(session, &mut side.source)).await?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn sink_description(sink_format: &str, sink_path: &str, table_name: &Option<String>) -> String {
    match sink_format {
        "memory" => "MemorySink".into(),
        "foreachBatch" => "ForeachBatchSink".into(),
        "foreach" => "ForeachWriterTable".into(),
        "console" => "org.apache.spark.sql.execution.streaming.ConsoleTable$".into(),
        "noop" => "org.apache.spark.sql.execution.datasources.noop.NoopTable$".into(),
        _ if table_name.is_some() => table_name.clone().unwrap_or_default(),
        _ => format!("FileSink[{sink_path}]"),
    }
}

fn progress_json(handle: &StreamingQueryHandle, batch: &BatchProgress) -> String {
    let now_millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    let seconds = (batch.duration_ms.max(1) as f64) / 1000.0;
    let mut event_time = serde_json::Map::new();
    if let Some((min, max, avg)) = batch.event_time {
        event_time.insert("min".into(), format_iso8601_z(min).into());
        event_time.insert("max".into(), format_iso8601_z(max).into());
        event_time.insert("avg".into(), format_iso8601_z(avg).into());
    }
    if let Some(watermark) = batch.watermark_ms {
        event_time.insert("watermark".into(), format_iso8601_z(watermark).into());
    }
    let state_operators: Vec<serde_json::Value> = batch
        .state
        .iter()
        .map(|state| {
            serde_json::json!({
                "operatorName": state.name,
                "numRowsTotal": state.total,
                "numRowsUpdated": state.updated,
                "allUpdatesTimeMs": 0,
                "numRowsRemoved": state.removed,
                "allRemovalsTimeMs": 0,
                "commitTimeMs": 0,
                "memoryUsedBytes": state.memory,
                "numRowsDroppedByWatermark": 0,
                "numShufflePartitions": 1,
                "numStateStoreInstances": 1,
                "customMetrics": {}
            })
        })
        .collect();
    let file_offset = |offset: Option<u64>| {
        offset.map_or(serde_json::Value::Null, |offset| {
            serde_json::Value::String(format!("{{\"logOffset\":{offset}}}"))
        })
    };
    let sources: Vec<serde_json::Value> = batch
        .sources
        .iter()
        .enumerate()
        .map(|(index, description)| {
            let rows = if index == 0 { batch.input_rows } else { 0 };
            serde_json::json!({
                "description": description,
                "startOffset": file_offset(batch.log_offsets.0),
                "endOffset": file_offset(Some(batch.log_offsets.1)),
                "latestOffset": serde_json::Value::Null,
                "numInputRows": rows,
                "inputRowsPerSecond": 0.0,
                "processedRowsPerSecond": rows as f64 / seconds,
                "metrics": {}
            })
        })
        .collect();
    serde_json::json!({
        "id": handle.id,
        "runId": handle.run_id,
        "name": handle.name,
        "timestamp": format_iso8601_z(now_millis),
        "batchId": batch.batch_id,
        "batchDuration": batch.duration_ms,
        "durationMs": {
            "addBatch": batch.duration_ms,
            "commitOffsets": 0,
            "getBatch": 0,
            "latestOffset": 0,
            "queryPlanning": 0,
            "triggerExecution": batch.duration_ms,
            "walCommit": 0
        },
        "eventTime": event_time,
        "stateOperators": state_operators,
        "sources": sources,
        "sink": {"description": batch.sink, "numOutputRows": batch.output_rows, "metrics": {}},
        "observedMetrics": {}
    })
    .to_string()
}

fn format_iso8601_z(epoch_millis: i64) -> String {
    let secs = epoch_millis.div_euclid(1000);
    let millis = epoch_millis.rem_euclid(1000);
    let days = secs.div_euclid(86400);
    let tod = secs.rem_euclid(86400);
    let (hour, minute, second) = (tod / 3600, (tod % 3600) / 60, tod % 60);
    // Civil-from-days (Howard Hinnant's algorithm).
    let z = days + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

const FOREACH_WORKER_SCRIPT: &str = r#"
import base64
import io
import json
import os
import sys
import traceback

import cloudpickle
import pyarrow as pa

spark = None
try:
    command_hex = sys.stdin.readline().strip()
    meta = json.loads(sys.stdin.readline())
    loaded = cloudpickle.loads(bytes.fromhex(command_hex))
    func = loaded[0] if isinstance(loaded, tuple) else loaded
    table = pa.ipc.open_stream(io.BytesIO(base64.b64decode(meta["ipc_b64"]))).read_all()
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.remote(meta["url"]).getOrCreate()
    df = spark.createDataFrame(table)
    if meta["is_batch"]:
        func(df, meta["batch_id"])
    else:
        rows = df.collect()
        result = func(0, iter(rows))
        if result is not None:
            for _ in result:
                pass
    print(json.dumps({"ok": True}), flush=True)
except BaseException:
    traceback.print_exc()
    if spark is not None:
        try:
            spark.stop()
        except Exception:
            pass
    os._exit(1)
if spark is not None:
    try:
        spark.stop()
    except Exception:
        pass
os._exit(0)
"#;

/// Marks a JVM client's foreach function (its payload is a serialized
/// `UdfPacket`, run by the JVM bridge) among the Python ones.
const SCALA_FUNCTION: &str = "__scala__";

/// A Scala/Java `foreachBatch` function or `foreach` writer: the JVM bridge
/// calls it with the batch as a DataFrame of a Spark Connect session to
/// this engine (as Spark's StreamingForeachBatchHelper / ForeachWriterTable
/// call them with the batch).
async fn run_scala_foreach(
    session: &ConnectSession,
    operation: &str,
    payload: &[u8],
    batch_id: u64,
    batches: &[RecordBatch],
) -> Result<(), ConnectError> {
    use base64::Engine as _;
    if session.is_restricted() {
        return Err(ConnectError::UnsupportedPlan(
            "[INSUFFICIENT_PERMISSIONS] Scala streaming functions are not available to this user".into(),
        ));
    }
    let url = std::env::var("SPARK_RUST_CONNECT_URL").map_err(|_| {
        ConnectError::UnsupportedPlan("SPARK_RUST_CONNECT_URL is not set; cannot run foreachBatch".into())
    })?;
    let batches = batches
        .iter()
        .map(crate::jvm_plugin::plain_string_types)
        .collect::<Result<Vec<_>, _>>()
        .map_err(ConnectError::Sql)?;
    let schema = batches[0].schema();
    let mut ipc = Vec::new();
    {
        let mut writer = datafusion::arrow::ipc::writer::StreamWriter::try_new(&mut ipc, &schema)?;
        for batch in &batches {
            writer.write(batch)?;
        }
        writer.finish()?;
    }
    let config = serde_json::json!({
        "payload": base64::engine::general_purpose::STANDARD.encode(payload),
        "url": url,
        "batchId": batch_id,
        // Only this session's uploaded classes (the bridge checks the path).
        "classDir": session.class_artifact_dir(),
    });
    crate::jvm_plugin::invoke_bridge_aux(
        &crate::jvm_plugin::bridge_endpoint(),
        operation,
        ipc,
        serde_json::to_vec(&config).unwrap_or_default(),
    )
    .await
    .map(|_| ())
    .map_err(|error| match error.find(crate::JVM_EXCEPTION_PREFIX) {
        Some(at) => ConnectError::UnsupportedPlan(error[at..].to_owned()),
        None => ConnectError::UnsupportedPlan(format!("foreachBatch function failed: {error}")),
    })
}

async fn run_foreach_worker(
    command: &[u8],
    python_ver: &str,
    is_batch: bool,
    batch_id: u64,
    batches: &[RecordBatch],
) -> Result<(), ConnectError> {
    let url = std::env::var("SPARK_RUST_CONNECT_URL").map_err(|_| {
        ConnectError::UnsupportedPlan(
            "SPARK_RUST_CONNECT_URL is not set; cannot start foreach worker".into(),
        )
    })?;
    let schema = batches[0].schema();
    let ipc = encode_batches(&schema, batches)?;
    let mut ipc_b64 = String::new();
    {
        const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        for chunk in ipc.chunks(3) {
            let b = [
                chunk[0],
                *chunk.get(1).unwrap_or(&0),
                *chunk.get(2).unwrap_or(&0),
            ];
            let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
            ipc_b64.push(ALPHABET[(n >> 18) as usize & 63] as char);
            ipc_b64.push(ALPHABET[(n >> 12) as usize & 63] as char);
            ipc_b64.push(if chunk.len() > 1 {
                ALPHABET[(n >> 6) as usize & 63] as char
            } else {
                '='
            });
            ipc_b64.push(if chunk.len() > 2 {
                ALPHABET[n as usize & 63] as char
            } else {
                '='
            });
        }
    }
    let meta = serde_json::json!({
        "batch_id": batch_id,
        "url": url,
        "ipc_b64": ipc_b64,
        "is_batch": is_batch,
    })
    .to_string();
    let command_owned = command.to_vec();
    let python_ver_owned = python_ver.to_string();
    // The worker subprocess wait is blocking IO; run it on the blocking
    // pool so a long-lived foreach worker cannot starve the runtime.
    tokio::task::spawn_blocking(move || {
        run_foreach_worker_blocking(&command_owned, &python_ver_owned, &meta)
    })
    .await
    .map_err(|error| {
        ConnectError::UnsupportedPlan(format!("foreach worker task failed: {error}"))
    })?
}

fn run_foreach_worker_blocking(
    command: &[u8],
    python_ver: &str,
    meta: &str,
) -> Result<(), ConnectError> {
    use std::io::Write as _;
    use std::process::Stdio;
    let executable =
        std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|| "python3".into());
    let mut child = crate::python_udf::worker_command(&executable)
        .arg("-c")
        .arg(FOREACH_WORKER_SCRIPT)
        .arg(python_ver)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "could not start foreachBatch worker using {executable:?}: {error}; set SPARK_RUST_PYTHON_EXECUTABLE to the matching Python interpreter"
            ))
        })?;
    {
        let mut stdin = child.stdin.take().ok_or_else(|| {
            ConnectError::UnsupportedPlan("foreach worker stdin unavailable".into())
        })?;
        for byte in command {
            write!(stdin, "{byte:02x}")
                .map_err(|e| ConnectError::UnsupportedPlan(format!("send foreach command: {e}")))?;
        }
        writeln!(stdin)
            .map_err(|e| ConnectError::UnsupportedPlan(format!("send foreach command: {e}")))?;
        writeln!(stdin, "{meta}")
            .map_err(|e| ConnectError::UnsupportedPlan(format!("send foreach meta: {e}")))?;
    }
    let output = child.wait_with_output().map_err(|error| {
        ConnectError::UnsupportedPlan(format!("foreach worker wait failed: {error}"))
    })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let tail: String = stderr
            .chars()
            .rev()
            .take(4000)
            .collect::<String>()
            .chars()
            .rev()
            .collect();
        return Err(ConnectError::UnsupportedPlan(crate::python_udf::python_exception(&stderr).unwrap_or_else(|| format!(
            "foreach worker failed (exit {}): {tail}",
            output.status
        ))));
    }
    Ok(())
}

#[cfg(test)]
mod checkpoint_tests {
    use super::*;

    fn snapshot_batch(values: Vec<i64>) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int64,
                false,
            )])),
            vec![Arc::new(Int64Array::from(values)) as ArrayRef],
        )
        .unwrap()
    }

    #[test]
    fn table_snapshot_diff_handles_reordering_duplicates_and_mutations() {
        let previous = snapshot_batch(vec![1, 1, 2]);
        let reordered = snapshot_batch(vec![2, 1, 1]);
        assert_eq!(
            append_only_snapshot_rows(&reordered, Some(&previous))
                .unwrap()
                .num_rows(),
            0
        );
        let current = snapshot_batch(vec![2, 1, 3, 1, 1]);
        let delta = append_only_snapshot_rows(&current, Some(&previous)).unwrap();
        let values = delta
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.values(), &[3, 1]);
        assert!(
            append_only_snapshot_rows(&snapshot_batch(vec![1, 2, 99]), Some(&previous)).is_err()
        );
        assert!(append_only_snapshot_rows(&snapshot_batch(vec![1, 2]), Some(&previous)).is_err());
        assert!(append_only_snapshot_rows(&snapshot_batch(vec![]), Some(&previous)).is_err());
        let different_schema = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "renamed",
                DataType::Int64,
                false,
            )])),
            vec![Arc::new(Int64Array::from(vec![1, 1, 2])) as ArrayRef],
        )
        .unwrap();
        assert!(append_only_snapshot_rows(&different_schema, Some(&previous)).is_err());
    }

    #[test]
    fn table_snapshot_identity_uses_typed_nullable_columns() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("number", DataType::Float64, true),
            Field::new("text", DataType::Utf8, true),
        ]));
        let previous = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(datafusion::arrow::array::Float64Array::from(vec![
                    Some(f64::NAN),
                    Some(-0.0),
                    None,
                ])) as ArrayRef,
                Arc::new(datafusion::arrow::array::StringArray::from(vec![
                    Some("a\u{1f}b"),
                    None,
                    Some("NULL"),
                ])) as ArrayRef,
            ],
        )
        .unwrap();
        let current = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(datafusion::arrow::array::Float64Array::from(vec![
                    None,
                    Some(0.0),
                    Some(f64::from_bits(0x7ff8_0000_0000_0001)),
                    Some(3.0),
                ])) as ArrayRef,
                Arc::new(datafusion::arrow::array::StringArray::from(vec![
                    Some("NULL"),
                    None,
                    Some("a\u{1f}b"),
                    Some("inserted"),
                ])) as ArrayRef,
            ],
        )
        .unwrap();
        let delta = append_only_snapshot_rows(&current, Some(&previous)).unwrap();
        assert_eq!(delta.num_rows(), 1);
        assert_eq!(
            ScalarValue::try_from_array(delta.column(0), 0).unwrap(),
            ScalarValue::Float64(Some(3.0))
        );
    }

    #[test]
    fn table_checkpoint_rejects_legacy_count_only_resume() {
        let mut source = SourceKind::TableSnapshot {
            relation: proto::Relation::default(),
            emitted: 0,
            previous_snapshot: None,
        };
        assert!(
            restore_source_offset(
                &mut source,
                &serde_json::json!({"kind":"table","emitted":2})
            )
            .is_err()
        );
        assert!(
            restore_source_offset(
                &mut source,
                &serde_json::json!({"kind":"table","emitted":0})
            )
            .is_ok()
        );
    }

    #[tokio::test]
    async fn table_snapshot_checkpoint_restores_row_identity_in_new_session() {
        let root =
            std::env::temp_dir().join(format!("spark-table-snapshot-{}", uuid::Uuid::new_v4()));
        let relation = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Read(proto::Read {
                is_streaming: true,
                read_type: Some(proto::read::ReadType::NamedTable(proto::read::NamedTable {
                    unparsed_identifier: "snapshot_source".into(),
                    ..Default::default()
                })),
            })),
        };
        fn register(session: &ConnectSession, values: Vec<i64>) {
            let batch = snapshot_batch(values);
            let _ = session.sql.deregister_table("snapshot_source");
            session
                .sql
                .register_batches("snapshot_source", batch.schema(), vec![vec![batch]])
                .unwrap();
        }
        let session = ConnectSession::new();
        let mut source = detect_source(&relation).unwrap();
        register(&session, vec![1, 1, 2]);
        let (first, _) = collect_trigger(&session, &mut source).await.unwrap();
        assert_eq!(first[0].num_rows(), 3);
        register(&session, vec![2, 1, 3, 1]);
        let (second, _) = collect_trigger(&session, &mut source).await.unwrap();
        assert_eq!(
            ScalarValue::try_from_array(second[0].column(0), 0).unwrap(),
            ScalarValue::Int64(Some(3))
        );
        assert_eq!(second[0].num_rows(), 1);
        let checkpoint =
            StreamingCheckpoint::new(root.to_str().unwrap(), "table-test".into()).unwrap();
        checkpoint
            .save(&source, 2, &HashMap::new(), &[], None)
            .unwrap();
        drop(checkpoint);
        drop(session);

        let new_session = ConnectSession::new();
        register(&new_session, vec![3, 1, 4, 2, 1]);
        let mut restored_source = detect_source(&relation).unwrap();
        let checkpoint =
            StreamingCheckpoint::new(root.to_str().unwrap(), "table-test".into()).unwrap();
        assert_eq!(
            checkpoint.restore(&mut restored_source).unwrap().batch_id,
            2
        );
        let (third, _) = collect_trigger(&new_session, &mut restored_source)
            .await
            .unwrap();
        assert_eq!(third[0].num_rows(), 1);
        assert_eq!(
            ScalarValue::try_from_array(third[0].column(0), 0).unwrap(),
            ScalarValue::Int64(Some(4))
        );
        let (idle, exhausted) = collect_trigger(&new_session, &mut restored_source)
            .await
            .unwrap();
        assert!(idle.is_empty() && exhausted);
        let offset_before_error = source_offset(&restored_source).unwrap();
        register(&new_session, vec![3, 1, 4, 2, 99]);
        assert!(
            collect_trigger(&new_session, &mut restored_source)
                .await
                .is_err()
        );
        assert_eq!(
            source_offset(&restored_source).unwrap(),
            offset_before_error
        );
        drop(checkpoint);
        std::fs::remove_dir_all(root).unwrap();
    }

    fn event_attribute(name: &str) -> proto::Expression {
        proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
                proto::expression::UnresolvedAttribute {
                    unparsed_identifier: name.into(),
                    ..Default::default()
                },
            )),
        }
    }

    fn window_literal(value: &str) -> proto::Expression {
        proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::Literal(
                proto::expression::Literal {
                    literal_type: Some(proto::expression::literal::LiteralType::String(
                        value.into(),
                    )),
                    ..Default::default()
                },
            )),
        }
    }

    fn tumbling_aggregate(root: &std::path::Path, slide: Option<&str>) -> proto::Relation {
        let mut relation = append_event_aggregate(root);
        let Some(proto::relation::RelType::Aggregate(aggregate)) = &mut relation.rel_type else {
            unreachable!();
        };
        let mut arguments = vec![event_attribute("ts"), window_literal("2 seconds")];
        if let Some(slide) = slide {
            arguments.push(window_literal(slide));
        }
        let window = proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
                proto::expression::UnresolvedFunction {
                    function_name: "window".into(),
                    arguments,
                    ..Default::default()
                },
            )),
        };
        aggregate.grouping_expressions = vec![proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::Alias(Box::new(
                proto::expression::Alias {
                    expr: Some(Box::new(window)),
                    name: vec!["bucket".into()],
                    metadata: None,
                },
            ))),
        }];
        relation
    }

    #[test]
    fn tumbling_windows_validate_duration_and_use_end_boundary() {
        for value in [
            "0 seconds",
            "-2 seconds",
            "1.5 seconds",
            "2 fortnights",
            "9223372036854775807 days",
        ] {
            assert!(
                tumbling_duration_us(&window_literal(value)).is_err(),
                "{value}"
            );
        }
        // A sliding window (slide below the duration) is accepted; a slide
        // above the duration is not.
        assert!(
            append_aggregate_watermark(
                &tumbling_aggregate(std::path::Path::new("input"), Some("1 second")),
                "memory"
            )
            .unwrap()
            .is_some()
        );
        assert!(
            append_aggregate_watermark(
                &tumbling_aggregate(std::path::Path::new("input"), Some("3 seconds")),
                "memory"
            )
            .is_err()
        );
        assert!(
            append_aggregate_watermark(
                &tumbling_aggregate(std::path::Path::new("input"), Some("2 seconds")),
                "memory"
            )
            .unwrap()
            .is_some()
        );
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(datafusion::arrow::array::TimestampNanosecondArray::from(
                    vec![
                        Some(-1),
                        Some(0),
                        Some(1_999_999_999),
                        Some(2_000_000_000),
                        None,
                    ],
                )) as ArrayRef,
            ],
        )
        .unwrap();
        let windows = explode_time_windows(vec![batch], "ts", 2_000_000, 2_000_000, 0).unwrap();
        let (ready, pending) = split_by_close_time(windows, "ts", Some(0), 0).unwrap();
        assert_eq!(ready.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(pending.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    }

    #[tokio::test]
    async fn tumbling_append_finalizes_by_window_end_across_checkpoint_restarts() {
        let root = std::env::temp_dir().join(format!("spark-tumbling-{}", uuid::Uuid::new_v4()));
        let source = root.join("input");
        std::fs::create_dir_all(&source).unwrap();
        let input = tumbling_aggregate(&source, None);
        let session = ConnectSession::new();
        let expected = [
            vec![(0, 2, 2)],
            vec![(0, 2, 2), (2, 4, 2)],
            vec![(0, 2, 2), (2, 4, 2), (6, 8, 1)],
            vec![(0, 2, 2), (2, 4, 2), (6, 8, 1)],
        ];
        for (step, times) in [
            vec![Some(0), Some(1), Some(3), None],
            vec![Some(2), Some(6)],
            vec![Some(1), Some(9)],
            vec![],
        ]
        .into_iter()
        .enumerate()
        {
            if !times.is_empty() {
                let json = times.into_iter().map(|time| {
                    serde_json::json!({"ts":time.map(|time| format!("2020-01-01T00:00:{time:02}Z"))}).to_string()+"\n"
                }).collect::<String>();
                std::fs::write(source.join(format!("{step}.json")), json).unwrap();
            }
            let started = session
                .start_streaming_query(&proto::WriteStreamOperationStart {
                    input: Some(input.clone()),
                    format: "memory".into(),
                    output_mode: "append".into(),
                    query_name: "tumbling".into(),
                    options: HashMap::from([(
                        "checkpointLocation".into(),
                        root.join("checkpoint").to_string_lossy().into_owned(),
                    )]),
                    trigger: Some(proto::write_stream_operation_start::Trigger::AvailableNow(
                        true,
                    )),
                    ..Default::default()
                })
                .await
                .unwrap();
            let id = started.query_id.unwrap().id;
            let handle = session.streaming_registry().read().unwrap()[&id].clone();
            assert!(wait_terminated(&handle, Some(20_000)).await);
            assert!(
                handle.exception.read().unwrap().is_none(),
                "{:?}",
                handle.exception.read().unwrap()
            );
            let batches = session
                .sql
                .table("tumbling")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let mut output = Vec::new();
            for batch in batches {
                assert_eq!(batch.schema().field(0).name(), "bucket");
                let windows = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::StructArray>()
                    .unwrap();
                let starts = windows
                    .column(0)
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap();
                let ends = windows
                    .column(1)
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap();
                let counts = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    output.push((
                        (starts.value(row) - 1_577_836_800_000_000) / 1_000_000,
                        (ends.value(row) - 1_577_836_800_000_000) / 1_000_000,
                        counts.value(row),
                    ));
                }
            }
            output.sort();
            assert_eq!(output, expected[step], "trigger {step}");
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    fn append_event_aggregate(root: &std::path::Path) -> proto::Relation {
        let source = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Read(proto::Read {
                is_streaming: true,
                read_type: Some(proto::read::ReadType::DataSource(proto::read::DataSource {
                    format: Some("json".into()),
                    paths: vec![root.to_string_lossy().into_owned()],
                    schema: Some("ts TIMESTAMP".into()),
                    ..Default::default()
                })),
            })),
        };
        let watermark = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::WithWatermark(Box::new(
                proto::WithWatermark {
                    input: Some(Box::new(source)),
                    event_time: "ts".into(),
                    delay_threshold: "1 second".into(),
                },
            ))),
        };
        let count = proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
                proto::expression::UnresolvedFunction {
                    function_name: "count".into(),
                    arguments: vec![event_attribute("ts")],
                    ..Default::default()
                },
            )),
        };
        proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
                proto::Aggregate {
                    input: Some(Box::new(watermark)),
                    group_type: proto::aggregate::GroupType::Groupby as i32,
                    grouping_expressions: vec![event_attribute("ts")],
                    aggregate_expressions: vec![count],
                    ..Default::default()
                },
            ))),
        }
    }

    #[test]
    fn append_aggregate_rejects_plans_without_finalizable_event_keys() {
        let mut input = append_event_aggregate(std::path::Path::new("input"));
        assert!(
            append_aggregate_watermark(&input, "memory")
                .unwrap()
                .is_some()
        );
        // Any sink takes a watermarked append aggregation, as in Spark.
        assert!(append_aggregate_watermark(&input, "console").unwrap().is_some());
        let source = streaming_text_input(std::path::Path::new("input"));
        assert!(
            append_aggregate_watermark(&source, "memory")
                .unwrap()
                .is_none()
        );
        let Some(proto::relation::RelType::Aggregate(aggregate)) = &mut input.rel_type else {
            unreachable!();
        };
        aggregate.grouping_expressions = vec![event_attribute("other")];
        assert!(append_aggregate_watermark(&input, "memory").is_err());
        let Some(proto::relation::RelType::Aggregate(aggregate)) = &mut input.rel_type else {
            unreachable!();
        };
        aggregate.input = Some(Box::new(source));
        aggregate.grouping_expressions = vec![event_attribute("ts")];
        assert!(append_aggregate_watermark(&input, "memory").is_err());
    }

    #[test]
    fn append_finalization_preserves_timestamp_precision_and_nulls() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(datafusion::arrow::array::TimestampNanosecondArray::from(
                    vec![Some(999_999), Some(1_000_000), Some(1_000_001), None],
                )) as ArrayRef,
            ],
        )
        .unwrap();
        let (ready, pending) =
            split_by_close_time(vec![batch], "ts", Some(1), 0).unwrap();
        assert_eq!(ready[0].num_rows(), 2);
        assert_eq!(pending[0].num_rows(), 2);
        assert!(pending[0].column(0).is_null(1));
    }

    #[tokio::test]
    async fn append_event_groups_finalize_once_and_restore_pending_checkpoint_rows() {
        let root =
            std::env::temp_dir().join(format!("spark-append-events-{}", uuid::Uuid::new_v4()));
        let source = root.join("input");
        let checkpoint = root.join("checkpoint");
        std::fs::create_dir_all(&source).unwrap();
        let session = ConnectSession::new();
        let input = append_event_aggregate(&source);
        let expected = [
            vec![(0, 2)],
            vec![(0, 2), (3, 2)],
            vec![(0, 2), (3, 2), (6, 1)],
            vec![(0, 2), (3, 2), (6, 1)],
        ];
        for (step, seconds) in [vec![0, 0, 3], vec![3, 6], vec![0, 9], vec![]]
            .into_iter()
            .enumerate()
        {
            let text = seconds
                .iter()
                .map(|second| format!("{{\"ts\":\"2020-01-01T00:00:{second:02}Z\"}}\n"))
                .collect::<String>();
            if !seconds.is_empty() {
                std::fs::write(source.join(format!("{step}.json")), text).unwrap();
            }
            let started = session
                .start_streaming_query(&proto::WriteStreamOperationStart {
                    input: Some(input.clone()),
                    format: "memory".into(),
                    query_name: "append_events".into(),
                    output_mode: "append".into(),
                    options: HashMap::from([(
                        "checkpointLocation".into(),
                        checkpoint.to_string_lossy().into_owned(),
                    )]),
                    trigger: Some(proto::write_stream_operation_start::Trigger::AvailableNow(
                        true,
                    )),
                    ..Default::default()
                })
                .await
                .unwrap();
            let id = started.query_id.unwrap().id;
            let handle = session.streaming_registry().read().unwrap()[&id].clone();
            assert!(wait_terminated(&handle, Some(20_000)).await);
            assert!(
                handle.exception.read().unwrap().is_none(),
                "{:?}",
                handle.exception.read().unwrap()
            );
            let batches = session
                .sql
                .table("append_events")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let mut rows = Vec::new();
            for batch in batches {
                for row in 0..batch.num_rows() {
                    let time = ScalarValue::try_from_array(batch.column(0), row).unwrap();
                    let time_ms = match time {
                        ScalarValue::TimestampSecond(Some(value), _) => value * 1000,
                        ScalarValue::TimestampMillisecond(Some(value), _) => value,
                        ScalarValue::TimestampMicrosecond(Some(value), _) => value / 1000,
                        ScalarValue::TimestampNanosecond(Some(value), _) => value / 1_000_000,
                        other => panic!("expected timestamp, got {other:?}"),
                    };
                    let count = ScalarValue::try_from_array(batch.column(1), row).unwrap();
                    let ScalarValue::Int64(Some(count)) = count else {
                        panic!("expected count");
                    };
                    rows.push(((time_ms - 1_577_836_800_000) / 1000, count));
                }
            }
            rows.sort();
            assert_eq!(rows, expected[step], "trigger {step}");
        }
        // A restart with no fresh input must not emit any finalized group again.
        let mut source_kind = detect_source(&input).unwrap();
        let state = StreamingCheckpoint::new(checkpoint.to_str().unwrap(), {
            checkpoint_fingerprint(
                &source_kind,
                &input,
                "memory",
                "append",
                "append_events",
                "",
                &None,
                &HashMap::new(),
                &[],
                &[],
                &None,
                &None,
            )
        })
        .unwrap();
        let restored = state.restore(&mut source_kind).unwrap();
        assert_eq!(
            restored
                .accumulated_rows
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            1
        );
        drop(state);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn watermark_advances_monotonically_and_filters_with_previous_value() {
        let watermark = advance_watermark_ms(None, Some(10_000), Duration::from_secs(5));
        assert_eq!(watermark, Some(5_000));
        assert_eq!(
            advance_watermark_ms(watermark, Some(8_000), Duration::from_secs(5)),
            Some(5_000)
        );
        assert_eq!(
            advance_watermark_ms(watermark, Some(20_000), Duration::from_secs(5)),
            Some(15_000)
        );

        let schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(datafusion::arrow::array::TimestampMillisecondArray::from(
                    vec![4_000, 5_000, 6_000],
                )) as ArrayRef,
            ],
        )
        .unwrap();
        let filtered = apply_watermark_dedup(
            vec![batch],
            Some(&WatermarkSpec {
                event_time_col: "ts".into(),
                delay: Duration::from_secs(5),
            }),
            None,
            &mut HashMap::new(),
            Some(5_000),
            Some(10_000),
        )
        .unwrap();
        let timestamps = filtered[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::TimestampMillisecondArray>()
            .unwrap();
        // Spark drops events at the watermark too (Spark 4.3.0 probe).
        assert_eq!(timestamps.values(), &[6_000]);

        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("key", DataType::Utf8, false),
        ]));
        let mut state = HashMap::new();
        let watermark = WatermarkSpec {
            event_time_col: "ts".into(),
            delay: Duration::from_secs(5),
        };
        let dedup = DedupSpec {
            columns: vec!["key".into()],
            all_columns: false,
            within_watermark: true,
        };
        let mut current_watermark = None;
        for (timestamp, key) in [(0, "a"), (10_000, "b"), (4_000, "a")] {
            let previous = current_watermark;
            current_watermark =
                advance_watermark_ms(current_watermark, Some(timestamp), watermark.delay);
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(datafusion::arrow::array::TimestampMillisecondArray::from(
                        vec![timestamp],
                    )) as ArrayRef,
                    Arc::new(datafusion::arrow::array::StringArray::from(vec![key])) as ArrayRef,
                ],
            )
            .unwrap();
            let output = apply_watermark_dedup(
                vec![batch],
                Some(&watermark),
                Some(&dedup),
                &mut state,
                previous,
                current_watermark,
            )
            .unwrap();
            if timestamp == 4_000 {
                assert!(
                    output.is_empty(),
                    "late row must be discarded by prior watermark"
                );
            } else {
                assert_eq!(output.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
            }
        }
        assert_eq!(current_watermark, Some(5_000));
    }

    #[test]
    fn checkpoint_lock_excludes_processes_and_releases_on_exit() {
        const CHILD_LOCATION: &str = "SPARK_RUST_CHECKPOINT_LOCK_TEST_PATH";
        if let Some(location) = std::env::var_os(CHILD_LOCATION) {
            let location = location.to_str().expect("test path");
            if std::env::var_os("SPARK_RUST_CHECKPOINT_LOCK_TEST_HOLD").is_some() {
                let _held = StreamingCheckpoint::new(location, "test".into()).unwrap();
                std::fs::write(std::path::Path::new(location).join("ready"), b"ready").unwrap();
                loop {
                    std::thread::park();
                }
            }
            assert!(StreamingCheckpoint::new(location, "test".into()).is_err());
            return;
        }
        let root = std::env::temp_dir().join(format!("spark-stream-lock-{}", uuid::Uuid::new_v4()));
        let location = root.to_str().unwrap();
        let first = StreamingCheckpoint::new(location, "test".into()).unwrap();
        assert!(StreamingCheckpoint::new(location, "test".into()).is_err());
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "streaming::checkpoint_tests::checkpoint_lock_excludes_processes_and_releases_on_exit"])
            .env(CHILD_LOCATION, location)
            .status()
            .unwrap();
        assert!(child.success());
        drop(first);
        let reopened = StreamingCheckpoint::new(location, "test".into()).unwrap();
        drop(reopened);
        let mut holder = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "streaming::checkpoint_tests::checkpoint_lock_excludes_processes_and_releases_on_exit"])
            .env(CHILD_LOCATION, location)
            .env("SPARK_RUST_CHECKPOINT_LOCK_TEST_HOLD", "1")
            .spawn().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !root.join("ready").exists() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        let ready = root.join("ready").exists();
        let blocked = ready && StreamingCheckpoint::new(location, "test".into()).is_err();
        holder.kill().unwrap();
        holder.wait().unwrap();
        assert!(ready, "child must acquire checkpoint lock before deadline");
        assert!(blocked, "a separate process must exclude this process");
        drop(
            StreamingCheckpoint::new(location, "test".into())
                .expect("OS releases lock after killed child"),
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    fn streaming_text_input(path: &std::path::Path) -> proto::Relation {
        proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Read(proto::Read {
                is_streaming: true,
                read_type: Some(proto::read::ReadType::DataSource(proto::read::DataSource {
                    format: Some("text".into()),
                    paths: vec![path.to_string_lossy().into_owned()],
                    ..Default::default()
                })),
            })),
        }
    }

    #[test]
    fn update_mode_requires_a_direct_aggregate() {
        let source = streaming_text_input(std::path::Path::new("input"));
        let aggregate = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
                proto::Aggregate {
                    input: Some(Box::new(source.clone())),
                    group_type: proto::aggregate::GroupType::Groupby as i32,
                    ..Default::default()
                },
            ))),
        };
        assert!(validate_update_mode(&aggregate).is_ok());
        // Without an aggregate, update mode emits rows as append does.
        assert!(validate_update_mode(&source).is_ok());
        let nested = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Aggregate(Box::new(proto::Aggregate {
                input: Some(Box::new(aggregate.clone())),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                ..Default::default()
            }))),
        };
        // Chained aggregation outside append: Spark's operator check refuses it.
        assert!(check_streaming_operators(&nested, "update").is_err());
        let filtered_aggregate = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Filter(Box::new(proto::Filter {
                input: Some(Box::new(aggregate)),
                ..Default::default()
            }))),
        };
        assert!(validate_update_mode(&filtered_aggregate).is_ok());
    }

    #[tokio::test]
    async fn update_memory_sink_appends_changed_rows() {
        let session = ConnectSession::new();
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, false)]));
        let first = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef],
        )
        .unwrap();
        let updated = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from(vec![1, 3])) as ArrayRef],
        )
        .unwrap();
        write_sink(
            &session,
            "memory",
            "update",
            "update_snapshot_test",
            "",
            &None,
            &[],
            &[],
            &HashMap::new(),
            vec![first],
            false,
            &None,
            &None,
            0,
            None,
        )
        .await
        .unwrap();
        write_sink(
            &session,
            "memory",
            "update",
            "update_snapshot_test",
            "",
            &None,
            &[],
            &[],
            &HashMap::new(),
            vec![updated],
            false,
            &None,
            &None,
            1,
            None,
        )
        .await
        .unwrap();
        let rows = session
            .sql
            .table("update_snapshot_test")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let values = rows
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        assert_eq!(values, vec![1, 2, 1, 3]);
    }

    #[tokio::test]
    async fn update_emits_touched_groups_even_when_sum_does_not_change() {
        let root =
            std::env::temp_dir().join(format!("spark-update-touched-{}", uuid::Uuid::new_v4()));
        let source = root.join("input");
        std::fs::create_dir_all(&source).unwrap();
        let mut input = append_event_aggregate(&source);
        let Some(proto::relation::RelType::Aggregate(aggregate)) = &mut input.rel_type else {
            unreachable!();
        };
        let watermark = aggregate.input.take().unwrap();
        let Some(proto::relation::RelType::WithWatermark(watermark)) = watermark.rel_type else {
            unreachable!();
        };
        aggregate.input = watermark.input;
        let Some(proto::relation::RelType::Read(read)) =
            &mut aggregate.input.as_mut().unwrap().rel_type
        else {
            unreachable!();
        };
        let Some(proto::read::ReadType::DataSource(data_source)) = &mut read.read_type else {
            unreachable!();
        };
        data_source.schema = Some("key STRING, value BIGINT".into());
        aggregate.grouping_expressions = vec![event_attribute("key")];
        aggregate.aggregate_expressions = vec![proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
                proto::expression::UnresolvedFunction {
                    function_name: "sum".into(),
                    arguments: vec![event_attribute("value")],
                    ..Default::default()
                },
            )),
        }];
        let session = ConnectSession::new();
        let expected = [
            vec![("a", 5), ("b", 7)],
            vec![("a", 5), ("a", 5), ("b", 7)],
            vec![("a", 5), ("a", 5), ("b", 7), ("b", 7)],
        ];
        for (step, values) in [
            vec![("a", 5), ("b", 7)],
            vec![("a", 0)],
            vec![("b", -7), ("b", 7)],
        ]
        .into_iter()
        .enumerate()
        {
            let text = values
                .iter()
                .map(|(key, value)| serde_json::json!({"key":key,"value":value}).to_string() + "\n")
                .collect::<String>();
            std::fs::write(source.join(format!("{step}.json")), text).unwrap();
            let started = session
                .start_streaming_query(&proto::WriteStreamOperationStart {
                    input: Some(input.clone()),
                    format: "memory".into(),
                    output_mode: "update".into(),
                    query_name: "update_touched".into(),
                    options: HashMap::from([(
                        "checkpointLocation".into(),
                        root.join("checkpoint").to_string_lossy().into_owned(),
                    )]),
                    trigger: Some(proto::write_stream_operation_start::Trigger::AvailableNow(
                        true,
                    )),
                    ..Default::default()
                })
                .await
                .unwrap();
            let id = started.query_id.unwrap().id;
            let handle = session.streaming_registry().read().unwrap()[&id].clone();
            assert!(wait_terminated(&handle, Some(20_000)).await);
            assert!(
                handle.exception.read().unwrap().is_none(),
                "{:?}",
                handle.exception.read().unwrap()
            );
            let batches = session
                .sql
                .table("update_touched")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let mut rows = Vec::new();
            for batch in batches {
                let keys = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::StringArray>()
                    .unwrap();
                let sums = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    rows.push((keys.value(row).to_owned(), sums.value(row)));
                }
            }
            rows.sort();
            let wanted = expected[step]
                .iter()
                .map(|(key, value)| (key.to_string(), *value))
                .collect::<Vec<_>>();
            assert_eq!(rows, wanted, "trigger {step}");
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn update_mode_memory_aggregate_reflects_two_file_triggers() {
        let root =
            std::env::temp_dir().join(format!("spark-stream-update-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("first.txt"), "a\n").unwrap();
        let source = streaming_text_input(&root);
        let attribute = |name: &str| proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
                proto::expression::UnresolvedAttribute {
                    unparsed_identifier: name.to_owned(),
                    ..Default::default()
                },
            )),
        };
        let alias = |expression, name: &str| proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::Alias(Box::new(
                proto::expression::Alias {
                    expr: Some(Box::new(expression)),
                    name: vec![name.to_owned()],
                    metadata: None,
                },
            ))),
        };
        let aggregate = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
                proto::Aggregate {
                    input: Some(Box::new(source)),
                    group_type: proto::aggregate::GroupType::Groupby as i32,
                    grouping_expressions: vec![attribute("value")],
                    aggregate_expressions: vec![alias(
                        proto::Expression {
                            common: None,
                            expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
                                proto::expression::UnresolvedFunction {
                                    function_name: "count".into(),
                                    arguments: vec![attribute("value")],
                                    is_distinct: false,
                                    is_user_defined_function: false,
                                    is_internal: None,
                                },
                            )),
                        },
                        "count",
                    )],
                    ..Default::default()
                },
            ))),
        };
        let session = ConnectSession::new();
        let started = session
            .start_streaming_query(&proto::WriteStreamOperationStart {
                input: Some(aggregate),
                format: "memory".into(),
                query_name: "update_two_triggers".into(),
                output_mode: "update".into(),
                trigger: Some(
                    proto::write_stream_operation_start::Trigger::ProcessingTimeInterval(
                        "100 milliseconds".into(),
                    ),
                ),
                ..Default::default()
            })
            .await
            .expect("start update-mode aggregation");
        let id = started.query_id.expect("query ID").id;
        let handle = session.streaming_registry().read().unwrap()[&id].clone();
        async fn wait_cycles(handle: &StreamingQueryHandle, target: u64) {
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while handle.cycles_completed.load(Ordering::SeqCst) < target
                && std::time::Instant::now() < deadline
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(handle.cycles_completed.load(Ordering::SeqCst) >= target);
        }
        wait_cycles(&handle, 1).await;
        std::fs::write(root.join("second.txt"), "a\nb\n").unwrap();
        wait_cycles(&handle, 2).await;
        handle.stopped.store(true, Ordering::SeqCst);
        assert!(wait_terminated(&handle, Some(10_000)).await);
        let batches = session
            .sql
            .table("update_two_triggers")
            .await
            .expect("updated memory snapshot")
            .collect()
            .await
            .unwrap();
        let mut counts = HashMap::new();
        let mut emitted = Vec::new();
        for batch in batches {
            let keys = batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
                .unwrap();
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                let key = keys.value(row).to_owned();
                let value = values.value(row);
                counts.insert(key.clone(), value);
                emitted.push((key, value));
            }
        }
        assert_eq!(
            counts,
            HashMap::from([("a".to_owned(), 2), ("b".to_owned(), 1)])
        );
        emitted.sort();
        assert_eq!(
            emitted,
            vec![("a".into(), 1), ("a".into(), 2), ("b".into(), 1)]
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    async fn run_available_now(
        session: &ConnectSession,
        input: proto::Relation,
        sink: &std::path::Path,
        checkpoint: &std::path::Path,
    ) {
        run_available_now_format(session, input, sink, checkpoint, "text").await;
    }

    async fn run_available_now_format(
        session: &ConnectSession,
        input: proto::Relation,
        sink: &std::path::Path,
        checkpoint: &std::path::Path,
        format: &str,
    ) {
        let started = session
            .start_streaming_query(&proto::WriteStreamOperationStart {
                input: Some(input),
                format: format.into(),
                options: HashMap::from([(
                    "checkpointLocation".into(),
                    checkpoint.to_string_lossy().into_owned(),
                )]),
                trigger: Some(proto::write_stream_operation_start::Trigger::AvailableNow(
                    true,
                )),
                sink_destination: Some(proto::write_stream_operation_start::SinkDestination::Path(
                    sink.to_string_lossy().into_owned(),
                )),
                ..Default::default()
            })
            .await
            .expect("start available-now query");
        let id = started.query_id.expect("streaming query ID").id;
        let handle = session
            .streaming_registry()
            .read()
            .expect("streaming registry")
            .get(&id)
            .cloned()
            .expect("registered streaming query");
        assert!(
            wait_terminated(&handle, Some(20_000)).await,
            "available-now query should terminate"
        );
        let exception = handle
            .exception
            .read()
            .expect("query exception lock")
            .clone();
        assert!(exception.is_none(), "streaming query failed: {exception:?}");
    }

    fn written_lines(path: &std::path::Path) -> Vec<String> {
        let mut lines = Vec::new();
        for entry in std::fs::read_dir(path).expect("streaming text output") {
            let path = entry.expect("output entry").path();
            if path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("part-"))
            {
                lines.extend(
                    std::fs::read_to_string(path)
                        .expect("read output part")
                        .lines()
                        .map(str::to_owned),
                );
            }
        }
        lines.sort();
        lines
    }

    #[tokio::test]
    async fn file_streaming_checkpoint_resumes_seen_files_across_sessions() {
        let root = std::env::temp_dir().join(format!(
            "spark-rust-streaming-checkpoint-{}",
            uuid::Uuid::new_v4()
        ));
        let input = root.join("input");
        let output = root.join("output");
        let checkpoint = root.join("checkpoint");
        std::fs::create_dir_all(&input).expect("input directory");
        std::fs::write(input.join("one.txt"), "one\n").expect("first input file");

        let first_session = ConnectSession::new();
        run_available_now(
            &first_session,
            streaming_text_input(&input),
            &output,
            &checkpoint,
        )
        .await;
        assert!(
            checkpoint
                .join("_spark_rust_streaming_checkpoint.json")
                .is_file(),
            "query should persist offsets and batch state"
        );
        assert_eq!(written_lines(&output), ["one"]);

        let changed_sink = output.with_extension("other-sink");
        let mismatched = proto::WriteStreamOperationStart {
            input: Some(streaming_text_input(&input)),
            format: "text".into(),
            options: HashMap::from([(
                "checkpointLocation".into(),
                checkpoint.to_string_lossy().into_owned(),
            )]),
            trigger: Some(proto::write_stream_operation_start::Trigger::AvailableNow(
                true,
            )),
            sink_destination: Some(proto::write_stream_operation_start::SinkDestination::Path(
                changed_sink.to_string_lossy().into_owned(),
            )),
            ..Default::default()
        };
        let error = first_session
            .start_streaming_query(&mismatched)
            .await
            .expect_err("checkpoint must not be reused for a different sink");
        assert!(
            error
                .to_string()
                .contains("different source, plan, or sink"),
            "unexpected checkpoint mismatch error: {error}"
        );

        // Rewind the checkpoint to its initial offset to model a process crash
        // after publishing batch 0 but before atomically saving its new offset.
        let checkpoint_state_path = checkpoint.join("_spark_rust_streaming_checkpoint.json");
        let mut checkpoint_state: serde_json::Value = serde_json::from_slice(
            &std::fs::read(&checkpoint_state_path).expect("read first checkpoint state"),
        )
        .expect("parse first checkpoint state");
        checkpoint_state["batch_id"] = serde_json::json!(0);
        checkpoint_state["source"] = serde_json::json!({"kind": "files", "seen": []});
        std::fs::write(
            &checkpoint_state_path,
            serde_json::to_vec(&checkpoint_state).expect("encode rewound checkpoint"),
        )
        .expect("rewind checkpoint offset");
        let replayed_session = ConnectSession::new();
        run_available_now(
            &replayed_session,
            streaming_text_input(&input),
            &output,
            &checkpoint,
        )
        .await;
        assert_eq!(
            written_lines(&output),
            ["one"],
            "replaying a committed batch must not append duplicate rows"
        );
        checkpoint_state = serde_json::from_slice(
            &std::fs::read(&checkpoint_state_path).expect("read replay checkpoint state"),
        )
        .expect("parse replay checkpoint state");
        assert_eq!(checkpoint_state["batch_id"], 1);

        std::fs::write(input.join("two.txt"), "two\n").expect("second input file");
        let restarted_session = ConnectSession::new();
        run_available_now(
            &restarted_session,
            streaming_text_input(&input),
            &output,
            &checkpoint,
        )
        .await;

        assert_eq!(
            written_lines(&output),
            ["one", "two"],
            "restart should skip the checkpointed source file and process only new input"
        );
        let checkpoint_state: serde_json::Value = serde_json::from_slice(
            &std::fs::read(checkpoint.join("_spark_rust_streaming_checkpoint.json"))
                .expect("read checkpoint state"),
        )
        .expect("parse checkpoint state");
        assert_eq!(checkpoint_state["batch_id"], 2);
        std::fs::remove_dir_all(root).expect("remove checkpoint test files");
    }

    #[tokio::test]
    async fn checkpointed_append_file_sinks_commit_each_batch_once() {
        for format in ["parquet", "csv", "json", "orc"] {
            let root = std::env::temp_dir().join(format!(
                "spark-rust-streaming-file-commit-{format}-{}",
                uuid::Uuid::new_v4()
            ));
            let input = root.join("input");
            let output = root.join("output");
            let checkpoint = root.join("checkpoint");
            std::fs::create_dir_all(&input).expect("input directory");
            std::fs::write(input.join("one.txt"), "one\n").expect("first input file");

            run_available_now_format(
                &ConnectSession::new(),
                streaming_text_input(&input),
                &output,
                &checkpoint,
                format,
            )
            .await;
            let batch_files = || {
                std::fs::read_dir(&output)
                    .expect("streaming sink directory")
                    .filter_map(Result::ok)
                    .map(|entry| entry.path())
                    .filter(|path| {
                        path.file_name()
                            .and_then(|name| name.to_str())
                            .is_some_and(|name| name.starts_with("part-00000-"))
                    })
                    .collect::<Vec<_>>()
            };
            let first_output = batch_files();
            assert_eq!(
                first_output.len(),
                1,
                "{format} should write one batch file"
            );
            let contents = std::fs::read(&first_output[0]).expect("read streaming output file");
            match format {
                "parquet" => {
                    assert!(contents.starts_with(b"PAR1"), "invalid parquet batch file");
                    assert!(contents.ends_with(b"PAR1"), "invalid parquet footer");
                }
                "orc" => assert!(contents.starts_with(b"ORC"), "invalid ORC batch file"),
                "csv" | "json" => assert!(
                    String::from_utf8_lossy(&contents).contains("one"),
                    "{format} batch file should contain its source row"
                ),
                _ => unreachable!(),
            }

            let checkpoint_state_path = checkpoint.join("_spark_rust_streaming_checkpoint.json");
            let mut state: serde_json::Value = serde_json::from_slice(
                &std::fs::read(&checkpoint_state_path).expect("read checkpoint"),
            )
            .expect("parse checkpoint");
            state["batch_id"] = serde_json::json!(0);
            state["source"] = serde_json::json!({"kind": "files", "seen": []});
            std::fs::write(
                &checkpoint_state_path,
                serde_json::to_vec(&state).expect("encode checkpoint"),
            )
            .expect("rewind checkpoint to simulate a crash before checkpoint save");

            run_available_now_format(
                &ConnectSession::new(),
                streaming_text_input(&input),
                &output,
                &checkpoint,
                format,
            )
            .await;
            assert_eq!(
                batch_files().len(),
                1,
                "replaying committed {format} batch must not add another file"
            );
            let log = first_output[0].parent().unwrap().join("_spark_metadata").join("0");
            let log = std::fs::read_to_string(&log).expect("{format} batch needs a sink log entry");
            assert!(log.starts_with("v1\n{\"path\":\"file://"), "{log}");
            std::fs::remove_dir_all(root).expect("remove streaming commit test files");
        }
    }

    #[tokio::test]
    async fn checkpointed_partitioned_append_commits_batch_files_once() {
        use datafusion::arrow::array::StringArray;

        let schema = Arc::new(Schema::new(vec![
            Field::new("region", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["east", "west", "east", "east"])),
                Arc::new(StringArray::from(vec!["a", "b", "c", "d"])),
            ],
        )
        .expect("partition test batch");
        let partitions = vec!["region".to_owned()];
        for format in ["parquet", "json", "csv"] {
            let root = std::env::temp_dir().join(format!(
                "spark-rust-streaming-partitioned-commit-{format}-{}",
                uuid::Uuid::new_v4()
            ));
            let output = root.join("output");
            let fingerprint = format!("partitioned-stream-test-{format}");
            let session = ConnectSession::new();

            write_checkpointed_local_partitioned_file_batch(
                &session,
                format,
                &output,
                &partitions,
                &HashMap::new(),
                vec![batch.clone()],
                3,
                &fingerprint,
            )
            .await
            .expect("first partitioned batch commit");

            assert!(local_partitioned_file_batch_is_committed(&fingerprint, &output, 3).unwrap());
            let mut files = Vec::new();
            collect_partitioned_stream_files(&output, &output, &mut files)
                .expect("list partitioned output files");
            assert_eq!(files.len(), 2, "one output file for each region partition");
            assert!(files.iter().all(|file| {
                file.extension().and_then(|extension| extension.to_str()) == Some(format)
            }));
            let partition_dirs = files
                .iter()
                .filter_map(|file| file.parent()?.file_name()?.to_str())
                .collect::<HashSet<_>>();
            assert_eq!(
                partition_dirs,
                HashSet::from(["region=east", "region=west"])
            );
            for file in &files {
                let bytes = std::fs::read(file).expect("read published partition file");
                match format {
                    "parquet" => {
                        assert!(bytes.starts_with(b"PAR1"));
                        assert!(bytes.ends_with(b"PAR1"));
                    }
                    "csv" | "json" => {
                        let text = String::from_utf8_lossy(&bytes);
                        assert!(!text.is_empty());
                        assert!(
                            !text.contains("region"),
                            "partition columns should be represented by directory names"
                        );
                    }
                    _ => unreachable!(),
                }
            }

            // A replay after a durable commit is a no-op.
            write_checkpointed_local_partitioned_file_batch(
                &session,
                format,
                &output,
                &partitions,
                &HashMap::new(),
                vec![batch.clone()],
                3,
                &fingerprint,
            )
            .await
            .expect("repeat committed partitioned batch");

            // Simulate a crash after publishing partition files but before
            // writing the commit marker. Replay replaces deterministic names
            // and removes stale partial files from the same batch.
            let job = sink_batch_uuid(&fingerprint, 3);
            let stale = output
                .join("region=east")
                .join(format!("part-99999-{job}.c000.{format}"));
            std::fs::write(&stale, b"partial stale file").expect("create simulated partial file");
            std::fs::remove_file(output.join("_spark_metadata").join("3"))
                .expect("remove sink log entry to simulate crash window");
            write_checkpointed_local_partitioned_file_batch(
                &session,
                format,
                &output,
                &partitions,
                &HashMap::new(),
                vec![batch.clone()],
                3,
                &fingerprint,
            )
            .await
            .expect("replayed partitioned batch commit");
            assert!(local_partitioned_file_batch_is_committed(&fingerprint, &output, 3).unwrap());
            assert!(!stale.exists(), "stale partial file must be removed");
            let mut replayed_files = Vec::new();
            collect_partitioned_stream_files(&output, &output, &mut replayed_files)
                .expect("list replayed partitioned output files");
            assert_eq!(replayed_files.len(), 2, "replay must not duplicate files");
            if std::env::var_os("SPARK_RUST_KEEP_PARTITIONED_STREAMING_TEST_OUTPUT").is_some() {
                eprintln!("PARTITIONED_STREAM_OUTPUT={}", output.display());
            } else {
                std::fs::remove_dir_all(root).expect("remove partitioned commit test files");
            }
        }
    }

    #[test]
    fn streaming_checkpoint_rejects_remote_schemes_without_hadoop() {
        for location in ["hdfs://namenode/checkpoint", "s3a://bucket/checkpoint"] {
            let error = local_checkpoint_path(location).expect_err("remote scheme rejected");
            assert!(
                error.to_string().contains("without Hadoop"),
                "unexpected error: {error}"
            );
        }
        assert!(local_checkpoint_path("file:///tmp/spark-rust-checkpoint").is_ok());
    }

    #[test]
    fn stream_join_eviction_bounds_follow_the_time_condition() {
        let side = |time: &str| {
            Some(Box::new(proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::WithWatermark(Box::new(
                    proto::WithWatermark {
                        input: None,
                        event_time: time.into(),
                        delay_threshold: "2 seconds".into(),
                    },
                ))),
            }))
        };
        let join = proto::Join {
            left: side("lt"),
            right: side("rt"),
            join_condition: Some(proto::Expression {
                common: None,
                expr_type: Some(proto::expression::ExprType::ExpressionString(
                    proto::expression::ExpressionString {
                        expression: "k = k2 AND rt >= lt AND rt <= lt + interval 5 seconds".into(),
                    },
                )),
            }),
            ..Default::default()
        };
        let plan = JoinPlan::new(&join);
        // Left rows older than watermark - 5s and right rows at or before the
        // watermark can match nothing that arrives later.
        assert_eq!(plan.left_offset_us, Some(-5_000_000));
        assert_eq!(plan.right_offset_us, Some(0));
        assert_eq!(interval_text_us("INTERVAL '1 minute 2 seconds'"), Some(62_000_000));
    }

    #[test]
    fn plan_identity_ignores_session_plan_ids() {
        let filter = |plan_id: i64, column: &str| proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Filter(Box::new(proto::Filter {
                input: None,
                condition: Some(proto::Expression {
                    common: None,
                    expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
                        proto::expression::UnresolvedAttribute {
                            unparsed_identifier: column.into(),
                            plan_id: Some(plan_id),
                            ..Default::default()
                        },
                    )),
                }),
            }))),
        };
        assert_eq!(plan_identity(&filter(7, "k")), plan_identity(&filter(42, "k")));
        assert_ne!(plan_identity(&filter(7, "k")), plan_identity(&filter(7, "v")));
    }

    #[test]
    fn python_datasource_checkpoint_roundtrips_pending_commit_offset() {
        let dir = std::env::temp_dir().join(format!(
            "spark_rust_py_ds_cp_{}",
            uuid::Uuid::new_v4()
        ));
        let cp = StreamingCheckpoint::new(&dir.to_string_lossy(), "py-ds-fp".into()).unwrap();
        let dummy_ds = crate::python_datasource::RegisteredPythonDataSource {
            name: "crash_stream_ds".into(),
            command: vec![1, 2, 3],
            python_ver: "3.11".into(),
        };
        let src_before = SourceKind::PythonDataSource {
            ds: dummy_ds.clone(),
            options: HashMap::new(),
            explicit_schema: None,
            current_offset_json: Some("{\"offset\":3}".into()),
            pending_commit_offset_json: Some("{\"offset\":3}".into()),
        };
        assert!(has_pending_source_commits(&src_before));
        cp.save(&src_before, 1, &HashMap::new(), &[], None).unwrap();

        // Simulate restart after crash between checkpoint save and `commit(end)`:
        // restored source MUST preserve both `current_offset_json` AND `pending_commit_offset_json`.
        let mut src_after = SourceKind::PythonDataSource {
            ds: dummy_ds,
            options: HashMap::new(),
            explicit_schema: None,
            current_offset_json: None,
            pending_commit_offset_json: None,
        };
        let restored = cp.restore(&mut src_after).unwrap();
        assert_eq!(restored.batch_id, 1);
        assert!(has_pending_source_commits(&src_after));
        match src_after {
            SourceKind::PythonDataSource {
                current_offset_json,
                pending_commit_offset_json,
                ..
            } => {
                assert_eq!(current_offset_json.as_deref(), Some("{\"offset\":3}"));
                assert_eq!(pending_commit_offset_json.as_deref(), Some("{\"offset\":3}"));
            }
            _ => unreachable!(),
        }
        drop(cp);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Batch `explain` text with its physical plan nested under the
/// micro-batch write node `header`.
fn under_write(text: &str, header: &str) -> String {
    let mut out = String::with_capacity(text.len() + header.len() + 64);
    let mut physical = false;
    for line in text.lines() {
        if physical && !line.is_empty() {
            out.push_str("  ");
        }
        out.push_str(line);
        out.push('\n');
        if line == "== Physical Plan ==" {
            physical = true;
            out.push_str(header);
            out.push('\n');
        } else if line.is_empty() {
            physical = false;
        }
    }
    out
}
