//! Local structured-streaming runtime for Spark Connect
//! (`readStream`/`writeStream`): rate, file and table-snapshot sources,
//! processing-time/available-now triggers, memory/console/file/table
//! sinks, watermark + dropDuplicatesWithinWatermark state, and the
//! StreamingQuery/StreamingQueryManager command surface.
//!
//! Deliberate simplifications versus Spark semantics (documented):
//! append-mode aggregations emit per-trigger partial results (Spark
//! only emits watermark-finalized groups in append mode); update mode
//! behaves like append; table sources use append-only snapshot
//! diffing by row count; `foreachBatch`/`foreach` sinks are rejected.

use super::{ConnectError, ConnectSession, encode_batches, proto};
use datafusion::arrow::array::{ArrayRef, Float64Array, Int64Array, TimestampMicrosecondArray};
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;

#[derive(Debug)]
pub(crate) struct StreamingQueryHandle {
    pub id: String,
    pub run_id: String,
    pub name: Option<String>,
    stopped: AtomicBool,
    force_cycle: AtomicBool,
    status: std::sync::RwLock<String>,
    exception: std::sync::RwLock<Option<String>>,
    progress: std::sync::RwLock<Vec<String>>,
    cycles_completed: AtomicU64,
    wake: Arc<Notify>,
    cycle_done: Arc<Notify>,
    terminated: Arc<Notify>,
}

impl StreamingQueryHandle {
    fn new(id: String, run_id: String, name: Option<String>) -> Self {
        Self {
            id,
            run_id,
            name,
            stopped: AtomicBool::new(false),
            force_cycle: AtomicBool::new(false),
            status: std::sync::RwLock::new("ACTIVE".to_string()),
            exception: std::sync::RwLock::new(None),
            progress: std::sync::RwLock::new(Vec::new()),
            cycles_completed: AtomicU64::new(0),
            wake: Arc::new(Notify::new()),
            cycle_done: Arc::new(Notify::new()),
            terminated: Arc::new(Notify::new()),
        }
    }

    pub(crate) fn instance_id(&self) -> proto::StreamingQueryInstanceId {
        proto::StreamingQueryInstanceId {
            id: self.id.clone(),
            run_id: self.run_id.clone(),
        }
    }

    pub(crate) fn manager_instance(&self) -> proto::streaming_query_manager_command_result::StreamingQueryInstance {
        proto::streaming_query_manager_command_result::StreamingQueryInstance {
            id: Some(self.instance_id()),
            name: self.name.clone(),
        }
    }

    fn set_status(&self, status: &str) {
        if let Ok(mut guard) = self.status.write() {
            *guard = status.to_string();
        }
    }

    fn status_string(&self) -> String {
        self.status.read().map(|g| g.clone()).unwrap_or_else(|_| "UNKNOWN".into())
    }

    fn is_terminated(&self) -> bool {
        self.status_string() == "TERMINATED"
    }

    fn push_progress(&self, json: String) {
        if let Ok(mut progress) = self.progress.write() {
            progress.push(json);
            if progress.len() > 100 {
                progress.remove(0);
            }
        }
    }
}

enum SourceKind {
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
    },
    TableSnapshot {
        relation: proto::Relation,
        emitted: usize,
    },
    Cdc {
        identifier: String,
        options: HashMap<String, String>,
        root: Option<std::path::PathBuf>,
        last_version: Option<u64>,
    },
}

struct WatermarkSpec {
    event_time_col: String,
    delay: Duration,
}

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
        Some(proto::relation::RelType::SubqueryAlias(a)) => {
            a.input.as_ref().is_some_and(|i| contains_streaming(i))
        }
        _ => false,
    }
}

fn parse_spark_duration(text: &str) -> Result<Duration, ConnectError> {
    let trimmed = text.trim();
    // ISO-8601 subset produced by Java Duration.toString: PT#H#M#S(.f)
    if let Some(rest) = trimmed.strip_prefix("PT").or_else(|| trimmed.strip_prefix("P")) {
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
            )))
        }
    };
    Ok(factor.mul_f64(value.max(0.0)))
}

fn detect_source(rel: &proto::Relation) -> Option<SourceKind> {
    match &rel.rel_type {
        Some(proto::relation::RelType::Read(read)) if read.is_streaming => {
            match &read.read_type {
                Some(proto::read::ReadType::DataSource(source)) => {
                    let format = source
                        .format
                        .as_deref()
                        .unwrap_or("parquet")
                        .to_ascii_lowercase();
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
                    } else if format == "memory" {
                        None
                    } else {
                        Some(SourceKind::Files {
                            format,
                            options: source.options.clone(),
                            paths: source.paths.clone(),
                            schema: source.schema.clone(),
                            seen: HashSet::new(),
                        })
                    }
                }
                Some(proto::read::ReadType::NamedTable(_)) => Some(SourceKind::TableSnapshot {
                    relation: rel.clone(),
                    emitted: 0,
                }),
                _ => None,
            }
        }
        Some(proto::relation::RelType::RelationChanges(changes)) if changes.is_streaming => {
            Some(SourceKind::Cdc {
                identifier: changes.unparsed_identifier.clone(),
                options: changes.options.clone(),
                root: None,
                last_version: None,
            })
        }
        Some(proto::relation::RelType::Project(p)) => {
            p.input.as_ref().and_then(|i| detect_source(i))
        }
        Some(proto::relation::RelType::Filter(f)) => {
            f.input.as_ref().and_then(|i| detect_source(i))
        }
        Some(proto::relation::RelType::Aggregate(a)) => {
            a.input.as_ref().and_then(|i| detect_source(i))
        }
        Some(proto::relation::RelType::Join(j)) => j
            .left
            .as_ref()
            .and_then(|i| detect_source(i))
            .or_else(|| j.right.as_ref().and_then(|i| detect_source(i))),
        Some(proto::relation::RelType::Sort(s)) => s.input.as_ref().and_then(|i| detect_source(i)),
        Some(proto::relation::RelType::Limit(l)) => l.input.as_ref().and_then(|i| detect_source(i)),
        Some(proto::relation::RelType::WithWatermark(w)) => {
            w.input.as_ref().and_then(|i| detect_source(i))
        }
        Some(proto::relation::RelType::Deduplicate(d)) => {
            d.input.as_ref().and_then(|i| detect_source(i))
        }
        Some(proto::relation::RelType::Hint(h)) => h.input.as_ref().and_then(|i| detect_source(i)),
        Some(proto::relation::RelType::GroupMap(g)) => {
            g.input.as_ref().and_then(|i| detect_source(i))
        }
        Some(proto::relation::RelType::SubqueryAlias(a)) => {
            a.input.as_ref().and_then(|i| detect_source(i))
        }
        _ => None,
    }
}

fn rewrite_source(
    rel: &proto::Relation,
    replacement: &proto::Relation,
    watermark: &mut Option<WatermarkSpec>,
    dedup: &mut Option<DedupSpec>,
) -> proto::Relation {
    let mut out = rel.clone();
    match &mut out.rel_type {
        Some(proto::relation::RelType::Read(read)) if read.is_streaming => {
            return replacement.clone();
        }
        Some(proto::relation::RelType::RelationChanges(changes)) if changes.is_streaming => {
            return replacement.clone();
        }
        Some(proto::relation::RelType::Project(p)) => {
            if let Some(input) = &p.input {
                p.input = Some(Box::new(rewrite_source(input, replacement, watermark, dedup)));
            }
        }
        Some(proto::relation::RelType::Filter(f)) => {
            if let Some(input) = &f.input {
                f.input = Some(Box::new(rewrite_source(input, replacement, watermark, dedup)));
            }
        }
        Some(proto::relation::RelType::Aggregate(a)) => {
            if let Some(input) = &a.input {
                a.input = Some(Box::new(rewrite_source(input, replacement, watermark, dedup)));
            }
        }
        Some(proto::relation::RelType::Join(j)) => {
            if let Some(left) = &j.left {
                let left = left.clone();
                j.left = Some(Box::new(rewrite_source(&left, replacement, watermark, dedup)));
            }
            if let Some(right) = &j.right {
                let right = right.clone();
                j.right = Some(Box::new(rewrite_source(&right, replacement, watermark, dedup)));
            }
        }
        Some(proto::relation::RelType::Sort(s)) => {
            if let Some(input) = &s.input {
                let input = input.clone();
                s.input = Some(Box::new(rewrite_source(&input, replacement, watermark, dedup)));
            }
        }
        Some(proto::relation::RelType::Limit(l)) => {
            if let Some(input) = &l.input {
                let input = input.clone();
                l.input = Some(Box::new(rewrite_source(&input, replacement, watermark, dedup)));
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
                return rewrite_source(&input, replacement, watermark, dedup);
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
                return rewrite_source(&input, replacement, watermark, dedup);
            }
        }
        Some(proto::relation::RelType::Hint(h)) => {
            if let Some(input) = &h.input {
                let input = input.clone();
                h.input = Some(Box::new(rewrite_source(&input, replacement, watermark, dedup)));
            }
        }
        Some(proto::relation::RelType::GroupMap(g)) => {
            if let Some(input) = &g.input {
                let input = input.clone();
                g.input = Some(Box::new(rewrite_source(&input, replacement, watermark, dedup)));
            }
        }
        Some(proto::relation::RelType::SubqueryAlias(a)) => {
            if let Some(input) = &a.input {
                let input = input.clone();
                a.input = Some(Box::new(rewrite_source(&input, replacement, watermark, dedup)));
            }
        }
        _ => {}
    }
    out
}

pub(crate) fn rate_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Microsecond, None),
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
            if path.file_name().is_some_and(|n| n == "_delta_log" || n == ".spark" || n.to_string_lossy().starts_with('.')) {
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
    pub(crate) fn streaming_registry(
        &self,
    ) -> &Arc<std::sync::RwLock<HashMap<String, Arc<StreamingQueryHandle>>>> {
        &self.streaming_queries
    }

    pub(crate) async fn start_streaming_query(
        &self,
        start: &proto::WriteStreamOperationStart,
    ) -> Result<proto::WriteStreamOperationStartResult, ConnectError> {
        let foreach_batch = start.foreach_batch.as_ref().and_then(|f| match &f.function {
            Some(proto::streaming_foreach_function::Function::PythonFunction(py)) => {
                Some((py.command.clone(), py.python_ver.clone()))
            }
            _ => None,
        });
        let foreach_writer = start.foreach_writer.as_ref().and_then(|f| match &f.function {
            Some(proto::streaming_foreach_function::Function::PythonFunction(py)) => {
                Some((py.command.clone(), py.python_ver.clone()))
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
        let source = detect_source(input).ok_or_else(|| {
            ConnectError::UnsupportedPlan(
                "streaming input has no supported streaming source (rate, file, or table snapshot; streaming reads must set is_streaming)"
                    .into(),
            )
        })?;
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
        let trigger_interval = match &start.trigger {
            Some(proto::write_stream_operation_start::Trigger::ProcessingTimeInterval(text)) => {
                Some(parse_spark_duration(text)?)
            }
            Some(proto::write_stream_operation_start::Trigger::AvailableNow(_))
            | Some(proto::write_stream_operation_start::Trigger::Once(_)) => None,
            Some(
                proto::write_stream_operation_start::Trigger::ContinuousCheckpointInterval(_),
            )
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
        let id = uuid::Uuid::new_v4().to_string();
        let run_id = uuid::Uuid::new_v4().to_string();
        let name = if start.query_name.is_empty() {
            None
        } else {
            Some(start.query_name.clone())
        };
        let handle = Arc::new(StreamingQueryHandle::new(id.clone(), run_id.clone(), name.clone()));
        self.streaming_queries
            .write()
            .map_err(|_| ConnectError::UnsupportedPlan("streaming registry lock is poisoned".into()))?
            .insert(id.clone(), handle.clone());
        let session = self.clone();
        let query_name = start.query_name.clone();
        let output_mode = if start.output_mode.is_empty() {
            "append".to_string()
        } else {
            start.output_mode.clone()
        };
        let sink_path = sink_path_text;
        let table_name = sink_table_name;
        let partitioning = start.partitioning_column_names.clone();
        let clustering = start.clustering_column_names.clone();
        let options = start.options.clone();
        let input_relation = input.clone();
        let loop_handle = handle.clone();
        let result_instance_id = handle.instance_id();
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
                foreach_batch,
                foreach_writer,
            )
            .await;
            handle.terminated.notify_waiters();
        });
        Ok(proto::WriteStreamOperationStartResult {
            query_id: Some(result_instance_id),
            name: name.clone().unwrap_or_default(),
            query_started_event_json: None,
        })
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
            .map_err(|_| ConnectError::UnsupportedPlan("streaming registry lock is poisoned".into()))?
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
                        status_message: handle.status_string(),
                        is_data_available: !handle.is_terminated(),
                        is_trigger_active: false,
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
                Some(proto::streaming_query_command_result::ResultType::RecentProgress(
                    proto::streaming_query_command_result::RecentProgressResult {
                        recent_progress_json: if last.is_empty() { Vec::new() } else { vec![last] },
                    },
                ))
            }
            Some(proto::streaming_query_command::Command::RecentProgress(_)) => {
                let recent = handle
                    .progress
                    .read()
                    .map(|p| p.clone())
                    .unwrap_or_default();
                Some(proto::streaming_query_command_result::ResultType::RecentProgress(
                    proto::streaming_query_command_result::RecentProgressResult {
                        recent_progress_json: recent,
                    },
                ))
            }
            Some(proto::streaming_query_command::Command::Stop(_)) => {
                handle.stopped.store(true, Ordering::SeqCst);
                handle.wake.notify_waiters();
                None
            }
            Some(proto::streaming_query_command::Command::ProcessAllAvailable(_)) => {
                let before = handle.cycles_completed.load(Ordering::SeqCst);
                handle.force_cycle.store(true, Ordering::SeqCst);
                handle.wake.notify_waiters();
                for _ in 0..200 {
                    if handle.cycles_completed.load(Ordering::SeqCst) > before
                        || handle.is_terminated()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                None
            }
            Some(proto::streaming_query_command::Command::Explain(explain)) => {
                let _ = explain;
                Some(proto::streaming_query_command_result::ResultType::Explain(
                    proto::streaming_query_command_result::ExplainResult {
                        result: format!("StreamingQuery(id={}, runId={})", handle.id, handle.run_id),
                    },
                ))
            }
            Some(proto::streaming_query_command::Command::Exception(_)) => {
                let (exception_message, error_class, stack_trace) =
                    match handle.exception.read().ok().and_then(|g| g.clone()) {
                        Some(message) => (Some(message.clone()), Some("org.apache.spark.sql.ConnectException".to_string()), Some(message)),
                        None => (None, None, None),
                    };
                Some(proto::streaming_query_command_result::ResultType::Exception(
                    proto::streaming_query_command_result::ExceptionResult {
                        exception_message,
                        error_class,
                        stack_trace,
                    },
                ))
            }
            Some(proto::streaming_query_command::Command::AwaitTermination(await_termination)) => {
                let timeout_ms = await_termination.timeout_ms;
                let terminated = wait_terminated(&handle, timeout_ms).await;
                Some(proto::streaming_query_command_result::ResultType::AwaitTermination(
                    proto::streaming_query_command_result::AwaitTerminationResult { terminated },
                ))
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
    foreach_batch: Option<(Vec<u8>, String)>,
    foreach_writer: Option<(Vec<u8>, String)>,
) {
    if let Ok(mut guard) = session.current_tws_query_id.lock() {
        *guard = Some(handle.id.clone());
    }
    let mut batch_id: u64 = 0;
    let mut accumulated_rows: Vec<RecordBatch> = Vec::new();
    let mut accumulated_output: Vec<RecordBatch> = Vec::new();
    let mut dedup_state: HashMap<String, i64> = HashMap::new();
    let complete_mode = output_mode.eq_ignore_ascii_case("complete");
    let interval = trigger_interval.unwrap_or(Duration::from_millis(500));
    let result: Result<(), ConnectError> = async {
        loop {
            if handle.stopped.load(Ordering::SeqCst) {
                break;
            }
            // Collect new source rows for this trigger.
            let (new_batches, exhausted) = collect_trigger(&session, &mut source).await?;
            let idle = new_batches.iter().map(|b| b.num_rows()).sum::<usize>() == 0;
            let input_rows_total: usize = new_batches.iter().map(|b| b.num_rows()).sum();
            if !idle {
                // Watermark/dedup extraction from the plan shape.
                let (watermark, dedup) = extract_plan_specs(&input_relation);
                if let Some(spec) = &watermark {
                    let mut max_event_ms: Option<i64> = None;
                    for batch in &new_batches {
                        if let Ok(idx) = batch.schema().index_of(&spec.event_time_col) {
                            for row in 0..batch.num_rows() {
                                if let Ok(scalar) =
                                    ScalarValue::try_from_array(batch.column(idx), row)
                                {
                                    let ms = match scalar {
                                        ScalarValue::TimestampMicrosecond(Some(v), _) => Some(v / 1000),
                                        ScalarValue::TimestampMillisecond(Some(v), _) => Some(v),
                                        ScalarValue::TimestampSecond(Some(v), _) => Some(v * 1000),
                                        ScalarValue::TimestampNanosecond(Some(v), _) => Some(v / 1_000_000),
                                        _ => None,
                                    };
                                    if let Some(ms) = ms {
                                        max_event_ms = Some(max_event_ms.map_or(ms, |cur| cur.max(ms)));
                                    }
                                }
                            }
                        }
                    }
                    if let Ok(mut guard) = session.current_tws_watermark_ms.lock() {
                        *guard = max_event_ms.map(|max_ms| max_ms - spec.delay.as_millis() as i64);
                    }
                }
                let filtered = apply_watermark_dedup(
                    new_batches,
                    watermark.as_ref(),
                    dedup.as_ref(),
                    &mut dedup_state,
                )?;
                if complete_mode {
                    if let Ok(mut guard) = session.current_tws_replay.lock() {
                        *guard = true;
                    }
                    accumulated_rows.extend(filtered.clone());
                    let exec_batches = accumulated_rows.clone();
                    let output = execute_remainder(&session, &input_relation, exec_batches).await?;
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
                        true,
                        &foreach_batch,
                        &foreach_writer,
                        batch_id,
                    )
                    .await?;
                    if let Ok(mut guard) = session.current_tws_replay.lock() {
                        *guard = false;
                    }
                } else {
                    if let Ok(mut guard) = session.current_tws_replay.lock() {
                        *guard = false;
                    }
                    let output = execute_remainder(&session, &input_relation, filtered).await?;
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
                    )
                    .await?;
                }
                batch_id += 1;
                handle.cycles_completed.store(batch_id, Ordering::SeqCst);
                handle.push_progress(progress_json(&handle, batch_id, input_rows_total));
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
            // Sleep until next trigger or a force-cycle request.
            let sleep_fut = tokio::time::sleep(interval);
            tokio::select! {
                _ = sleep_fut => {}
                _ = handle.wake.notified() => {
                    handle.force_cycle.store(false, Ordering::SeqCst);
                }
            }
        }
        Ok(())
    }
    .await;
    match result {
        Ok(()) => {}
        Err(error) => {
            if let Ok(mut slot) = handle.exception.write() {
                *slot = Some(error.to_string());
            }
        }
    }
    if let Ok(mut guard) = session.current_tws_query_id.lock() {
        *guard = None;
    }
    handle.set_status("TERMINATED");
    handle.terminated.notify_waiters();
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
                if dedup.is_none() {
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
                .map(|row| match ScalarValue::try_from_array(batch.column(idx), row) {
                    Ok(ScalarValue::TimestampMicrosecond(Some(v), _)) => Some(v),
                    Ok(ScalarValue::TimestampMillisecond(Some(v), _)) => Some(v * 1000),
                    Ok(ScalarValue::TimestampSecond(Some(v), _)) => Some(v * 1_000_000),
                    Ok(ScalarValue::TimestampNanosecond(Some(v), _)) => Some(v / 1000),
                    _ => None,
                })
                .collect(),
            None => vec![None; batch.num_rows()],
        };
        let max_event = event_times.iter().flatten().copied().max();
        let watermark_micros = match (watermark, max_event) {
            (Some(spec), Some(max_event)) => {
                Some(max_event - spec.delay.as_micros() as i64)
            }
            _ => None,
        };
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
            if let (Some(wm), Some(et)) = (watermark_micros, event_time) {
                if et < wm {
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
        if let Some(wm) = watermark_micros {
            if dedup.is_some_and(|d| d.within_watermark) {
                dedup_state.retain(|_, seen| *seen >= wm);
            }
        }
        if keep.len() == batch.num_rows() {
            out.push(batch);
        } else if !keep.is_empty() {
            let index_array =
                datafusion::arrow::array::UInt32Array::from(keep);
            let columns: Vec<ArrayRef> = batch
                .columns()
                .iter()
                .map(|col| {
                    datafusion::arrow::compute::take(col.as_ref(), &index_array, None)
                        .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))
                })
                .collect::<Result<Vec<_>, _>>()?;
            out.push(RecordBatch::try_new(schema, columns).map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))?);
        }
    }
    Ok(out)
}

async fn collect_trigger(
    session: &ConnectSession,
    source: &mut SourceKind,
) -> Result<(Vec<RecordBatch>, bool), ConnectError> {
    match source {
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
                    let offset_micros =
                        ((base + i) as f64 / *rows_per_second * 1_000_000.0) as i64;
                    let start_micros =
                        std::time::SystemTime::now()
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
                    Arc::new(TimestampMicrosecondArray::from(timestamps)) as ArrayRef,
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
            files.sort();
            let fresh: Vec<_> = files
                .into_iter()
                .filter(|f| !seen.contains(f))
                .collect();
            if fresh.is_empty() {
                return Ok((Vec::new(), true));
            }
            let mut batches = Vec::new();
            for file in &fresh {
                seen.insert(file.clone());
                let query = session
                    .read_data_source(
                        format,
                        &file.to_string_lossy(),
                        options,
                        schema
                            .as_deref()
                            .filter(|text| !text.trim().is_empty()),
                    )
                    .await?;
                batches.extend(query.collect().await.map_err(ConnectError::Sql)?);
            }
            Ok((batches, false))
        }
        SourceKind::TableSnapshot { relation, emitted } => {
            let query = session.plan_relation(relation).await?;
            let schema = query.arrow_schema();
            let all_batches = query.collect().await.map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))?;
            let batch = datafusion::arrow::compute::concat_batches(&schema, &all_batches)
                .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))?;
            let total = batch.num_rows();
            if total <= *emitted {
                return Ok((Vec::new(), true));
            }
            let slice = batch.slice(*emitted, total - *emitted);
            *emitted = total;
            Ok((vec![slice], false))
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
    }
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
        rel_type: Some(proto::relation::RelType::LocalRelation(proto::LocalRelation {
            data: Some(encode_batches(&schema, &batches)?),
            schema: None,
        })),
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
) -> Result<(), ConnectError> {
    if batches.is_empty() {
        return Ok(());
    }
    if let Some((command, python_ver)) = foreach_batch {
        return run_foreach_worker(command, python_ver, true, batch_id, &batches).await;
    }
    if let Some((command, python_ver)) = foreach_writer {
        return run_foreach_worker(command, python_ver, false, batch_id, &batches).await;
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
                Ok(existing_query) => existing_query
                    .collect()
                    .await
                    .unwrap_or_default(),
                Err(_) => Vec::new(),
            };
            let mut all = if replace { Vec::new() } else { existing };
            all.extend(batches);
            if let Some(first) = all.first() {
                let schema = first.schema();
                let _ = session.sql.deregister_table(query_name);
                session
                    .sql
                    .register_batches(query_name, schema, vec![all])
                    .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))?;
            }
            Ok(())
        }
        "console" => {
            for batch in &batches {
                eprintln!("streaming console batch:\n{batch:?}");
            }
            Ok(())
        }
        "table" => {
            let table = table_name.as_deref().ok_or_else(|| {
                ConnectError::UnsupportedPlan("table streaming sink requires a table name".into())
            })?;
            let schema = batches[0].schema();
            let local = proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::LocalRelation(proto::LocalRelation {
                    data: Some(encode_batches(&schema, &batches)?),
                    schema: None,
                })),
            };
            let write = proto::WriteOperation {
                input: Some(local),
                source: Some(String::new()),
                save_type: Some(proto::write_operation::SaveType::Table(
                    proto::write_operation::SaveTable {
                        table_name: table.to_string(),
                        save_method: proto::write_operation::save_table::TableSaveMethod::SaveAsTable as i32,
                    },
                )),
                mode: if replace {
                    proto::write_operation::SaveMode::Overwrite as i32
                } else {
                    proto::write_operation::SaveMode::Append as i32
                },
                partitioning_columns: partitioning.to_vec(),
                clustering_columns: clustering.to_vec(),
                options: options.clone(),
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
                rel_type: Some(proto::relation::RelType::LocalRelation(proto::LocalRelation {
                    data: Some(encode_batches(&schema, &batches)?),
                    schema: None,
                })),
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
                options: options.clone(),
                ..Default::default()
            };
            session.execute_write_operation(&write).await
        }
    }
}

fn progress_json(handle: &StreamingQueryHandle, batch_id: u64, num_rows: usize) -> String {
    let now_millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    serde_json::json!({
        "id": handle.id,
        "runId": handle.run_id,
        "name": handle.name,
        "timestamp": format_iso8601_z(now_millis),
        "batchId": batch_id,
        "batchDuration": 0,
        "numInputRows": num_rows,
        "inputRowsPerSecond": 0.0,
        "processedRowsPerSecond": 0.0,
        "durationMs": {"addBatch": 0, "triggerExecution": 0, "getBatch": 0, "queryPlanning": 0, "stateOperator": 0},
        "eventTime": {"watermark": "1970-01-01T00:00:00.000Z"},
        "stateOperators": [],
        "sources": [{
            "description": "StreamingSource",
            "startOffset": "0",
            "endOffset": num_rows.to_string(),
            "latestOffset": num_rows.to_string(),
            "numInputRows": num_rows,
            "inputRowsPerSecond": 0.0,
            "processedRowsPerSecond": 0.0,
            "metrics": {}
        }],
        "sink": {"description": "Sink", "numOutputRows": num_rows, "metrics": {}},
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
    format!(
        "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z"
    )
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
            let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
            let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
            ipc_b64.push(ALPHABET[(n >> 18) as usize & 63] as char);
            ipc_b64.push(ALPHABET[(n >> 12) as usize & 63] as char);
            ipc_b64.push(if chunk.len() > 1 { ALPHABET[(n >> 6) as usize & 63] as char } else { '=' });
            ipc_b64.push(if chunk.len() > 2 { ALPHABET[n as usize & 63] as char } else { '=' });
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
        let tail: String = stderr.chars().rev().take(4000).collect::<String>().chars().rev().collect();
        return Err(ConnectError::UnsupportedPlan(format!(
            "foreach worker failed (exit {}): {tail}",
            output.status
        )));
    }
    Ok(())
}

