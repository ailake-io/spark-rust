//! Declarative pipelines (Spark Declarative Pipelines / Lakeflow) in SQL.
//!
//! A pipeline is a set of SQL files defining datasets:
//!
//! - `CREATE [OR REFRESH] MATERIALIZED VIEW v [(CONSTRAINT ...)] AS query`
//!   recomputed on every update;
//! - `CREATE [OR REFRESH] STREAMING TABLE t [(CONSTRAINT ...)] AS query`
//!   where `STREAM(src)` reads only rows/files not processed before;
//! - `CREATE TEMPORARY VIEW v AS query` (not persisted);
//! - `CREATE FLOW f AS INSERT INTO t BY NAME query` (extra append flow);
//! - `AUTO CDC INTO t FROM STREAM(src) KEYS (k) [APPLY AS DELETE WHEN c]
//!   SEQUENCE BY s [COLUMNS * EXCEPT (a)] STORED AS SCD TYPE 1|2`
//!   (`APPLY CHANGES INTO` is accepted too).
//!
//! Expectations: `CONSTRAINT name EXPECT (cond) [ON VIOLATION DROP ROW |
//! FAIL UPDATE]`; without an action violations are counted and kept.
//! Datasets run in dependency order; results are Delta tables (in Unity
//! Catalog when the pipeline names a catalog), state and events live in the
//! pipeline's storage directory.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use axum::extract::{Path as UrlPath, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use engine_sql::NativeSession;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::watch;

use crate::store::{JsonFile, append_json_line, now_ms};
use crate::uc::{ColumnInfo, TableInfo};
use crate::uc_catalog::UcBackend;

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct PipelineSpec {
    pub name: String,
    /// SQL files or directories (all `*.sql` inside, recursively).
    #[serde(default)]
    pub libraries: Vec<Library>,
    /// State, checkpoints, events and (without a catalog) the tables.
    #[serde(default)]
    pub storage: String,
    /// Unity Catalog catalog/schema for the datasets.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
    #[serde(
        default,
        alias = "target",
        alias = "database",
        skip_serializing_if = "Option::is_none"
    )]
    pub schema: Option<String>,
    #[serde(default)]
    pub configuration: BTreeMap<String, String>,
    #[serde(default)]
    pub continuous: bool,
    /// Seconds between continuous updates.
    #[serde(default = "default_interval")]
    pub trigger_interval_seconds: u64,
}

fn default_interval() -> u64 {
    60
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct Library {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<FileRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub glob: Option<GlobRef>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct FileRef {
    pub path: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct GlobRef {
    /// Directory (or `dir/**`): every `.sql` file under it.
    pub include: String,
}

#[derive(Clone, Debug, PartialEq)]
enum Kind {
    MaterializedView,
    StreamingTable,
    TemporaryView,
    Flow { target: String },
    Cdc(CdcSpec),
}

#[derive(Clone, Debug, PartialEq)]
struct CdcSpec {
    target: String,
    source: String,
    keys: Vec<String>,
    delete_when: Option<String>,
    sequence_by: String,
    except_columns: Vec<String>,
    scd_type: u8,
}

#[derive(Clone, Debug, PartialEq)]
struct Expectation {
    name: String,
    condition: String,
    /// `warn`, `drop`, `fail`.
    action: String,
}

#[derive(Clone, Debug, PartialEq)]
struct Dataset {
    name: String,
    kind: Kind,
    query: String,
    expectations: Vec<Expectation>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct DatasetMetrics {
    pub name: String,
    pub kind: String,
    pub rows_written: u64,
    pub expectations: Vec<ExpectationMetrics>,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct ExpectationMetrics {
    pub name: String,
    pub action: String,
    pub passed: u64,
    pub failed: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Update {
    pub update_id: String,
    pub pipeline_id: String,
    /// `RUNNING`, `COMPLETED`, `FAILED`, `CANCELED`.
    pub state: String,
    pub full_refresh: bool,
    pub start_time: i64,
    pub end_time: i64,
    pub datasets: Vec<DatasetMetrics>,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Pipeline {
    pub pipeline_id: String,
    pub spec: PipelineSpec,
    pub created_time: i64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct PipelinesState {
    pipelines: BTreeMap<String, Pipeline>,
    updates: Vec<Update>,
}

/// Per-pipeline checkpoint: rows of each upstream stream already read and
/// files of each `read_files` source already ingested.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Checkpoint {
    stream_rows: BTreeMap<String, u64>,
    files: BTreeMap<String, Vec<String>>,
}

/// SQL sessions for pipeline updates (local or on the cluster, with the
/// catalogs the server knows).
pub type SessionFactory = Arc<dyn Fn() -> NativeSession + Send + Sync>;

#[derive(Clone)]
pub struct Pipelines {
    state: Arc<Mutex<JsonFile<PipelinesState>>>,
    sessions: SessionFactory,
    uc: Option<UcBackend>,
    running: Arc<Mutex<HashMap<String, watch::Sender<bool>>>>,
}

#[derive(Debug)]
pub struct PipelineError(pub StatusCode, pub String);

impl IntoResponse for PipelineError {
    fn into_response(self) -> Response {
        (
            self.0,
            Json(json!({"error_code": "INVALID_PARAMETER_VALUE", "message": self.1})),
        )
            .into_response()
    }
}

fn bad(message: impl Into<String>) -> PipelineError {
    PipelineError(StatusCode::BAD_REQUEST, message.into())
}

impl Pipelines {
    pub fn open(
        dir: impl Into<PathBuf>,
        sessions: SessionFactory,
        uc: Option<UcBackend>,
    ) -> std::io::Result<Self> {
        Ok(Self {
            state: Arc::new(Mutex::new(JsonFile::open(
                dir.into().join("pipelines.json"),
            )?)),
            sessions,
            uc,
            running: Arc::default(),
        })
    }

    fn update_state<T>(&self, f: impl FnOnce(&mut PipelinesState) -> T) -> T {
        let mut file = self.state.lock().expect("pipelines lock");
        let mut copy = file.get().clone();
        let value = f(&mut copy);
        let _ = file.set(copy);
        value
    }

    fn read<T>(&self, f: impl FnOnce(&PipelinesState) -> T) -> T {
        f(self.state.lock().expect("pipelines lock").get())
    }

    pub fn create(&self, mut spec: PipelineSpec) -> Result<String, PipelineError> {
        if spec.name.trim().is_empty() {
            return Err(bad("pipeline name is required"));
        }
        let id = uuid::Uuid::new_v4().to_string();
        if spec.storage.is_empty() {
            spec.storage = std::env::temp_dir()
                .join("spark-rust-pipelines")
                .join(&id)
                .to_string_lossy()
                .into_owned();
        }
        // Parse now so definition errors show up at creation.
        load_datasets(&spec).map_err(bad)?;
        let pipeline = Pipeline {
            pipeline_id: id.clone(),
            spec,
            created_time: now_ms(),
        };
        self.update_state(|s| s.pipelines.insert(id.clone(), pipeline));
        Ok(id)
    }

    pub fn list(&self) -> Vec<Pipeline> {
        self.read(|s| s.pipelines.values().cloned().collect())
    }

    pub fn get(&self, id: &str) -> Result<Pipeline, PipelineError> {
        self.read(|s| s.pipelines.get(id).cloned()).ok_or_else(|| {
            PipelineError(
                StatusCode::NOT_FOUND,
                format!("Pipeline {id} does not exist."),
            )
        })
    }

    pub fn delete(&self, id: &str) -> Result<(), PipelineError> {
        self.stop(id);
        self.update_state(|s| s.pipelines.remove(id))
            .map(drop)
            .ok_or_else(|| {
                PipelineError(
                    StatusCode::NOT_FOUND,
                    format!("Pipeline {id} does not exist."),
                )
            })
    }

    pub fn updates(&self, id: &str) -> Vec<Update> {
        self.read(|s| {
            s.updates
                .iter()
                .rev()
                .filter(|u| u.pipeline_id == id)
                .cloned()
                .collect()
        })
    }

    pub fn events(&self, id: &str) -> Result<Vec<Value>, PipelineError> {
        let pipeline = self.get(id)?;
        let path = Path::new(&pipeline.spec.storage).join("system/events.jsonl");
        Ok(std::fs::read_to_string(path)
            .unwrap_or_default()
            .lines()
            .filter_map(|l| serde_json::from_str(l).ok())
            .collect())
    }

    /// Stop a continuous pipeline.
    pub fn stop(&self, id: &str) {
        if let Some(stop) = self.running.lock().expect("running lock").remove(id) {
            let _ = stop.send(true);
        }
    }

    /// Start an update: once, or a continuous loop when the pipeline is
    /// continuous. Returns the first update's id.
    pub fn start(&self, id: &str, full_refresh: bool) -> Result<String, PipelineError> {
        let pipeline = self.get(id)?;
        if self.running.lock().expect("running lock").contains_key(id) {
            return Err(bad(format!("pipeline {id} already has an active update")));
        }
        let update_id = uuid::Uuid::new_v4().to_string();
        let (stop, mut stopped) = watch::channel(false);
        self.running
            .lock()
            .expect("running lock")
            .insert(id.to_owned(), stop);
        let this = self.clone();
        let first = update_id.clone();
        tokio::spawn(async move {
            let mut update_id = first;
            let mut refresh = full_refresh;
            loop {
                let _ = this.run_update(&pipeline, &update_id, refresh).await;
                refresh = false;
                if !pipeline.spec.continuous || *stopped.borrow() {
                    break;
                }
                let wait =
                    std::time::Duration::from_secs(pipeline.spec.trigger_interval_seconds.max(1));
                tokio::select! {
                    _ = tokio::time::sleep(wait) => {}
                    _ = stopped.changed() => break,
                }
                update_id = uuid::Uuid::new_v4().to_string();
            }
            this.running
                .lock()
                .expect("running lock")
                .remove(&pipeline.pipeline_id);
        });
        Ok(update_id)
    }

    /// Run one update to completion (used by jobs and the CLI).
    pub async fn run_once(&self, id: &str, full_refresh: bool) -> Result<Update, String> {
        let pipeline = self.get(id).map_err(|e| e.1)?;
        let update_id = uuid::Uuid::new_v4().to_string();
        let update = self.run_update(&pipeline, &update_id, full_refresh).await;
        match update.state.as_str() {
            "COMPLETED" => Ok(update),
            _ => Err(update
                .error
                .clone()
                .unwrap_or_else(|| "pipeline update failed".into())),
        }
    }

    async fn run_update(&self, pipeline: &Pipeline, update_id: &str, full_refresh: bool) -> Update {
        let mut update = Update {
            update_id: update_id.into(),
            pipeline_id: pipeline.pipeline_id.clone(),
            state: "RUNNING".into(),
            full_refresh,
            start_time: now_ms(),
            end_time: 0,
            datasets: Vec::new(),
            error: None,
        };
        self.update_state(|s| {
            s.updates.push(update.clone());
            let excess = s.updates.len().saturating_sub(2_000);
            s.updates.drain(..excess);
        });
        let storage = PathBuf::from(&pipeline.spec.storage);
        let events = storage.join("system/events.jsonl");
        let _ = append_json_line(
            &events,
            &json!({"timestamp": now_ms(), "update_id": update_id, "event_type": "update_progress", "state": "RUNNING"}),
        );
        let result = match JsonFile::open(storage.join("system/checkpoint.json")) {
            Ok(checkpoint) => {
                let mut runner = Runner {
                    spec: &pipeline.spec,
                    pipeline_id: &pipeline.pipeline_id,
                    storage: storage.clone(),
                    session: (self.sessions)(),
                    uc: self.uc.clone(),
                    full_refresh,
                    checkpoint,
                    pending_rows: Vec::new(),
                    pending_files: Vec::new(),
                };
                if full_refresh {
                    let _ = runner.checkpoint.set(Checkpoint::default());
                }
                runner.run(&mut update.datasets).await
            }
            Err(error) => Err(format!("cannot open pipeline checkpoint: {error}")),
        };
        update.end_time = now_ms();
        match result {
            Ok(()) => update.state = "COMPLETED".into(),
            Err(error) => {
                update.state = "FAILED".into();
                update.error = Some(error);
            }
        }
        for dataset in &update.datasets {
            let _ = append_json_line(
                &events,
                &json!({"timestamp": now_ms(), "update_id": update_id, "event_type": "flow_progress", "details": dataset}),
            );
        }
        let _ = append_json_line(
            &events,
            &json!({"timestamp": now_ms(), "update_id": update_id, "event_type": "update_progress", "state": update.state, "error": update.error}),
        );
        let finished = update.clone();
        self.update_state(|s| {
            if let Some(entry) = s
                .updates
                .iter_mut()
                .find(|u| u.update_id == finished.update_id)
            {
                *entry = finished;
            }
        });
        update
    }
}

struct Runner<'a> {
    spec: &'a PipelineSpec,
    pipeline_id: &'a str,
    storage: PathBuf,
    session: NativeSession,
    uc: Option<UcBackend>,
    full_refresh: bool,
    checkpoint: JsonFile<Checkpoint>,
    /// Offsets read but not committed yet (committed after the write).
    pending_rows: Vec<(String, u64)>,
    pending_files: Vec<(String, Vec<String>)>,
}

impl Runner<'_> {
    async fn run(&mut self, metrics: &mut Vec<DatasetMetrics>) -> Result<(), String> {
        let datasets = load_datasets(self.spec)?;
        let order = topological(&datasets)?;
        for (key, value) in &self.spec.configuration {
            let _ = self.session.sql(&format!("SET {key}={value}")).await;
        }
        for index in order {
            let dataset = &datasets[index];
            let mut m = DatasetMetrics {
                name: dataset.name.clone(),
                kind: kind_name(&dataset.kind).into(),
                ..Default::default()
            };
            let result = self.run_dataset(dataset, &datasets, &mut m).await;
            if let Err(error) = &result {
                m.error = Some(error.clone());
            }
            metrics.push(m);
            result?;
        }
        Ok(())
    }

    fn location(&self, name: &str) -> String {
        self.storage
            .join("tables")
            .join(name.to_ascii_lowercase())
            .to_string_lossy()
            .into_owned()
    }

    fn full_name(&self, name: &str) -> Option<String> {
        Some(format!(
            "{}.{}.{name}",
            self.spec.catalog.as_ref()?,
            self.spec.schema.as_deref().unwrap_or("default")
        ))
    }

    /// Delta location of a persisted dataset; creates its catalog entry.
    fn target_location(&self, name: &str, schema: &SchemaRef) -> Result<String, String> {
        let (Some(uc), Some(full_name)) = (&self.uc, self.full_name(name)) else {
            return Ok(self.location(name));
        };
        if let Some(info) = uc.get_table(&full_name).map_err(|e| e.to_string())? {
            return info
                .storage_location
                .ok_or_else(|| format!("{full_name} has no location"));
        }
        let (catalog, rest) = full_name.split_once('.').expect("three parts");
        let (schema_name, table) = rest.split_once('.').expect("three parts");
        let info = uc
            .create_table(TableInfo {
                name: table.into(),
                catalog_name: catalog.into(),
                schema_name: schema_name.into(),
                columns: schema
                    .fields()
                    .iter()
                    .map(|f| ColumnInfo {
                        name: f.name().clone(),
                        type_text: engine_sql::spark_type_text(f.data_type())
                            .unwrap_or_else(|_| f.data_type().to_string()),
                        nullable: f.is_nullable(),
                        ..Default::default()
                    })
                    .collect(),
                properties: BTreeMap::from([(
                    "pipelines.pipelineId".into(),
                    self.pipeline_id.into(),
                )]),
                ..Default::default()
            })
            .map_err(|e| e.to_string())?;
        info.storage_location
            .ok_or_else(|| format!("{full_name} has no location"))
    }

    async fn run_dataset(
        &mut self,
        dataset: &Dataset,
        all: &[Dataset],
        metrics: &mut DatasetMetrics,
    ) -> Result<(), String> {
        let sources = references(&dataset.query, all);
        match &dataset.kind {
            Kind::TemporaryView => {
                let batches = self.query(&dataset.query, false).await?;
                let batches = self.expect(dataset, batches, metrics).await?;
                self.register(&dataset.name, batches)?;
            }
            Kind::MaterializedView => {
                let batches = self.query(&dataset.query, false).await?;
                let batches = self.expect(dataset, batches, metrics).await?;
                metrics.rows_written = rows(&batches);
                self.write(&dataset.name, &batches, true).await?;
                self.register(&dataset.name, batches)?;
                self.lineage(&sources, &dataset.name);
            }
            Kind::StreamingTable | Kind::Flow { .. } => {
                let target = match &dataset.kind {
                    Kind::Flow { target } => target.clone(),
                    _ => dataset.name.clone(),
                };
                let first = !self.exists(&target).await;
                let batches = self.query(&dataset.query, true).await?;
                let batches = self.expect(dataset, batches, metrics).await?;
                metrics.rows_written = rows(&batches);
                let overwrite = first && self.full_refresh;
                if !batches.is_empty() || first {
                    self.write(&target, &batches, overwrite).await?;
                }
                let all_rows = self.read_target(&target).await?;
                self.register(&target, all_rows)?;
                self.lineage(&sources, &target);
                self.commit_streams()?;
            }
            Kind::Cdc(cdc) => {
                metrics.rows_written = self.apply_changes(cdc).await?;
                self.lineage(&[cdc.source.clone()], &cdc.target);
            }
        }
        Ok(())
    }

    async fn exists(&self, name: &str) -> bool {
        let catalog_location = self.full_name(name).and_then(|full| {
            self.uc
                .as_ref()
                .and_then(|uc| uc.get_table(&full).ok().flatten())
                .and_then(|t| t.storage_location)
        });
        for location in std::iter::once(self.location(name)).chain(catalog_location) {
            if self
                .session
                .is_delta_table(&location)
                .await
                .unwrap_or(false)
            {
                return true;
            }
        }
        false
    }

    async fn read_target(&self, name: &str) -> Result<Vec<RecordBatch>, String> {
        let location = match (&self.uc, self.full_name(name)) {
            (Some(uc), Some(full)) => uc
                .get_table(&full)
                .map_err(|e| e.to_string())?
                .and_then(|t| t.storage_location)
                .unwrap_or_else(|| self.location(name)),
            _ => self.location(name),
        };
        if !self
            .session
            .is_delta_table(&location)
            .await
            .unwrap_or(false)
        {
            return Ok(Vec::new());
        }
        self.session
            .read_delta(&location)
            .await
            .map_err(|e| e.to_string())?
            .collect()
            .await
            .map_err(|e| e.to_string())
    }

    async fn write(
        &self,
        name: &str,
        batches: &[RecordBatch],
        overwrite: bool,
    ) -> Result<(), String> {
        let Some(schema) = batches.first().map(|b| b.schema()) else {
            return Ok(());
        };
        let location = self.target_location(name, &schema)?;
        self.session
            .write_delta_batches(&location, batches, &[], &[], overwrite)
            .await
            .map_err(|e| e.to_string())
    }

    fn register(&self, name: &str, batches: Vec<RecordBatch>) -> Result<(), String> {
        let Some(schema) = batches.first().map(|b| b.schema()) else {
            return Ok(());
        };
        let table = self
            .session
            .read_batches(schema, vec![batches])
            .map_err(|e| e.to_string())?
            .into_view();
        self.session
            .register_table(name, table)
            .map_err(|e| e.to_string())
    }

    fn lineage(&self, sources: &[String], target: &str) {
        if let (Some(uc), Some(full)) = (&self.uc, self.full_name(target)) {
            let sources = sources
                .iter()
                .map(|s| self.full_name(s).unwrap_or_else(|| s.clone()))
                .collect();
            uc.record_lineage(sources, full, format!("pipeline:{}", self.spec.name));
        }
    }

    /// Run `sql`; with `incremental`, `STREAM(x)` reads only new data.
    async fn query(&mut self, sql: &str, incremental: bool) -> Result<Vec<RecordBatch>, String> {
        let sql = self.bind_streams(sql, incremental).await?;
        self.session
            .sql(&sql)
            .await
            .map_err(|e| e.to_string())?
            .collect()
            .await
            .map_err(|e| e.to_string())
    }

    /// Replace each `STREAM(src)` / `STREAM src` with a view of the rows (or
    /// files) not consumed yet; offsets commit after the dataset is written.
    async fn bind_streams(&mut self, sql: &str, incremental: bool) -> Result<String, String> {
        let mut out = String::new();
        let mut rest = sql;
        let mut index = 0;
        while let Some(position) = find_keyword(rest, "STREAM") {
            let after = rest[position + 6..].trim_start();
            let (source, consumed) = if let Some(inner) = after.strip_prefix('(') {
                let end = matching_paren(inner).ok_or("unbalanced STREAM(...)")?;
                (
                    inner[..end].trim().to_string(),
                    rest.len() - after.len() + end + 2,
                )
            } else {
                let name: String = after
                    .chars()
                    .take_while(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '`'))
                    .collect();
                if name.is_empty() {
                    out.push_str(&rest[..position + 6]);
                    rest = &rest[position + 6..];
                    continue;
                }
                (name.clone(), rest.len() - after.len() + name.len())
            };
            out.push_str(&rest[..position]);
            let view = format!("__stream_{index}");
            index += 1;
            let batches = self.stream_batches(&source, incremental).await?;
            match batches.first().map(|b| b.schema()) {
                Some(_) => self.register(&view, batches)?,
                None => {
                    // No new data: same columns, no rows.
                    let empty = self
                        .session
                        .sql(&format!("SELECT * FROM {} LIMIT 0", plain_source(&source)))
                        .await
                        .map_err(|e| e.to_string())?;
                    self.session
                        .register_table(&view, empty.into_view())
                        .map_err(|e| e.to_string())?;
                }
            }
            out.push_str(&view);
            rest = &rest[consumed..];
        }
        out.push_str(rest);
        Ok(out)
    }

    async fn stream_batches(
        &mut self,
        source: &str,
        incremental: bool,
    ) -> Result<Vec<RecordBatch>, String> {
        let source = source.trim();
        // `read_files('path', format => 'json')`: new files only.
        if source.to_ascii_lowercase().starts_with("read_files")
            || source.to_ascii_lowercase().starts_with("cloud_files")
        {
            let (path, format) = read_files_args(source)?;
            let seen: HashSet<String> = self
                .checkpoint
                .get()
                .files
                .get(source)
                .map(|f| f.iter().cloned().collect())
                .unwrap_or_default();
            let files = self
                .session
                .list_files(&path)
                .await
                .map_err(|e| format!("{path}: {e}"))?;
            let new: Vec<String> = files
                .into_iter()
                .filter(|f| !incremental || !seen.contains(f))
                .collect();
            let mut batches = Vec::new();
            for file in &new {
                batches.extend(read_file(&self.session, file, &format).await?);
            }
            if batches.is_empty() {
                // No new files: keep the columns with zero rows.
                if let Some(first) = seen.iter().min() {
                    batches = read_file(&self.session, first, &format)
                        .await?
                        .into_iter()
                        .take(1)
                        .map(|b| b.slice(0, 0))
                        .collect();
                }
            }
            self.pending_files.push((source.to_string(), new));
            return Ok(batches);
        }
        let all = self
            .session
            .sql(&format!("SELECT * FROM {}", plain_source(source)))
            .await
            .map_err(|e| e.to_string())?
            .collect()
            .await
            .map_err(|e| e.to_string())?;
        let total = rows(&all);
        let done = if incremental {
            self.checkpoint
                .get()
                .stream_rows
                .get(source)
                .copied()
                .unwrap_or(0)
        } else {
            0
        };
        self.pending_rows.push((source.to_string(), total));
        Ok(skip_rows(all, done.min(total)))
    }

    fn commit_streams(&mut self) -> Result<(), String> {
        let mut checkpoint = self.checkpoint.get().clone();
        for (source, total) in self.pending_rows.drain(..) {
            checkpoint.stream_rows.insert(source, total);
        }
        for (source, files) in self.pending_files.drain(..) {
            checkpoint.files.entry(source).or_default().extend(files);
        }
        self.checkpoint.set(checkpoint).map_err(|e| e.to_string())
    }

    async fn expect(
        &self,
        dataset: &Dataset,
        batches: Vec<RecordBatch>,
        metrics: &mut DatasetMetrics,
    ) -> Result<Vec<RecordBatch>, String> {
        if dataset.expectations.is_empty() || batches.is_empty() {
            return Ok(batches);
        }
        let schema = batches[0].schema();
        let view = format!("__expect_{}", dataset.name.to_ascii_lowercase());
        self.register(&view, batches)?;
        let mut keep = Vec::new();
        for e in &dataset.expectations {
            let counts = self
                .session
                .sql(&format!(
                    "SELECT count_if(coalesce({c}, false)) AS passed, count_if(NOT coalesce({c}, false)) AS failed FROM {view}",
                    c = e.condition
                ))
                .await
                .map_err(|err| format!("expectation {}: {err}", e.name))?
                .collect()
                .await
                .map_err(|err| err.to_string())?;
            let (passed, failed) = first_two_counts(&counts);
            metrics.expectations.push(ExpectationMetrics {
                name: e.name.clone(),
                action: e.action.clone(),
                passed,
                failed,
            });
            if e.action == "fail" && failed > 0 {
                return Err(format!(
                    "[EXPECTATION_VIOLATION] {failed} rows of '{}' violate expectation '{}' ({}) with ON VIOLATION FAIL UPDATE",
                    dataset.name, e.name, e.condition
                ));
            }
            if e.action == "drop" {
                keep.push(format!("coalesce({}, false)", e.condition));
            }
        }
        let filter = if keep.is_empty() {
            "true".into()
        } else {
            keep.join(" AND ")
        };
        let kept = self
            .session
            .sql(&format!("SELECT * FROM {view} WHERE {filter}"))
            .await
            .map_err(|e| e.to_string())?
            .collect()
            .await
            .map_err(|e| e.to_string())?;
        Ok(if kept.is_empty() {
            vec![RecordBatch::new_empty(schema)]
        } else {
            kept
        })
    }

    /// AUTO CDC / APPLY CHANGES: keep every change in a state table, then
    /// rebuild the target (SCD1: latest non-deleted row per key; SCD2: one
    /// row per version with `__START_AT` / `__END_AT`).
    async fn apply_changes(&mut self, cdc: &CdcSpec) -> Result<u64, String> {
        let changes = self.stream_batches(&cdc.source, true).await?;
        let state_name = format!("{}__cdc_changes", cdc.target);
        let state_location = self.storage.join("system").join(&state_name);
        let state_location = state_location.to_string_lossy().into_owned();
        if !changes.is_empty() {
            self.session
                .write_delta_batches(&state_location, &changes, &[], &[], false)
                .await
                .map_err(|e| e.to_string())?;
        }
        if !Path::new(&state_location).join("_delta_log").exists() {
            self.commit_streams()?;
            return Ok(0);
        }
        let all = self
            .session
            .read_delta(&state_location)
            .await
            .map_err(|e| e.to_string())?
            .collect()
            .await
            .map_err(|e| e.to_string())?;
        self.register("__cdc_all", all)?;
        let keys = cdc.keys.join(", ");
        let seq = &cdc.sequence_by;
        let deleted = cdc
            .delete_when
            .as_deref()
            .map(|c| format!("coalesce({c}, false)"))
            .unwrap_or_else(|| "false".into());
        let mut hidden = cdc.except_columns.clone();
        hidden.push("__deleted".into());
        let except = format!("EXCEPT ({})", hidden.join(", "));
        let sql = if cdc.scd_type == 2 {
            format!(
                "SELECT * {except}, {seq} AS __START_AT, __next AS __END_AT FROM (
                   SELECT *, LEAD({seq}) OVER (PARTITION BY {keys} ORDER BY {seq}) AS __next
                   FROM (SELECT DISTINCT *, {deleted} AS __deleted FROM __cdc_all))
                 WHERE NOT __deleted",
                except = except.replace("EXCEPT (", "EXCEPT (__next, ")
            )
        } else {
            format!(
                "SELECT * {except} FROM (
                   SELECT *, {deleted} AS __deleted,
                          row_number() OVER (PARTITION BY {keys} ORDER BY {seq} DESC) AS __rank
                   FROM __cdc_all)
                 WHERE __rank = 1 AND NOT __deleted",
                except = except.replace("EXCEPT (", "EXCEPT (__rank, ")
            )
        };
        let target = self
            .session
            .sql(&sql)
            .await
            .map_err(|e| format!("APPLY CHANGES into {}: {e}", cdc.target))?
            .collect()
            .await
            .map_err(|e| e.to_string())?;
        let count = rows(&target);
        self.write(&cdc.target, &target, true).await?;
        self.register(&cdc.target, target)?;
        self.commit_streams()?;
        Ok(count)
    }
}

/// Batches of one data file; CSV files have a header row, as `read_files`
/// and Auto Loader assume.
pub(crate) async fn read_file(
    session: &NativeSession,
    file: &str,
    format: &str,
) -> Result<Vec<RecordBatch>, String> {
    let query = match format {
        "csv" => session.read_csv(file).await,
        "json" => session.read_json(file).await,
        "parquet" => session.read_parquet(file).await,
        other => {
            session
                .sql(&format!(
                    "SELECT * FROM {other}.`{}`",
                    file.replace('`', "``")
                ))
                .await
        }
    }
    .map_err(|e| format!("{file}: {e}"))?;
    query.collect().await.map_err(|e| format!("{file}: {e}"))
}

fn kind_name(kind: &Kind) -> &'static str {
    match kind {
        Kind::MaterializedView => "MATERIALIZED_VIEW",
        Kind::StreamingTable => "STREAMING_TABLE",
        Kind::TemporaryView => "VIEW",
        Kind::Flow { .. } => "FLOW",
        Kind::Cdc(_) => "AUTO_CDC",
    }
}

fn rows(batches: &[RecordBatch]) -> u64 {
    batches.iter().map(|b| b.num_rows() as u64).sum()
}

fn skip_rows(batches: Vec<RecordBatch>, mut skip: u64) -> Vec<RecordBatch> {
    let mut out = Vec::new();
    for batch in batches {
        let n = batch.num_rows() as u64;
        if skip >= n {
            skip -= n;
            continue;
        }
        out.push(batch.slice(skip as usize, (n - skip) as usize));
        skip = 0;
    }
    out
}

fn first_two_counts(batches: &[RecordBatch]) -> (u64, u64) {
    use datafusion::arrow::array::{Array, Int64Array};
    let Some(batch) = batches.first() else {
        return (0, 0);
    };
    let get = |i: usize| {
        batch
            .column(i)
            .as_any()
            .downcast_ref::<Int64Array>()
            .filter(|a| !a.is_empty() && !a.is_null(0))
            .map_or(0, |a| a.value(0) as u64)
    };
    (get(0), get(1))
}

fn plain_source(source: &str) -> String {
    let s = source.trim();
    s.strip_prefix("LIVE.")
        .or_else(|| s.strip_prefix("live."))
        .unwrap_or(s)
        .to_string()
}

/// `read_files('path', format => 'json')` → (path, format).
fn read_files_args(call: &str) -> Result<(String, String), String> {
    let open = call.find('(').ok_or("read_files needs arguments")?;
    let inner = &call[open + 1..call.rfind(')').ok_or("read_files needs ')'")?];
    let mut parts = inner.split(',');
    let path = parts
        .next()
        .map(|p| p.trim().trim_matches(['\'', '"']).to_string())
        .filter(|p| !p.is_empty())
        .ok_or("read_files needs a path")?;
    let mut format = Path::new(&path)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("parquet")
        .to_ascii_lowercase();
    for part in parts {
        let part = part.trim();
        if let Some((key, value)) = part.split_once("=>") {
            let key = key.trim().trim_matches('`').to_ascii_lowercase();
            if key == "format" || key == "cloudfiles.format" {
                format = value.trim().trim_matches(['\'', '"']).to_ascii_lowercase();
            }
        } else if !part.is_empty() {
            format = part.trim_matches(['\'', '"']).to_ascii_lowercase();
        }
    }
    Ok((path, format))
}

fn list_files(path: &Path) -> Vec<String> {
    if path.is_file() {
        return vec![path.to_string_lossy().into_owned()];
    }
    let mut out = Vec::new();
    if let Ok(entries) = std::fs::read_dir(path) {
        for entry in entries.flatten() {
            let p = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with('.') || name.starts_with('_') {
                continue;
            }
            if p.is_dir() {
                out.extend(list_files(&p));
            } else {
                out.push(p.to_string_lossy().into_owned());
            }
        }
    }
    out
}

/// Position of `word` as a whole keyword (case-insensitive), outside quotes.
fn find_keyword(text: &str, word: &str) -> Option<usize> {
    let upper = text.to_ascii_uppercase();
    let bytes = text.as_bytes();
    let mut quote: Option<u8> = None;
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None if c == b'\'' || c == b'"' || c == b'`' => quote = Some(c),
            None => {
                if upper[i..].starts_with(word)
                    && (i == 0 || !is_word(bytes[i - 1]))
                    && bytes.get(i + word.len()).is_none_or(|c| !is_word(*c))
                {
                    return Some(i);
                }
            }
        }
        i += 1;
    }
    None
}

fn is_word(c: u8) -> bool {
    c.is_ascii_alphanumeric() || c == b'_'
}

/// Index of the `)` closing an already-opened `(` at the start of `text`.
fn matching_paren(text: &str) -> Option<usize> {
    let mut depth = 1;
    let mut quote: Option<char> = None;
    for (i, c) in text.char_indices() {
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None => match c {
                '\'' | '"' | '`' => quote = Some(c),
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        return Some(i);
                    }
                }
                _ => {}
            },
        }
    }
    None
}

/// Dataset names referenced by `query`.
fn references(query: &str, all: &[Dataset]) -> Vec<String> {
    let mut found = Vec::new();
    for d in all {
        if find_keyword(&query.to_ascii_uppercase(), &d.name.to_ascii_uppercase()).is_some()
            && !found.contains(&d.name)
        {
            found.push(d.name.clone());
        }
    }
    found
}

fn topological(datasets: &[Dataset]) -> Result<Vec<usize>, String> {
    // Flows and CDC write into their target: they run after the target is
    // declared and before anything reading it.
    let produces = |d: &Dataset| -> String {
        match &d.kind {
            Kind::Flow { target } => target.clone(),
            Kind::Cdc(c) => c.target.clone(),
            _ => d.name.clone(),
        }
    };
    let mut deps: Vec<HashSet<usize>> = Vec::with_capacity(datasets.len());
    for (i, d) in datasets.iter().enumerate() {
        let source_text = match &d.kind {
            Kind::Cdc(c) => c.source.clone(),
            _ => d.query.clone(),
        };
        let mut set = HashSet::new();
        for (j, other) in datasets.iter().enumerate() {
            if i == j {
                continue;
            }
            let name = produces(other);
            let reads = find_keyword(
                &source_text.to_ascii_uppercase(),
                &name.to_ascii_uppercase(),
            )
            .is_some();
            let writes_same = produces(d) == name
                && matches!(other.kind, Kind::StreamingTable)
                && !matches!(d.kind, Kind::StreamingTable);
            if reads || writes_same {
                set.insert(j);
            }
        }
        deps.push(set);
    }
    let mut order = Vec::new();
    let mut placed = vec![false; datasets.len()];
    while order.len() < datasets.len() {
        let before = order.len();
        for i in 0..datasets.len() {
            if !placed[i] && deps[i].iter().all(|d| placed[*d]) {
                placed[i] = true;
                order.push(i);
            }
        }
        if order.len() == before {
            let cycle: Vec<&str> = (0..datasets.len())
                .filter(|i| !placed[*i])
                .map(|i| datasets[i].name.as_str())
                .collect();
            return Err(format!(
                "datasets form a dependency cycle: {}",
                cycle.join(", ")
            ));
        }
    }
    Ok(order)
}

/// All `.sql` statements of the pipeline's libraries.
fn load_datasets(spec: &PipelineSpec) -> Result<Vec<Dataset>, String> {
    let mut files = Vec::new();
    for library in &spec.libraries {
        if let Some(file) = &library.file {
            files.push(PathBuf::from(&file.path));
        }
        if let Some(glob) = &library.glob {
            let dir = glob.include.trim_end_matches("**").trim_end_matches('/');
            let mut found: Vec<PathBuf> = list_files(Path::new(dir))
                .into_iter()
                .map(PathBuf::from)
                .filter(|p| p.extension().is_some_and(|e| e == "sql"))
                .collect();
            found.sort();
            files.extend(found);
        }
    }
    if files.is_empty() {
        return Err("pipeline has no SQL libraries".into());
    }
    let mut datasets = Vec::new();
    for file in files {
        let text =
            std::fs::read_to_string(&file).map_err(|e| format!("{}: {e}", file.display()))?;
        for statement in split_statements(&text) {
            datasets
                .push(parse_statement(&statement).map_err(|e| format!("{}: {e}", file.display()))?);
        }
    }
    let mut names = HashSet::new();
    for d in &datasets {
        if matches!(d.kind, Kind::Flow { .. } | Kind::Cdc(_)) {
            continue;
        }
        if !names.insert(d.name.to_ascii_lowercase()) {
            return Err(format!("dataset '{}' is defined twice", d.name));
        }
    }
    // A bare `CREATE STREAMING TABLE t;` declares a CDC/flow target.
    datasets.retain(|d| !(matches!(d.kind, Kind::StreamingTable) && d.query.is_empty()));
    Ok(datasets)
}

pub(crate) fn split_statements(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    for line in text.lines() {
        let line = match quote {
            None => line.split("--").next().unwrap_or(""),
            Some(_) => line,
        };
        for c in line.chars() {
            match quote {
                Some(q) if c == q => quote = None,
                Some(_) => {}
                None if c == '\'' || c == '"' || c == '`' => quote = Some(c),
                None if c == ';' => {
                    if !current.trim().is_empty() {
                        out.push(current.trim().to_string());
                    }
                    current.clear();
                    continue;
                }
                None => {}
            }
            current.push(c);
        }
        current.push('\n');
    }
    if !current.trim().is_empty() {
        out.push(current.trim().to_string());
    }
    out
}

fn parse_statement(sql: &str) -> Result<Dataset, String> {
    let upper = sql.to_ascii_uppercase();
    let words: Vec<&str> = upper.split_whitespace().collect();
    let starts = |prefix: &[&str]| words.len() >= prefix.len() && words[..prefix.len()] == *prefix;
    if starts(&["AUTO", "CDC", "INTO"]) || starts(&["APPLY", "CHANGES", "INTO"]) {
        return parse_cdc(sql);
    }
    if starts(&["CREATE", "FLOW"]) {
        let name = sql
            .split_whitespace()
            .nth(2)
            .ok_or("CREATE FLOW needs a name")?;
        let insert = find_keyword(&upper, "INSERT").ok_or("CREATE FLOW needs AS INSERT INTO")?;
        let into = sql[insert..]
            .split_whitespace()
            .nth(2)
            .ok_or("INSERT INTO needs a table")?;
        let query_start = find_keyword(&upper[insert..], "SELECT")
            .map(|i| insert + i)
            .ok_or("flow needs a SELECT")?;
        return Ok(Dataset {
            name: name.into(),
            kind: Kind::Flow {
                target: plain_source(into),
            },
            query: sql[query_start..].trim().into(),
            expectations: Vec::new(),
        });
    }
    let mut i = 1;
    if !starts(&["CREATE"]) {
        return Err(format!(
            "unsupported pipeline statement: {}",
            first_line(sql)
        ));
    }
    if words.get(1) == Some(&"OR") && words.get(2) == Some(&"REFRESH") {
        i = 3;
    }
    let kind = match (words.get(i).copied(), words.get(i + 1).copied()) {
        (Some("MATERIALIZED"), Some("VIEW")) => (Kind::MaterializedView, i + 2),
        (Some("STREAMING"), Some("TABLE")) => (Kind::StreamingTable, i + 2),
        (Some("LIVE"), Some("TABLE")) => (Kind::MaterializedView, i + 2),
        (Some("STREAMING"), Some("LIVE")) => (Kind::StreamingTable, i + 3),
        (Some("TEMPORARY"), Some("VIEW")) | (Some("TEMPORARY"), Some("LIVE")) => (
            Kind::TemporaryView,
            if words.get(i + 1) == Some(&"LIVE") {
                i + 3
            } else {
                i + 2
            },
        ),
        (Some("VIEW"), _) => (Kind::TemporaryView, i + 1),
        _ => {
            return Err(format!(
                "unsupported pipeline statement: {}",
                first_line(sql)
            ));
        }
    };
    let (kind, name_index) = kind;
    let original: Vec<&str> = sql.split_whitespace().collect();
    let raw_name = original.get(name_index).ok_or("dataset needs a name")?;
    let name = raw_name
        .split('(')
        .next()
        .unwrap_or(raw_name)
        .trim_matches('`')
        .to_string();
    let as_position = find_keyword(&upper, "AS");
    // Constraints between the name and AS: `(CONSTRAINT c EXPECT (x) ...)`.
    let header_end = as_position.unwrap_or(sql.len());
    let header = &sql[..header_end];
    let expectations = parse_expectations(header)?;
    let query = match as_position {
        Some(p) => sql[p + 2..].trim().to_string(),
        None => String::new(),
    };
    Ok(Dataset {
        name,
        kind,
        query,
        expectations,
    })
}

fn first_line(sql: &str) -> &str {
    sql.lines().next().unwrap_or(sql)
}

fn parse_expectations(header: &str) -> Result<Vec<Expectation>, String> {
    let mut out = Vec::new();
    let upper = header.to_ascii_uppercase();
    let mut offset = 0;
    while let Some(found) = find_keyword(&upper[offset..], "CONSTRAINT") {
        let start = offset + found + "CONSTRAINT".len();
        let rest = &header[start..];
        let name = rest
            .split_whitespace()
            .next()
            .ok_or("CONSTRAINT needs a name")?
            .to_string();
        let expect =
            find_keyword(&rest.to_ascii_uppercase(), "EXPECT").ok_or("CONSTRAINT needs EXPECT")?;
        let after = rest[expect + 6..].trim_start();
        let inner = after.strip_prefix('(').ok_or("EXPECT needs (condition)")?;
        let end = matching_paren(inner).ok_or("unbalanced EXPECT (...)")?;
        let condition = inner[..end].trim().to_string();
        let tail = inner[end + 1..].to_ascii_uppercase();
        let tail_words: Vec<&str> = tail
            .split(|c: char| !c.is_ascii_alphanumeric())
            .filter(|w| !w.is_empty())
            .take(4)
            .collect();
        let action = match tail_words.as_slice() {
            ["ON", "VIOLATION", "DROP", "ROW", ..] => "drop",
            ["ON", "VIOLATION", "FAIL", "UPDATE", ..] => "fail",
            _ => "warn",
        };
        out.push(Expectation {
            name,
            condition,
            action: action.into(),
        });
        offset = start + expect + 6 + (after.len() - inner.len()) + end;
    }
    Ok(out)
}

fn parse_cdc(sql: &str) -> Result<Dataset, String> {
    let upper = sql.to_ascii_uppercase();
    let words: Vec<&str> = sql.split_whitespace().collect();
    let target = plain_source(words.get(3).ok_or("AUTO CDC INTO needs a target")?);
    let from = find_keyword(&upper, "FROM").ok_or("AUTO CDC needs FROM")?;
    let keys_at = find_keyword(&upper, "KEYS").ok_or("AUTO CDC needs KEYS (...)")?;
    let source = sql[from + 4..keys_at].trim();
    let source = source
        .strip_prefix("STREAM")
        .or_else(|| source.strip_prefix("stream"))
        .map(|s| {
            s.trim()
                .trim_start_matches('(')
                .trim_end_matches(')')
                .trim()
        })
        .unwrap_or(source)
        .to_string();
    let keys_text = &sql[keys_at + 4..];
    let keys_inner = keys_text
        .trim_start()
        .strip_prefix('(')
        .ok_or("KEYS needs (...)")?;
    let keys_end = matching_paren(keys_inner).ok_or("unbalanced KEYS (...)")?;
    let keys: Vec<String> = keys_inner[..keys_end]
        .split(',')
        .map(|k| k.trim().to_string())
        .collect();
    let delete_when = find_keyword(&upper, "APPLY").and_then(|apply| {
        let rest = &upper[apply..];
        let when = find_keyword(rest, "WHEN")?;
        let start = apply + when + 4;
        let end = find_keyword(&upper[start..], "SEQUENCE")
            .map(|i| start + i)
            .unwrap_or(upper.len());
        Some(sql[start..end].trim().to_string())
    });
    let seq_at = find_keyword(&upper, "SEQUENCE").ok_or("AUTO CDC needs SEQUENCE BY")?;
    let after_seq = &sql[seq_at + "SEQUENCE".len()..];
    let sequence_by = after_seq
        .split_whitespace()
        .nth(1)
        .ok_or("SEQUENCE BY needs a column")?
        .trim_end_matches(';')
        .to_string();
    let except_columns = find_keyword(&upper, "EXCEPT")
        .and_then(|e| {
            let inner = sql[e + 6..].trim_start().strip_prefix('(')?;
            let end = matching_paren(inner)?;
            Some(
                inner[..end]
                    .split(',')
                    .map(|c| c.trim().to_string())
                    .collect(),
            )
        })
        .unwrap_or_default();
    let scd_type = if upper.contains("SCD TYPE 2") { 2 } else { 1 };
    Ok(Dataset {
        name: format!("{target}__cdc"),
        kind: Kind::Cdc(CdcSpec {
            target,
            source: source.clone(),
            keys,
            delete_when,
            sequence_by,
            except_columns,
            scd_type,
        }),
        query: source,
        expectations: Vec::new(),
    })
}

// ---- REST API (Databricks Pipelines 2.0 shapes) ---------------------------

#[derive(Deserialize, Default)]
struct StartBody {
    #[serde(default)]
    full_refresh: bool,
}

/// Routes mounted at `/api/2.0/pipelines`.
pub fn router(pipelines: Pipelines) -> Router {
    Router::new()
        .route("/", get(list_pipelines).post(create_pipeline))
        .route("/{id}", get(get_pipeline).delete(delete_pipeline))
        .route("/{id}/updates", get(list_updates).post(start_update))
        .route("/{id}/events", get(list_events))
        .route("/{id}/stop", post(stop_pipeline))
        .with_state(pipelines)
}

fn pipeline_json(p: &Pipelines, pipeline: &Pipeline) -> Value {
    let latest = p.updates(&pipeline.pipeline_id).into_iter().next();
    json!({
        "pipeline_id": pipeline.pipeline_id,
        "name": pipeline.spec.name,
        "spec": pipeline.spec,
        "created_time": pipeline.created_time,
        "state": if p.running.lock().expect("running lock").contains_key(&pipeline.pipeline_id) { "RUNNING" } else { "IDLE" },
        "latest_updates": latest.into_iter().collect::<Vec<_>>(),
    })
}

async fn list_pipelines(State(p): State<Pipelines>) -> Json<Value> {
    let statuses: Vec<Value> = p.list().iter().map(|x| pipeline_json(&p, x)).collect();
    Json(json!({"statuses": statuses}))
}
async fn create_pipeline(
    State(p): State<Pipelines>,
    Json(spec): Json<PipelineSpec>,
) -> Result<Json<Value>, PipelineError> {
    Ok(Json(json!({"pipeline_id": p.create(spec)?})))
}
async fn get_pipeline(
    State(p): State<Pipelines>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<Value>, PipelineError> {
    let pipeline = p.get(&id)?;
    Ok(Json(pipeline_json(&p, &pipeline)))
}
async fn delete_pipeline(
    State(p): State<Pipelines>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<Value>, PipelineError> {
    p.delete(&id)?;
    Ok(Json(json!({})))
}
async fn list_updates(State(p): State<Pipelines>, UrlPath(id): UrlPath<String>) -> Json<Value> {
    Json(json!({"updates": p.updates(&id)}))
}
async fn start_update(
    State(p): State<Pipelines>,
    UrlPath(id): UrlPath<String>,
    body: Option<Json<StartBody>>,
) -> Result<Json<Value>, PipelineError> {
    let full_refresh = body.map(|b| b.full_refresh).unwrap_or(false);
    Ok(Json(json!({"update_id": p.start(&id, full_refresh)?})))
}
async fn list_events(
    State(p): State<Pipelines>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<Value>, PipelineError> {
    Ok(Json(json!({"events": p.events(&id)?})))
}
async fn stop_pipeline(State(p): State<Pipelines>, UrlPath(id): UrlPath<String>) -> Json<Value> {
    p.stop(&id);
    Json(json!({}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_datasets() {
        let d = parse_statement(
            "CREATE OR REFRESH STREAMING TABLE clean (CONSTRAINT valid_id EXPECT (id IS NOT NULL) ON VIOLATION DROP ROW, CONSTRAINT pos EXPECT (v > 0)) AS SELECT * FROM STREAM(raw)",
        )
        .unwrap();
        assert_eq!(d.name, "clean");
        assert_eq!(d.kind, Kind::StreamingTable);
        assert_eq!(d.query, "SELECT * FROM STREAM(raw)");
        assert_eq!(d.expectations.len(), 2);
        assert_eq!(d.expectations[0].action, "drop");
        assert_eq!(d.expectations[0].condition, "id IS NOT NULL");
        assert_eq!(d.expectations[1].action, "warn");

        let c = parse_statement(
            "AUTO CDC INTO customers FROM STREAM(changes) KEYS (id) APPLY AS DELETE WHEN op = 'D' SEQUENCE BY ts COLUMNS * EXCEPT (op) STORED AS SCD TYPE 2",
        )
        .unwrap();
        let Kind::Cdc(cdc) = c.kind else {
            panic!("cdc")
        };
        assert_eq!(cdc.target, "customers");
        assert_eq!(cdc.source, "changes");
        assert_eq!(cdc.keys, vec!["id"]);
        assert_eq!(cdc.delete_when.as_deref(), Some("op = 'D'"));
        assert_eq!(cdc.sequence_by, "ts");
        assert_eq!(cdc.except_columns, vec!["op"]);
        assert_eq!(cdc.scd_type, 2);
    }

    #[test]
    fn statements_split_outside_quotes() {
        let s = split_statements("SELECT ';' AS a; -- c;\nSELECT 2");
        assert_eq!(s, vec!["SELECT ';' AS a", "SELECT 2"]);
    }
}
