//! Managed ingestion (Lakeflow Connect): bring external data into Delta
//! tables (in Unity Catalog when a destination catalog is given),
//! incrementally and resumably.
//!
//! Sources:
//! - `files`: a folder or bucket path with a format; each run ingests only
//!   files not ingested before (schema from the first files read);
//! - `query`: any table or query the Spark session can read (a registered
//!   table, `jdbc` through the JVM plugin, another catalog) with a cursor
//!   column; each run reads rows with `cursor > last watermark`; without a
//!   cursor it takes a full snapshot.
//!
//! State (ingested files, watermark, counters, last error) is a JSON file
//! per ingestion, written atomically after the data commit, so a restart
//! resumes from the last committed point.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Path as UrlPath, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::arrow::util::display::array_value_to_string;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::pipelines::SessionFactory;
use crate::store::{JsonFile, now_ms};
use crate::uc::{ColumnInfo, TableInfo};
use crate::uc_catalog::UcBackend;

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct IngestionSpec {
    pub name: String,
    pub source: Source,
    pub destination: Destination,
    /// Seconds between runs; 0 = only on demand.
    #[serde(default)]
    pub trigger_interval_seconds: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct Source {
    /// `files` or `query`.
    #[serde(rename = "type")]
    pub kind: String,
    /// files: folder/bucket path.
    #[serde(default)]
    pub path: Option<String>,
    /// files: parquet, csv, json, ...
    #[serde(default)]
    pub format: Option<String>,
    /// query: table name or `SELECT ...`.
    #[serde(default)]
    pub query: Option<String>,
    /// query: monotonically increasing column (timestamp or id).
    #[serde(default)]
    pub cursor_column: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct Destination {
    #[serde(default)]
    pub catalog: Option<String>,
    #[serde(default)]
    pub schema: Option<String>,
    pub table: String,
    /// Delta location when not in Unity Catalog.
    #[serde(default)]
    pub location: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct IngestionStatus {
    /// `IDLE`, `RUNNING`, `PAUSED`, `FAILED`.
    pub state: String,
    pub runs: u64,
    pub rows_ingested: u64,
    pub files_ingested: usize,
    #[serde(default)]
    pub watermark: Option<String>,
    #[serde(default)]
    pub last_run_time: i64,
    #[serde(default)]
    pub last_error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Ingestion {
    pub ingestion_id: String,
    pub spec: IngestionSpec,
    pub paused: bool,
    pub status: IngestionStatus,
    #[serde(default)]
    pub ingested_files: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct IngestState {
    ingestions: BTreeMap<String, Ingestion>,
}

#[derive(Clone)]
pub struct Ingestions {
    state: Arc<Mutex<JsonFile<IngestState>>>,
    dir: PathBuf,
    sessions: SessionFactory,
    uc: Option<UcBackend>,
    /// One run at a time per ingestion.
    running: Arc<Mutex<std::collections::HashSet<String>>>,
}

#[derive(Debug)]
pub struct IngestError(pub StatusCode, pub String);

impl IntoResponse for IngestError {
    fn into_response(self) -> Response {
        (
            self.0,
            Json(json!({"error_code": "INVALID_PARAMETER_VALUE", "message": self.1})),
        )
            .into_response()
    }
}

impl Ingestions {
    pub fn open(
        dir: impl Into<PathBuf>,
        sessions: SessionFactory,
        uc: Option<UcBackend>,
    ) -> std::io::Result<Self> {
        let dir = dir.into();
        Ok(Self {
            state: Arc::new(Mutex::new(JsonFile::open(dir.join("ingestions.json"))?)),
            dir,
            sessions,
            uc,
            running: Arc::default(),
        })
    }

    fn edit<T>(&self, f: impl FnOnce(&mut IngestState) -> T) -> T {
        let mut file = self.state.lock().expect("ingest lock");
        let mut copy = file.get().clone();
        let value = f(&mut copy);
        let _ = file.set(copy);
        value
    }

    pub fn list(&self) -> Vec<Ingestion> {
        self.state
            .lock()
            .expect("ingest lock")
            .get()
            .ingestions
            .values()
            .cloned()
            .collect()
    }

    pub fn get(&self, id: &str) -> Result<Ingestion, IngestError> {
        self.state
            .lock()
            .expect("ingest lock")
            .get()
            .ingestions
            .get(id)
            .cloned()
            .ok_or_else(|| {
                IngestError(
                    StatusCode::NOT_FOUND,
                    format!("Ingestion {id} does not exist."),
                )
            })
    }

    pub fn create(&self, spec: IngestionSpec) -> Result<String, IngestError> {
        let bad = |m: &str| IngestError(StatusCode::BAD_REQUEST, m.into());
        match spec.source.kind.as_str() {
            "files" if spec.source.path.is_some() => {}
            "files" => return Err(bad("files source needs a path")),
            "query" if spec.source.query.is_some() => {}
            "query" => return Err(bad("query source needs a query")),
            _ => return Err(bad("source type must be 'files' or 'query'")),
        }
        if spec.destination.table.is_empty() {
            return Err(bad("destination table is required"));
        }
        let id = uuid::Uuid::new_v4().to_string();
        self.edit(|s| {
            s.ingestions.insert(
                id.clone(),
                Ingestion {
                    ingestion_id: id.clone(),
                    spec,
                    paused: false,
                    status: IngestionStatus {
                        state: "IDLE".into(),
                        ..Default::default()
                    },
                    ingested_files: Vec::new(),
                },
            )
        });
        Ok(id)
    }

    pub fn delete(&self, id: &str) -> Result<(), IngestError> {
        self.edit(|s| s.ingestions.remove(id))
            .map(drop)
            .ok_or_else(|| {
                IngestError(
                    StatusCode::NOT_FOUND,
                    format!("Ingestion {id} does not exist."),
                )
            })
    }

    pub fn set_paused(&self, id: &str, paused: bool) -> Result<(), IngestError> {
        self.get(id)?;
        self.edit(|s| {
            if let Some(i) = s.ingestions.get_mut(id) {
                i.paused = paused;
                i.status.state = if paused { "PAUSED" } else { "IDLE" }.into();
            }
        });
        Ok(())
    }

    /// Run once now; returns rows ingested.
    pub async fn run(&self, id: &str) -> Result<u64, String> {
        let ingestion = self.get(id).map_err(|e| e.1)?;
        if !self.running.lock().expect("running").insert(id.to_owned()) {
            return Err(format!("ingestion {id} is already running"));
        }
        self.edit(|s| {
            if let Some(i) = s.ingestions.get_mut(id) {
                i.status.state = "RUNNING".into();
            }
        });
        let result = self.ingest(&ingestion).await;
        self.running.lock().expect("running").remove(id);
        self.edit(|s| {
            let Some(i) = s.ingestions.get_mut(id) else {
                return;
            };
            i.status.runs += 1;
            i.status.last_run_time = now_ms();
            match &result {
                Ok((rows, files, watermark)) => {
                    i.status.rows_ingested += rows;
                    i.ingested_files.extend(files.iter().cloned());
                    i.status.files_ingested = i.ingested_files.len();
                    if watermark.is_some() {
                        i.status.watermark = watermark.clone();
                    }
                    i.status.last_error = None;
                    i.status.state = if i.paused { "PAUSED" } else { "IDLE" }.into();
                }
                Err(error) => {
                    i.status.last_error = Some(error.clone());
                    i.status.state = "FAILED".into();
                }
            }
        });
        result.map(|(rows, ..)| rows)
    }

    /// Rows, new files and new watermark of one run.
    async fn ingest(
        &self,
        ingestion: &Ingestion,
    ) -> Result<(u64, Vec<String>, Option<String>), String> {
        let session = (self.sessions)();
        let source = &ingestion.spec.source;
        let (batches, files, watermark) = match source.kind.as_str() {
            "files" => {
                let path = source.path.as_deref().unwrap_or_default();
                let all = session
                    .list_files(path)
                    .await
                    .map_err(|e| format!("{path}: {e}"))?;
                let new: Vec<String> = all
                    .into_iter()
                    .filter(|f| !ingestion.ingested_files.contains(f))
                    .collect();
                let format = source.format.clone().unwrap_or_else(|| {
                    Path::new(path)
                        .extension()
                        .and_then(|e| e.to_str())
                        .unwrap_or("parquet")
                        .to_string()
                });
                let mut batches = Vec::new();
                for file in &new {
                    batches.extend(
                        crate::pipelines::read_file(&session, file, &format.to_ascii_lowercase())
                            .await?,
                    );
                }
                (batches, new, None)
            }
            _ => {
                let query = source.query.as_deref().unwrap_or_default().trim();
                let from = if query.to_ascii_uppercase().starts_with("SELECT") {
                    format!("({query}) AS __source")
                } else {
                    query.to_string()
                };
                let sql = match (&source.cursor_column, &ingestion.status.watermark) {
                    (Some(cursor), Some(mark)) => format!(
                        "SELECT * FROM {from} WHERE {cursor} > '{}' ORDER BY {cursor}",
                        mark.replace('\'', "''")
                    ),
                    (Some(cursor), None) => format!("SELECT * FROM {from} ORDER BY {cursor}"),
                    (None, _) => format!("SELECT * FROM {from}"),
                };
                let batches = session
                    .sql(&sql)
                    .await
                    .map_err(|e| e.to_string())?
                    .collect()
                    .await
                    .map_err(|e| e.to_string())?;
                let watermark = match &source.cursor_column {
                    Some(cursor) => max_value(&batches, cursor)?,
                    None => None,
                };
                (batches, Vec::new(), watermark)
            }
        };
        let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        if rows > 0 {
            let snapshot = source.kind == "query" && source.cursor_column.is_none();
            let location = self.destination(&ingestion.spec, &batches[0])?;
            session
                .write_delta_batches(&location, &batches, &[], &[], snapshot)
                .await
                .map_err(|e| e.to_string())?;
            if let (Some(uc), Some(full)) = (&self.uc, full_name(&ingestion.spec.destination)) {
                let from = source
                    .path
                    .clone()
                    .or_else(|| source.query.clone())
                    .unwrap_or_default();
                uc.record_lineage(
                    vec![from],
                    full,
                    format!("ingestion:{}", ingestion.spec.name),
                );
            }
        }
        Ok((rows, files, watermark))
    }

    fn destination(&self, spec: &IngestionSpec, sample: &RecordBatch) -> Result<String, String> {
        let destination = &spec.destination;
        let (Some(uc), Some(full)) = (&self.uc, full_name(destination)) else {
            return Ok(destination.location.clone().unwrap_or_else(|| {
                self.dir
                    .join("tables")
                    .join(destination.table.to_ascii_lowercase())
                    .to_string_lossy()
                    .into_owned()
            }));
        };
        if let Some(info) = uc.get_table(&full).map_err(|e| e.to_string())? {
            return info
                .storage_location
                .ok_or_else(|| format!("{full} has no location"));
        }
        let info = uc
            .create_table(TableInfo {
                name: destination.table.clone(),
                catalog_name: destination.catalog.clone().unwrap_or_default(),
                schema_name: destination
                    .schema
                    .clone()
                    .unwrap_or_else(|| "default".into()),
                columns: sample
                    .schema()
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
                storage_location: destination.location.clone(),
                table_type: if destination.location.is_some() {
                    "EXTERNAL"
                } else {
                    "MANAGED"
                }
                .into(),
                properties: BTreeMap::from([("ingestion.name".into(), spec.name.clone())]),
                ..Default::default()
            })
            .map_err(|e| e.to_string())?;
        info.storage_location
            .ok_or_else(|| format!("{full} has no location"))
    }

    /// Run due, unpaused ingestions until `stop`.
    pub async fn run_scheduler(self, mut stop: tokio::sync::watch::Receiver<bool>) {
        loop {
            let now = now_ms();
            for ingestion in self.list() {
                let interval = ingestion.spec.trigger_interval_seconds as i64 * 1000;
                if ingestion.paused
                    || interval == 0
                    || now - ingestion.status.last_run_time < interval
                {
                    continue;
                }
                let this = self.clone();
                tokio::spawn(async move { this.run(&ingestion.ingestion_id).await });
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                _ = stop.changed() => return,
            }
        }
    }
}

fn full_name(destination: &Destination) -> Option<String> {
    Some(format!(
        "{}.{}.{}",
        destination.catalog.as_ref()?,
        destination.schema.as_deref().unwrap_or("default"),
        destination.table
    ))
}

/// Largest value of `column` as text (rows arrive ordered by it).
fn max_value(batches: &[RecordBatch], column: &str) -> Result<Option<String>, String> {
    for batch in batches.iter().rev() {
        let index = batch
            .schema()
            .index_of(column)
            .map_err(|_| format!("cursor column '{column}' not found"))?;
        let array = batch.column(index);
        for row in (0..array.len()).rev() {
            if array.is_valid(row) {
                return array_value_to_string(array, row)
                    .map(Some)
                    .map_err(|e| e.to_string());
            }
        }
    }
    Ok(None)
}

// ---- REST API ---------------------------------------------------------------

/// Routes mounted at `/api/2.0/ingestion`.
pub fn router(ingestions: Ingestions) -> Router {
    Router::new()
        .route("/", get(list_ingestions).post(create_ingestion))
        .route("/{id}", get(get_ingestion).delete(delete_ingestion))
        .route("/{id}/run", post(run_ingestion))
        .route("/{id}/pause", post(pause_ingestion))
        .route("/{id}/resume", post(resume_ingestion))
        .with_state(ingestions)
}

async fn list_ingestions(State(i): State<Ingestions>) -> Json<Value> {
    Json(json!({"ingestions": i.list()}))
}
async fn create_ingestion(
    State(i): State<Ingestions>,
    Json(spec): Json<IngestionSpec>,
) -> Result<Json<Value>, IngestError> {
    Ok(Json(json!({"ingestion_id": i.create(spec)?})))
}
async fn get_ingestion(
    State(i): State<Ingestions>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<Ingestion>, IngestError> {
    i.get(&id).map(Json)
}
async fn delete_ingestion(
    State(i): State<Ingestions>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<Value>, IngestError> {
    i.delete(&id)?;
    Ok(Json(json!({})))
}
async fn run_ingestion(
    State(i): State<Ingestions>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<Value>, IngestError> {
    let rows = i
        .run(&id)
        .await
        .map_err(|e| IngestError(StatusCode::BAD_REQUEST, e))?;
    Ok(Json(json!({"rows_ingested": rows})))
}
async fn pause_ingestion(
    State(i): State<Ingestions>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<Value>, IngestError> {
    i.set_paused(&id, true)?;
    Ok(Json(json!({})))
}
async fn resume_ingestion(
    State(i): State<Ingestions>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<Value>, IngestError> {
    i.set_paused(&id, false)?;
    Ok(Json(json!({})))
}
