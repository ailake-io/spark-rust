//! Unity Catalog: three-level namespace (`catalog.schema.table`), volumes,
//! grants, served over the Unity Catalog REST API
//! (`/api/2.1/unity-catalog/...`, as in Unity Catalog OSS and Databricks).
//!
//! The metastore lives in one JSON file written atomically. Managed tables
//! and volumes get a directory under the metastore's storage root.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use axum::extract::{Path as UrlPath, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::store::{now_ms, JsonFile};

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct CatalogInfo {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(default)]
    pub owner: String,
    #[serde(default)]
    pub created_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_root: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct SchemaInfo {
    pub name: String,
    pub catalog_name: String,
    #[serde(default)]
    pub full_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(default)]
    pub owner: String,
    #[serde(default)]
    pub created_at: i64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct ColumnInfo {
    pub name: String,
    /// Spark type, e.g. `bigint`, `decimal(10,2)`.
    pub type_text: String,
    #[serde(default)]
    pub type_name: String,
    #[serde(default)]
    pub position: usize,
    #[serde(default = "yes")]
    pub nullable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
}

fn yes() -> bool {
    true
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct TableInfo {
    pub name: String,
    pub catalog_name: String,
    pub schema_name: String,
    #[serde(default)]
    pub full_name: String,
    /// `MANAGED`, `EXTERNAL` or `VIEW`.
    #[serde(default = "managed")]
    pub table_type: String,
    /// `DELTA`, `PARQUET`, `CSV`, `JSON`, ...
    #[serde(default = "delta")]
    pub data_source_format: String,
    #[serde(default)]
    pub columns: Vec<ColumnInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_location: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view_definition: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(default)]
    pub owner: String,
    #[serde(default)]
    pub created_at: i64,
    #[serde(default)]
    pub updated_at: i64,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

fn managed() -> String {
    "MANAGED".into()
}
fn delta() -> String {
    "DELTA".into()
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct VolumeInfo {
    pub name: String,
    pub catalog_name: String,
    pub schema_name: String,
    #[serde(default)]
    pub full_name: String,
    /// `MANAGED` or `EXTERNAL`.
    #[serde(default = "managed")]
    pub volume_type: String,
    #[serde(default)]
    pub storage_location: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(default)]
    pub owner: String,
    #[serde(default)]
    pub created_at: i64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct PrivilegeAssignment {
    pub principal: String,
    pub privileges: Vec<String>,
}

/// One table read or write, for lineage.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct LineageEvent {
    pub at: i64,
    pub sources: Vec<String>,
    pub target: String,
    /// What produced it (`pipeline:<name>`, `job:<id>`, `sql`).
    pub by: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Metastore {
    pub catalogs: BTreeMap<String, CatalogInfo>,
    pub schemas: BTreeMap<String, SchemaInfo>,
    pub tables: BTreeMap<String, TableInfo>,
    pub volumes: BTreeMap<String, VolumeInfo>,
    /// `"<securable type>/<full name>"` → principal → privileges.
    pub grants: BTreeMap<String, BTreeMap<String, Vec<String>>>,
    #[serde(default)]
    pub lineage: Vec<LineageEvent>,
}

#[derive(Debug)]
pub struct UcError {
    pub status: StatusCode,
    pub code: &'static str,
    pub message: String,
}

impl UcError {
    fn not_found(kind: &str, name: &str) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "NOT_FOUND",
            message: format!("{kind} '{name}' does not exist."),
        }
    }
    fn exists(kind: &str, name: &str) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            code: "ALREADY_EXISTS",
            message: format!("{kind} '{name}' already exists."),
        }
    }
    fn invalid(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "INVALID_PARAMETER_VALUE",
            message: message.into(),
        }
    }
    fn io(error: impl std::fmt::Display) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "INTERNAL_ERROR",
            message: error.to_string(),
        }
    }
}

impl std::fmt::Display for UcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for UcError {}

impl IntoResponse for UcError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(json!({"error_code": self.code, "message": self.message})),
        )
            .into_response()
    }
}

pub type UcResult<T> = Result<T, UcError>;

const PRIVILEGES: &[&str] = &[
    "ALL_PRIVILEGES",
    "USE_CATALOG",
    "USE_SCHEMA",
    "SELECT",
    "MODIFY",
    "CREATE_SCHEMA",
    "CREATE_TABLE",
    "CREATE_VOLUME",
    "CREATE_FUNCTION",
    "READ_VOLUME",
    "WRITE_VOLUME",
    "EXECUTE",
    "APPLY_TAG",
    "BROWSE",
];

/// Metastore with its storage root.
#[derive(Clone)]
pub struct UnityCatalog {
    file: Arc<Mutex<JsonFile<Metastore>>>,
    storage_root: PathBuf,
}

impl UnityCatalog {
    /// Open (or create) the metastore under `root`: `root/metastore.json` and
    /// managed data in `root/data`.
    pub fn open(root: impl AsRef<Path>) -> UcResult<Self> {
        let root = root.as_ref();
        std::fs::create_dir_all(root.join("data")).map_err(UcError::io)?;
        let file = JsonFile::open(root.join("metastore.json")).map_err(UcError::io)?;
        let catalog = Self {
            file: Arc::new(Mutex::new(file)),
            storage_root: std::fs::canonicalize(root.join("data")).map_err(UcError::io)?,
        };
        if catalog.list_catalogs().is_empty() {
            catalog.create_catalog(CatalogInfo {
                name: "main".into(),
                comment: Some("Default catalog".into()),
                ..Default::default()
            })?;
            catalog.create_schema(SchemaInfo {
                name: "default".into(),
                catalog_name: "main".into(),
                ..Default::default()
            })?;
        }
        Ok(catalog)
    }

    fn read<T>(&self, f: impl FnOnce(&Metastore) -> T) -> T {
        f(self.file.lock().expect("metastore lock").get())
    }

    fn write<T>(&self, f: impl FnOnce(&mut Metastore) -> UcResult<T>) -> UcResult<T> {
        let mut file = self.file.lock().expect("metastore lock");
        let mut copy = file.get().clone();
        let value = f(&mut copy)?;
        file.set(copy).map_err(UcError::io)?;
        Ok(value)
    }

    pub fn list_catalogs(&self) -> Vec<CatalogInfo> {
        self.read(|m| m.catalogs.values().cloned().collect())
    }

    pub fn get_catalog(&self, name: &str) -> UcResult<CatalogInfo> {
        self.read(|m| m.catalogs.get(&key(name)).cloned())
            .ok_or_else(|| UcError::not_found("Catalog", name))
    }

    pub fn create_catalog(&self, mut info: CatalogInfo) -> UcResult<CatalogInfo> {
        check_name(&info.name)?;
        info.created_at = now_ms();
        if info.owner.is_empty() {
            info.owner = default_owner();
        }
        self.write(|m| {
            if m.catalogs.contains_key(&key(&info.name)) {
                return Err(UcError::exists("Catalog", &info.name));
            }
            m.catalogs.insert(key(&info.name), info.clone());
            Ok(info)
        })
    }

    pub fn delete_catalog(&self, name: &str, force: bool) -> UcResult<()> {
        self.write(|m| {
            m.catalogs
                .remove(&key(name))
                .ok_or_else(|| UcError::not_found("Catalog", name))?;
            let prefix = format!("{}.", key(name));
            let nested = m.schemas.keys().any(|k| k.starts_with(&prefix));
            if nested && !force {
                return Err(UcError::invalid(format!(
                    "Catalog '{name}' is not empty; use force=true."
                )));
            }
            m.schemas.retain(|k, _| !k.starts_with(&prefix));
            m.tables.retain(|k, _| !k.starts_with(&prefix));
            m.volumes.retain(|k, _| !k.starts_with(&prefix));
            Ok(())
        })
    }

    pub fn list_schemas(&self, catalog: &str) -> UcResult<Vec<SchemaInfo>> {
        self.get_catalog(catalog)?;
        let prefix = format!("{}.", key(catalog));
        Ok(self.read(|m| {
            m.schemas
                .iter()
                .filter(|(k, _)| k.starts_with(&prefix))
                .map(|(_, v)| v.clone())
                .collect()
        }))
    }

    pub fn get_schema(&self, full_name: &str) -> UcResult<SchemaInfo> {
        self.read(|m| m.schemas.get(&key(full_name)).cloned())
            .ok_or_else(|| UcError::not_found("Schema", full_name))
    }

    pub fn create_schema(&self, mut info: SchemaInfo) -> UcResult<SchemaInfo> {
        check_name(&info.name)?;
        self.get_catalog(&info.catalog_name)?;
        info.full_name = format!("{}.{}", info.catalog_name, info.name);
        info.created_at = now_ms();
        if info.owner.is_empty() {
            info.owner = default_owner();
        }
        self.write(|m| {
            if m.schemas.contains_key(&key(&info.full_name)) {
                return Err(UcError::exists("Schema", &info.full_name));
            }
            m.schemas.insert(key(&info.full_name), info.clone());
            Ok(info)
        })
    }

    pub fn delete_schema(&self, full_name: &str, force: bool) -> UcResult<()> {
        self.write(|m| {
            m.schemas
                .remove(&key(full_name))
                .ok_or_else(|| UcError::not_found("Schema", full_name))?;
            let prefix = format!("{}.", key(full_name));
            let nested = m.tables.keys().chain(m.volumes.keys()).any(|k| k.starts_with(&prefix));
            if nested && !force {
                return Err(UcError::invalid(format!(
                    "Schema '{full_name}' is not empty; use force=true."
                )));
            }
            m.tables.retain(|k, _| !k.starts_with(&prefix));
            m.volumes.retain(|k, _| !k.starts_with(&prefix));
            Ok(())
        })
    }

    pub fn list_tables(&self, catalog: &str, schema: &str) -> UcResult<Vec<TableInfo>> {
        self.get_schema(&format!("{catalog}.{schema}"))?;
        let prefix = format!("{}.{}.", key(catalog), key(schema));
        Ok(self.read(|m| {
            m.tables
                .iter()
                .filter(|(k, _)| k.starts_with(&prefix))
                .map(|(_, v)| v.clone())
                .collect()
        }))
    }

    pub fn get_table(&self, full_name: &str) -> UcResult<TableInfo> {
        self.read(|m| m.tables.get(&key(full_name)).cloned())
            .ok_or_else(|| UcError::not_found("Table", full_name))
    }

    /// Managed tables without a location get one under the storage root.
    pub fn create_table(&self, mut info: TableInfo) -> UcResult<TableInfo> {
        check_name(&info.name)?;
        self.get_schema(&format!("{}.{}", info.catalog_name, info.schema_name))?;
        info.full_name = format!("{}.{}.{}", info.catalog_name, info.schema_name, info.name);
        info.table_type = match info.table_type.to_ascii_uppercase() {
            t if t.is_empty() => "MANAGED".into(),
            t => t,
        };
        info.data_source_format = match info.data_source_format.to_ascii_uppercase() {
            f if f.is_empty() && info.table_type != "VIEW" => "DELTA".into(),
            f => f,
        };
        if !matches!(info.table_type.as_str(), "MANAGED" | "EXTERNAL" | "VIEW") {
            return Err(UcError::invalid(format!("unknown table_type {}", info.table_type)));
        }
        if info.table_type == "EXTERNAL" && info.storage_location.is_none() {
            return Err(UcError::invalid("EXTERNAL tables need a storage_location"));
        }
        if info.table_type == "MANAGED" && info.storage_location.is_none() {
            let dir = self.managed_dir("tables", &info.full_name);
            info.storage_location = Some(dir.to_string_lossy().into_owned());
        }
        for (position, column) in info.columns.iter_mut().enumerate() {
            column.position = position;
            if column.type_name.is_empty() {
                column.type_name = type_name(&column.type_text);
            }
        }
        info.created_at = now_ms();
        info.updated_at = info.created_at;
        if info.owner.is_empty() {
            info.owner = default_owner();
        }
        self.write(|m| {
            if m.tables.contains_key(&key(&info.full_name)) {
                return Err(UcError::exists("Table", &info.full_name));
            }
            m.tables.insert(key(&info.full_name), info.clone());
            Ok(info)
        })
    }

    /// Replace a table's columns/properties after a write.
    pub fn update_table(&self, info: TableInfo) -> UcResult<TableInfo> {
        self.write(|m| {
            let entry = m
                .tables
                .get_mut(&key(&info.full_name))
                .ok_or_else(|| UcError::not_found("Table", &info.full_name))?;
            entry.columns = info.columns.clone();
            entry.properties = info.properties.clone();
            entry.comment = info.comment.clone();
            entry.updated_at = now_ms();
            Ok(entry.clone())
        })
    }

    pub fn delete_table(&self, full_name: &str) -> UcResult<TableInfo> {
        let table = self.write(|m| {
            m.tables
                .remove(&key(full_name))
                .ok_or_else(|| UcError::not_found("Table", full_name))
        })?;
        if table.table_type == "MANAGED" {
            if let Some(location) = &table.storage_location {
                if Path::new(location).starts_with(&self.storage_root) {
                    let _ = std::fs::remove_dir_all(location);
                }
            }
        }
        Ok(table)
    }

    pub fn list_volumes(&self, catalog: &str, schema: &str) -> UcResult<Vec<VolumeInfo>> {
        self.get_schema(&format!("{catalog}.{schema}"))?;
        let prefix = format!("{}.{}.", key(catalog), key(schema));
        Ok(self.read(|m| {
            m.volumes
                .iter()
                .filter(|(k, _)| k.starts_with(&prefix))
                .map(|(_, v)| v.clone())
                .collect()
        }))
    }

    pub fn get_volume(&self, full_name: &str) -> UcResult<VolumeInfo> {
        self.read(|m| m.volumes.get(&key(full_name)).cloned())
            .ok_or_else(|| UcError::not_found("Volume", full_name))
    }

    pub fn create_volume(&self, mut info: VolumeInfo) -> UcResult<VolumeInfo> {
        check_name(&info.name)?;
        self.get_schema(&format!("{}.{}", info.catalog_name, info.schema_name))?;
        info.full_name = format!("{}.{}.{}", info.catalog_name, info.schema_name, info.name);
        info.volume_type = info.volume_type.to_ascii_uppercase();
        if info.storage_location.is_empty() {
            if info.volume_type == "EXTERNAL" {
                return Err(UcError::invalid("EXTERNAL volumes need a storage_location"));
            }
            let dir = self.managed_dir("volumes", &info.full_name);
            std::fs::create_dir_all(&dir).map_err(UcError::io)?;
            info.storage_location = dir.to_string_lossy().into_owned();
        }
        info.created_at = now_ms();
        if info.owner.is_empty() {
            info.owner = default_owner();
        }
        self.write(|m| {
            if m.volumes.contains_key(&key(&info.full_name)) {
                return Err(UcError::exists("Volume", &info.full_name));
            }
            m.volumes.insert(key(&info.full_name), info.clone());
            Ok(info)
        })
    }

    pub fn delete_volume(&self, full_name: &str) -> UcResult<()> {
        let volume = self.write(|m| {
            m.volumes
                .remove(&key(full_name))
                .ok_or_else(|| UcError::not_found("Volume", full_name))
        })?;
        if volume.volume_type == "MANAGED" && Path::new(&volume.storage_location).starts_with(&self.storage_root) {
            let _ = std::fs::remove_dir_all(&volume.storage_location);
        }
        Ok(())
    }

    /// `/Volumes/<catalog>/<schema>/<volume>/<path>` → physical path.
    pub fn resolve_volume_path(&self, path: &str) -> Option<String> {
        let rest = path.strip_prefix("/Volumes/")?;
        let mut parts = rest.splitn(4, '/');
        let (catalog, schema, volume) = (parts.next()?, parts.next()?, parts.next()?);
        let tail = parts.next().unwrap_or("");
        let info = self.get_volume(&format!("{catalog}.{schema}.{volume}")).ok()?;
        Some(if tail.is_empty() {
            info.storage_location
        } else {
            format!("{}/{tail}", info.storage_location.trim_end_matches('/'))
        })
    }

    fn securable_exists(&self, securable: &str, full_name: &str) -> UcResult<()> {
        match securable {
            "catalog" => self.get_catalog(full_name).map(drop),
            "schema" => self.get_schema(full_name).map(drop),
            "table" => self.get_table(full_name).map(drop),
            "volume" => self.get_volume(full_name).map(drop),
            other => Err(UcError::invalid(format!("unknown securable type {other}"))),
        }
    }

    pub fn get_permissions(
        &self,
        securable: &str,
        full_name: &str,
    ) -> UcResult<Vec<PrivilegeAssignment>> {
        let securable = securable.to_ascii_lowercase();
        self.securable_exists(&securable, full_name)?;
        Ok(self.read(|m| {
            m.grants
                .get(&format!("{securable}/{}", key(full_name)))
                .map(|grants| {
                    grants
                        .iter()
                        .map(|(principal, privileges)| PrivilegeAssignment {
                            principal: principal.clone(),
                            privileges: privileges.clone(),
                        })
                        .collect()
                })
                .unwrap_or_default()
        }))
    }

    /// Apply `add`/`remove` changes per principal, as `PATCH permissions`.
    pub fn update_permissions(
        &self,
        securable: &str,
        full_name: &str,
        changes: &[PermissionsChange],
    ) -> UcResult<Vec<PrivilegeAssignment>> {
        let securable = securable.to_ascii_lowercase();
        self.securable_exists(&securable, full_name)?;
        for change in changes {
            for privilege in change.add.iter().chain(&change.remove) {
                if !PRIVILEGES.contains(&privilege.to_ascii_uppercase().as_str()) {
                    return Err(UcError::invalid(format!("unknown privilege {privilege}")));
                }
            }
        }
        self.write(|m| {
            let grants = m
                .grants
                .entry(format!("{securable}/{}", key(full_name)))
                .or_default();
            for change in changes {
                let entry = grants.entry(change.principal.clone()).or_default();
                for privilege in &change.add {
                    let privilege = privilege.to_ascii_uppercase();
                    if !entry.contains(&privilege) {
                        entry.push(privilege);
                    }
                }
                entry.retain(|p| !change.remove.iter().any(|r| r.eq_ignore_ascii_case(p)));
                entry.sort();
            }
            grants.retain(|_, privileges| !privileges.is_empty());
            Ok(())
        })?;
        self.get_permissions(&securable, full_name)
    }

    /// Whether `principal` holds `privilege` on the table (directly, through
    /// its schema or catalog, ALL_PRIVILEGES, or as an owner), plus the
    /// USE_CATALOG / USE_SCHEMA needed to reach it.
    pub fn has_table_privilege(&self, principal: &str, table: &str, privilege: &str) -> bool {
        let Ok(info) = self.get_table(table) else {
            return false;
        };
        let catalog = info.catalog_name.clone();
        let schema = format!("{}.{}", info.catalog_name, info.schema_name);
        let holds = |securable: &str, name: &str, wanted: &str| {
            self.read(|m| {
                m.grants
                    .get(&format!("{securable}/{}", key(name)))
                    .and_then(|grants| grants.get(principal))
                    .is_some_and(|ps| ps.iter().any(|p| p == wanted || p == "ALL_PRIVILEGES"))
            })
        };
        let owner = |owner: &str| owner == principal;
        let catalog_owner = self.get_catalog(&catalog).is_ok_and(|c| owner(&c.owner));
        let schema_owner = self.get_schema(&schema).is_ok_and(|s| owner(&s.owner));
        if catalog_owner || schema_owner || owner(&info.owner) {
            return true;
        }
        let uses = holds("catalog", &catalog, "USE_CATALOG")
            && (holds("schema", &schema, "USE_SCHEMA") || holds("catalog", &catalog, "USE_SCHEMA"));
        uses && (holds("table", table, privilege)
            || holds("schema", &schema, privilege)
            || holds("catalog", &catalog, privilege))
    }

    pub fn record_lineage(&self, sources: Vec<String>, target: String, by: String) {
        let _ = self.write(|m| {
            m.lineage.push(LineageEvent {
                at: now_ms(),
                sources,
                target,
                by,
            });
            // ponytail: keeps the last 10k events in the metastore file; move
            // to an append-only log if lineage volume grows.
            let excess = m.lineage.len().saturating_sub(10_000);
            m.lineage.drain(..excess);
            Ok(())
        });
    }

    pub fn lineage(&self, table: &str) -> Vec<LineageEvent> {
        let table = key(table);
        self.read(|m| {
            m.lineage
                .iter()
                .filter(|e| key(&e.target) == table || e.sources.iter().any(|s| key(s) == table))
                .cloned()
                .collect()
        })
    }

    fn managed_dir(&self, kind: &str, full_name: &str) -> PathBuf {
        let mut dir = self.storage_root.join(kind);
        for part in full_name.split('.') {
            dir.push(part.to_ascii_lowercase());
        }
        dir
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PermissionsChange {
    pub principal: String,
    #[serde(default)]
    pub add: Vec<String>,
    #[serde(default)]
    pub remove: Vec<String>,
}

fn key(name: &str) -> String {
    name.to_ascii_lowercase()
}

fn default_owner() -> String {
    std::env::var("USER").unwrap_or_else(|_| "admin".into())
}

fn check_name(name: &str) -> UcResult<()> {
    if name.is_empty()
        || name.len() > 255
        || name.contains(['.', ' ', '/', '\0', '?', '#', '%', '\\'])
    {
        return Err(UcError::invalid(format!("invalid name '{name}'")));
    }
    Ok(())
}

/// UC `type_name` from a Spark type text.
fn type_name(type_text: &str) -> String {
    let base = type_text
        .split(['(', '<'])
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_uppercase();
    match base.as_str() {
        "BIGINT" => "LONG".into(),
        "INTEGER" => "INT".into(),
        "SMALLINT" => "SHORT".into(),
        "TINYINT" => "BYTE".into(),
        "DEC" | "NUMERIC" => "DECIMAL".into(),
        other => other.into(),
    }
}

// ---- REST API ------------------------------------------------------------

#[derive(Deserialize)]
struct ListParams {
    catalog_name: Option<String>,
    schema_name: Option<String>,
    force: Option<bool>,
}

#[derive(Deserialize)]
struct PermissionsPatch {
    #[serde(default)]
    changes: Vec<PermissionsChange>,
}

/// Unity Catalog REST routes, mounted at `/api/2.1/unity-catalog`.
pub fn router(uc: UnityCatalog) -> Router {
    Router::new()
        .route("/catalogs", get(list_catalogs).post(create_catalog))
        .route(
            "/catalogs/{name}",
            get(get_catalog).delete(delete_catalog),
        )
        .route("/schemas", get(list_schemas).post(create_schema))
        .route("/schemas/{full_name}", get(get_schema).delete(delete_schema))
        .route("/tables", get(list_tables).post(create_table))
        .route("/tables/{full_name}", get(get_table).delete(delete_table))
        .route("/volumes", get(list_volumes).post(create_volume))
        .route("/volumes/{full_name}", get(get_volume).delete(delete_volume))
        .route(
            "/permissions/{securable}/{full_name}",
            get(get_permissions).patch(update_permissions),
        )
        .route("/lineage/{full_name}", get(get_lineage))
        .with_state(uc)
}

async fn list_catalogs(State(uc): State<UnityCatalog>) -> Json<Value> {
    Json(json!({ "catalogs": uc.list_catalogs() }))
}
async fn create_catalog(
    State(uc): State<UnityCatalog>,
    Json(info): Json<CatalogInfo>,
) -> UcResult<Json<CatalogInfo>> {
    uc.create_catalog(info).map(Json)
}
async fn get_catalog(
    State(uc): State<UnityCatalog>,
    UrlPath(name): UrlPath<String>,
) -> UcResult<Json<CatalogInfo>> {
    uc.get_catalog(&name).map(Json)
}
async fn delete_catalog(
    State(uc): State<UnityCatalog>,
    UrlPath(name): UrlPath<String>,
    Query(params): Query<ListParams>,
) -> UcResult<Json<Value>> {
    uc.delete_catalog(&name, params.force.unwrap_or(false))
        .map(|()| Json(json!({})))
}
async fn list_schemas(
    State(uc): State<UnityCatalog>,
    Query(params): Query<ListParams>,
) -> UcResult<Json<Value>> {
    let catalog = params
        .catalog_name
        .ok_or_else(|| UcError::invalid("catalog_name is required"))?;
    Ok(Json(json!({ "schemas": uc.list_schemas(&catalog)? })))
}
async fn create_schema(
    State(uc): State<UnityCatalog>,
    Json(info): Json<SchemaInfo>,
) -> UcResult<Json<SchemaInfo>> {
    uc.create_schema(info).map(Json)
}
async fn get_schema(
    State(uc): State<UnityCatalog>,
    UrlPath(name): UrlPath<String>,
) -> UcResult<Json<SchemaInfo>> {
    uc.get_schema(&name).map(Json)
}
async fn delete_schema(
    State(uc): State<UnityCatalog>,
    UrlPath(name): UrlPath<String>,
    Query(params): Query<ListParams>,
) -> UcResult<Json<Value>> {
    uc.delete_schema(&name, params.force.unwrap_or(false))
        .map(|()| Json(json!({})))
}
async fn list_tables(
    State(uc): State<UnityCatalog>,
    Query(params): Query<ListParams>,
) -> UcResult<Json<Value>> {
    let (Some(catalog), Some(schema)) = (params.catalog_name, params.schema_name) else {
        return Err(UcError::invalid("catalog_name and schema_name are required"));
    };
    Ok(Json(json!({ "tables": uc.list_tables(&catalog, &schema)? })))
}
async fn create_table(
    State(uc): State<UnityCatalog>,
    Json(info): Json<TableInfo>,
) -> UcResult<Json<TableInfo>> {
    uc.create_table(info).map(Json)
}
async fn get_table(
    State(uc): State<UnityCatalog>,
    UrlPath(name): UrlPath<String>,
) -> UcResult<Json<TableInfo>> {
    uc.get_table(&name).map(Json)
}
async fn delete_table(
    State(uc): State<UnityCatalog>,
    UrlPath(name): UrlPath<String>,
) -> UcResult<Json<Value>> {
    uc.delete_table(&name).map(|_| Json(json!({})))
}
async fn list_volumes(
    State(uc): State<UnityCatalog>,
    Query(params): Query<ListParams>,
) -> UcResult<Json<Value>> {
    let (Some(catalog), Some(schema)) = (params.catalog_name, params.schema_name) else {
        return Err(UcError::invalid("catalog_name and schema_name are required"));
    };
    Ok(Json(json!({ "volumes": uc.list_volumes(&catalog, &schema)? })))
}
async fn create_volume(
    State(uc): State<UnityCatalog>,
    Json(info): Json<VolumeInfo>,
) -> UcResult<Json<VolumeInfo>> {
    uc.create_volume(info).map(Json)
}
async fn get_volume(
    State(uc): State<UnityCatalog>,
    UrlPath(name): UrlPath<String>,
) -> UcResult<Json<VolumeInfo>> {
    uc.get_volume(&name).map(Json)
}
async fn delete_volume(
    State(uc): State<UnityCatalog>,
    UrlPath(name): UrlPath<String>,
) -> UcResult<Json<Value>> {
    uc.delete_volume(&name).map(|()| Json(json!({})))
}
async fn get_permissions(
    State(uc): State<UnityCatalog>,
    UrlPath((securable, name)): UrlPath<(String, String)>,
) -> UcResult<Json<Value>> {
    Ok(Json(json!({
        "privilege_assignments": uc.get_permissions(&securable, &name)?
    })))
}
async fn update_permissions(
    State(uc): State<UnityCatalog>,
    UrlPath((securable, name)): UrlPath<(String, String)>,
    Json(patch): Json<PermissionsPatch>,
) -> UcResult<Json<Value>> {
    Ok(Json(json!({
        "privilege_assignments": uc.update_permissions(&securable, &name, &patch.changes)?
    })))
}
async fn get_lineage(
    State(uc): State<UnityCatalog>,
    UrlPath(name): UrlPath<String>,
) -> Json<Value> {
    Json(json!({ "events": uc.lineage(&name) }))
}
