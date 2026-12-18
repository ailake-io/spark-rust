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
use serde_json::{Value, json};

use crate::store::{JsonFile, now_ms};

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
    /// Row filter: a boolean SQL expression over the table's columns; rows
    /// where it is not true are hidden. May use `current_user()` and
    /// `is_account_group_member('group')`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_filter: Option<String>,
    /// Column masks: column → SQL expression shown instead of the value
    /// (same functions as the row filter).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub column_masks: BTreeMap<String, String>,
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

/// A cloud or filesystem path that external tables may use, as in Unity
/// Catalog: `CREATE_EXTERNAL_TABLE` on it lets a principal register tables
/// below `url`. Storage access itself uses the node's credentials;
/// `credential_name` is kept for API compatibility.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct ExternalLocationInfo {
    pub name: String,
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(default)]
    pub read_only: bool,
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
    #[serde(default)]
    pub external_locations: BTreeMap<String, ExternalLocationInfo>,
    /// Group name → members (users or other groups).
    #[serde(default)]
    pub groups: BTreeMap<String, Vec<String>>,
    /// User name → account (personal access token hash, admin flag).
    #[serde(default)]
    pub users: BTreeMap<String, UserInfo>,
}

/// A user who signs in with a personal access token. Only the token's
/// SHA-256 is stored; the token itself is shown once, when issued.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct UserInfo {
    pub name: String,
    #[serde(default)]
    pub admin: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub token_sha256: String,
    #[serde(default)]
    pub created_at: u64,
}

/// Groups behind the reader and writer profiles.
pub const READERS: &str = "readers";
pub const WRITERS: &str = "writers";

fn token_hash(token: &str) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(token.as_bytes()))
}

/// A new random personal access token (244 random bits).
fn new_token() -> String {
    format!(
        "srpat-{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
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
    fn denied(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            code: "PERMISSION_DENIED",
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
    "CREATE_EXTERNAL_TABLE",
    "READ_FILES",
    "WRITE_FILES",
];

/// The one form storage locations are stored and compared in, so a path
/// cannot pass a prefix check while pointing elsewhere: `.`/`..` and empty
/// segments are refused, local paths must be absolute (`file://` is
/// dropped), scheme and host are lowercased, no trailing `/`. Nothing in the
/// engine percent-decodes keys, so `%` stays literal on both sides.
pub fn canonical_location(location: &str) -> UcResult<String> {
    let location = location.trim();
    // '%' (encodings), '?'/'#' (URL query/fragment) and control characters
    // could make the checked string and the resolved key differ.
    if location
        .chars()
        .any(|c| c == '%' || c == '?' || c == '#' || c.is_control())
    {
        return Err(UcError::invalid(format!(
            "location {location} may not contain '%', '?', '#' or control characters"
        )));
    }
    let (prefix, path) = match location.split_once("://") {
        Some(("file", rest)) => (String::new(), rest.to_string()),
        Some((scheme, rest)) => {
            let (host, path) = rest.split_once('/').unwrap_or((rest, ""));
            if host.is_empty() {
                return Err(UcError::invalid(format!(
                    "location {location} has no bucket or host"
                )));
            }
            (
                format!(
                    "{}://{}",
                    scheme.to_ascii_lowercase(),
                    host.to_ascii_lowercase()
                ),
                format!("/{path}"),
            )
        }
        None => (String::new(), location.to_string()),
    };
    if !path.starts_with('/') {
        return Err(UcError::invalid(format!(
            "location {location} must be an absolute path or URL"
        )));
    }
    if path.contains('\\') {
        return Err(UcError::invalid(format!(
            "location {location} contains '\\'"
        )));
    }
    let trimmed = path.trim_end_matches('/');
    for segment in trimmed.split('/').skip(1) {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(UcError::invalid(format!(
                "location {location} has an empty, '.' or '..' segment"
            )));
        }
    }
    let canonical = format!("{prefix}{trimmed}");
    // The storage layer parses locations as URLs; refuse any the parser
    // would rewrite, so the checked string is the one that gets used.
    if !prefix.is_empty() {
        let parsed = url::Url::parse(&canonical).map_err(|e| {
            UcError::invalid(format!("location {location} is not a valid URL: {e}"))
        })?;
        // Azure names the container as the URL user (container@account), OCI
        // the bucket (bucket@namespace).
        let azure = matches!(
            parsed.scheme(),
            "abfs" | "abfss" | "wasb" | "wasbs" | "az" | "adl" | "oci"
        );
        if parsed.password().is_some()
            || parsed.port().is_some()
            || (!azure && !parsed.username().is_empty())
        {
            return Err(UcError::invalid(format!(
                "location {location} may not carry a port, password or user"
            )));
        }
        let user = if parsed.username().is_empty() {
            String::new()
        } else {
            format!("{}@", parsed.username())
        };
        let rebuilt = format!(
            "{}://{user}{}{}",
            parsed.scheme(),
            parsed.host_str().unwrap_or(""),
            parsed.path().trim_end_matches('/')
        );
        if rebuilt != canonical {
            return Err(UcError::invalid(format!(
                "location {location} is not in normal form (parses as {rebuilt})"
            )));
        }
    }
    Ok(canonical)
}

/// Whether two storage paths overlap (one equals or contains the other),
/// comparing whole path segments of their canonical forms.
fn paths_overlap(a: &str, b: &str) -> bool {
    let canonical =
        |p: &str| canonical_location(p).unwrap_or_else(|_| p.trim_end_matches('/').to_string());
    let (a, b) = (canonical(a), canonical(b));
    let (a, b) = (a.as_str(), b.as_str());
    let below = |child: &str, parent: &str| {
        child == parent
            || child
                .strip_prefix(parent)
                .is_some_and(|rest| rest.starts_with('/'))
    };
    below(a, b) || below(b, a)
}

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
            // Profiles of a new metastore: readers and writers of `main`.
            for (group, privileges) in [
                (READERS, &["USE_CATALOG", "USE_SCHEMA", "SELECT"][..]),
                (
                    WRITERS,
                    &["USE_CATALOG", "USE_SCHEMA", "SELECT", "MODIFY"][..],
                ),
            ] {
                catalog.update_group(group, &[], &[])?;
                catalog.update_permissions(
                    "catalog",
                    "main",
                    &[PermissionsChange {
                        principal: group.into(),
                        add: privileges.iter().map(|p| p.to_string()).collect(),
                        remove: vec![],
                    }],
                )?;
            }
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
            let nested = m
                .tables
                .keys()
                .chain(m.volumes.keys())
                .any(|k| k.starts_with(&prefix));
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
            return Err(UcError::invalid(format!(
                "unknown table_type {}",
                info.table_type
            )));
        }
        if info.table_type == "EXTERNAL" {
            let Some(location) = &info.storage_location else {
                return Err(UcError::invalid("EXTERNAL tables need a storage_location"));
            };
            let location = canonical_location(location)?;
            self.check_location_free(&location)?;
            info.storage_location = Some(location);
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
        if volume.volume_type == "MANAGED"
            && Path::new(&volume.storage_location).starts_with(&self.storage_root)
        {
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
        let info = self
            .get_volume(&format!("{catalog}.{schema}.{volume}"))
            .ok()?;
        Some(if tail.is_empty() {
            info.storage_location
        } else {
            format!("{}/{tail}", info.storage_location.trim_end_matches('/'))
        })
    }

    pub fn list_external_locations(&self) -> Vec<ExternalLocationInfo> {
        self.read(|m| m.external_locations.values().cloned().collect())
    }

    pub fn get_external_location(&self, name: &str) -> UcResult<ExternalLocationInfo> {
        self.read(|m| m.external_locations.get(&key(name)).cloned())
            .ok_or_else(|| UcError::not_found("External location", name))
    }

    pub fn create_external_location(
        &self,
        mut info: ExternalLocationInfo,
    ) -> UcResult<ExternalLocationInfo> {
        check_name(&info.name)?;
        info.url = canonical_location(&info.url)?;
        if paths_overlap(&info.url, &self.storage_root.to_string_lossy()) {
            return Err(UcError::invalid(format!(
                "external location {} overlaps the metastore's managed storage",
                info.url
            )));
        }
        info.created_at = now_ms();
        if info.owner.is_empty() {
            info.owner = default_owner();
        }
        self.write(|m| {
            if m.external_locations.contains_key(&key(&info.name)) {
                return Err(UcError::exists("External location", &info.name));
            }
            // As in Unity Catalog, external locations may not overlap.
            if let Some(other) = m
                .external_locations
                .values()
                .find(|l| paths_overlap(&l.url, &info.url))
            {
                return Err(UcError::invalid(format!(
                    "external location {} overlaps existing location '{}' ({})",
                    info.url, other.name, other.url
                )));
            }
            m.external_locations.insert(key(&info.name), info.clone());
            Ok(info)
        })
    }

    pub fn delete_external_location(&self, name: &str) -> UcResult<()> {
        self.write(|m| {
            let location = m
                .external_locations
                .get(&key(name))
                .cloned()
                .ok_or_else(|| UcError::not_found("External location", name))?;
            if let Some(table) = m.tables.values().find(|t| {
                t.table_type == "EXTERNAL"
                    && t.storage_location
                        .as_deref()
                        .is_some_and(|l| paths_overlap(l, &location.url))
            }) {
                return Err(UcError::invalid(format!(
                    "external location '{name}' is used by table {}",
                    table.full_name
                )));
            }
            m.external_locations.remove(&key(name));
            m.grants.remove(&format!("external_location/{}", key(name)));
            Ok(())
        })
    }

    /// The external location whose url contains `path`.
    fn covering_location(&self, path: &str) -> Option<ExternalLocationInfo> {
        let path = canonical_location(path).ok()?;
        let path = path.as_str();
        self.read(|m| {
            m.external_locations
                .values()
                .find(|l| {
                    path == l.url
                        || path
                            .strip_prefix(l.url.as_str())
                            .is_some_and(|r| r.starts_with('/'))
                })
                .cloned()
        })
    }

    /// A new external table may not share storage with another table, a
    /// volume or the managed storage root (Unity Catalog rejects overlaps,
    /// which would let one table's grants expose another's files).
    fn check_location_free(&self, location: &str) -> UcResult<()> {
        if paths_overlap(location, &self.storage_root.to_string_lossy()) {
            return Err(UcError::invalid(format!(
                "location {location} overlaps the metastore's managed storage"
            )));
        }
        self.read(|m| {
            if let Some(table) = m.tables.values().find(|t| {
                t.storage_location
                    .as_deref()
                    .is_some_and(|l| paths_overlap(l, location))
            }) {
                return Err(UcError::invalid(format!(
                    "location {location} overlaps table {}",
                    table.full_name
                )));
            }
            if let Some(volume) = m
                .volumes
                .values()
                .find(|v| paths_overlap(&v.storage_location, location))
            {
                return Err(UcError::invalid(format!(
                    "location {location} overlaps volume {}",
                    volume.full_name
                )));
            }
            Ok(())
        })
    }

    fn holds(&self, principal: &str, securable: &str, name: &str, wanted: &str) -> bool {
        let identities = self.identities(principal);
        self.read(|m| {
            m.grants
                .get(&format!("{securable}/{}", key(name)))
                .is_some_and(|grants| {
                    identities.iter().any(|who| {
                        grants.get(who).is_some_and(|ps| {
                            ps.iter().any(|p| p == wanted || p == "ALL_PRIVILEGES")
                        })
                    })
                })
        })
    }

    /// Unity Catalog's rule for creating a table: ownership of the schema or
    /// catalog, or USE_CATALOG, USE_SCHEMA and CREATE_TABLE.
    pub fn can_create_table(&self, principal: &str, schema: &str) -> bool {
        let Ok(info) = self.get_schema(schema) else {
            return false;
        };
        let catalog = info.catalog_name.clone();
        self.get_catalog(&catalog)
            .is_ok_and(|c| self.is_owner(principal, &c.owner))
            || self.is_owner(principal, &info.owner)
            || (self.holds(principal, "catalog", &catalog, "USE_CATALOG")
                && (self.holds(principal, "schema", schema, "USE_SCHEMA")
                    || self.holds(principal, "catalog", &catalog, "USE_SCHEMA"))
                && (self.holds(principal, "schema", schema, "CREATE_TABLE")
                    || self.holds(principal, "catalog", &catalog, "CREATE_TABLE")))
    }

    /// Unity Catalog's rule for creating a schema: ownership of the catalog,
    /// or USE_CATALOG and CREATE_SCHEMA on it.
    pub fn can_create_schema(&self, principal: &str, catalog: &str) -> bool {
        self.get_catalog(catalog)
            .is_ok_and(|c| self.is_owner(principal, &c.owner))
            || (self.holds(principal, "catalog", catalog, "USE_CATALOG")
                && self.holds(principal, "catalog", catalog, "CREATE_SCHEMA"))
    }

    /// Whether `principal` owns the schema or its catalog (needed to drop it).
    pub fn owns_schema(&self, principal: &str, schema: &str) -> bool {
        let Ok(info) = self.get_schema(schema) else {
            return false;
        };
        self.is_owner(principal, &info.owner)
            || self
                .get_catalog(&info.catalog_name)
                .is_ok_and(|c| self.is_owner(principal, &c.owner))
    }

    /// Whether `principal` owns the table, its schema or its catalog (needed
    /// to drop it).
    pub fn owns_table(&self, principal: &str, table: &str) -> bool {
        let Ok(info) = self.get_table(table) else {
            return false;
        };
        let schema = format!("{}.{}", info.catalog_name, info.schema_name);
        self.is_owner(principal, &info.owner)
            || self
                .get_schema(&schema)
                .is_ok_and(|s| self.is_owner(principal, &s.owner))
            || self
                .get_catalog(&info.catalog_name)
                .is_ok_and(|c| self.is_owner(principal, &c.owner))
    }

    /// `principal` and every group it belongs to, directly or through other
    /// groups, plus `account users` (everyone), as in Unity Catalog.
    pub fn identities(&self, principal: &str) -> Vec<String> {
        self.read(|m| {
            let mut out = vec![principal.to_string(), "account users".to_string()];
            let mut i = 0;
            while i < out.len() {
                let who = out[i].clone();
                for (group, members) in &m.groups {
                    if members.contains(&who) && !out.contains(group) {
                        out.push(group.clone());
                    }
                }
                i += 1;
            }
            out
        })
    }

    /// Whether `principal` is `owner` or a member of the owning group.
    fn is_owner(&self, principal: &str, owner: &str) -> bool {
        self.identities(principal).iter().any(|who| who == owner)
    }

    /// Users without their token hashes.
    pub fn list_users(&self) -> Vec<UserInfo> {
        self.read(|m| {
            m.users
                .values()
                .map(|u| UserInfo {
                    token_sha256: String::new(),
                    ..u.clone()
                })
                .collect()
        })
    }

    /// Create `name` (or rotate its token) and return the new token; the
    /// old one stops working.
    pub fn issue_token(&self, name: &str, admin: Option<bool>) -> UcResult<String> {
        let name = name.trim();
        if name.is_empty()
            || name.len() > 255
            || name.chars().any(char::is_control)
            || name == "account users"
        {
            return Err(UcError::invalid("invalid user name"));
        }
        let token = new_token();
        let hash = token_hash(&token);
        self.write(|m| {
            if m.groups.contains_key(name) {
                return Err(UcError::invalid(format!("'{name}' is a group")));
            }
            let user = m.users.entry(name.to_string()).or_insert_with(|| UserInfo {
                name: name.to_string(),
                created_at: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or_default(),
                ..Default::default()
            });
            if let Some(admin) = admin {
                user.admin = admin;
            }
            user.token_sha256 = hash;
            Ok(())
        })?;
        Ok(token)
    }

    /// A user's profile: `admin` (flag), `writer` / `reader` (member of
    /// the writers / readers group), or `custom`.
    pub fn profile(&self, name: &str) -> String {
        let admin = self.read(|m| m.users.get(name).is_some_and(|u| u.admin));
        let member = |g: &str| {
            self.read(|m| {
                m.groups
                    .get(g)
                    .is_some_and(|ms| ms.iter().any(|x| x == name))
            })
        };
        if admin {
            "admin"
        } else if member(WRITERS) {
            "writer"
        } else if member(READERS) {
            "reader"
        } else {
            "custom"
        }
        .into()
    }

    /// Set a user's profile: the admin flag plus membership of the readers
    /// and writers groups (other groups are left alone).
    pub fn set_profile(&self, name: &str, profile: &str) -> UcResult<()> {
        let (admin, group) = match profile {
            "admin" => (true, None),
            "writer" => (false, Some(WRITERS)),
            "reader" => (false, Some(READERS)),
            "custom" => (false, None),
            other => return Err(UcError::invalid(format!("unknown profile {other}"))),
        };
        self.write(|m| {
            let user = m
                .users
                .get_mut(name)
                .ok_or_else(|| UcError::not_found("User", name))?;
            user.admin = admin;
            Ok(())
        })?;
        for g in [READERS, WRITERS] {
            let add: Vec<String> = (group == Some(g))
                .then(|| name.to_string())
                .into_iter()
                .collect();
            let remove: Vec<String> = (group != Some(g))
                .then(|| name.to_string())
                .into_iter()
                .collect();
            self.update_group(g, &add, &remove)?;
        }
        Ok(())
    }

    pub fn delete_user(&self, name: &str) -> UcResult<()> {
        self.write(|m| {
            m.users
                .remove(name)
                .map(drop)
                .ok_or_else(|| UcError::not_found("User", name))
        })
    }

    /// The user a personal access token belongs to: (name, admin).
    pub fn user_for_token(&self, token: &str) -> Option<(String, bool)> {
        let hash = token_hash(token);
        self.read(|m| {
            m.users
                .values()
                .find(|u| !u.token_sha256.is_empty() && u.token_sha256 == hash)
                .map(|u| (u.name.clone(), u.admin))
        })
    }

    /// Change the owner of a securable (`ALTER ... OWNER TO`).
    pub fn set_owner(&self, securable: &str, full_name: &str, owner: &str) -> UcResult<()> {
        let owner = owner.trim();
        if owner.is_empty() || owner.len() > 255 || owner.chars().any(char::is_control) {
            return Err(UcError::invalid("invalid owner"));
        }
        let securable = securable.to_ascii_lowercase();
        self.securable_exists(&securable, full_name)?;
        let k = key(full_name);
        self.write(|m| {
            let slot = match securable.as_str() {
                "catalog" => m.catalogs.get_mut(&k).map(|i| &mut i.owner),
                "schema" => m.schemas.get_mut(&k).map(|i| &mut i.owner),
                "table" => m.tables.get_mut(&k).map(|i| &mut i.owner),
                "volume" => m.volumes.get_mut(&k).map(|i| &mut i.owner),
                "external_location" => m.external_locations.get_mut(&k).map(|i| &mut i.owner),
                _ => None,
            };
            *slot.ok_or_else(|| UcError::not_found(&securable, full_name))? = owner.to_string();
            Ok(())
        })
    }

    /// Set or clear (empty string / missing mask) a table's row filter and
    /// column masks.
    pub fn set_table_policies(
        &self,
        full_name: &str,
        row_filter: Option<String>,
        column_masks: Option<BTreeMap<String, String>>,
    ) -> UcResult<TableInfo> {
        let k = key(full_name);
        self.write(|m| {
            let table = m
                .tables
                .get_mut(&k)
                .ok_or_else(|| UcError::not_found("Table", full_name))?;
            if let Some(filter) = row_filter {
                table.row_filter = Some(filter.trim().to_string()).filter(|f| !f.is_empty());
            }
            if let Some(masks) = column_masks {
                for column in masks.keys() {
                    if !table
                        .columns
                        .iter()
                        .any(|c| c.name.eq_ignore_ascii_case(column))
                    {
                        return Err(UcError::invalid(format!(
                            "no column {column} in {full_name}"
                        )));
                    }
                }
                table.column_masks = masks
                    .into_iter()
                    .map(|(c, e)| (c, e.trim().to_string()))
                    .filter(|(_, e)| !e.is_empty())
                    .collect();
            }
            Ok(table.clone())
        })
    }

    pub fn list_groups(&self) -> Vec<(String, Vec<String>)> {
        self.read(|m| {
            m.groups
                .iter()
                .map(|(g, members)| (g.clone(), members.clone()))
                .collect()
        })
    }

    /// Create a group, or add/remove members of an existing one.
    pub fn update_group(
        &self,
        name: &str,
        add: &[String],
        remove: &[String],
    ) -> UcResult<Vec<String>> {
        let name = name.trim();
        if name.is_empty() || name.len() > 255 || name.chars().any(char::is_control) {
            return Err(UcError::invalid("invalid group name"));
        }
        if name == "account users" {
            return Err(UcError::invalid(
                "'account users' contains everyone and cannot be edited",
            ));
        }
        self.write(|m| {
            let members = m.groups.entry(name.to_string()).or_default();
            for member in add {
                let member = member.trim();
                if member.is_empty() || member.chars().any(char::is_control) {
                    return Err(UcError::invalid("invalid member name"));
                }
                if member == name {
                    return Err(UcError::invalid("a group cannot contain itself"));
                }
                if !members.iter().any(|m| m == member) {
                    members.push(member.to_string());
                }
            }
            members.retain(|m| !remove.contains(m));
            members.sort();
            Ok(members.clone())
        })
    }

    pub fn delete_group(&self, name: &str) -> UcResult<()> {
        self.write(|m| {
            m.groups
                .remove(name)
                .map(drop)
                .ok_or_else(|| UcError::not_found("Group", name))
        })
    }

    /// Unity Catalog's rule for `CREATE TABLE ... LOCATION`: USE_CATALOG,
    /// USE_SCHEMA and CREATE_TABLE on the schema (or ownership), plus
    /// CREATE_EXTERNAL_TABLE on the external location that contains the path
    /// (or ownership of it). The path must also be free (see
    /// [`Self::check_location_free`]).
    pub fn check_create_external_table(
        &self,
        principal: &str,
        schema: &str,
        location: &str,
    ) -> UcResult<()> {
        let location = &canonical_location(location)?;
        let info = self.get_schema(schema)?;
        let catalog = info.catalog_name.clone();
        let schema_ok = self
            .get_catalog(&catalog)
            .is_ok_and(|c| self.is_owner(principal, &c.owner))
            || self.is_owner(principal, &info.owner)
            || (self.holds(principal, "catalog", &catalog, "USE_CATALOG")
                && (self.holds(principal, "schema", schema, "USE_SCHEMA")
                    || self.holds(principal, "catalog", &catalog, "USE_SCHEMA"))
                && (self.holds(principal, "schema", schema, "CREATE_TABLE")
                    || self.holds(principal, "catalog", &catalog, "CREATE_TABLE")));
        if !schema_ok {
            return Err(UcError::denied(format!(
                "User '{principal}' does not have USE_CATALOG, USE_SCHEMA and CREATE_TABLE on Schema '{schema}'."
            )));
        }
        let Some(external) = self.covering_location(location) else {
            return Err(UcError::denied(format!(
                "No external location contains {location}; an administrator must create one."
            )));
        };
        if !self.is_owner(principal, &external.owner)
            && !self.holds(
                principal,
                "external_location",
                &external.name,
                "CREATE_EXTERNAL_TABLE",
            )
        {
            return Err(UcError::denied(format!(
                "User '{principal}' does not have CREATE_EXTERNAL_TABLE on External Location '{}'.",
                external.name
            )));
        }
        self.check_location_free(location)
    }

    fn securable_exists(&self, securable: &str, full_name: &str) -> UcResult<()> {
        match securable {
            "external_location" => self.get_external_location(full_name).map(drop),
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

    /// Every direct grant as (securable type, full name, principal,
    /// privileges), for the per-principal access screen.
    pub fn all_grants(&self) -> Vec<(String, String, String, Vec<String>)> {
        self.read(|m| {
            m.grants
                .iter()
                .flat_map(|(securable, grants)| {
                    let (kind, name) = securable.split_once('/').unwrap_or((securable, ""));
                    grants.iter().map(move |(principal, privileges)| {
                        (
                            kind.to_string(),
                            name.to_string(),
                            principal.clone(),
                            privileges.clone(),
                        )
                    })
                })
                .collect()
        })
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
            self.holds(principal, securable, name, wanted)
        };
        let owner = |owner: &str| self.is_owner(principal, owner);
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
            get(get_catalog).delete(delete_catalog).patch(
                |uc: State<UnityCatalog>, UrlPath(n): UrlPath<String>, b: Json<OwnerChange>| {
                    change_owner(uc, "catalog", n, b)
                },
            ),
        )
        .route("/schemas", get(list_schemas).post(create_schema))
        .route(
            "/schemas/{full_name}",
            get(get_schema).delete(delete_schema).patch(
                |uc: State<UnityCatalog>, UrlPath(n): UrlPath<String>, b: Json<OwnerChange>| {
                    change_owner(uc, "schema", n, b)
                },
            ),
        )
        .route("/tables", get(list_tables).post(create_table))
        .route(
            "/tables/{full_name}",
            get(get_table)
                .delete(delete_table)
                .patch(update_table_route),
        )
        .route("/volumes", get(list_volumes).post(create_volume))
        .route(
            "/volumes/{full_name}",
            get(get_volume).delete(delete_volume).patch(
                |uc: State<UnityCatalog>, UrlPath(n): UrlPath<String>, b: Json<OwnerChange>| {
                    change_owner(uc, "volume", n, b)
                },
            ),
        )
        .route(
            "/permissions/{securable}/{full_name}",
            get(get_permissions).patch(update_permissions),
        )
        .route("/grants", get(list_grants))
        .route("/users", get(list_users))
        .route("/users/me", get(current_user))
        .route(
            "/users/{name}",
            axum::routing::delete(delete_user).patch(update_user),
        )
        .route("/users/{name}/token", axum::routing::post(issue_token))
        .route("/groups", get(list_groups))
        .route(
            "/groups/{name}",
            get(get_group).patch(update_group).delete(delete_group),
        )
        .route("/lineage/{full_name}", get(get_lineage))
        .route(
            "/external-locations",
            get(list_external_locations).post(create_external_location),
        )
        .route(
            "/external-locations/{name}",
            get(get_external_location)
                .delete(delete_external_location)
                .patch(
                    |uc: State<UnityCatalog>, UrlPath(n): UrlPath<String>, b: Json<OwnerChange>| {
                        change_owner(uc, "external_location", n, b)
                    },
                ),
        )
        .with_state(uc)
}

/// `PATCH` body of a securable: only `owner` can change here.
#[derive(Deserialize)]
struct OwnerChange {
    owner: Option<String>,
}

#[derive(Deserialize)]
struct TableChange {
    owner: Option<String>,
    row_filter: Option<String>,
    column_masks: Option<BTreeMap<String, String>>,
}

/// `PATCH tables/{name}`: owner, row filter and column masks.
async fn update_table_route(
    State(uc): State<UnityCatalog>,
    UrlPath(full_name): UrlPath<String>,
    Json(change): Json<TableChange>,
) -> UcResult<Json<TableInfo>> {
    if let Some(owner) = &change.owner {
        uc.set_owner("table", &full_name, owner)?;
    }
    if change.row_filter.is_some() || change.column_masks.is_some() {
        uc.set_table_policies(&full_name, change.row_filter, change.column_masks)?;
    }
    uc.get_table(&full_name).map(Json)
}

async fn change_owner(
    State(uc): State<UnityCatalog>,
    kind: &'static str,
    full_name: String,
    Json(change): Json<OwnerChange>,
) -> UcResult<Json<Value>> {
    let Some(owner) = change.owner else {
        return Err(UcError::invalid("only owner can be updated"));
    };
    uc.set_owner(kind, &full_name, &owner)?;
    Ok(Json(json!({"full_name": full_name, "owner": owner.trim()})))
}

/// Who made a request, set by the platform's auth middleware.
#[derive(Clone, Debug)]
pub struct Caller {
    pub name: String,
    pub admin: bool,
}

async fn list_users(State(uc): State<UnityCatalog>) -> Json<Value> {
    let users: Vec<Value> = uc
        .list_users()
        .into_iter()
        .map(|u| {
            let mut v = serde_json::to_value(&u).unwrap_or_default();
            v["profile"] = json!(uc.profile(&u.name));
            v
        })
        .collect();
    Json(json!({ "users": users }))
}
#[derive(Deserialize)]
struct UserChange {
    profile: String,
}
async fn update_user(
    State(uc): State<UnityCatalog>,
    UrlPath(name): UrlPath<String>,
    Json(change): Json<UserChange>,
) -> UcResult<Json<Value>> {
    uc.set_profile(&name, &change.profile)?;
    Ok(Json(json!({"name": name, "profile": uc.profile(&name)})))
}
async fn current_user(
    State(uc): State<UnityCatalog>,
    caller: Option<axum::Extension<Caller>>,
) -> UcResult<Json<Value>> {
    let Some(axum::Extension(caller)) = caller else {
        return Err(UcError::not_found("User", "current"));
    };
    let groups: Vec<String> = uc.identities(&caller.name).into_iter().skip(1).collect();
    Ok(Json(
        json!({"name": caller.name, "admin": caller.admin, "groups": groups}),
    ))
}
#[derive(Deserialize)]
struct IssueToken {
    #[serde(default)]
    admin: Option<bool>,
}
/// Create the user or rotate its token; the token is returned only here.
async fn issue_token(
    State(uc): State<UnityCatalog>,
    UrlPath(name): UrlPath<String>,
    body: Option<Json<IssueToken>>,
) -> UcResult<Json<Value>> {
    let admin = body.and_then(|Json(b)| b.admin);
    let token = uc.issue_token(&name, admin)?;
    Ok(Json(json!({"name": name, "token": token})))
}
async fn delete_user(
    State(uc): State<UnityCatalog>,
    UrlPath(name): UrlPath<String>,
) -> UcResult<Json<Value>> {
    uc.delete_user(&name).map(|()| Json(json!({})))
}

#[derive(Deserialize)]
struct GroupChange {
    #[serde(default)]
    add: Vec<String>,
    #[serde(default)]
    remove: Vec<String>,
}

async fn list_groups(State(uc): State<UnityCatalog>) -> Json<Value> {
    let groups: Vec<Value> = uc
        .list_groups()
        .into_iter()
        .map(|(name, members)| json!({"name": name, "members": members}))
        .collect();
    Json(json!({ "groups": groups }))
}
async fn get_group(
    State(uc): State<UnityCatalog>,
    UrlPath(name): UrlPath<String>,
) -> UcResult<Json<Value>> {
    uc.list_groups()
        .into_iter()
        .find(|(g, _)| *g == name)
        .map(|(name, members)| Json(json!({"name": name, "members": members})))
        .ok_or_else(|| UcError::not_found("Group", &name))
}
/// Create the group if needed, then add/remove members.
async fn update_group(
    State(uc): State<UnityCatalog>,
    UrlPath(name): UrlPath<String>,
    Json(change): Json<GroupChange>,
) -> UcResult<Json<Value>> {
    let members = uc.update_group(&name, &change.add, &change.remove)?;
    Ok(Json(json!({"name": name, "members": members})))
}
async fn delete_group(
    State(uc): State<UnityCatalog>,
    UrlPath(name): UrlPath<String>,
) -> UcResult<Json<Value>> {
    uc.delete_group(&name).map(|()| Json(json!({})))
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
        return Err(UcError::invalid(
            "catalog_name and schema_name are required",
        ));
    };
    Ok(Json(
        json!({ "tables": uc.list_tables(&catalog, &schema)? }),
    ))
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
        return Err(UcError::invalid(
            "catalog_name and schema_name are required",
        ));
    };
    Ok(Json(
        json!({ "volumes": uc.list_volumes(&catalog, &schema)? }),
    ))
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
async fn list_grants(State(uc): State<UnityCatalog>) -> Json<Value> {
    let grants: Vec<Value> = uc
        .all_grants()
        .into_iter()
        .map(|(securable_type, full_name, principal, privileges)| {
            json!({"securable_type": securable_type, "full_name": full_name, "principal": principal, "privileges": privileges})
        })
        .collect();
    Json(json!({ "grants": grants, "privileges": PRIVILEGES }))
}
async fn get_lineage(
    State(uc): State<UnityCatalog>,
    UrlPath(name): UrlPath<String>,
) -> Json<Value> {
    Json(json!({ "events": uc.lineage(&name) }))
}
async fn list_external_locations(State(uc): State<UnityCatalog>) -> Json<Value> {
    Json(json!({ "external_locations": uc.list_external_locations() }))
}
async fn create_external_location(
    State(uc): State<UnityCatalog>,
    Json(info): Json<ExternalLocationInfo>,
) -> UcResult<Json<ExternalLocationInfo>> {
    uc.create_external_location(info).map(Json)
}
async fn get_external_location(
    State(uc): State<UnityCatalog>,
    UrlPath(name): UrlPath<String>,
) -> UcResult<Json<ExternalLocationInfo>> {
    uc.get_external_location(&name).map(Json)
}
async fn delete_external_location(
    State(uc): State<UnityCatalog>,
    UrlPath(name): UrlPath<String>,
) -> UcResult<Json<Value>> {
    uc.delete_external_location(&name).map(|()| Json(json!({})))
}

#[cfg(test)]
mod external_location_tests {
    use super::*;

    fn grant(uc: &UnityCatalog, securable: &str, name: &str, privileges: &[&str]) {
        uc.update_permissions(
            securable,
            name,
            &[PermissionsChange {
                principal: "alice".into(),
                add: privileges.iter().map(|p| p.to_string()).collect(),
                remove: vec![],
            }],
        )
        .unwrap();
    }

    #[test]
    fn create_external_table_follows_unity_catalog_rules() {
        let dir = std::env::temp_dir().join(format!("sr-uc-extloc-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let uc = UnityCatalog::open(&dir).unwrap();
        let check =
            |location: &str| uc.check_create_external_table("alice", "main.default", location);
        assert!(check("s3://lake/a").is_err(), "no grants");
        grant(&uc, "catalog", "main", &["USE_CATALOG"]);
        grant(
            &uc,
            "schema",
            "main.default",
            &["USE_SCHEMA", "CREATE_TABLE"],
        );
        assert!(
            check("s3://lake/a")
                .unwrap_err()
                .message
                .contains("No external location")
        );
        uc.create_external_location(ExternalLocationInfo {
            name: "lake".into(),
            url: "s3://lake/".into(),
            ..Default::default()
        })
        .unwrap();
        assert!(
            uc.create_external_location(ExternalLocationInfo {
                name: "inner".into(),
                url: "s3://lake/x".into(),
                ..Default::default()
            })
            .is_err()
        );
        assert!(
            check("s3://lake/a")
                .unwrap_err()
                .message
                .contains("CREATE_EXTERNAL_TABLE")
        );
        grant(&uc, "external_location", "lake", &["CREATE_EXTERNAL_TABLE"]);
        check("s3://lake/a").unwrap();
        assert!(
            check("s3://lakehouse/a").is_err(),
            "prefix must match whole segments"
        );
        assert!(check("s3://lake/a/../../other").is_err(), "no '..' escapes");
        assert!(check("s3://lake//a").is_err(), "no empty segments");
        assert!(check("relative/a").is_err(), "local paths must be absolute");
        assert!(
            check("s3://lake/a/%2e%2e/%2E%2e/other").is_err(),
            "encoded dots"
        );
        assert!(check("s3://lake/a/%41").is_err(), "any encoding");
        assert!(check("s3://user@lake/a").is_err(), "user in non-Azure URL");
        assert!(check("s3://lake:9/a").is_err(), "port");
        assert!(check("s3://lake/a?x=1").is_err(), "query");
        assert_eq!(
            canonical_location("abfss://c@acct.dfs.core.windows.net/x/").unwrap(),
            "abfss://c@acct.dfs.core.windows.net/x"
        );
        assert!(check("s3://lake/a\\..\\x").is_err(), "backslashes");
        assert_eq!(canonical_location("S3://Lake/a/").unwrap(), "s3://lake/a");
        assert_eq!(canonical_location("file:///data/x").unwrap(), "/data/x");
        uc.create_table(TableInfo {
            name: "t".into(),
            catalog_name: "main".into(),
            schema_name: "default".into(),
            table_type: "EXTERNAL".into(),
            storage_location: Some("s3://lake/a".into()),
            ..Default::default()
        })
        .unwrap();
        assert!(
            check("s3://lake/a/b")
                .unwrap_err()
                .message
                .contains("overlaps table")
        );
        assert!(uc.delete_external_location("lake").is_err(), "in use");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod group_tests {
    use super::*;

    #[test]
    fn privileges_and_ownership_flow_through_nested_groups() {
        let dir = std::env::temp_dir().join(format!("sr-uc-groups-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let uc = UnityCatalog::open(&dir).unwrap();
        uc.create_table(TableInfo {
            name: "t".into(),
            catalog_name: "main".into(),
            schema_name: "default".into(),
            ..Default::default()
        })
        .unwrap();
        let grant = |securable: &str, name: &str, who: &str, privileges: &[&str]| {
            uc.update_permissions(
                securable,
                name,
                &[PermissionsChange {
                    principal: who.into(),
                    add: privileges.iter().map(|p| p.to_string()).collect(),
                    remove: vec![],
                }],
            )
            .unwrap();
        };
        grant("catalog", "main", "analysts", &["USE_CATALOG"]);
        grant("schema", "main.default", "analysts", &["USE_SCHEMA"]);
        grant("table", "main.default.t", "analysts", &["SELECT"]);
        assert!(!uc.has_table_privilege("alice", "main.default.t", "SELECT"));
        // alice ∈ data-team ∈ analysts
        uc.update_group("data-team", &["alice".into()], &[])
            .unwrap();
        uc.update_group("analysts", &["data-team".into()], &[])
            .unwrap();
        assert!(uc.has_table_privilege("alice", "main.default.t", "SELECT"));
        assert!(!uc.has_table_privilege("alice", "main.default.t", "MODIFY"));
        assert!(!uc.has_table_privilege("bob", "main.default.t", "SELECT"));
        // Grants to everyone.
        grant("table", "main.default.t", "account users", &["MODIFY"]);
        assert!(uc.has_table_privilege("alice", "main.default.t", "MODIFY"));
        // Removing the membership removes the access.
        uc.update_group("data-team", &[], &["alice".into()])
            .unwrap();
        assert!(!uc.has_table_privilege("alice", "main.default.t", "SELECT"));
        assert!(
            uc.update_group("account users", &["x".into()], &[])
                .is_err()
        );
        assert!(uc.update_group("g", &["g".into()], &[]).is_err());
        uc.delete_group("data-team").unwrap();
        assert!(uc.delete_group("data-team").is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod user_tests {
    use super::*;

    #[test]
    fn tokens_identify_users_and_rotate() {
        let dir = std::env::temp_dir().join(format!("sr-uc-users-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let uc = UnityCatalog::open(&dir).unwrap();
        let token = uc.issue_token("alice", None).unwrap();
        assert_eq!(uc.user_for_token(&token), Some(("alice".into(), false)));
        assert_eq!(uc.user_for_token("srpat-wrong"), None);
        assert!(
            uc.list_users().iter().all(|u| u.token_sha256.is_empty()),
            "hashes stay private"
        );
        let rotated = uc.issue_token("alice", Some(true)).unwrap();
        assert_eq!(uc.user_for_token(&token), None, "old token revoked");
        assert_eq!(uc.user_for_token(&rotated), Some(("alice".into(), true)));
        uc.update_group("g", &[], &[]).unwrap();
        assert!(
            uc.issue_token("g", None).is_err(),
            "names are users or groups, not both"
        );
        uc.delete_user("alice").unwrap();
        assert_eq!(uc.user_for_token(&rotated), None);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod owner_tests {
    use super::*;

    #[test]
    fn owner_changes_move_ownership_privileges() {
        let dir = std::env::temp_dir().join(format!("sr-uc-owner-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let uc = UnityCatalog::open(&dir).unwrap();
        uc.create_table(TableInfo {
            name: "t".into(),
            catalog_name: "main".into(),
            schema_name: "default".into(),
            ..Default::default()
        })
        .unwrap();
        assert!(!uc.has_table_privilege("bob", "main.default.t", "MODIFY"));
        uc.set_owner("table", "main.default.t", "owners").unwrap();
        uc.update_group("owners", &["bob".into()], &[]).unwrap();
        assert!(
            uc.has_table_privilege("bob", "main.default.t", "MODIFY"),
            "group owns it"
        );
        assert_eq!(uc.get_table("main.default.t").unwrap().owner, "owners");
        assert!(uc.set_owner("table", "main.default.nope", "bob").is_err());
        assert!(uc.set_owner("catalog", "main", " ").is_err());
        uc.set_owner("catalog", "main", "bob").unwrap();
        assert_eq!(uc.get_catalog("main").unwrap().owner, "bob");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod profile_tests {
    use super::*;

    #[test]
    fn profiles_map_to_admin_flag_and_default_groups() {
        let dir = std::env::temp_dir().join(format!("sr-uc-profiles-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let uc = UnityCatalog::open(&dir).unwrap();
        uc.create_table(TableInfo {
            name: "t".into(),
            catalog_name: "main".into(),
            schema_name: "default".into(),
            ..Default::default()
        })
        .unwrap();
        let token = uc.issue_token("ana", None).unwrap();
        assert_eq!(uc.profile("ana"), "custom");
        assert!(!uc.has_table_privilege("ana", "main.default.t", "SELECT"));
        uc.set_profile("ana", "reader").unwrap();
        assert_eq!(uc.profile("ana"), "reader");
        assert!(uc.has_table_privilege("ana", "main.default.t", "SELECT"));
        assert!(!uc.has_table_privilege("ana", "main.default.t", "MODIFY"));
        uc.set_profile("ana", "writer").unwrap();
        assert!(uc.has_table_privilege("ana", "main.default.t", "MODIFY"));
        assert!(
            !uc.list_groups()
                .iter()
                .any(|(g, ms)| g == READERS && ms.contains(&"ana".to_string()))
        );
        uc.set_profile("ana", "admin").unwrap();
        assert_eq!(uc.user_for_token(&token), Some(("ana".into(), true)));
        assert!(uc.set_profile("ana", "root").is_err());
        assert!(uc.set_profile("nobody", "reader").is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
