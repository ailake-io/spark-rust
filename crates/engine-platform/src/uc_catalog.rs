//! Unity Catalog as DataFusion catalogs: `SELECT * FROM main.sales.orders`,
//! `CREATE TABLE main.sales.t AS SELECT ...`, `INSERT INTO`, `DROP TABLE`.
//!
//! The catalog is either in this process ([`UnityCatalog`]) or a Unity
//! Catalog REST endpoint (the cluster master, Unity Catalog OSS or
//! Databricks). With `principal` set, reads need SELECT and writes MODIFY,
//! as Unity Catalog enforces.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::catalog::{CatalogProvider, SchemaProvider, Session, TableProvider};
use datafusion::common::DataFusionError;
use datafusion::datasource::sink::{DataSink, DataSinkExec};
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan};
use datafusion::prelude::SessionContext;
use engine_sql::NativeSession;
use futures_util::StreamExt;

use crate::uc::{ColumnInfo, SchemaInfo, TableInfo, UnityCatalog};

/// Where the metastore lives.
#[derive(Clone)]
pub enum UcBackend {
    Local(UnityCatalog),
    /// Base URL of the server, e.g. `http://master:8080`.
    Remote {
        url: String,
        token: Option<String>,
    },
}

impl fmt::Debug for UcBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local(_) => f.write_str("UcBackend::Local"),
            Self::Remote { url, .. } => write!(f, "UcBackend::Remote({url})"),
        }
    }
}

fn uc_error(e: impl fmt::Display) -> DataFusionError {
    DataFusionError::Plan(e.to_string())
}

impl UcBackend {
    /// `SPARK_RUST_UC_URL` (REST) or `SPARK_RUST_UC_DIR` (in process).
    pub fn from_env() -> Option<Self> {
        if let Ok(url) = std::env::var("SPARK_RUST_UC_URL") {
            return Some(Self::Remote {
                url,
                token: std::env::var("SPARK_RUST_UC_TOKEN").ok(),
            });
        }
        let dir = std::env::var("SPARK_RUST_UC_DIR").ok()?;
        UnityCatalog::open(dir).ok().map(Self::Local)
    }

    fn call<T: serde::de::DeserializeOwned + Send + 'static>(
        &self,
        method: reqwest::Method,
        path: String,
        body: Option<serde_json::Value>,
    ) -> Result<T> {
        let Self::Remote { url, token } = self else {
            unreachable!("only remote backends call HTTP");
        };
        let url = format!("{}/api/2.1/unity-catalog{path}", url.trim_end_matches('/'));
        let token = token.clone();
        blocking(async move {
            let mut request = reqwest::Client::new().request(method, &url);
            if let Some(token) = token {
                request = request.bearer_auth(token);
            }
            if let Some(body) = body {
                request = request.json(&body);
            }
            let response = request.send().await.map_err(uc_error)?;
            let status = response.status();
            let text = response.text().await.map_err(uc_error)?;
            if !status.is_success() {
                let message = serde_json::from_str::<serde_json::Value>(&text)
                    .ok()
                    .and_then(|v| v.get("message").and_then(|m| m.as_str()).map(str::to_owned))
                    .unwrap_or(text);
                return Err(DataFusionError::Plan(format!("Unity Catalog: {message}")));
            }
            serde_json::from_str(&text).map_err(uc_error)
        })
    }

    pub fn schema_names(&self, catalog: &str) -> Result<Vec<String>> {
        match self {
            Self::Local(uc) => Ok(uc
                .list_schemas(catalog)
                .map_err(uc_error)?
                .into_iter()
                .map(|s| s.name)
                .collect()),
            Self::Remote { .. } => {
                let v: serde_json::Value = self.call(
                    reqwest::Method::GET,
                    format!("/schemas?catalog_name={}", enc(&catalog)),
                    None,
                )?;
                Ok(names(&v["schemas"]))
            }
        }
    }

    pub fn catalog_names(&self) -> Result<Vec<String>> {
        match self {
            Self::Local(uc) => Ok(uc.list_catalogs().into_iter().map(|c| c.name).collect()),
            Self::Remote { .. } => {
                let v: serde_json::Value =
                    self.call(reqwest::Method::GET, "/catalogs".into(), None)?;
                Ok(names(&v["catalogs"]))
            }
        }
    }

    pub fn table_names(&self, catalog: &str, schema: &str) -> Result<Vec<String>> {
        match self {
            Self::Local(uc) => Ok(uc
                .list_tables(catalog, schema)
                .map_err(uc_error)?
                .into_iter()
                .map(|t| t.name)
                .collect()),
            Self::Remote { .. } => {
                let v: serde_json::Value = self.call(
                    reqwest::Method::GET,
                    format!(
                        "/tables?catalog_name={}&schema_name={}",
                        enc(&catalog),
                        enc(&schema)
                    ),
                    None,
                )?;
                Ok(names(&v["tables"]))
            }
        }
    }

    pub fn get_table(&self, full_name: &str) -> Result<Option<TableInfo>> {
        match self {
            Self::Local(uc) => Ok(uc.get_table(full_name).ok()),
            Self::Remote { .. } => self
                .call::<TableInfo>(
                    reqwest::Method::GET,
                    format!("/tables/{}", enc(&full_name)),
                    None,
                )
                .map(Some)
                .or_else(|e| {
                    if e.to_string().contains("does not exist") {
                        Ok(None)
                    } else {
                        Err(e)
                    }
                }),
        }
    }

    pub fn create_table(&self, info: TableInfo) -> Result<TableInfo> {
        match self {
            Self::Local(uc) => uc.create_table(info).map_err(uc_error),
            Self::Remote { .. } => self.call(
                reqwest::Method::POST,
                "/tables".into(),
                Some(serde_json::to_value(info).map_err(uc_error)?),
            ),
        }
    }

    pub fn delete_table(&self, full_name: &str) -> Result<()> {
        match self {
            Self::Local(uc) => uc.delete_table(full_name).map(drop).map_err(uc_error),
            Self::Remote { .. } => self
                .call::<serde_json::Value>(
                    reqwest::Method::DELETE,
                    format!("/tables/{}", enc(&full_name)),
                    None,
                )
                .map(drop),
        }
    }

    pub fn create_schema(&self, info: SchemaInfo) -> Result<()> {
        match self {
            Self::Local(uc) => uc.create_schema(info).map(drop).map_err(uc_error),
            Self::Remote { .. } => self
                .call::<serde_json::Value>(
                    reqwest::Method::POST,
                    "/schemas".into(),
                    Some(serde_json::to_value(info).map_err(uc_error)?),
                )
                .map(drop),
        }
    }

    pub fn delete_schema(&self, full_name: &str, force: bool) -> Result<()> {
        match self {
            Self::Local(uc) => uc.delete_schema(full_name, force).map_err(uc_error),
            Self::Remote { .. } => self
                .call::<serde_json::Value>(
                    reqwest::Method::DELETE,
                    format!("/schemas/{}?force={force}", enc(&full_name)),
                    None,
                )
                .map(drop),
        }
    }

    /// `action` "create" (name = catalog) or "drop" (name = schema).
    pub fn schema_allowed(&self, principal: &str, action: &str, name: &str) -> Result<bool> {
        match self {
            Self::Local(uc) => Ok(match action {
                "create" => uc.can_create_schema(principal, name),
                _ => uc.owns_schema(principal, name),
            }),
            Self::Remote { .. } => {
                let v: serde_json::Value = self.call(
                    reqwest::Method::GET,
                    format!(
                        "/effective-permissions/schema?principal={}&name={}&action={action}",
                        enc(&principal),
                        enc(&name)
                    ),
                    None,
                )?;
                Ok(v["allowed"].as_bool() == Some(true))
            }
        }
    }

    pub fn can_create_table(&self, principal: &str, schema: &str) -> Result<bool> {
        match self {
            Self::Local(uc) => Ok(uc.can_create_table(principal, schema)),
            Self::Remote { .. } => {
                let v: serde_json::Value = self.call(
                    reqwest::Method::GET,
                    format!(
                        "/effective-permissions/create-table?principal={}&schema={}",
                        enc(&principal),
                        enc(&schema)
                    ),
                    None,
                )?;
                Ok(v["allowed"].as_bool() == Some(true))
            }
        }
    }

    /// `principal` and the groups it belongs to (transitively).
    pub fn identities(&self, principal: &str) -> Result<Vec<String>> {
        match self {
            Self::Local(uc) => Ok(uc.identities(principal)),
            Self::Remote { .. } => {
                let v: serde_json::Value = self.call(
                    reqwest::Method::GET,
                    format!(
                        "/effective-permissions/identities?principal={}",
                        enc(&principal)
                    ),
                    None,
                )?;
                serde_json::from_value(v["identities"].clone()).map_err(uc_error)
            }
        }
    }

    /// The user a personal access token belongs to, or `None` when it is
    /// not a user's token (remote: asks `GET /users/me` with that token).
    /// Returns (name, admin).
    pub fn user_for_token(&self, token: &str) -> Option<(String, bool)> {
        match self {
            Self::Local(uc) => uc.user_for_token(token),
            Self::Remote { url, .. } => {
                let as_user = Self::Remote {
                    url: url.clone(),
                    token: Some(token.to_owned()),
                };
                let v: serde_json::Value = as_user
                    .call(reqwest::Method::GET, "/users/me".into(), None)
                    .ok()?;
                Some((
                    v["name"].as_str()?.to_owned(),
                    v["admin"].as_bool() == Some(true),
                ))
            }
        }
    }

    pub fn has_table_privilege(
        &self,
        principal: &str,
        table: &str,
        privilege: &str,
    ) -> Result<bool> {
        match self {
            Self::Local(uc) if privilege == "OWNER" => Ok(uc.owns_table(principal, table)),
            Self::Local(uc) => Ok(uc.has_table_privilege(principal, table, privilege)),
            Self::Remote { .. } => {
                let v: serde_json::Value = self.call(
                    reqwest::Method::GET,
                    format!(
                        "/effective-permissions/table/{}?principal={}",
                        enc(&table),
                        enc(&principal)
                    ),
                    None,
                )?;
                Ok(v["privileges"]
                    .as_array()
                    .is_some_and(|ps| ps.iter().any(|p| p.as_str() == Some(privilege))))
            }
        }
    }

    /// Unity Catalog's privilege check for `CREATE TABLE ... LOCATION`.
    pub fn check_create_external_table(
        &self,
        principal: &str,
        schema: &str,
        location: &str,
    ) -> Result<()> {
        match self {
            Self::Local(uc) => uc
                .check_create_external_table(principal, schema, location)
                .map_err(|e| DataFusionError::Plan(format!("[INSUFFICIENT_PERMISSIONS] {}", e.message))),
            Self::Remote { .. } => self
                .call::<serde_json::Value>(
                    reqwest::Method::GET,
                    format!(
                        "/effective-permissions/create-external-table?principal={}&schema={}&location={}",
                        enc(&principal),
                        enc(&schema),
                        enc(&location)
                    ),
                    None,
                )
                .map(drop),
        }
    }

    pub fn record_lineage(&self, sources: Vec<String>, target: String, by: String) {
        match self {
            Self::Local(uc) => uc.record_lineage(sources, target, by),
            Self::Remote { .. } => {
                let _ = self.call::<serde_json::Value>(
                    reqwest::Method::POST,
                    "/lineage".into(),
                    Some(serde_json::json!({"sources": sources, "target": target, "by": by})),
                );
            }
        }
    }
}

fn names(list: &serde_json::Value) -> Vec<String> {
    list.as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(|i| i["name"].as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

/// Run `future` to completion from synchronous code.
fn blocking<T: Send + 'static>(
    future: impl std::future::Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    std::thread::scope(|scope| {
        scope
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?
                    .block_on(future)
            })
            .join()
            .map_err(|_| DataFusionError::Execution("Unity Catalog call panicked".into()))?
    })
}

/// Register every Unity Catalog catalog in `session`.
pub fn register_unity_catalog(
    session: &NativeSession,
    backend: UcBackend,
    principal: Option<String>,
) -> Result<()> {
    for catalog in backend.catalog_names()? {
        session.register_catalog(
            &catalog,
            Arc::new(UcCatalog {
                backend: backend.clone(),
                catalog: catalog.clone(),
                principal: principal.clone(),
            }),
        );
    }
    Ok(())
}

/// `CREATE TABLE [IF NOT EXISTS] cat.schema.t [(cols)] [USING fmt]
/// LOCATION 'path'` on a Unity Catalog: register an EXTERNAL table over
/// existing (or future) data at `path`, local or object storage. Returns
/// `None` when the statement is anything else, so normal SQL handles it.
pub async fn try_create_external_table(session: &NativeSession, sql: &str) -> Option<Result<()>> {
    use datafusion::sql::parser::{DFParser, Statement as DfStatement};
    use datafusion::sql::sqlparser::ast::Statement;

    let head = sql.trim_start().get(..12)?.to_ascii_uppercase();
    if !head.starts_with("CREATE TABLE") {
        return None;
    }
    // `USING fmt` is Spark syntax the SQL parser rejects: take the format
    // from it, then parse the rest.
    let upper = sql.to_ascii_uppercase();
    let (format, sql) = match upper.find(" USING ") {
        Some(at) => {
            let rest = &sql[at + 7..];
            let word_len = rest.find(char::is_whitespace).unwrap_or(rest.len());
            (
                rest[..word_len].to_ascii_uppercase(),
                format!("{}{}", &sql[..at], &rest[word_len..]),
            )
        }
        None => ("DELTA".to_string(), sql.to_string()),
    };
    let parsed = DFParser::parse_sql(&sql);
    let mut statements = parsed.ok()?;
    if statements.len() != 1 {
        return None;
    }
    let DfStatement::Statement(statement) = statements.pop_front()? else {
        return None;
    };
    let Statement::CreateTable(create) = *statement else {
        return None;
    };
    let location = create.hive_formats.as_ref()?.location.clone()?;
    if create.query.is_some() {
        return None;
    }
    let parts: Vec<String> = create
        .name
        .0
        .iter()
        .map(|p| p.to_string().trim_matches('`').to_string())
        .collect();
    let [catalog, schema, table] = parts.as_slice() else {
        return None;
    };
    let provider = session.catalog(catalog)?;
    let uc = provider.as_ref().downcast_ref::<UcCatalog>()?;
    // Grant-enforced sessions follow Unity Catalog: CREATE_TABLE on the
    // schema and CREATE_EXTERNAL_TABLE on an external location holding the
    // path. Overlap with other tables is refused for everyone (create_table).
    if let Some(principal) = &uc.principal {
        if let Err(error) = uc.backend.check_create_external_table(
            principal,
            &format!("{catalog}.{schema}"),
            &location,
        ) {
            return Some(Err(error));
        }
    }
    Some(
        create_external(
            session,
            uc,
            catalog,
            schema,
            table,
            &location,
            &format,
            &create.columns,
            create.if_not_exists,
        )
        .await,
    )
}

#[allow(clippy::too_many_arguments)]
async fn create_external(
    session: &NativeSession,
    uc: &UcCatalog,
    catalog: &str,
    schema: &str,
    table: &str,
    location: &str,
    format: &str,
    declared: &[datafusion::sql::sqlparser::ast::ColumnDef],
    if_not_exists: bool,
) -> Result<()> {
    let canonical =
        crate::uc::canonical_location(location).map_err(|e| DataFusionError::Plan(e.message))?;
    let location = canonical.as_str();
    let full_name = format!("{catalog}.{schema}.{table}");
    if uc.backend.get_table(&full_name)?.is_some() {
        return if if_not_exists {
            Ok(())
        } else {
            Err(DataFusionError::Plan(format!(
                "[TABLE_OR_VIEW_ALREADY_EXISTS] {full_name}"
            )))
        };
    }
    let columns = if declared.is_empty() {
        // Columns of the data already at the location.
        let query = if format == "DELTA" {
            session.read_delta(location).await?
        } else {
            session
                .sql(&format!(
                    "SELECT * FROM {}.`{}`",
                    format.to_ascii_lowercase(),
                    location.replace('`', "``")
                ))
                .await?
        };
        columns(&query.arrow_schema())
    } else {
        declared
            .iter()
            .map(|column| ColumnInfo {
                name: column.name.value.clone(),
                type_text: column.data_type.to_string().to_ascii_lowercase(),
                ..Default::default()
            })
            .collect()
    };
    uc.backend.create_table(TableInfo {
        name: table.to_string(),
        catalog_name: catalog.to_string(),
        schema_name: schema.to_string(),
        table_type: "EXTERNAL".into(),
        data_source_format: format.to_string(),
        storage_location: Some(location.to_string()),
        columns,
        ..Default::default()
    })?;
    Ok(())
}

#[derive(Debug)]
struct UcCatalog {
    backend: UcBackend,
    catalog: String,
    principal: Option<String>,
}

impl CatalogProvider for UcCatalog {
    fn register_schema(
        &self,
        name: &str,
        _schema: Arc<dyn SchemaProvider>,
    ) -> Result<Option<Arc<dyn SchemaProvider>>> {
        let mut owner = String::new();
        if let Some(principal) = &self.principal {
            if !self
                .backend
                .schema_allowed(principal, "create", &self.catalog)?
            {
                return Err(DataFusionError::Plan(format!(
                    "[INSUFFICIENT_PERMISSIONS] User '{principal}' does not have CREATE_SCHEMA on Catalog '{}'.",
                    self.catalog
                )));
            }
            owner = principal.clone();
        }
        self.backend.create_schema(SchemaInfo {
            name: name.to_owned(),
            catalog_name: self.catalog.clone(),
            owner,
            ..Default::default()
        })?;
        Ok(None)
    }

    fn deregister_schema(
        &self,
        name: &str,
        cascade: bool,
    ) -> Result<Option<Arc<dyn SchemaProvider>>> {
        let full_name = format!("{}.{name}", self.catalog);
        if let Some(principal) = &self.principal {
            if !self.backend.schema_allowed(principal, "drop", &full_name)? {
                return Err(DataFusionError::Plan(format!(
                    "[INSUFFICIENT_PERMISSIONS] User '{principal}' does not own Schema '{full_name}'."
                )));
            }
        }
        let schema = self.schema(name);
        self.backend.delete_schema(&full_name, cascade)?;
        Ok(schema)
    }

    fn schema_names(&self) -> Vec<String> {
        self.backend.schema_names(&self.catalog).unwrap_or_default()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.schema_names()
            .iter()
            .any(|s| s.eq_ignore_ascii_case(name))
            .then(|| {
                Arc::new(UcSchema {
                    backend: self.backend.clone(),
                    catalog: self.catalog.clone(),
                    schema: name.to_owned(),
                    principal: self.principal.clone(),
                }) as Arc<dyn SchemaProvider>
            })
    }
}

#[derive(Debug)]
struct UcSchema {
    backend: UcBackend,
    catalog: String,
    schema: String,
    principal: Option<String>,
}

impl UcSchema {
    fn full_name(&self, table: &str) -> String {
        format!("{}.{}.{table}", self.catalog, self.schema)
    }

    fn require(&self, table: &str, privilege: &str) -> Result<()> {
        let Some(principal) = &self.principal else {
            return Ok(());
        };
        if self
            .backend
            .has_table_privilege(principal, table, privilege)?
        {
            return Ok(());
        }
        Err(DataFusionError::Plan(format!(
            "[INSUFFICIENT_PERMISSIONS] User '{principal}' does not have {privilege} on Table '{table}'."
        )))
    }
}

#[async_trait]
impl SchemaProvider for UcSchema {
    fn table_names(&self) -> Vec<String> {
        self.backend
            .table_names(&self.catalog, &self.schema)
            .unwrap_or_default()
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        let full_name = self.full_name(name);
        let backend = self.backend.clone();
        let lookup = full_name.clone();
        let info = tokio::task::spawn_blocking(move || backend.get_table(&lookup))
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))??;
        let Some(info) = info else {
            return Ok(None);
        };
        self.require(&full_name, "SELECT")?;
        let inner = open_table(&info).await?;
        Ok(Some(Arc::new(UcTable {
            info,
            inner,
            backend: self.backend.clone(),
            principal: self.principal.clone(),
        })))
    }

    fn table_exist(&self, name: &str) -> bool {
        self.backend
            .get_table(&self.full_name(name))
            .ok()
            .flatten()
            .is_some()
    }

    /// `CREATE TABLE catalog.schema.t AS SELECT`: write the rows as a
    /// managed Delta table and record it in the catalog.
    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        if let Some(principal) = &self.principal {
            let schema = format!("{}.{}", self.catalog, self.schema);
            if !self.backend.can_create_table(principal, &schema)? {
                return Err(DataFusionError::Plan(format!(
                    "[INSUFFICIENT_PERMISSIONS] User '{principal}' does not have USE_CATALOG, USE_SCHEMA and CREATE_TABLE on Schema '{schema}'."
                )));
            }
        }
        let schema = table.schema();
        let info = self.backend.create_table(TableInfo {
            name: name.clone(),
            catalog_name: self.catalog.clone(),
            schema_name: self.schema.clone(),
            columns: columns(&schema),
            ..Default::default()
        })?;
        let location = info
            .storage_location
            .clone()
            .ok_or_else(|| DataFusionError::Plan("managed table has no location".into()))?;
        let result = blocking(async move {
            let batches = SessionContext::new().read_table(table)?.collect().await?;
            NativeSession::new()
                .write_delta_batches(&location, &with_schema(schema, batches), &[], &[], true)
                .await
        });
        if let Err(error) = result {
            let _ = self.backend.delete_table(&info.full_name);
            return Err(error);
        }
        Ok(None)
    }

    fn deregister_table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        let full_name = self.full_name(name);
        if self.backend.get_table(&full_name)?.is_none() {
            return Ok(None);
        }
        // Dropping a table is for its owners (of the table, schema or
        // catalog), as in Unity Catalog.
        self.require(&full_name, "OWNER")?;
        self.backend.delete_table(&full_name)?;
        Ok(None)
    }
}

/// Spark DDL type text for an Arrow type.
fn spark_type(data_type: &DataType) -> String {
    engine_sql::spark_type_text(data_type).unwrap_or_else(|_| data_type.to_string())
}

fn columns(schema: &Schema) -> Vec<ColumnInfo> {
    schema
        .fields()
        .iter()
        .map(|field| ColumnInfo {
            name: field.name().clone(),
            type_text: spark_type(field.data_type()),
            nullable: field.is_nullable(),
            ..Default::default()
        })
        .collect()
}

fn with_schema(schema: SchemaRef, batches: Vec<RecordBatch>) -> Vec<RecordBatch> {
    if batches.is_empty() {
        vec![RecordBatch::new_empty(schema)]
    } else {
        batches
    }
}

/// Table provider for the table's format and location.
async fn open_table(info: &TableInfo) -> Result<Arc<dyn TableProvider>> {
    let session = NativeSession::new();
    if info.table_type == "VIEW" {
        let sql = info.view_definition.as_deref().ok_or_else(|| {
            DataFusionError::Plan(format!("view {} has no definition", info.full_name))
        })?;
        return Ok(session.sql(sql).await?.into_view());
    }
    let location = info.storage_location.as_deref().ok_or_else(|| {
        DataFusionError::Plan(format!("table {} has no location", info.full_name))
    })?;
    let query = match info.data_source_format.as_str() {
        "DELTA" => {
            if !session.is_delta_table(location).await? {
                // Created but never written: empty table with the catalog schema.
                return empty_table(&session, info).await;
            }
            session.read_delta(location).await?
        }
        "PARQUET" => session.read_parquet(location).await?,
        "CSV" | "JSON" | "AVRO" | "ORC" | "TEXT" => {
            let format = info.data_source_format.to_ascii_lowercase();
            session
                .sql(&format!("SELECT * FROM {format}.`{location}`"))
                .await?
        }
        other => {
            return Err(DataFusionError::NotImplemented(format!(
                "Unity Catalog table format {other}"
            )));
        }
    };
    Ok(query.into_view())
}

async fn empty_table(session: &NativeSession, info: &TableInfo) -> Result<Arc<dyn TableProvider>> {
    let columns = info
        .columns
        .iter()
        .map(|c| {
            format!(
                "CAST(NULL AS {}) AS `{}`",
                c.type_text,
                c.name.replace('`', "``")
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    Ok(session
        .sql(&format!("SELECT {columns} WHERE false"))
        .await?
        .into_view())
}

/// Replace `current_user()` with the principal and
/// `is_account_group_member('g')` / `is_member('g')` with TRUE or FALSE.
// ponytail: textual rewrite of administrator-written policy SQL; a call
// spelled inside a string literal would be rewritten too.
fn bind_identity(sql: &str, principal: &str, identities: &[String]) -> String {
    let quoted = format!("'{}'", principal.replace('\'', "''"));
    let mut out = String::new();
    let mut rest = sql;
    loop {
        let lower = rest.to_ascii_lowercase();
        let next = ["current_user", "is_account_group_member", "is_member"]
            .iter()
            .filter_map(|f| lower.find(f).map(|i| (i, *f)))
            .min_by_key(|(i, f)| (*i, std::cmp::Reverse(f.len())));
        let Some((at, function)) = next else {
            out.push_str(rest);
            return out;
        };
        out.push_str(&rest[..at]);
        let after = rest[at + function.len()..].trim_start();
        let Some(args) = after.strip_prefix('(') else {
            out.push_str(&rest[at..at + function.len()]);
            rest = &rest[at + function.len()..];
            continue;
        };
        let Some(close) = args.find(')') else {
            out.push_str(&rest[at..]);
            return out;
        };
        let arg = args[..close].trim();
        if function == "current_user" {
            out.push_str(&quoted);
        } else {
            let group = arg.trim_matches(|c| c == '\'' || c == '"');
            out.push_str(if identities.iter().any(|g| g == group) {
                "TRUE"
            } else {
                "FALSE"
            });
        }
        rest = &args[close + 1..];
    }
}

/// A Unity Catalog table: reads through `inner`, appends/overwrites Delta.
struct UcTable {
    info: TableInfo,
    inner: Arc<dyn TableProvider>,
    backend: UcBackend,
    principal: Option<String>,
}

impl fmt::Debug for UcTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "UcTable({})", self.info.full_name)
    }
}

#[async_trait]
impl TableProvider for UcTable {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn table_type(&self) -> TableType {
        if self.info.table_type == "VIEW" {
            TableType::View
        } else {
            TableType::Base
        }
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(principal) = &self.principal else {
            return self.inner.scan(state, projection, filters, limit).await;
        };
        if self.info.row_filter.is_none() && self.info.column_masks.is_empty() {
            return self.inner.scan(state, projection, filters, limit).await;
        }
        // Row filter and column masks: scan → filter → masked projection,
        // planned in this session. Filters are not pushed down (the default
        // `supports_filters_pushdown`), so the query's own predicates see
        // only masked values.
        use datafusion::logical_expr::LogicalPlanBuilder;
        let backend = self.backend.clone();
        let who = principal.clone();
        let identities = tokio::task::spawn_blocking(move || backend.identities(&who))
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))??;
        let schema = self.inner.schema();
        let df_schema = datafusion::common::DFSchema::try_from(schema.as_ref().clone())?;
        // Policies resolve functions in a private session with built-ins
        // only, never in the reader's, where a temporary function could
        // shadow one the policy calls.
        static TRUSTED: std::sync::LazyLock<datafusion::execution::SessionState> =
            std::sync::LazyLock::new(|| SessionContext::new().state());
        let parse = |sql: &str| {
            TRUSTED
                .create_logical_expr(&bind_identity(sql, principal, &identities), &df_schema)
                .map_err(|e| {
                    DataFusionError::Plan(format!("policy of {}: {e}", self.info.full_name))
                })
        };
        let source = datafusion::datasource::provider_as_source(self.inner.clone());
        let mut plan = LogicalPlanBuilder::scan(self.info.full_name.clone(), source, None)?;
        if let Some(filter) = &self.info.row_filter {
            plan = plan.filter(parse(filter)?)?;
        }
        let indices: Vec<usize> = match projection {
            Some(p) => p.to_vec(),
            None => (0..schema.fields().len()).collect(),
        };
        let mut columns = Vec::new();
        for i in indices {
            let field = schema.field(i);
            let mask = self
                .info
                .column_masks
                .iter()
                .find(|(c, _)| c.eq_ignore_ascii_case(field.name()));
            columns.push(match mask {
                Some((_, sql)) => {
                    datafusion::logical_expr::cast(parse(sql)?, field.data_type().clone())
                        .alias(field.name())
                }
                None => datafusion::logical_expr::col(datafusion::common::Column::from_name(
                    field.name(),
                )),
            });
        }
        plan = plan.project(columns)?;
        if let Some(limit) = limit {
            plan = plan.limit(0, Some(limit))?;
        }
        state.create_physical_plan(&plan.build()?).await
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if self.info.table_type != "MANAGED" && self.info.data_source_format != "DELTA" {
            return Err(DataFusionError::NotImplemented(format!(
                "INSERT into {} table {}",
                self.info.data_source_format, self.info.full_name
            )));
        }
        if let Some(principal) = &self.principal {
            if !self
                .backend
                .has_table_privilege(principal, &self.info.full_name, "MODIFY")?
            {
                return Err(DataFusionError::Plan(format!(
                    "[INSUFFICIENT_PERMISSIONS] User '{principal}' does not have MODIFY on Table '{}'.",
                    self.info.full_name
                )));
            }
        }
        let sink = DeltaSink {
            location: self.info.storage_location.clone().unwrap_or_default(),
            schema: self.schema(),
            overwrite: matches!(insert_op, InsertOp::Overwrite),
        };
        Ok(Arc::new(DataSinkExec::new(input, Arc::new(sink), None)))
    }
}

#[derive(Debug)]
struct DeltaSink {
    location: String,
    schema: SchemaRef,
    overwrite: bool,
}

impl DisplayAs for DeltaSink {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DeltaSink({})", self.location)
    }
}

#[async_trait]
impl DataSink for DeltaSink {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    async fn write_all(
        &self,
        mut data: SendableRecordBatchStream,
        _context: &Arc<TaskContext>,
    ) -> Result<u64> {
        let mut batches = Vec::new();
        while let Some(batch) = data.next().await {
            batches.push(batch?);
        }
        let rows = batches.iter().map(|b| b.num_rows() as u64).sum();
        NativeSession::new()
            .write_delta_batches(
                &self.location,
                &with_schema(Arc::clone(&self.schema), batches),
                &[],
                &[],
                self.overwrite,
            )
            .await?;
        Ok(rows)
    }
}

/// Percent-encode one URL path segment or query value.
fn enc(value: &str) -> String {
    value
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// Analyzer rule of a restricted session (an ordinary user's): plans may
/// only read Unity Catalog tables (or data already in memory), write
/// through `INSERT` into Unity Catalog tables, and call the functions the
/// session was created with. Anything else (path or local tables, COPY,
/// DDL, statements, user-defined functions) is refused.
#[derive(Debug)]
pub struct RestrictedSessionRule {
    /// (name, implementation type) of every built-in function.
    builtins: std::collections::HashSet<(String, std::any::TypeId)>,
}

impl RestrictedSessionRule {
    pub fn new(state: &datafusion::execution::SessionState) -> Self {
        let mut builtins = std::collections::HashSet::new();
        for (name, f) in state.scalar_functions() {
            builtins.insert((name.clone(), impl_type(f.inner().as_ref())));
        }
        for (name, f) in state.aggregate_functions() {
            builtins.insert((name.clone(), impl_type(f.inner().as_ref())));
        }
        for (name, f) in state.window_functions() {
            builtins.insert((name.clone(), impl_type(f.inner().as_ref())));
        }
        Self { builtins }
    }

    fn builtin(&self, name: &str, kind: std::any::TypeId) -> Result<()> {
        // reflect runs arbitrary static Java methods through the JVM bridge.
        if matches!(name, "reflect" | "java_method" | "try_reflect") {
            return Err(denied(format!("function {name} is not available to this user")));
        }
        if self.builtins.contains(&(name.to_string(), kind)) {
            Ok(())
        } else {
            Err(denied(format!(
                "function {name} is not available to this user"
            )))
        }
    }

    fn check(&self, plan: &datafusion::logical_expr::LogicalPlan) -> Result<()> {
        use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
        use datafusion::logical_expr::LogicalPlan;
        use datafusion::logical_expr::expr::WindowFunctionDefinition;
        plan.apply_with_subqueries(|node| {
            match node {
                LogicalPlan::TableScan(scan) => self.check_source(
                    &datafusion::datasource::source_as_provider(&scan.source)?,
                    &scan.table_name.to_string(),
                )?,
                LogicalPlan::Dml(dml) => {
                    let target = datafusion::datasource::source_as_provider(&dml.target)?;
                    if !(target.as_ref() as &dyn std::any::Any).is::<UcTable>() {
                        return Err(denied(format!(
                            "{} is not a Unity Catalog table",
                            dml.table_name
                        )));
                    }
                }
                LogicalPlan::Copy(_) | LogicalPlan::Ddl(_) | LogicalPlan::Statement(_) => {
                    return Err(denied(format!(
                        "{} is not available to this user",
                        node.display()
                    )));
                }
                _ => {}
            }
            node.apply_expressions(|expr| {
                expr.apply(|e| {
                    match e {
                        Expr::ScalarFunction(f) => {
                            self.builtin(f.name(), impl_type(f.func.inner().as_ref()))?
                        }
                        Expr::AggregateFunction(f) => {
                            self.builtin(f.func.name(), impl_type(f.func.inner().as_ref()))?
                        }
                        Expr::WindowFunction(w) => match &w.fun {
                            WindowFunctionDefinition::AggregateUDF(f) => {
                                self.builtin(f.name(), impl_type(f.inner().as_ref()))?
                            }
                            WindowFunctionDefinition::WindowUDF(f) => {
                                self.builtin(f.name(), impl_type(f.inner().as_ref()))?
                            }
                        },
                        _ => {}
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
            })?;
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(())
    }

    fn check_source(&self, provider: &Arc<dyn TableProvider>, name: &str) -> Result<()> {
        let any: &dyn std::any::Any = provider.as_ref();
        if any.is::<UcTable>() || any.is::<datafusion::datasource::MemTable>() {
            return Ok(());
        }
        if let Some(view) = any.downcast_ref::<datafusion::datasource::ViewTable>() {
            return self.check(view.logical_plan());
        }
        log::debug!("restricted session refused {name}: {provider:?}");
        Err(denied(format!("{name} is not a Unity Catalog table")))
    }
}

/// The concrete type behind a function's trait object.
fn impl_type(f: &dyn std::any::Any) -> std::any::TypeId {
    f.type_id()
}

fn denied(message: String) -> DataFusionError {
    DataFusionError::Plan(format!("[INSUFFICIENT_PERMISSIONS] {message}"))
}

impl datafusion::optimizer::AnalyzerRule for RestrictedSessionRule {
    fn analyze(
        &self,
        plan: datafusion::logical_expr::LogicalPlan,
        _config: &datafusion::config::ConfigOptions,
    ) -> Result<datafusion::logical_expr::LogicalPlan> {
        self.check(&plan)?;
        Ok(plan)
    }

    fn name(&self) -> &str {
        "spark_rust_restricted_session"
    }
}
