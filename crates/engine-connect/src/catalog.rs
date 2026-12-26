//! Catálogo de sessão do Spark (`spark.sql.catalogImplementation`).
//!
//! Como no Spark 4.3, o catálogo é compartilhado por todas as sessões do
//! servidor (`SharedState.externalCatalog`). `in-memory` (padrão do Spark)
//! mantém os metadados só no processo; `hive` persiste os metadados em
//! `metastore_db/`, como o metastore Derby embutido do Spark, mas sem JVM.
//! Os dados das tabelas gerenciadas ficam em `spark.sql.warehouse.dir`
//! (`spark-warehouse` no diretório atual por padrão); o banco `default` usa a
//! raiz do warehouse e as tabelas ficam em `<warehouse>/<tabela>`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use serde_json::{Value, json};

use crate::ConnectError;

pub(crate) const DEFAULT_DATABASE: &str = "default";
const METASTORE_FILE: &str = "spark-rust-catalog.json";

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CatalogTable {
    pub database: String,
    pub name: String,
    pub provider: String,
    pub location: PathBuf,
    pub managed: bool,
    /// Schema completo em DDL Spark: colunas de dados e, ao final, as de partição.
    pub schema_ddl: String,
    pub partition_columns: Vec<String>,
    pub options: BTreeMap<String, String>,
    /// Option keys in the order the writer gave them, `path` included
    /// (Spark's storage-properties order depends on it).
    pub option_order: Vec<String>,
    /// `TBLPROPERTIES` (`DataFrameWriterV2.tableProperty`).
    pub properties: BTreeMap<String, String>,
    pub bucket_spec: Option<BucketSpec>,
}

/// `BucketSpec` do Spark (`bucketBy`/`sortBy`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BucketSpec {
    pub num_buckets: usize,
    pub bucket_columns: Vec<String>,
    pub sort_columns: Vec<String>,
}

impl std::fmt::Display for BucketSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} buckets, bucket columns: [{}]",
            self.num_buckets,
            self.bucket_columns.join(", ")
        )?;
        if !self.sort_columns.is_empty() {
            write!(f, ", sort columns: [{}]", self.sort_columns.join(", "))?;
        }
        Ok(())
    }
}

impl CatalogTable {
    /// Options (without `path`) in the order Spark's `Map` iterates them:
    /// insertion order while the writer had at most four options
    /// (`Map1`..`Map4`), else `immutable.HashMap`'s CHAMP trie order.
    pub fn spark_ordered_options(&self) -> Vec<(String, String)> {
        let mut keys = self
            .option_order
            .iter()
            .filter(|key| self.options.contains_key(*key))
            .cloned()
            .collect::<Vec<_>>();
        for key in self.options.keys() {
            if !keys.contains(key) {
                keys.push(key.clone());
            }
        }
        let total = self.option_order.len().max(self.options.len());
        if total > 4 {
            keys = champ_order(keys);
        }
        keys.into_iter()
            .filter(|key| !key.eq_ignore_ascii_case("path"))
            .filter_map(|key| self.options.get(&key).map(|value| (key, value.clone())))
            .collect()
    }

    /// Nome qualificado como o Spark exibe em mensagens: `spark_catalog`.`db`.`t`.
    pub fn quoted_name(&self) -> String {
        format!("`spark_catalog`.`{}`.`{}`", self.database, self.name)
    }

    fn to_json(&self) -> Value {
        json!({
            "database": self.database,
            "name": self.name,
            "provider": self.provider,
            "location": self.location.to_string_lossy(),
            "managed": self.managed,
            "schema": self.schema_ddl,
            "partitionColumns": self.partition_columns,
            "options": self.options,
            "optionOrder": self.option_order,
            "properties": self.properties,
            "bucketSpec": self.bucket_spec.as_ref().map(|spec| json!({
                "numBuckets": spec.num_buckets,
                "bucketColumns": spec.bucket_columns,
                "sortColumns": spec.sort_columns,
            })),
        })
    }

    fn from_json(value: &Value) -> Option<Self> {
        let text = |key: &str| value.get(key)?.as_str().map(str::to_owned);
        Some(Self {
            database: text("database")?,
            name: text("name")?,
            provider: text("provider")?,
            location: PathBuf::from(text("location")?),
            managed: value.get("managed")?.as_bool()?,
            schema_ddl: text("schema")?,
            partition_columns: value
                .get("partitionColumns")?
                .as_array()?
                .iter()
                .map(|column| column.as_str().map(str::to_owned))
                .collect::<Option<_>>()?,
            options: string_map(value.get("options")?)?,
            option_order: value
                .get("optionOrder")
                .and_then(Value::as_array)
                .map(|keys| keys.iter().filter_map(|k| k.as_str().map(str::to_owned)).collect())
                .unwrap_or_default(),
            properties: string_map(value.get("properties")?)?,
            bucket_spec: match value.get("bucketSpec") {
                None | Some(Value::Null) => None,
                Some(spec) => {
                    let columns = |key: &str| -> Option<Vec<String>> {
                        spec.get(key)?
                            .as_array()?
                            .iter()
                            .map(|column| column.as_str().map(str::to_owned))
                            .collect()
                    };
                    Some(BucketSpec {
                        num_buckets: usize::try_from(spec.get("numBuckets")?.as_u64()?).ok()?,
                        bucket_columns: columns("bucketColumns")?,
                        sort_columns: columns("sortColumns")?,
                    })
                }
            },
        })
    }
}

fn string_map(value: &Value) -> Option<BTreeMap<String, String>> {
    value
        .as_object()?
        .iter()
        .map(|(key, value)| Some((key.clone(), value.as_str()?.to_owned())))
        .collect()
}

#[derive(Debug)]
pub(crate) struct SessionCatalog {
    warehouse: PathBuf,
    /// `Some` quando `spark.sql.catalogImplementation=hive`.
    metastore: Option<PathBuf>,
    /// Bancos além de `default` (que usa a raiz do warehouse): nome → (local, comentário).
    databases: BTreeMap<String, (PathBuf, Option<String>)>,
    /// `WITH DBPROPERTIES` / `ALTER DATABASE ... SET DBPROPERTIES`.
    database_properties: BTreeMap<String, BTreeMap<String, String>>,
    tables: BTreeMap<(String, String), CatalogTable>,
    /// `CREATE FUNCTION` (persistent): (database, name) → function.
    functions: BTreeMap<(String, String), CatalogFunction>,
    version: u64,
}

/// A persistent JVM function: its class and `USING JAR|FILE|ARCHIVE` resources.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CatalogFunction {
    pub class_name: String,
    pub resources: Vec<(String, String)>,
}

pub(crate) type SharedCatalog = Arc<Mutex<SessionCatalog>>;

/// Catálogo do processo, configurado por variáveis de ambiente na partida:
/// `SPARK_RUST_CATALOG_IMPLEMENTATION` (`in-memory`/`hive`),
/// `SPARK_RUST_WAREHOUSE_DIR` e `SPARK_RUST_METASTORE_DIR`.
pub(crate) fn shared_catalog() -> SharedCatalog {
    static CATALOG: OnceLock<SharedCatalog> = OnceLock::new();
    CATALOG
        .get_or_init(|| {
            let current = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
            let env_path = |key: &str| {
                std::env::var_os(key)
                    .filter(|value| !value.is_empty())
                    .map(PathBuf::from)
            };
            let warehouse = env_path("SPARK_RUST_WAREHOUSE_DIR")
                .unwrap_or_else(|| current.join("spark-warehouse"));
            let hive = std::env::var("SPARK_RUST_CATALOG_IMPLEMENTATION")
                .is_ok_and(|value| value.eq_ignore_ascii_case("hive"));
            let metastore = hive.then(|| {
                env_path("SPARK_RUST_METASTORE_DIR").unwrap_or_else(|| current.join("metastore_db"))
            });
            // Erros de leitura do metastore não devem derrubar o servidor: começa vazio.
            let catalog = SessionCatalog::open(warehouse, metastore).unwrap_or_else(|error| {
                eprintln!("spark-rust: could not load catalog metastore: {error}");
                SessionCatalog::open(PathBuf::from("spark-warehouse"), None).expect("empty catalog")
            });
            Arc::new(Mutex::new(catalog))
        })
        .clone()
}

impl SessionCatalog {
    pub fn open(warehouse: PathBuf, metastore: Option<PathBuf>) -> Result<Self, ConnectError> {
        let warehouse = absolute(warehouse);
        let metastore = metastore.map(absolute);
        let mut tables = BTreeMap::new();
        let mut databases = BTreeMap::new();
        let mut database_properties = BTreeMap::new();
        let mut functions = BTreeMap::new();
        if let Some(file) = metastore.as_ref().map(|dir| dir.join(METASTORE_FILE)) {
            if file.exists() {
                let text = std::fs::read_to_string(&file).map_err(|error| {
                    ConnectError::UnsupportedPlan(format!(
                        "could not read catalog metastore {}: {error}",
                        file.display()
                    ))
                })?;
                let value: Value = serde_json::from_str(&text).map_err(|error| {
                    ConnectError::UnsupportedPlan(format!(
                        "invalid catalog metastore {}: {error}",
                        file.display()
                    ))
                })?;
                for entry in value
                    .get("tables")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    let table = CatalogTable::from_json(entry).ok_or_else(|| {
                        ConnectError::UnsupportedPlan(format!(
                            "invalid table entry in catalog metastore {}",
                            file.display()
                        ))
                    })?;
                    tables.insert((table.database.clone(), table.name.clone()), table);
                }
                for entry in value
                    .get("databases")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    let name = entry.get("name").and_then(Value::as_str);
                    let location = entry.get("location").and_then(Value::as_str);
                    let (Some(name), Some(location)) = (name, location) else {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "invalid database entry in catalog metastore {}",
                            file.display()
                        )));
                    };
                    let comment = entry
                        .get("comment")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    if let Some(properties) = entry.get("properties").and_then(string_map) {
                        database_properties.insert(name.to_owned(), properties);
                    }
                    databases.insert(name.to_owned(), (PathBuf::from(location), comment));
                }
                for entry in value
                    .get("functions")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    let text = |key: &str| entry.get(key).and_then(Value::as_str).map(str::to_owned);
                    let (Some(database), Some(name), Some(class_name)) =
                        (text("database"), text("name"), text("className"))
                    else {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "invalid function entry in catalog metastore {}",
                            file.display()
                        )));
                    };
                    let resources = entry
                        .get("resources")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter_map(|resource| {
                            Some((
                                resource.get("type")?.as_str()?.to_owned(),
                                resource.get("uri")?.as_str()?.to_owned(),
                            ))
                        })
                        .collect();
                    functions.insert((database, name), CatalogFunction { class_name, resources });
                }
            }
        }
        Ok(Self {
            warehouse,
            metastore,
            databases,
            database_properties,
            tables,
            functions,
            version: 1,
        })
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn tables(&self) -> impl Iterator<Item = &CatalogTable> {
        self.tables.values()
    }

    pub fn get(&self, database: &str, name: &str) -> Option<&CatalogTable> {
        self.tables.get(&(database.to_owned(), name.to_owned()))
    }

    /// Local padrão de uma tabela gerenciada (`SessionCatalog.defaultTablePath`).
    pub fn default_table_path(&self, database: &str, name: &str) -> PathBuf {
        self.database_location(database).join(name)
    }

    /// `default` usa o warehouse; os demais, `<warehouse>/<db>.db` ou `LOCATION`.
    pub fn database_location(&self, database: &str) -> PathBuf {
        match self.databases.get(database) {
            Some((location, _)) => location.clone(),
            None if database == DEFAULT_DATABASE => self.warehouse.clone(),
            None => self.warehouse.join(format!("{database}.db")),
        }
    }

    pub fn database_exists(&self, database: &str) -> bool {
        database == DEFAULT_DATABASE || self.databases.contains_key(database)
    }

    pub fn database_properties(&self, database: &str) -> BTreeMap<String, String> {
        self.database_properties.get(database).cloned().unwrap_or_default()
    }

    /// `ALTER DATABASE ... SET DBPROPERTIES|LOCATION` (only the metadata changes).
    pub fn alter_database(
        &mut self,
        name: &str,
        properties: Vec<(String, String)>,
        location: Option<PathBuf>,
    ) -> Result<(), ConnectError> {
        if !self.database_exists(name) {
            return Err(schema_not_found(name));
        }
        if let Some(location) = location {
            let Some(entry) = self.databases.get_mut(name) else {
                return Err(ConnectError::UnsupportedPlan(
                    "ALTER DATABASE default SET LOCATION is not supported by the native catalog".into(),
                ));
            };
            entry.0 = absolute(location);
        }
        self.database_properties
            .entry(name.to_owned())
            .or_default()
            .extend(properties);
        self.changed()
    }

    pub fn database_description(&self, database: &str) -> Option<String> {
        self.databases
            .get(database)
            .and_then(|(_, comment)| comment.clone())
    }

    /// Bancos em ordem de nome, incluindo `default`.
    pub fn database_names(&self) -> Vec<String> {
        let mut names = self.databases.keys().cloned().collect::<Vec<_>>();
        names.push(DEFAULT_DATABASE.to_owned());
        names.sort();
        names
    }

    pub fn tables_in(&self, database: &str) -> Vec<CatalogTable> {
        self.tables
            .values()
            .filter(|table| table.database == database)
            .cloned()
            .collect()
    }

    /// `CREATE DATABASE`: cria o diretório do banco, como o `InMemoryCatalog`.
    pub fn create_database(
        &mut self,
        name: &str,
        location: Option<PathBuf>,
        comment: Option<String>,
        if_not_exists: bool,
    ) -> Result<(), ConnectError> {
        if self.database_exists(name) {
            if if_not_exists {
                return Ok(());
            }
            return Err(ConnectError::UnsupportedPlan(format!(
                "[SCHEMA_ALREADY_EXISTS] Cannot create schema `{name}` because it already exists.\nChoose a different name, drop the existing schema, or add the IF NOT EXISTS clause to tolerate pre-existing schema. SQLSTATE: 42P06"
            )));
        }
        let location = location
            .map(absolute)
            .unwrap_or_else(|| self.warehouse.join(format!("{name}.db")));
        std::fs::create_dir_all(&location).map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "could not create database directory {}: {error}",
                location.display()
            ))
        })?;
        self.databases.insert(name.to_owned(), (location, comment));
        self.changed()
    }

    /// `DROP DATABASE`: `SessionCatalog.dropDatabase` + `InMemoryCatalog.dropDatabase`.
    pub fn drop_database(
        &mut self,
        name: &str,
        if_exists: bool,
        cascade: bool,
    ) -> Result<(), ConnectError> {
        if name == DEFAULT_DATABASE {
            return Err(ConnectError::UnsupportedPlan(
                "[UNSUPPORTED_FEATURE.DROP_DATABASE] The feature is not supported: Drop the default database `spark_catalog`.`default`.".into(),
            ));
        }
        let Some((location, _)) = self.databases.get(name).cloned() else {
            if if_exists {
                return Ok(());
            }
            return Err(schema_not_found(name));
        };
        let tables = self.tables_in(name);
        let has_functions = self.functions.keys().any(|(db, _)| db == name);
        if (!tables.is_empty() || has_functions) && !cascade {
            return Err(ConnectError::UnsupportedPlan(format!(
                "[SCHEMA_NOT_EMPTY] Cannot drop a schema `{name}` because it contains objects.\nUse DROP SCHEMA ... CASCADE to drop the schema and all its objects. SQLSTATE: 2BP01"
            )));
        }
        for table in tables {
            if table.managed {
                remove_dir_if_exists(&table.location)?;
            }
            self.tables.remove(&(table.database, table.name));
        }
        self.functions.retain(|(db, _), _| db != name);
        remove_dir_if_exists(&location)?;
        self.databases.remove(name);
        self.database_properties.remove(name);
        self.changed()
    }

    pub fn put(&mut self, table: CatalogTable) -> Result<(), ConnectError> {
        self.tables
            .insert((table.database.clone(), table.name.clone()), table);
        self.changed()
    }

    /// Persistent function names are kept lower-case (Spark's are case-insensitive).
    pub fn function(&self, database: &str, name: &str) -> Option<&CatalogFunction> {
        self.functions.get(&(database.to_owned(), name.to_ascii_lowercase()))
    }

    pub fn functions_in(&self, database: &str) -> Vec<String> {
        self.functions
            .keys()
            .filter(|(db, _)| db == database)
            .map(|(_, name)| name.clone())
            .collect()
    }

    pub fn put_function(
        &mut self,
        database: &str,
        name: &str,
        function: CatalogFunction,
    ) -> Result<(), ConnectError> {
        self.functions
            .insert((database.to_owned(), name.to_ascii_lowercase()), function);
        self.changed()
    }

    pub fn remove_function(&mut self, database: &str, name: &str) -> Result<bool, ConnectError> {
        let removed = self
            .functions
            .remove(&(database.to_owned(), name.to_ascii_lowercase()))
            .is_some();
        self.changed()?;
        Ok(removed)
    }

    pub fn remove(&mut self, database: &str, name: &str) -> Result<(), ConnectError> {
        self.tables.remove(&(database.to_owned(), name.to_owned()));
        self.changed()
    }

    /// Invalida as views registradas nas sessões (novos arquivos/partições).
    pub fn touch(&mut self) {
        self.version += 1;
    }

    fn changed(&mut self) -> Result<(), ConnectError> {
        self.version += 1;
        let Some(dir) = &self.metastore else {
            return Ok(());
        };
        std::fs::create_dir_all(dir).map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "could not create catalog metastore {}: {error}",
                dir.display()
            ))
        })?;
        let document = json!({
            "version": 1,
            "databases": self.databases.iter().map(|(name, (location, comment))| json!({
                "name": name,
                "location": location.to_string_lossy(),
                "comment": comment,
                "properties": self.database_properties.get(name),
            })).collect::<Vec<_>>(),
            "tables": self.tables.values().map(CatalogTable::to_json).collect::<Vec<_>>(),
            "functions": self.functions.iter().map(|((database, name), function)| json!({
                "database": database,
                "name": name,
                "className": function.class_name,
                "resources": function.resources.iter().map(|(kind, uri)| json!({
                    "type": kind,
                    "uri": uri,
                })).collect::<Vec<_>>(),
            })).collect::<Vec<_>>(),
        });
        // Grava atomicamente para não corromper o metastore em falhas.
        let file = dir.join(METASTORE_FILE);
        let temporary = dir.join(format!(".{METASTORE_FILE}.{}", uuid::Uuid::new_v4()));
        let text = serde_json::to_string_pretty(&document)
            .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?;
        // Owner-only: table options may hold credentials (a JDBC password).
        let write = |path: &std::path::Path, text: &str| -> std::io::Result<()> {
            use std::io::Write;
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
            options.open(path)?.write_all(text.as_bytes())
        };
        write(&temporary, &text)
            .and_then(|()| std::fs::rename(&temporary, &file))
            .map_err(|error| {
                let _ = std::fs::remove_file(&temporary);
                ConnectError::UnsupportedPlan(format!(
                    "could not write catalog metastore {}: {error}",
                    file.display()
                ))
            })
    }
}

pub(crate) fn schema_not_found(name: &str) -> ConnectError {
    ConnectError::UnsupportedPlan(format!(
        "[SCHEMA_NOT_FOUND] The schema `spark_catalog`.`{name}` cannot be found. Verify the spelling and correctness of the schema and catalog.\nIf you did not qualify the name with a catalog, verify the current_schema() output, or qualify the name with the correct catalog.\nTo tolerate the error on drop use DROP SCHEMA IF EXISTS. SQLSTATE: 42704"
    ))
}

pub(crate) fn remove_dir_if_exists(path: &Path) -> Result<(), ConnectError> {
    match std::fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(ConnectError::UnsupportedPlan(format!(
            "could not delete {}: {error}",
            path.display()
        ))),
    }
}

/// `StringUtils.filterPattern`: alternativas com `|`, `*` como curinga,
/// sem diferenciar caixa; o resultado sai ordenado e sem repetições.
pub(crate) fn filter_pattern(names: &[String], pattern: &str) -> Vec<String> {
    let mut output = std::collections::BTreeSet::new();
    for sub_pattern in pattern.trim().split('|') {
        let Ok(regex) =
            fancy_regex::Regex::new(&format!("(?i)^(?:{})$", sub_pattern.replace('*', ".*")))
        else {
            continue;
        };
        for name in names {
            if regex.is_match(name).unwrap_or(false) {
                output.insert(name.clone());
            }
        }
    }
    output.into_iter().collect()
}

fn absolute(path: PathBuf) -> PathBuf {
    if path.is_absolute() || is_remote(&path) {
        path
    } else {
        std::env::current_dir()
            .map(|current| current.join(&path))
            .unwrap_or(path)
    }
}

/// Resolve `t`, `db.t` ou `spark_catalog.db.t` como o parser do Spark faz com
/// `spark.sql.caseSensitive=false`: identificadores são normalizados em minúsculas.
pub(crate) fn parse_table_identifier(
    name: &str,
    current_database: &str,
) -> Result<(String, String), ConnectError> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut chars = name.trim().chars().peekable();
    let mut quoted = false;
    while let Some(character) = chars.next() {
        match character {
            '`' if quoted && chars.peek() == Some(&'`') => {
                chars.next();
                current.push('`');
            }
            '`' => quoted = !quoted,
            '.' if !quoted => parts.push(std::mem::take(&mut current)),
            character => current.push(character),
        }
    }
    parts.push(current);
    let invalid = || {
        ConnectError::UnsupportedPlan(format!(
            "[PARSE_SYNTAX_ERROR] Syntax error: invalid table identifier {name:?}."
        ))
    };
    if quoted || parts.iter().any(String::is_empty) {
        return Err(invalid());
    }
    let parts = parts
        .into_iter()
        .map(|part| part.to_lowercase())
        .collect::<Vec<_>>();
    match parts.as_slice() {
        [table] => Ok((current_database.to_owned(), table.clone())),
        [database, table] => Ok((database.clone(), table.clone())),
        [catalog, database, table] if catalog == "spark_catalog" => {
            Ok((database.clone(), table.clone()))
        }
        [_, ..] if parts.len() > 3 || parts[0] != "spark_catalog" => {
            Err(ConnectError::UnsupportedPlan(format!(
                "[_LEGACY_ERROR_TEMP_1310] Couldn't find a catalog to handle the identifier {name}."
            )))
        }
        _ => Err(invalid()),
    }
}

/// Valores de partição no estilo Hive (`ExternalCatalogUtils.unescapePathName`).
pub(crate) fn unescape_partition_value(value: &str) -> Option<String> {
    if value == "__HIVE_DEFAULT_PARTITION__" {
        return None;
    }
    let bytes = value.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            if let Some(byte) = std::str::from_utf8(&bytes[index + 1..index + 3])
                .ok()
                .and_then(|hex| u8::from_str_radix(hex, 16).ok())
            {
                output.push(byte);
                index += 3;
                continue;
            }
        }
        output.push(bytes[index]);
        index += 1;
    }
    Some(String::from_utf8_lossy(&output).into_owned())
}

/// Lista os diretórios folha `c1=v1/c2=v2` de uma tabela particionada.
pub(crate) fn partition_leaves(
    root: &Path,
    columns: &[String],
) -> Result<Vec<(PathBuf, Vec<Option<String>>)>, ConnectError> {
    fn visit(
        directory: &Path,
        columns: &[String],
        values: &mut Vec<Option<String>>,
        output: &mut Vec<(PathBuf, Vec<Option<String>>)>,
    ) -> Result<(), ConnectError> {
        let Some(column) = columns.get(values.len()) else {
            output.push((directory.to_path_buf(), values.clone()));
            return Ok(());
        };
        let mut entries = std::fs::read_dir(directory)
            .map_err(|error| {
                ConnectError::UnsupportedPlan(format!(
                    "could not list table directory {}: {error}",
                    directory.display()
                ))
            })?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?;
        entries.sort_by_key(std::fs::DirEntry::file_name);
        for entry in entries {
            let file_name = entry.file_name();
            let Some(name) = file_name.to_str() else {
                continue;
            };
            let Some((key, value)) = name.split_once('=') else {
                continue;
            };
            if !entry.path().is_dir() || !key.eq_ignore_ascii_case(column) {
                continue;
            }
            values.push(unescape_partition_value(value));
            visit(&entry.path(), columns, values, output)?;
            values.pop();
        }
        Ok(())
    }
    let mut output = Vec::new();
    if root.is_dir() {
        visit(root, columns, &mut Vec::new(), &mut output)?;
    }
    Ok(output)
}

/// Indica se o diretório contém arquivos de dados visíveis (ignora `_`/`.`).
/// `s3://`, `gs://`, `abfss://`, ... locations (no local filesystem calls).
pub(crate) fn is_remote(location: &Path) -> bool {
    engine_sql::is_object_store_path(&location.to_string_lossy())
}

pub(crate) fn has_data_files(directory: &Path) -> bool {
    // A table's location may be one data file (`LOCATION '/d/t.csv'`).
    if directory.is_file() {
        return true;
    }
    std::fs::read_dir(directory).is_ok_and(|entries| {
        entries.flatten().any(|entry| {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            !name.starts_with('_') && !name.starts_with('.') && entry.path().is_file()
        })
    })
}

/// Comandos SQL de catálogo tratados pelo motor Rust (os demais vão ao DataFusion).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CatalogStatement {
    CreateDatabase {
        name: String,
        if_not_exists: bool,
        comment: Option<String>,
        location: Option<String>,
        properties: Vec<(String, String)>,
    },
    /// `ALTER DATABASE name SET DBPROPERTIES (...)` / `SET LOCATION 'path'`.
    AlterDatabase {
        name: String,
        properties: Vec<(String, String)>,
        location: Option<String>,
    },
    /// `DESCRIBE DATABASE [EXTENDED] name`.
    DescribeDatabase {
        name: String,
        extended: bool,
    },
    DropDatabase {
        name: String,
        if_exists: bool,
        cascade: bool,
    },
    DropTable {
        name: Vec<String>,
        if_exists: bool,
    },
    ShowDatabases {
        pattern: Option<String>,
    },
    /// SHOW SCHEMAS / SHOW TABLES over another catalog (e.g. Unity Catalog):
    /// `schema` None lists the catalog's schemas.
    ShowInCatalog {
        catalog: String,
        schema: Option<String>,
        pattern: Option<String>,
    },
    ShowTables {
        database: Option<String>,
        pattern: Option<String>,
    },
    Use {
        name: String,
    },
    /// `DESCRIBE [TABLE] [EXTENDED|FORMATTED] name`, sem coluna/partição.
    DescribeTable {
        name: Vec<String>,
        extended: bool,
        /// `DESCRIBE t col`: one column's details.
        column: Option<String>,
    },
    /// `SHOW VIEWS [IN db] [LIKE pattern]`.
    ShowViews {
        pattern: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Word(String),
    Quoted(String),
    Text(String),
    Symbol(char),
}

fn tokenize(sql: &str) -> Option<Vec<Token>> {
    let mut tokens = Vec::new();
    let mut chars = sql.chars().peekable();
    while let Some(&character) = chars.peek() {
        if character.is_whitespace() {
            chars.next();
        } else if character == '`' {
            chars.next();
            let mut value = String::new();
            loop {
                match chars.next()? {
                    '`' if chars.peek() == Some(&'`') => {
                        chars.next();
                        value.push('`');
                    }
                    '`' => break,
                    other => value.push(other),
                }
            }
            tokens.push(Token::Quoted(value));
        } else if character == '\'' || character == '"' {
            chars.next();
            let mut value = String::new();
            loop {
                match chars.next()? {
                    '\\' => value.push(chars.next()?),
                    other if other == character => break,
                    other => value.push(other),
                }
            }
            tokens.push(Token::Text(value));
        } else if character.is_alphanumeric() || character == '_' {
            let mut value = String::new();
            while let Some(&next) = chars.peek() {
                if !(next.is_alphanumeric() || next == '_') {
                    break;
                }
                value.push(next);
                chars.next();
            }
            tokens.push(Token::Word(value));
        } else {
            tokens.push(Token::Symbol(character));
            chars.next();
        }
    }
    while tokens.last() == Some(&Token::Symbol(';')) {
        tokens.pop();
    }
    Some(tokens)
}

struct Parser {
    tokens: Vec<Token>,
    position: usize,
}

impl Parser {
    fn keyword(&mut self, keyword: &str) -> bool {
        match self.tokens.get(self.position) {
            Some(Token::Word(word)) if word.eq_ignore_ascii_case(keyword) => {
                self.position += 1;
                true
            }
            _ => false,
        }
    }

    fn keywords(&mut self, keywords: &[&str]) -> bool {
        let start = self.position;
        if keywords.iter().all(|keyword| self.keyword(keyword)) {
            return true;
        }
        self.position = start;
        false
    }

    fn any_keyword(&mut self, keywords: &[&str]) -> bool {
        keywords.iter().any(|keyword| self.keyword(keyword))
    }

    fn identifier(&mut self) -> Option<Vec<String>> {
        let mut parts = Vec::new();
        loop {
            match self.tokens.get(self.position)? {
                Token::Word(word) => parts.push(word.to_lowercase()),
                Token::Quoted(word) => parts.push(word.to_lowercase()),
                _ => return None,
            }
            self.position += 1;
            if self.tokens.get(self.position) != Some(&Token::Symbol('.')) {
                return Some(parts);
            }
            self.position += 1;
        }
    }

    fn text(&mut self) -> Option<String> {
        match self.tokens.get(self.position)? {
            Token::Text(value) => {
                self.position += 1;
                Some(value.clone())
            }
            _ => None,
        }
    }

    /// `(key = 'value', ...)`: keys quoted or dotted words, values literals.
    fn properties(&mut self) -> Option<Vec<(String, String)>> {
        if self.tokens.get(self.position) != Some(&Token::Symbol('(')) {
            return None;
        }
        self.position += 1;
        let mut output = Vec::new();
        loop {
            let mut key = match self.tokens.get(self.position)? {
                Token::Text(key) | Token::Quoted(key) | Token::Word(key) => key.clone(),
                Token::Symbol(_) => return None,
            };
            self.position += 1;
            while self.tokens.get(self.position) == Some(&Token::Symbol('.')) {
                let Some(Token::Word(part)) = self.tokens.get(self.position + 1) else {
                    return None;
                };
                key = format!("{key}.{part}");
                self.position += 2;
            }
            if self.tokens.get(self.position) == Some(&Token::Symbol('=')) {
                self.position += 1;
            }
            let value = match self.tokens.get(self.position)? {
                Token::Text(value) | Token::Word(value) => value.clone(),
                _ => return None,
            };
            self.position += 1;
            output.push((key, value));
            match self.tokens.get(self.position)? {
                Token::Symbol(',') => self.position += 1,
                Token::Symbol(')') => {
                    self.position += 1;
                    return Some(output);
                }
                _ => return None,
            }
        }
    }

    fn done(&self) -> bool {
        self.position == self.tokens.len()
    }
}

/// Nome de banco aceito pelo catálogo de sessão: `db` ou `spark_catalog.db`.
fn other_catalog(parts: &Option<Vec<String>>) -> bool {
    matches!(parts.as_deref(), Some([catalog, _]) if catalog != "spark_catalog")
}

fn database_name(parts: Vec<String>) -> Option<String> {
    match parts.as_slice() {
        [name] => Some(name.clone()),
        [catalog, name] if catalog == "spark_catalog" => Some(name.clone()),
        _ => None,
    }
}

/// Reconhece comandos de catálogo; `None` quando o SQL deve seguir ao DataFusion.
pub(crate) fn parse_catalog_statement(sql: &str) -> Option<Result<CatalogStatement, ConnectError>> {
    let tokens = tokenize(sql)?;
    let mut parser = Parser {
        tokens,
        position: 0,
    };
    const NAMESPACE: &[&str] = &["DATABASE", "SCHEMA", "NAMESPACE"];
    const NAMESPACES: &[&str] = &["DATABASES", "SCHEMAS", "NAMESPACES"];
    let statement = if parser.keyword("CREATE") && parser.any_keyword(NAMESPACE) {
        let if_not_exists = parser.keywords(&["IF", "NOT", "EXISTS"]);
        let parts = parser.identifier();
        // A schema of another catalog (e.g. Unity Catalog) is created by
        // that catalog through the SQL engine.
        if other_catalog(&parts) {
            return None;
        }
        let name = parts.and_then(database_name);
        let mut comment = None;
        let mut location = None;
        let mut properties = Vec::new();
        loop {
            if parser.keyword("WITH") {
                if !parser.any_keyword(&["DBPROPERTIES", "PROPERTIES"]) {
                    return Some(Err(syntax_error(sql)));
                }
                match parser.properties() {
                    Some(pairs) => properties.extend(pairs),
                    None => return Some(Err(syntax_error(sql))),
                }
            } else if parser.keyword("COMMENT") {
                comment = parser.text();
                if comment.is_none() {
                    return Some(Err(syntax_error(sql)));
                }
            } else if parser.keyword("LOCATION") {
                location = parser.text();
                if location.is_none() {
                    return Some(Err(syntax_error(sql)));
                }
            } else {
                break;
            }
        }
        name.map(|name| CatalogStatement::CreateDatabase {
            name,
            if_not_exists,
            comment,
            location,
            properties,
        })
    } else if {
        parser.position = 0;
        parser.keyword("ALTER") && parser.any_keyword(NAMESPACE)
    } {
        let parts = parser.identifier();
        if other_catalog(&parts) {
            return None;
        }
        let name = parts.and_then(database_name);
        if !parser.keyword("SET") {
            return Some(Err(syntax_error(sql)));
        }
        let (properties, location) = if parser.any_keyword(&["DBPROPERTIES", "PROPERTIES"]) {
            match parser.properties() {
                Some(pairs) => (pairs, None),
                None => return Some(Err(syntax_error(sql))),
            }
        } else if parser.keyword("LOCATION") {
            match parser.text() {
                Some(path) => (Vec::new(), Some(path)),
                None => return Some(Err(syntax_error(sql))),
            }
        } else {
            return Some(Err(syntax_error(sql)));
        };
        name.map(|name| CatalogStatement::AlterDatabase {
            name,
            properties,
            location,
        })
    } else if {
        parser.position = 0;
        parser.any_keyword(&["DESCRIBE", "DESC"]) && parser.any_keyword(NAMESPACE)
    } {
        let extended = parser.keyword("EXTENDED");
        let parts = parser.identifier();
        if other_catalog(&parts) {
            return None;
        }
        parts
            .and_then(database_name)
            .map(|name| CatalogStatement::DescribeDatabase { name, extended })
    } else if {
        parser.position = 0;
        parser.keyword("DROP") && parser.any_keyword(NAMESPACE)
    } {
        let if_exists = parser.keywords(&["IF", "EXISTS"]);
        let parts = parser.identifier();
        if other_catalog(&parts) {
            return None;
        }
        let name = parts.and_then(database_name);
        let cascade = parser.keyword("CASCADE");
        if !cascade {
            parser.keyword("RESTRICT");
        }
        name.map(|name| CatalogStatement::DropDatabase {
            name,
            if_exists,
            cascade,
        })
    } else if {
        parser.position = 0;
        parser.keywords(&["DROP", "TABLE"])
    } {
        let if_exists = parser.keywords(&["IF", "EXISTS"]);
        let name = parser.identifier();
        parser.keyword("PURGE");
        name.map(|name| CatalogStatement::DropTable { name, if_exists })
    } else if {
        parser.position = 0;
        parser.keyword("SHOW") && parser.any_keyword(NAMESPACES)
    } {
        if parser.any_keyword(&["FROM", "IN"]) {
            match parser.identifier().as_deref() {
                Some([catalog]) if catalog != "spark_catalog" => {
                    parser.keyword("LIKE");
                    return Some(Ok(CatalogStatement::ShowInCatalog {
                        catalog: catalog.clone(),
                        schema: None,
                        pattern: parser.text(),
                    }));
                }
                Some([_]) => {}
                _ => return Some(Err(syntax_error(sql))),
            }
        }
        parser.keyword("LIKE");
        let pattern = parser.text();
        Some(CatalogStatement::ShowDatabases { pattern })
    } else if {
        parser.position = 0;
        parser.keywords(&["SHOW", "TABLES"])
    } {
        let database = if parser.any_keyword(&["FROM", "IN"]) {
            let parts = parser.identifier();
            if let Some([catalog, schema]) = parts
                .as_deref()
                .filter(|p| p.len() == 2 && p[0] != "spark_catalog")
            {
                let (catalog, schema) = (catalog.clone(), schema.clone());
                parser.keyword("LIKE");
                return Some(Ok(CatalogStatement::ShowInCatalog {
                    catalog,
                    schema: Some(schema),
                    pattern: parser.text(),
                }));
            }
            match parts.and_then(database_name) {
                Some(name) => Some(name),
                None => return Some(Err(syntax_error(sql))),
            }
        } else {
            None
        };
        parser.keyword("LIKE");
        let pattern = parser.text();
        Some(CatalogStatement::ShowTables { database, pattern })
    } else if {
        parser.position = 0;
        parser.keyword("USE")
    } {
        parser.any_keyword(NAMESPACE);
        parser
            .identifier()
            .and_then(database_name)
            .map(|name| CatalogStatement::Use { name })
    } else if {
        parser.position = 0;
        parser.any_keyword(&["DESCRIBE", "DESC"])
    } {
        parser.keyword("TABLE");
        // `DESCRIBE FUNCTION|DATABASE|QUERY|...` e `DESCRIBE t col` ficam
        // com o caminho SQL genérico.
        let extended = parser.any_keyword(&["EXTENDED", "FORMATTED"]);
        const OTHER: &[&str] = &[
            "FUNCTION",
            "DATABASE",
            "SCHEMA",
            "NAMESPACE",
            "QUERY",
            "CATALOG",
            "PROCEDURE",
        ];
        let start = parser.position;
        if parser.any_keyword(OTHER) {
            return None;
        }
        parser.position = start;
        let name = parser.identifier();
        let column = if parser.done() {
            None
        } else {
            let column = parser.identifier()?.join(".");
            if !parser.done() {
                return None;
            }
            Some(column)
        };
        name.map(|name| CatalogStatement::DescribeTable {
            name,
            extended,
            column,
        })
    } else if {
        parser.position = 0;
        parser.keywords(&["SHOW", "VIEWS"])
    } {
        if parser.any_keyword(&["FROM", "IN"]) {
            parser.identifier();
        }
        parser.keyword("LIKE");
        let pattern = parser.text();
        Some(CatalogStatement::ShowViews { pattern })
    } else {
        return None;
    };
    match statement {
        Some(statement) if parser.done() => Some(Ok(statement)),
        _ => Some(Err(syntax_error(sql))),
    }
}

fn syntax_error(sql: &str) -> ConnectError {
    ConnectError::UnsupportedPlan(format!(
        "[PARSE_SYNTAX_ERROR] Syntax error in catalog statement: {sql:?}."
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifiers_follow_spark_session_catalog_rules() {
        assert_eq!(
            parse_table_identifier("T", "default").unwrap(),
            ("default".into(), "t".into())
        );
        assert_eq!(
            parse_table_identifier("spark_catalog.Db.`a.b`", "default").unwrap(),
            ("db".into(), "a.b".into())
        );
        assert!(parse_table_identifier("other.db.t", "default").is_err());
        assert!(parse_table_identifier("a..b", "default").is_err());
        assert_eq!(unescape_partition_value("a%3Db"), Some("a=b".into()));
        assert_eq!(unescape_partition_value("__HIVE_DEFAULT_PARTITION__"), None);
    }

    #[test]
    fn catalog_statements_are_recognized() {
        use CatalogStatement::*;
        let parse = |sql| parse_catalog_statement(sql).map(|result| result.unwrap());
        assert_eq!(
            parse("create schema if not exists `Sales` COMMENT 'c' LOCATION '/tmp/x';"),
            Some(CreateDatabase {
                name: "sales".into(),
                if_not_exists: true,
                comment: Some("c".into()),
                location: Some("/tmp/x".into()),
                properties: Vec::new(),
            })
        );
        assert_eq!(
            parse("CREATE DATABASE d WITH DBPROPERTIES ('a' = '1', b.c 2) COMMENT 'x'"),
            Some(CreateDatabase {
                name: "d".into(),
                if_not_exists: false,
                comment: Some("x".into()),
                location: None,
                properties: vec![("a".into(), "1".into()), ("b.c".into(), "2".into())],
            })
        );
        assert_eq!(
            parse("ALTER SCHEMA d SET DBPROPERTIES ('k'='v')"),
            Some(AlterDatabase {
                name: "d".into(),
                properties: vec![("k".into(), "v".into())],
                location: None,
            })
        );
        assert_eq!(
            parse("DESC DATABASE EXTENDED d"),
            Some(DescribeDatabase {
                name: "d".into(),
                extended: true
            })
        );
        assert_eq!(
            parse("DROP DATABASE IF EXISTS spark_catalog.s CASCADE"),
            Some(DropDatabase {
                name: "s".into(),
                if_exists: true,
                cascade: true
            })
        );
        assert_eq!(
            parse("drop table s.T purge"),
            Some(DropTable {
                name: vec!["s".into(), "t".into()],
                if_exists: false
            })
        );
        assert_eq!(
            parse("SHOW TABLES IN s LIKE 'a*|b'"),
            Some(ShowTables {
                database: Some("s".into()),
                pattern: Some("a*|b".into())
            })
        );
        assert_eq!(
            parse("show databases 'd*'"),
            Some(ShowDatabases {
                pattern: Some("d*".into())
            })
        );
        assert_eq!(parse("USE NAMESPACE s"), Some(Use { name: "s".into() }));
        assert_eq!(parse("SELECT 1"), None);
        assert_eq!(parse("DROP VIEW v"), None);
        assert!(
            parse_catalog_statement("SHOW TABLES junk junk")
                .unwrap()
                .is_err()
        );
        assert_eq!(
            filter_pattern(&["Ab".into(), "b".into(), "c".into()], " a*|b "),
            ["Ab", "b"]
        );
    }

    #[test]
    fn hive_metastore_round_trips() {
        let dir = std::env::temp_dir().join(format!("spark-rust-catalog-{}", uuid::Uuid::new_v4()));
        let table = CatalogTable {
            database: "default".into(),
            name: "t".into(),
            provider: "parquet".into(),
            location: dir.join("wh/t"),
            managed: true,
            schema_ddl: "a INT".into(),
            partition_columns: vec![],
            options: BTreeMap::from([("k".into(), "v".into())]),
            option_order: Vec::new(),
            properties: BTreeMap::from([("owner".into(), "me".into())]),
            bucket_spec: Some(BucketSpec {
                num_buckets: 4,
                bucket_columns: vec!["a".into()],
                sort_columns: vec![],
            }),
        };
        let mut catalog = SessionCatalog::open(dir.join("wh"), Some(dir.join("ms"))).unwrap();
        catalog.put(table.clone()).unwrap();
        let reopened = SessionCatalog::open(dir.join("wh"), Some(dir.join("ms"))).unwrap();
        assert_eq!(reopened.get("default", "t"), Some(&table));
        let memory = SessionCatalog::open(dir.join("wh"), None).unwrap();
        assert!(memory.get("default", "t").is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// Nomes de partição (`a=1/b=x`) como `SHOW PARTITIONS`: diretórios
/// `coluna=valor` aninhados na ordem das colunas de partição da tabela.
/// ponytail: lê o layout do disco, pois o catálogo não registra partições;
/// trocar por registro no catálogo se `ALTER TABLE ADD PARTITION` chegar.
pub(crate) fn partition_names(table: &CatalogTable) -> Result<Vec<String>, ConnectError> {
    let mut names = Vec::new();
    let mut stack = vec![(table.location.clone(), 0usize, String::new())];
    while let Some((dir, depth, prefix)) = stack.pop() {
        if depth == table.partition_columns.len() {
            names.push(prefix);
            continue;
        }
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "could not list {}: {error}",
                    dir.display()
                )));
            }
        };
        let column = &table.partition_columns[depth];
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            let matches = name
                .split_once('=')
                .is_some_and(|(key, _)| key.eq_ignore_ascii_case(column));
            if matches && entry.path().is_dir() {
                let path = if prefix.is_empty() {
                    name
                } else {
                    format!("{prefix}/{name}")
                };
                stack.push((entry.path(), depth + 1, path));
            }
        }
    }
    names.sort();
    Ok(names)
}

/// Spark's `PARTITIONS_NOT_FOUND` for a spec column that is not a partition column.
pub(crate) fn unknown_partition_column(table: &CatalogTable, column: &str) -> ConnectError {
    ConnectError::UnsupportedPlan(format!(
        "[PARTITIONS_NOT_FOUND] The partition(s) `{column}` cannot be found in table {}.\nVerify the partition specification and table name.\nTo tolerate the error on drop use ALTER TABLE … DROP IF EXISTS PARTITION. SQLSTATE: 428FT",
        table.quoted_name()
    ))
}

/// Partitions matching a (possibly partial) `PARTITION (c = v, ...)` spec:
/// their directories and `c=v/...` names, sorted like `SHOW PARTITIONS`.
pub(crate) fn matching_partitions(
    table: &CatalogTable,
    spec: &[(String, String)],
) -> Result<Vec<(PathBuf, String)>, ConnectError> {
    let mut wanted = Vec::new();
    for (column, value) in spec {
        let Some(index) = table
            .partition_columns
            .iter()
            .position(|part| part.eq_ignore_ascii_case(column))
        else {
            return Err(unknown_partition_column(table, column));
        };
        wanted.push((index, value));
    }
    let mut output = partition_leaves(&table.location, &table.partition_columns)?
        .into_iter()
        .filter(|(_, values)| {
            wanted
                .iter()
                .all(|(index, value)| values[*index].as_deref() == Some(value.as_str()))
        })
        .filter_map(|(path, _)| {
            let name = path
                .strip_prefix(&table.location)
                .ok()?
                .components()
                .map(|part| part.as_os_str().to_string_lossy().into_owned())
                .collect::<Vec<_>>()
                .join("/");
            Some((path, name))
        })
        .collect::<Vec<_>>();
    output.sort_by(|left, right| left.1.cmp(&right.1));
    Ok(output)
}

/// `QuotingUtils.quoteIfNeeded` do Spark.
fn quote_if_needed(part: &str) -> String {
    let plain = !part.is_empty()
        && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !part.chars().all(|c| c.is_ascii_digit());
    if plain {
        part.to_owned()
    } else {
        format!("`{}`", part.replace('`', "``"))
    }
}

/// `escapeSingleQuotedString` do Spark.
fn escape_single_quoted(value: &str) -> String {
    value.replace('\\', "\\\\").replace('\'', "\\'")
}

/// `DataType.sql` após `replaceNonCollatedTypesWithExplicitUTF8Binary`.
/// A nested field's SQL type, with its collation.
fn field_sql_type(
    field: &datafusion::arrow::datatypes::Field,
    simple: &dyn Fn(&datafusion::arrow::datatypes::DataType) -> String,
) -> String {
    match crate::field_collation(field) {
        Some(collation) => format!("STRING COLLATE {collation}"),
        None => spark_sql_type(field.data_type(), simple),
    }
}

fn spark_sql_type(
    data_type: &datafusion::arrow::datatypes::DataType,
    simple: &dyn Fn(&datafusion::arrow::datatypes::DataType) -> String,
) -> String {
    use datafusion::arrow::datatypes::DataType;
    match data_type {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            "STRING COLLATE UTF8_BINARY".into()
        }
        DataType::List(field) | DataType::LargeList(field) => {
            format!("ARRAY<{}>", field_sql_type(field, simple))
        }
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(kv) if kv.len() == 2 => format!(
                "MAP<{}, {}>",
                field_sql_type(&kv[0], simple),
                field_sql_type(&kv[1], simple)
            ),
            other => simple(other),
        },
        DataType::Struct(fields) => {
            let fields = fields
                .iter()
                .map(|field| {
                    format!(
                        "{}: {}{}",
                        quote_if_needed(field.name()),
                        field_sql_type(field, simple),
                        if field.is_nullable() { "" } else { " NOT NULL" }
                    )
                })
                .collect::<Vec<_>>();
            format!("STRUCT<{}>", fields.join(", "))
        }
        other => simple(other),
    }
}

fn concat_by_multi_lines(items: &[String]) -> String {
    format!("(\n  {})\n", items.join(",\n  "))
}

/// `ShowCreateTableCommand.showCreateDataSourceTable` do Spark 4.3.
/// `CREATE TABLE ... CLUSTER BY` columns (Spark's `clusteringColumns`
/// property: a JSON list of name paths).
pub(crate) fn clustering_columns(table: &CatalogTable) -> Option<Vec<String>> {
    let paths: Vec<Vec<String>> = serde_json::from_str(table.properties.get("clusteringColumns")?).ok()?;
    (!paths.is_empty()).then(|| paths.iter().map(|path| path.join(".")).collect())
}

pub(crate) fn show_create_table(
    table: &CatalogTable,
    schema: &datafusion::arrow::datatypes::Schema,
    simple: &dyn Fn(&datafusion::arrow::datatypes::DataType) -> String,
) -> String {
    let quote_pairs = |map: &BTreeMap<String, String>| {
        map.iter()
            .map(|(key, value)| {
                format!(
                    "'{}' = '{}'",
                    escape_single_quoted(key),
                    escape_single_quoted(value)
                )
            })
            .collect::<Vec<_>>()
    };
    if table.provider == "view" {
        return show_create_view(table, schema, &quote_pairs);
    }
    let mut out = format!(
        "CREATE TABLE spark_catalog.{}.{} ",
        quote_if_needed(&table.database),
        quote_if_needed(&table.name)
    );
    let columns = schema
        .fields()
        .iter()
        .map(|field| {
            format!(
                "{} {}{}{}",
                quote_if_needed(field.name()),
                match crate::field_collation(field) {
                    Some(collation) => format!("STRING COLLATE {collation}"),
                    None => spark_sql_type(field.data_type(), simple),
                },
                if field.is_nullable() { "" } else { " NOT NULL" },
                crate::field_comment(field)
                    .map(|comment| format!(" COMMENT '{}'", escape_single_quoted(&comment)))
                    .unwrap_or_default()
            )
        })
        .collect::<Vec<_>>();
    out.push_str(&concat_by_multi_lines(&columns));
    out.push_str(&format!("USING {}\n", table.provider));
    // `path` vira `locationUri` no Spark e não aparece entre as opções.
    let options = table
        .options
        .iter()
        .filter(|(key, _)| !key.eq_ignore_ascii_case("path"))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<BTreeMap<_, _>>();
    // Spark's redaction (spark.redaction.regex, spark.sql.redaction.options.regex):
    // a key or value that names a secret or a url.
    let options = options
        .into_iter()
        .map(|(key, value)| {
            let secret = |text: &str| {
                let lower = text.to_ascii_lowercase();
                ["secret", "password", "token", "accesskey", "access.key", "url"].iter().any(|w| lower.contains(w))
            };
            if secret(&key) || secret(&value) {
                (key, "*********(redacted)".to_owned())
            } else {
                (key, value)
            }
        })
        .collect::<BTreeMap<_, _>>();
    if !options.is_empty() {
        out.push_str("OPTIONS ");
        out.push_str(&concat_by_multi_lines(&quote_pairs(&options)));
    }
    if !table.partition_columns.is_empty() {
        out.push_str(&format!(
            "PARTITIONED BY ({})\n",
            table.partition_columns.join(", ")
        ));
    }
    if let Some(columns) = clustering_columns(table) {
        out.push_str(&format!("PARTITIONED BY (cluster_by({}))\n", columns.join(", ")));
    }
    if let Some(spec) = table
        .bucket_spec
        .as_ref()
        .filter(|spec| !spec.bucket_columns.is_empty())
    {
        out.push_str(&format!(
            "CLUSTERED BY ({})\n",
            spec.bucket_columns.join(", ")
        ));
        if !spec.sort_columns.is_empty() {
            out.push_str(&format!("SORTED BY ({})\n", spec.sort_columns.join(", ")));
        }
        out.push_str(&format!("INTO {} BUCKETS\n", spec.num_buckets));
    }
    if !table.managed {
        out.push_str(&format!(
            "LOCATION '{}'\n",
            escape_single_quoted(&format!("file:{}", table.location.display()))
        ));
    }
    if let Some(comment) = table.properties.get("__spark_rust.comment") {
        out.push_str(&format!("COMMENT '{}'\n", escape_single_quoted(comment)));
    }
    // `__spark_rust.*` entries are internal (comment, column defaults).
    let properties = table
        .properties
        .iter()
        .filter(|(key, _)| !key.starts_with("__spark_rust."))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<BTreeMap<_, _>>();
    if !properties.is_empty() {
        out.push_str("TBLPROPERTIES ");
        out.push_str(&concat_by_multi_lines(&quote_pairs(&properties)));
    }
    out
}

/// `ShowCreateTableCommand.showCreateView`: columns with their comments,
/// COMMENT, TBLPROPERTIES, the schema mode and the original text.
fn show_create_view(
    table: &CatalogTable,
    schema: &datafusion::arrow::datatypes::Schema,
    quote_pairs: &dyn Fn(&BTreeMap<String, String>) -> Vec<String>,
) -> String {
    let mut out = format!(
        "CREATE VIEW {}.{} ",
        quote_if_needed(&table.database),
        quote_if_needed(&table.name)
    );
    let columns = schema
        .fields()
        .iter()
        .map(|field| {
            let comment = crate::field_comment(field)
                .map(|comment| format!(" COMMENT '{}'", escape_single_quoted(&comment)))
                .unwrap_or_default();
            format!("{}{comment}", quote_if_needed(field.name()))
        })
        .collect::<Vec<_>>();
    out.push_str(&concat_by_multi_lines(&columns));
    if let Some(comment) = table.properties.get("__spark_rust.comment") {
        out.push_str(&format!("COMMENT '{}'\n", escape_single_quoted(comment)));
    }
    let properties = table
        .properties
        .iter()
        .filter(|(key, _)| !key.starts_with("__spark_rust."))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<BTreeMap<_, _>>();
    if !properties.is_empty() {
        out.push_str("TBLPROPERTIES ");
        out.push_str(&concat_by_multi_lines(&quote_pairs(&properties)));
    }
    let text = table
        .options
        .get("viewOriginalText")
        .or_else(|| table.options.get("viewText"))
        .map_or("", String::as_str);
    let mode = table
        .properties
        .get(crate::sql_commands::VIEW_SCHEMA_MODE_PROPERTY)
        .map_or("COMPENSATION", String::as_str);
    out.push_str(&format!("WITH SCHEMA {mode}\nAS {text}\n"));
    out
}

/// Java `String.hashCode` (UTF-16 code units).
fn java_string_hash(text: &str) -> i32 {
    text.encode_utf16()
        .fold(0_i32, |hash, unit| hash.wrapping_mul(31).wrapping_add(i32::from(unit)))
}

/// `scala.collection.Hashing.improve`, applied by `immutable.HashMap`.
fn scala_improve(hash: i32) -> i32 {
    let mut h = hash.wrapping_add(!(hash << 9));
    h ^= ((h as u32) >> 14) as i32;
    h = h.wrapping_add(h << 4);
    h ^ ((h as u32) >> 10) as i32
}

/// Iteration order of Scala 2.13's `immutable.HashMap` (CHAMP): at each
/// level, keys alone in their 5-bit hash fragment come first (by fragment),
/// then sub-tries of shared fragments (by fragment), depth first.
pub(crate) fn champ_order(keys: Vec<String>) -> Vec<String> {
    fn order(entries: Vec<(u32, String)>, shift: u32, output: &mut Vec<String>) {
        if shift >= 32 {
            output.extend(entries.into_iter().map(|(_, key)| key));
            return;
        }
        let mut groups = BTreeMap::<u32, Vec<(u32, String)>>::new();
        for entry in entries {
            groups.entry((entry.0 >> shift) & 31).or_default().push(entry);
        }
        let mut nodes = Vec::new();
        for (_, group) in groups {
            if group.len() == 1 {
                output.extend(group.into_iter().map(|(_, key)| key));
            } else {
                nodes.push(group);
            }
        }
        for group in nodes {
            order(group, shift + 5, output);
        }
    }
    let entries = keys
        .into_iter()
        .map(|key| (scala_improve(java_string_hash(&key)) as u32, key))
        .collect();
    let mut output = Vec::new();
    order(entries, 0, &mut output);
    output
}

#[cfg(test)]
mod champ_order_tests {
    /// Orders Spark 4.3.0 printed in DESCRIBE's Storage Properties.
    #[test]
    fn matches_scala_hash_map_iteration() {
        let keys = |list: &[&str]| list.iter().map(|k| k.to_string()).collect::<Vec<_>>();
        assert_eq!(super::champ_order(keys(&["m", "c", "q", "aa", "b"])), keys(&["m", "c", "aa", "q", "b"]));
        assert_eq!(
            super::champ_order(keys(&["opt1", "header", "sep", "z9", "cmpx", "foo", "bar", "x_y"])),
            keys(&["opt1", "x_y", "bar", "header", "cmpx", "foo", "sep", "z9"])
        );
    }
}
