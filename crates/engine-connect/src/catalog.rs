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
    /// `TBLPROPERTIES` (`DataFrameWriterV2.tableProperty`).
    pub properties: BTreeMap<String, String>,
}

impl CatalogTable {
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
            "properties": self.properties,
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
            properties: string_map(value.get("properties")?)?,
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
    tables: BTreeMap<(String, String), CatalogTable>,
    version: u64,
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
            }
        }
        Ok(Self {
            warehouse,
            metastore,
            tables,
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
        if database == DEFAULT_DATABASE {
            self.warehouse.join(name)
        } else {
            self.warehouse.join(format!("{database}.db")).join(name)
        }
    }

    pub fn database_exists(&self, database: &str) -> bool {
        database == DEFAULT_DATABASE
    }

    pub fn put(&mut self, table: CatalogTable) -> Result<(), ConnectError> {
        self.tables
            .insert((table.database.clone(), table.name.clone()), table);
        self.changed()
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
            "tables": self.tables.values().map(CatalogTable::to_json).collect::<Vec<_>>(),
        });
        // Grava atomicamente para não corromper o metastore em falhas.
        let file = dir.join(METASTORE_FILE);
        let temporary = dir.join(format!(".{METASTORE_FILE}.{}", uuid::Uuid::new_v4()));
        let text = serde_json::to_string_pretty(&document)
            .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?;
        std::fs::write(&temporary, text)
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

fn absolute(path: PathBuf) -> PathBuf {
    if path.is_absolute() {
        path
    } else {
        std::env::current_dir()
            .map(|current| current.join(&path))
            .unwrap_or(path)
    }
}

/// Resolve `t`, `db.t` ou `spark_catalog.db.t` como o parser do Spark faz com
/// `spark.sql.caseSensitive=false`: identificadores são normalizados em minúsculas.
pub(crate) fn parse_table_identifier(name: &str) -> Result<(String, String), ConnectError> {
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
        [table] => Ok((DEFAULT_DATABASE.to_owned(), table.clone())),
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
pub(crate) fn has_data_files(directory: &Path) -> bool {
    std::fs::read_dir(directory).is_ok_and(|entries| {
        entries.flatten().any(|entry| {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            !name.starts_with('_') && !name.starts_with('.') && entry.path().is_file()
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifiers_follow_spark_session_catalog_rules() {
        assert_eq!(
            parse_table_identifier("T").unwrap(),
            ("default".into(), "t".into())
        );
        assert_eq!(
            parse_table_identifier("spark_catalog.Db.`a.b`").unwrap(),
            ("db".into(), "a.b".into())
        );
        assert!(parse_table_identifier("other.db.t").is_err());
        assert!(parse_table_identifier("a..b").is_err());
        assert_eq!(unescape_partition_value("a%3Db"), Some("a=b".into()));
        assert_eq!(unescape_partition_value("__HIVE_DEFAULT_PARTITION__"), None);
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
            properties: BTreeMap::from([("owner".into(), "me".into())]),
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
