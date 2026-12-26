//! Spark SQL file-table syntax: `FROM parquet.\`path\``, `FROM csv.\`path\``,
//! `FROM delta.\`path\``, `FROM iceberg.\`path\`` and bare paths
//! (`FROM '/data/file.parquet'`). Each referenced path is read with the
//! matching native reader, registered as a generated view, and the AST
//! table name is rewritten to that view.

use std::collections::HashMap;
use std::ops::ControlFlow;

use datafusion::common::Result;
use sqlparser::ast::{ObjectName, ObjectNamePart, TableFactor, VisitMut, VisitorMut};
use sqlparser::parser::Parser;

use crate::NativeSession;

const FORMATS: &[&str] = &[
    "parquet", "csv", "json", "avro", "orc", "delta", "iceberg", "text",
];

fn extension_format(path: &str) -> Option<&'static str> {
    let lower = path.to_ascii_lowercase();
    if lower.ends_with(".parquet") || lower.ends_with(".pq") {
        Some("parquet")
    } else if lower.ends_with(".csv") {
        Some("csv")
    } else if lower.ends_with(".json") || lower.ends_with(".ndjson") {
        Some("json")
    } else if lower.ends_with(".avro") {
        Some("avro")
    } else if lower.ends_with(".orc") {
        Some("orc")
    } else if lower.ends_with(".txt") || lower.ends_with(".text") {
        Some("text")
    } else {
        None
    }
}

fn classify_table(name: &ObjectName) -> Option<(String, String)> {
    let mut parts: Vec<String> = Vec::with_capacity(name.0.len());
    for part in &name.0 {
        match part {
            ObjectNamePart::Identifier(ident) => parts.push(ident.value.clone()),
            ObjectNamePart::Function(_) => return None,
        }
    }
    match parts.as_slice() {
        [format, path] => {
            let format = format.to_ascii_lowercase();
            if FORMATS.contains(&format.as_str()) {
                Some((format, path.clone()))
            } else {
                None
            }
        }
        [path] => {
            let format = extension_format(path).or_else(|| sniff_directory_format(path))?;
            Some((format.to_string(), path.clone()))
        }
        _ => None,
    }
}

#[derive(Default)]
struct Collector {
    found: Vec<(String, String)>,
}

impl VisitorMut for Collector {
    type Break = ();

    fn pre_visit_table_factor(
        &mut self,
        table_factor: &mut TableFactor,
    ) -> ControlFlow<Self::Break> {
        if let TableFactor::Table { name, .. } = table_factor {
            if let Some(candidate) = classify_table(name) {
                if !self.found.contains(&candidate) {
                    self.found.push(candidate);
                }
            }
        }
        ControlFlow::Continue(())
    }
}

struct Rewriter {
    names: HashMap<(String, String), String>,
}

impl VisitorMut for Rewriter {
    type Break = ();

    fn pre_visit_table_factor(
        &mut self,
        table_factor: &mut TableFactor,
    ) -> ControlFlow<Self::Break> {
        if let TableFactor::Table { name, .. } = table_factor {
            if let Some(candidate) = classify_table(name) {
                if let Some(generated) = self.names.get(&candidate) {
                    *name = ObjectName::from(vec![sqlparser::ast::Ident::new(generated.clone())]);
                }
            }
        }
        ControlFlow::Continue(())
    }
}

fn sniff_directory_format(path: &str) -> Option<&'static str> {
    let root = std::path::Path::new(path);
    if !root.is_dir() {
        return None;
    }
    if root.join("_delta_log").is_dir() {
        return Some("delta");
    }
    let metadata_dir = root.join("metadata");
    if metadata_dir.is_dir() {
        let has_metadata = std::fs::read_dir(&metadata_dir)
            .map(|entries| {
                entries.flatten().any(|entry| {
                    entry
                        .file_name()
                        .to_string_lossy()
                        .ends_with(".metadata.json")
                })
            })
            .unwrap_or(false);
        if has_metadata {
            return Some("iceberg");
        }
    }
    // First recognizable data file wins (parquet is Spark's default).
    let mut stack = vec![root.to_path_buf()];
    let mut found_parquet = false;
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if !entry.file_name().to_string_lossy().starts_with('_') {
                    stack.push(path);
                }
                continue;
            }
            let name = entry.file_name().to_string_lossy().to_ascii_lowercase();
            if name.ends_with(".parquet") || name.ends_with(".pq") {
                found_parquet = true;
            } else if let Some(format) = extension_format(&name) {
                return Some(format);
            }
        }
    }
    found_parquet.then_some("parquet")
}

async fn read_partitioned_parquet(
    session: &NativeSession,
    path: &str,
) -> Result<crate::NativeQuery> {
    use datafusion::arrow::array::{ArrayRef, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::arrow::record_batch::RecordBatch;
    use std::collections::BTreeMap;

    let root = std::path::Path::new(path);
    let mut files: Vec<std::path::PathBuf> = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = std::fs::read_dir(&dir).map_err(|error| {
            datafusion::common::DataFusionError::Execution(format!(
                "cannot list parquet directory {}: {error}",
                dir.display()
            ))
        })?;
        for entry in entries {
            let entry = entry.map_err(|error| {
                datafusion::common::DataFusionError::Execution(format!(
                    "cannot read parquet directory entry: {error}"
                ))
            })?;
            let entry_path = entry.path();
            if entry_path.is_dir() {
                if !entry.file_name().to_string_lossy().starts_with('_') {
                    stack.push(entry_path);
                }
            } else if entry_path.extension().is_some_and(|ext| {
                ext.eq_ignore_ascii_case("parquet") || ext.eq_ignore_ascii_case("pq")
            }) {
                files.push(entry_path);
            }
        }
    }
    files.sort();
    // Partition columns from hive-style segments between root and file.
    let mut partition_columns: Vec<String> = Vec::new();
    let mut file_partitions: Vec<HashMap<String, Option<String>>> = Vec::with_capacity(files.len());
    for file in &files {
        let relative = file.strip_prefix(root).unwrap_or(file.as_path());
        let mut values = HashMap::new();
        for component in relative
            .parent()
            .map(|p| p.components())
            .into_iter()
            .flatten()
        {
            let text = component.as_os_str().to_string_lossy();
            if let Some((key, value)) = text.split_once('=') {
                if !partition_columns.iter().any(|name| name == key) {
                    partition_columns.push(key.to_string());
                }
                values.insert(
                    key.to_string(),
                    if value == "__HIVE_DEFAULT_PARTITION__" {
                        None
                    } else {
                        Some(value.to_string())
                    },
                );
            }
        }
        file_partitions.push(values);
    }
    if partition_columns.is_empty() {
        return session.read_parquet(path).await;
    }
    // Infer one Arrow type per partition column across all files.
    let mut partition_types: BTreeMap<String, DataType> = BTreeMap::new();
    for name in &partition_columns {
        let present: Vec<&str> = file_partitions
            .iter()
            .filter_map(|values| values.get(name).and_then(|value| value.as_deref()))
            .collect();
        let data_type = if !present.is_empty() && present.iter().all(|v| v.parse::<i64>().is_ok()) {
            DataType::Int64
        } else if !present.is_empty()
            && present
                .iter()
                .all(|v| chrono::NaiveDate::parse_from_str(v, "%Y-%m-%d").is_ok())
        {
            DataType::Date32
        } else {
            DataType::Utf8
        };
        partition_types.insert(name.clone(), data_type);
    }
    let mut all_batches: Vec<RecordBatch> = Vec::new();
    let mut out_schema = None;
    for (file, partitions) in files.iter().zip(&file_partitions) {
        let batches = session
            .read_parquet(&file.to_string_lossy())
            .await?
            .collect()
            .await?;
        for batch in batches {
            if out_schema.is_none() {
                let mut fields: Vec<Field> = batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.as_ref().clone())
                    .collect();
                for name in &partition_columns {
                    fields.push(Field::new(
                        name.clone(),
                        partition_types[name].clone(),
                        true,
                    ));
                }
                out_schema = Some(std::sync::Arc::new(
                    datafusion::arrow::datatypes::Schema::new(fields),
                ));
            }
            let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
            for name in &partition_columns {
                let data_type = &partition_types[name];
                let scalar = match partitions.get(name).and_then(|v| v.as_deref()) {
                    None => datafusion::common::ScalarValue::try_from(data_type)?,
                    Some(text) => match data_type {
                        DataType::Int64 => datafusion::common::ScalarValue::Int64(Some(
                            text.parse().map_err(|_| {
                                datafusion::common::DataFusionError::Execution(format!(
                                    "cannot parse partition value {text:?} as BIGINT"
                                ))
                            })?,
                        )),
                        DataType::Date32 => {
                            let date = chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d")
                                .map_err(|_| {
                                    datafusion::common::DataFusionError::Execution(format!(
                                        "cannot parse partition value {text:?} as DATE"
                                    ))
                                })?;
                            datafusion::common::ScalarValue::Date32(Some(
                                date.signed_duration_since(
                                    chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("epoch"),
                                )
                                .num_days() as i32,
                            ))
                        }
                        _ => datafusion::common::ScalarValue::Utf8(Some(text.to_string())),
                    },
                };
                columns.push(datafusion::common::ScalarValue::iter_to_array(
                    std::iter::repeat_n(scalar, batch.num_rows()),
                )?);
            }
            let schema = out_schema
                .clone()
                .expect("schema initialized from first batch");
            all_batches.push(RecordBatch::try_new(schema, columns).map_err(|error| {
                datafusion::common::DataFusionError::Execution(format!(
                    "cannot build partitioned parquet batch: {error}"
                ))
            })?);
            let _ = StringArray::from(Vec::<String>::new());
        }
    }
    let schema = out_schema.ok_or_else(|| {
        datafusion::common::DataFusionError::Plan("no parquet files found in directory".into())
    })?;
    session.read_batches(schema, vec![all_batches])
}

async fn read_format(
    session: &NativeSession,
    format: &str,
    path: &str,
) -> Result<crate::NativeQuery> {
    Ok(match format {
        "parquet" => {
            if std::path::Path::new(path).is_dir() {
                read_partitioned_parquet(session, path).await?
            } else {
                session.read_parquet(path).await?
            }
        }
        "csv" => {
            session
                .read_csv_with_settings(
                    path,
                    None,
                    false,
                    b',',
                    b'"',
                    Some(b'\\'),
                    None,
                    None,
                    false,
                    false,
                    None,
                )
                .await?
        }
        "json" => {
            session
                .read_json_with_settings(path, None, false, true)
                .await?
        }
        "avro" => session.read_avro(path).await?,
        "orc" => session.read_orc(path)?,
        "text" => session.read_text_with_wholetext(path, false)?,
        "delta" => session.read_delta(path).await?,
        "iceberg" => session.read_iceberg(path).await?,
        _ => {
            return Err(datafusion::common::DataFusionError::Plan(format!(
                "unsupported file table format {format}"
            )));
        }
    })
}

/// The read of `path` file by file (only the files a streaming sink's
/// `_spark_metadata` log lists, when there is one), each tagged with its
/// input-file columns when `tag` (see [`crate::spark_input_file`]); `None`
/// for sources read otherwise (tables, object storage, globs, partition
/// directories).
async fn read_tagged(
    session: &NativeSession,
    format: &str,
    path: &str,
    whole: &crate::NativeQuery,
    tag: bool,
) -> Result<Option<crate::NativeQuery>> {
    if crate::is_object_store_path(path) || path.contains(['*', '?', '[', '{']) {
        return Ok(None);
    }
    let local = path.strip_prefix("file://").or_else(|| path.strip_prefix("file:")).unwrap_or(path);
    let root = std::path::Path::new(local);
    let mut files: Vec<std::path::PathBuf> = if root.is_file() {
        vec![root.to_path_buf()]
    } else {
        crate::spark_input_files(root).into_iter().collect()
    };
    if files.is_empty() {
        return Ok(None);
    }
    files.sort();
    let schema = std::sync::Arc::new(whole.arrow_schema().as_ref().clone());
    // `k=v` directories: the whole read's partition columns, per file.
    let partitions = |file: &std::path::Path| -> Option<Vec<(String, Option<String>)>> {
        let relative = file.strip_prefix(root).ok()?.parent()?;
        relative
            .components()
            .map(|part| {
                let part = part.as_os_str().to_string_lossy();
                let (key, value) = part.split_once('=')?;
                let value = crate::spark_percent_decode(value);
                Some((key.to_owned(), (value != "__HIVE_DEFAULT_PARTITION__").then_some(value)))
            })
            .collect()
    };
    if files.iter().any(|file| partitions(file).is_none()) {
        return Ok(None);
    }
    // Partition values come from the path, not the file.
    let file_schema = std::sync::Arc::new(datafusion::arrow::datatypes::Schema::new(
        schema
            .fields()
            .iter()
            .filter(|field| {
                !partitions(&files[0])
                    .unwrap_or_default()
                    .iter()
                    .any(|(key, _)| key.eq_ignore_ascii_case(field.name()))
            })
            .cloned()
            .collect::<Vec<_>>(),
    ));
    let mut reads = Vec::with_capacity(files.len());
    for file in &files {
        let name = file.to_string_lossy();
        let read = match format {
            "json" => session.read_json_with_settings(&name, Some(file_schema.clone()), false, false).await?,
            "csv" => {
                session
                    .read_csv_with_settings(
                        &name, Some(file_schema.clone()), false, b',', b'"', Some(b'\\'), None, None, false,
                        false, None,
                    )
                    .await?
            }
            "parquet" => session.read_parquet(&name).await?,
            "orc" => session.read_orc(&name)?,
            "text" => session.read_text_with_wholetext(&name, false)?,
            "avro" => session.read_avro(&name).await?,
            _ => return Ok(None),
        };
        let mut read = read;
        for (key, value) in partitions(file).unwrap_or_default() {
            let Some(field) = schema.fields().iter().find(|field| field.name().eq_ignore_ascii_case(&key)) else {
                continue;
            };
            let value = datafusion::prelude::cast(
                datafusion::prelude::lit(datafusion::common::ScalarValue::Utf8(value)),
                field.data_type().clone(),
            );
            read = read.with_column(field.name(), value)?;
        }
        let names = schema.fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>();
        let read = crate::NativeQuery(read.0.select_columns(&names)?);
        reads.push(if tag { crate::spark_input_file::tag_input_file(read, file)? } else { read });
    }
    // Balanced UNION ALL: no deep plan for many files.
    while reads.len() > 1 {
        let mut next = Vec::with_capacity(reads.len().div_ceil(2));
        let mut pending = reads.into_iter();
        while let Some(first) = pending.next() {
            next.push(match pending.next() {
                Some(second) => crate::NativeQuery(first.0.union(second.0)?),
                None => first,
            });
        }
        reads = next;
    }
    Ok(reads.pop())
}

/// Detect file-table references in `sql`, register each as a generated
/// view on the session, and return the rewritten SQL when any were found.
pub(crate) async fn register_file_tables(
    session: &NativeSession,
    sql: &str,
) -> Result<Option<String>> {
    let lower = sql.to_ascii_lowercase();
    if !lower.contains('/') && !FORMATS.iter().any(|format| lower.contains(format)) {
        return Ok(None);
    }
    // SQL this parser rejects has no file tables it could rewrite; later
    // stages handle (or report) it.
    let denied = || {
        datafusion::common::DataFusionError::Plan(
            "[INSUFFICIENT_PERMISSIONS] reading files is not available to this user; ask an administrator".into(),
        )
    };
    let Ok(mut statements) = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql) else {
        // Unparsed SQL could still name a file the later stages read.
        if session.file_tables_denied() {
            return Err(denied());
        }
        return Ok(None);
    };
    let mut collector = Collector::default();
    let _ = statements.visit(&mut collector);
    if collector.found.is_empty() {
        return Ok(None);
    }
    if session.file_tables_denied() {
        return Err(denied());
    }
    let file_expressions = crate::spark_input_file::mentions(sql);
    let mut tagged = Vec::new();
    let mut names: HashMap<(String, String), String> = HashMap::new();
    for (index, (format, path)) in collector.found.iter().enumerate() {
        let generated = format!("__spark_file_table_{index}");
        let local = path
            .strip_prefix("file://")
            .or_else(|| path.strip_prefix("file:"))
            .unwrap_or(path);
        if !crate::is_object_store_path(path)
            && !path.contains(['*', '?', '[', '{'])
            && !std::path::Path::new(local).exists()
        {
            return Err(datafusion::common::DataFusionError::Plan(format!(
                "[PATH_NOT_FOUND] Path does not exist: file:{local}. SQLSTATE: 42K03"
            )));
        }
        let query = read_format(session, format, path).await.map_err(|error| {
            if error.to_string().contains("No files found at ") {
                datafusion::common::DataFusionError::Plan(format!(
                    "[PATH_NOT_FOUND] Path does not exist: {path}. SQLSTATE: 42K03"
                ))
            } else {
                error
            }
        })?;
        let sink = !crate::is_object_store_path(path)
            && std::path::Path::new(local).join("_spark_metadata").is_dir();
        let query = match file_expressions || sink {
            true => match read_tagged(session, format, path, &query, file_expressions).await? {
                Some(read) => {
                    if file_expressions {
                        tagged.push(generated.clone());
                    }
                    read
                }
                None => query,
            },
            false => query,
        };
        session.register_view(&generated, &query, true)?;
        names.insert((format.clone(), path.clone()), generated);
    }
    let mut rewriter = Rewriter { names };
    let _ = statements.visit(&mut rewriter);
    if !tagged.is_empty() {
        let uses_file_name = crate::spark_input_file::rewrite_statements(&mut statements, &tagged);
        if uses_file_name && collector.found.len() > 1 {
            return Err(crate::spark_input_file::multi_sources_error(sql));
        }
    }
    Ok(Some(
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; "),
    ))
}
