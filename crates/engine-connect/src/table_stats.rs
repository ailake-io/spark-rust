//! `ANALYZE TABLE ... COMPUTE STATISTICS [NOSCAN | FOR COLUMNS ... | FOR
//! ALL COLUMNS]`: Spark's table and column statistics, kept in the table's
//! internal properties with a fingerprint of its data files (a write drops
//! them, as Spark does with `spark.sql.statistics.size.autoUpdate.enabled`
//! off).

use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::path::Path;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use serde_json::{Value, json};

use crate::{ConnectError, ConnectSession, catalog::CatalogTable};

const STATS_PROPERTY: &str = "__spark_rust.stats";

/// (total size, fingerprint) of the data files under `location` (Spark
/// skips names starting with `_` or `.`).
fn data_files(location: &Path) -> (u64, String) {
    fn walk(dir: &Path, files: &mut Vec<(String, u64, u128)>) {
        let Ok(entries) = std::fs::read_dir(dir) else { return };
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with('_') || name.starts_with('.') {
                continue;
            }
            let Ok(meta) = entry.metadata() else { continue };
            if meta.is_dir() {
                walk(&entry.path(), files);
            } else {
                let modified = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .map_or(0, |d| d.as_nanos());
                files.push((entry.path().to_string_lossy().into_owned(), meta.len(), modified));
            }
        }
    }
    let mut files = Vec::new();
    walk(location, &mut files);
    files.sort();
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    files.hash(&mut hasher);
    (files.iter().map(|f| f.1).sum(), format!("{:016x}", hasher.finish()))
}

/// Spark's `DataType.defaultSize` of fixed-width types.
fn default_size(data_type: &DataType) -> Option<i64> {
    Some(match data_type {
        DataType::Boolean | DataType::Int8 => 1,
        DataType::Int16 => 2,
        DataType::Int32 | DataType::Float32 | DataType::Date32 => 4,
        DataType::Int64 | DataType::Float64 | DataType::Timestamp(..) => 8,
        DataType::Decimal128(p, _) => {
            if *p <= 18 {
                8
            } else {
                16
            }
        }
        _ => return None,
    })
}

fn is_text(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
    )
}

fn text(value: &ScalarValue) -> Option<String> {
    if value.is_null() {
        return None;
    }
    Some(match value {
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)) => {
            s.clone()
        }
        other => other.to_string(),
    })
}

/// The table's statistics while its data files are unchanged.
pub(crate) fn table_statistics(table: &CatalogTable) -> Option<Value> {
    let stats: Value = serde_json::from_str(table.properties.get(STATS_PROPERTY)?).ok()?;
    let (_, fingerprint) = data_files(&table.location);
    (stats.get("fingerprint")?.as_str()? == fingerprint).then_some(stats)
}

/// Spark's `CatalogStatistics.simpleString`.
pub(crate) fn statistics_text(stats: &Value) -> Option<String> {
    let size = stats.get("size")?.as_u64()?;
    Some(match stats.get("rows").and_then(Value::as_u64) {
        Some(rows) => format!("{size} bytes, {rows} rows"),
        None => format!("{size} bytes"),
    })
}

/// DESCRIBE EXTENDED's column statistics rows (min .. max_col_len).
pub(crate) fn column_statistics(table: &CatalogTable, column: &str) -> Option<Vec<String>> {
    let stats = table_statistics(table)?;
    let column = stats.get("columns")?.get(column.to_ascii_lowercase())?;
    Some(
        ["min", "max", "num_nulls", "distinct_count", "avg_col_len", "max_col_len"]
            .iter()
            .map(|key| match column.get(*key) {
                Some(Value::String(s)) => s.clone(),
                Some(Value::Number(n)) => n.to_string(),
                _ => "NULL".to_owned(),
            })
            .collect(),
    )
}

impl ConnectSession {
    /// `rest`: the text after `ANALYZE TABLE `.
    pub(crate) async fn analyze_table(&self, rest: &str, table_name: &str) -> Result<(), ConnectError> {
        let table = self.resolve_table_only(table_name, "ANALYZE TABLE").await?;
        let lower = rest.to_ascii_lowercase();
        let noscan = lower.trim_end_matches([' ', ';']).ends_with(" noscan");
        let schema = crate::parse_spark_schema(&table.schema_ddl)?;
        let columns: Vec<_> = if lower.contains(" for all columns") {
            schema.fields().iter().cloned().collect()
        } else if let Some(at) = lower.find(" for columns ") {
            let mut fields = Vec::new();
            for name in rest[at + " for columns ".len()..].trim_end_matches([' ', ';']).split(',') {
                let name = name.trim().trim_matches('`');
                let field = schema
                    .fields()
                    .iter()
                    .find(|f| f.name().eq_ignore_ascii_case(name))
                    .ok_or_else(|| {
                        ConnectError::UnsupportedPlan(format!(
                            "[COLUMN_NOT_FOUND] The column `{name}` cannot be found. Verify the spelling and correctness of the column name according to the SQL config \"spark.sql.caseSensitive\". SQLSTATE: 42703"
                        ))
                    })?;
                fields.push(field.clone());
            }
            fields
        } else {
            Vec::new()
        };
        let (size, fingerprint) = data_files(&table.location);
        let previous = table_statistics(&table);
        let mut column_stats: BTreeMap<String, Value> = previous
            .as_ref()
            .and_then(|s| s.get("columns"))
            .and_then(|c| serde_json::from_value(c.clone()).ok())
            .unwrap_or_default();
        let mut rows = previous.as_ref().and_then(|s| s.get("rows")).and_then(Value::as_u64);
        if !noscan {
            let source = format!(
                "`{}`.`{}`",
                table.database.replace('`', "``"),
                table.name.replace('`', "``")
            );
            let mut exprs = vec!["count(*)".to_owned()];
            let mut stats_columns = Vec::new();
            for field in &columns {
                let c = format!("`{}`", field.name().replace('`', "``"));
                let data_type = field.data_type();
                let fixed = default_size(data_type);
                if fixed.is_none() && !is_text(data_type) {
                    continue;
                }
                let (min, max) = match data_type {
                    DataType::Timestamp(_, Some(_)) => (
                        format!("date_format(min({c}), 'yyyy-MM-dd HH:mm:ss.SSSSSS Z')"),
                        format!("date_format(max({c}), 'yyyy-MM-dd HH:mm:ss.SSSSSS Z')"),
                    ),
                    DataType::Timestamp(_, None) => (
                        format!("date_format(min({c}), 'yyyy-MM-dd HH:mm:ss.SSSSSS')"),
                        format!("date_format(max({c}), 'yyyy-MM-dd HH:mm:ss.SSSSSS')"),
                    ),
                    _ if is_text(data_type) => ("CAST(NULL AS STRING)".into(), "CAST(NULL AS STRING)".into()),
                    _ => (format!("CAST(min({c}) AS STRING)"), format!("CAST(max({c}) AS STRING)")),
                };
                let (avg, max_len) = match fixed {
                    Some(size) => (format!("{size}L"), format!("{size}L")),
                    None => (
                        format!("coalesce(CAST(ceil(avg(length({c}))) AS BIGINT), 20L)"),
                        format!("coalesce(CAST(max(length({c})) AS BIGINT), 20L)"),
                    ),
                };
                exprs.extend([
                    min,
                    max,
                    format!("count(*) - count({c})"),
                    format!("approx_count_distinct({c})"),
                    avg,
                    max_len,
                ]);
                stats_columns.push(field.name().to_ascii_lowercase());
            }
            let batches = Box::pin(self.run_sql(&format!("SELECT {} FROM {source}", exprs.join(", "))))
                .await?
                .collect()
                .await?;
            let batch = batches.iter().find(|b| b.num_rows() > 0);
            let value = |i: usize| -> Result<ScalarValue, ConnectError> {
                match batch {
                    Some(batch) => Ok(ScalarValue::try_from_array(batch.column(i), 0)?),
                    None => Ok(ScalarValue::Null),
                }
            };
            rows = text(&value(0)?).and_then(|s| s.parse().ok());
            for (index, name) in stats_columns.into_iter().enumerate() {
                let base = 1 + index * 6;
                let mut entry = serde_json::Map::new();
                for (offset, key) in
                    ["min", "max", "num_nulls", "distinct_count", "avg_col_len", "max_col_len"]
                        .iter()
                        .enumerate()
                {
                    let v = text(&value(base + offset)?);
                    entry.insert((*key).to_owned(), v.map_or(Value::Null, Value::String));
                }
                column_stats.insert(name, Value::Object(entry));
            }
        }
        let stats = json!({
            "fingerprint": fingerprint,
            "size": size,
            "rows": rows,
            "columns": column_stats,
        });
        self.update_properties_as(table_name, "ANALYZE TABLE", |properties| {
            properties.insert(STATS_PROPERTY.to_owned(), stats.to_string());
            Ok(())
        })
        .await
    }
}
