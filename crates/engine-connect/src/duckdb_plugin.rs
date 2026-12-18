//! DuckDB as an external plugin, like the JVM bridge: no DuckDB library is
//! linked in. The `duckdb` executable (SPARK_RUST_DUCKDB, default `duckdb`
//! on PATH) runs the read and writes the rows to a private Parquet file that
//! the engine loads.
//!
//! - `format("ducklake").option("catalog", "meta.ducklake").load("schema.table")`
//!   reads a DuckLake table at its current snapshot (or `option("version", n)`),
//!   with deletes, updates and inlined rows applied by DuckLake itself.
//!   `option("data_path", ..)` is passed to ATTACH when the catalog needs it.
//! - `format("duckdb").option("query", "SELECT ...")` runs any DuckDB query;
//!   `option("database", "file.duckdb")` opens a database file read-only.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use datafusion::arrow::record_batch::RecordBatch;

/// After setup and before any client-influenced statement: no extension can
/// be installed or loaded (community ones can run shell commands) and the
/// configuration cannot be changed back.
const LOCKDOWN: &str = "SET allow_community_extensions = false; \
    SET autoinstall_known_extensions = false; SET autoload_known_extensions = false; \
    SET lock_configuration = true; ";

/// `text` as a DuckDB string literal.
fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// `schema.table` (or `table`) as quoted DuckDB identifiers.
fn qualified(name: &str) -> Result<String, String> {
    let parts: Vec<_> = name.split('.').map(str::trim).collect();
    if parts.is_empty() || parts.len() > 2 || parts.iter().any(|p| p.is_empty()) {
        return Err(format!(
            "DuckLake table must be `table` or `schema.table`, got `{name}`"
        ));
    }
    Ok(parts
        .iter()
        .map(|part| format!("\"{}\"", part.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join("."))
}

fn option<'a>(options: &'a HashMap<String, String>, key: &str) -> Option<&'a str> {
    options
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(key))
        .map(|(_, v)| v.as_str())
}

/// DuckDB script that writes the requested rows to `out`.
pub(crate) fn script(
    format: &str,
    path: Option<&str>,
    options: &HashMap<String, String>,
    out: &Path,
    allow_query: bool,
) -> Result<String, String> {
    // The CLI treats a line starting with `.` as a shell-level command (e.g.
    // `.shell`); the script is one line starting with SQL, so no input may
    // contain a line break. (-safe would also block ATTACH of local files.)
    if path
        .into_iter()
        .chain(options.values().map(String::as_str))
        .any(|v| v.contains(['\n', '\r']))
    {
        return Err("DuckDB plugin inputs cannot contain line breaks".into());
    }
    let out = literal(&out.to_string_lossy());
    match format {
        "ducklake" => {
            let catalog = option(options, "catalog").ok_or(
                "ducklake reader needs option(\"catalog\", <metadata file or connection>)",
            )?;
            let table = qualified(path.ok_or("ducklake reader needs load(\"<schema.table>\")")?)?;
            let mut attach = vec!["READ_ONLY".to_string()];
            if let Some(data_path) = option(options, "data_path") {
                attach.push(format!("DATA_PATH {}", literal(data_path)));
            }
            let at = match option(options, "version") {
                Some(version) => {
                    let version: u64 = version.parse().map_err(|_| {
                        format!("ducklake version must be a number, got `{version}`")
                    })?;
                    format!(" AT (VERSION => {version})")
                }
                None => String::new(),
            };
            // Load what the catalog needs, then lock DuckDB before ATTACH sees
            // client values.
            let mut load = String::from("INSTALL ducklake; LOAD ducklake; ");
            for (prefix, extension) in [
                ("sqlite:", "sqlite"),
                ("postgres:", "postgres"),
                ("mysql:", "mysql"),
            ] {
                if catalog.starts_with(prefix) {
                    load.push_str(&format!("INSTALL {extension}; LOAD {extension}; "));
                }
            }
            Ok(format!(
                "{load}{LOCKDOWN}ATTACH {} AS lake ({}); \
                 COPY (SELECT * FROM lake.{table}{at}) TO {out} (FORMAT parquet);",
                literal(&format!("ducklake:{catalog}")),
                attach.join(", ")
            ))
        }
        "duckdb" => {
            let query = option(options, "query")
                .ok_or("duckdb reader needs option(\"query\", \"SELECT ...\")")?;
            if !allow_query {
                return Err("format(\"duckdb\") runs client SQL in DuckDB; enable it on the server with SPARK_RUST_DUCKDB_QUERY=1".into());
            }
            // The client SQL is a string literal handed to DuckDB's query()
            // table function, which runs exactly one SELECT; it is never
            // spliced into the script.
            let query = literal(query.trim().trim_end_matches(';'));
            let attach = match option(options, "database") {
                Some(database) => {
                    format!("ATTACH {} AS db (READ_ONLY); USE db; ", literal(database))
                }
                None => String::new(),
            };
            Ok(format!(
                "{LOCKDOWN}{attach}COPY (SELECT * FROM query({query})) TO {out} (FORMAT parquet);"
            ))
        }
        other => Err(format!("not a DuckDB format: {other}")),
    }
}

fn private_file() -> std::io::Result<(PathBuf, PathBuf)> {
    let dir = std::env::temp_dir().join(format!(
        "spark-rust-duckdb-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new().mode(0o700).create(&dir)?;
    }
    #[cfg(not(unix))]
    std::fs::create_dir(&dir)?;
    let file = dir.join("rows.parquet");
    Ok((dir, file))
}

/// Run the read through the `duckdb` executable and return its rows.
// ponytail: rows go through one Parquet file and memory; for tables bigger
// than RAM, export to object storage with DuckDB and read that instead.
pub(crate) async fn read(
    format: &str,
    path: Option<&str>,
    options: &HashMap<String, String>,
) -> Result<Vec<RecordBatch>, String> {
    let (dir, file) = private_file().map_err(|e| format!("DuckDB plugin temp dir: {e}"))?;
    let result = async {
        let allow_query = std::env::var("SPARK_RUST_DUCKDB_QUERY").ok().as_deref() == Some("1");
        let script = script(format, path, options, &file, allow_query)?;
        let program = std::env::var("SPARK_RUST_DUCKDB")
            .ok()
            .filter(|p| !p.is_empty())
            .unwrap_or_else(|| "duckdb".into());
        let output = tokio::process::Command::new(&program)
            .arg("-batch")
            .arg("-bail")
            .arg(":memory:")
            .arg("-c")
            .arg(&script)
            .output()
            .await
            .map_err(|e| {
                format!("cannot run DuckDB plugin `{program}` (set SPARK_RUST_DUCKDB): {e}")
            })?;
        if !output.status.success() {
            return Err(format!(
                "DuckDB plugin failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
        let reader =
            std::fs::File::open(&file).map_err(|e| format!("DuckDB plugin output: {e}"))?;
        datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(reader)
            .and_then(|builder| builder.build())
            .map_err(|e| e.to_string())?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())
    }
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scripts_quote_inputs() {
        let options = HashMap::from([
            ("catalog".to_string(), "/x/it's.ducklake".to_string()),
            ("version".to_string(), "3".to_string()),
        ]);
        let text = script(
            "ducklake",
            Some("main.sa\"les"),
            &options,
            Path::new("/t/o.parquet"),
            false,
        )
        .unwrap();
        assert!(text.contains(
            "SET lock_configuration = true; ATTACH 'ducklake:/x/it''s.ducklake' AS lake (READ_ONLY)"
        ));
        assert!(text.contains("lake.\"main\".\"sa\"\"les\" AT (VERSION => 3)"));
        assert!(script("ducklake", Some("a.b.c"), &options, Path::new("/o"), true).is_err());
        let bad = HashMap::from([
            ("catalog".to_string(), "c".to_string()),
            ("version".to_string(), "1; DROP".to_string()),
        ]);
        assert!(script("ducklake", Some("t"), &bad, Path::new("/o"), true).is_err());
        let shell = HashMap::from([(
            "query".to_string(),
            "SELECT 1)\n.shell id\n(SELECT 1".to_string(),
        )]);
        assert!(script("duckdb", None, &shell, Path::new("/o"), true).is_err());
        // Off unless the server opts in; then still one statement only.
        let query = HashMap::from([("query".to_string(), "SELECT 1".to_string())]);
        assert!(script("duckdb", None, &query, Path::new("/o"), false).is_err());
        assert!(
            script("duckdb", None, &query, Path::new("/o"), true)
                .unwrap()
                .starts_with("SET allow_community_extensions")
        );
        // Client SQL only ever appears as one quoted literal.
        let breakout = HashMap::from([(
            "query".to_string(),
            "SELECT 1) TO '/x' (FORMAT csv) --".to_string(),
        )]);
        let text = script("duckdb", None, &breakout, Path::new("/o"), true).unwrap();
        assert!(text.contains("query('SELECT 1) TO ''/x'' (FORMAT csv) --')"));
    }
}
