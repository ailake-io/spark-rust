//! Engine side of `tools/spark_diff`: runs each query from a JSON-lines file
//! (field `sql`) and writes one JSON line per query, wrapping it exactly like
//! `tools/spark_diff/spark_side.scala` does:
//! `SELECT typeof(cN), CAST(cN AS STRING) ... FROM (query) AS t(c0, ...)`.
//!
//! Usage: cargo run -p engine-sql --example spark_diff -- IN.jsonl OUT.jsonl

use std::io::{BufRead, BufReader, Write};
use std::time::Duration;

use datafusion::arrow::array::Array;
use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::{NativeSession, SparkSessionOptions};
use serde_json::{Value, json};

async fn run(sql: String) -> Result<Value, String> {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("UTC".into()),
        timestamp_nanos_types_enabled: true,
        ..SparkSessionOptions::default()
    });
    // As spark_side.scala.
    session
        .set_spark_config("spark.sql.timeType.enabled", "true")
        .map_err(|error| error.to_string())?;
    let width = session
        .sql(&sql)
        .await
        .map_err(|error| engine_sql::user_error_message(&error))?
        .schema()
        .fields()
        .len();
    let names = (0..width).map(|i| format!("c{i}")).collect::<Vec<_>>();
    let columns = names
        .iter()
        .flat_map(|name| [format!("typeof({name})"), format!("CAST({name} AS STRING)")])
        .collect::<Vec<_>>()
        .join(", ");
    let wrapped = format!("SELECT {columns} FROM ({sql}) AS t({})", names.join(", "));
    let batches = session
        .sql(&wrapped)
        .await
        .map_err(|error| engine_sql::user_error_message(&error))?
        .collect()
        .await
        .map_err(|error| engine_sql::user_error_message(&error))?;
    let cell = |column: &dyn Array, row: usize| -> Value {
        if column.is_null(row) {
            Value::Null
        } else {
            Value::String(array_value_to_string(column, row).unwrap_or_default())
        }
    };
    let mut types = Vec::new();
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            if types.is_empty() {
                types = (0..width)
                    .map(|i| cell(batch.column(2 * i).as_ref(), row))
                    .collect();
            }
            rows.push(Value::Array(
                (0..width)
                    .map(|i| cell(batch.column(2 * i + 1).as_ref(), row))
                    .collect(),
            ));
        }
    }
    Ok(json!({"ok": true, "types": types, "rows": rows}))
}

#[tokio::main]
async fn main() {
    let args = std::env::args().collect::<Vec<_>>();
    let input = BufReader::new(std::fs::File::open(&args[1]).expect("input file"));
    let mut output = std::fs::File::create(&args[2]).expect("output file");
    for (index, line) in input.lines().enumerate() {
        let query: Value = serde_json::from_str(&line.expect("line")).expect("json line");
        let sql = query["sql"].as_str().expect("sql field").to_owned();
        let task = tokio::spawn(run(sql));
        let mut result = match tokio::time::timeout(Duration::from_secs(30), task).await {
            Ok(Ok(Ok(value))) => value,
            Ok(Ok(Err(error))) => json!({"ok": false, "error": error.lines().next().unwrap_or("")}),
            Ok(Err(join)) => json!({"ok": false, "error": format!("panic: {join}")}),
            Err(_) => json!({"ok": false, "error": "timeout after 30s"}),
        };
        result["i"] = json!(index);
        writeln!(output, "{result}").expect("write");
    }
}
