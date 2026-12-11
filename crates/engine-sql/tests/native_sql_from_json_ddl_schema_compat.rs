use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::{NativeSession, SparkSessionOptions};

/// `from_json` takes a DDL field list as its schema, like Spark 4.3.0.
#[tokio::test]
async fn from_json_accepts_ddl_field_lists() {
    let batches = NativeSession::new()
        .sql(
            "SELECT typeof(v), CAST(v AS STRING) FROM (SELECT from_json('{\"a\":1, \"b\":0.8}', \
             'a INT, b DOUBLE') AS v)",
        )
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
    assert_eq!(
        array_value_to_string(batches[0].column(0), 0).unwrap(),
        "struct<a:int,b:double>"
    );
    assert_eq!(
        array_value_to_string(batches[0].column(1), 0).unwrap(),
        "{1, 0.8}"
    );
}

/// Spark 4.3.0: `from_json('{"time":"26/08/2015"}', 'time Timestamp',
/// map('timestampFormat', 'dd/MM/yyyy'))` is `{2015-08-26 00:00:00}`.
#[tokio::test]
async fn from_json_reads_timestamp_fields_with_timestamp_format() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("America/Sao_Paulo".to_owned()),
        ..SparkSessionOptions::default()
    });
    let batches = session
        .sql(
            "SELECT typeof(v), CAST(v.time AS STRING) FROM (SELECT from_json(\
             '{\"time\":\"26/08/2015\"}', 'time Timestamp', \
             map('timestampFormat', 'dd/MM/yyyy')) AS v)",
        )
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
    assert_eq!(
        array_value_to_string(batches[0].column(1), 0).unwrap(),
        "2015-08-26 00:00:00"
    );
    assert!(
        array_value_to_string(batches[0].column(0), 0)
            .unwrap()
            .starts_with("struct<time:timestamp")
    );
}
