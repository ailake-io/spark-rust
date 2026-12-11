use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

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
