use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

async fn first_row(sql: &str) -> Vec<String> {
    let batches = NativeSession::new()
        .sql(sql)
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
    (0..batches[0].num_columns())
        .map(|index| array_value_to_string(batches[0].column(index), 0).unwrap())
        .collect()
}

/// Values from Spark 4.3.0's examples.
#[tokio::test]
async fn csv_functions_match_spark() {
    assert_eq!(
        first_row(
            "SELECT typeof(v), v.a, v.b FROM (SELECT from_csv('1, 0.8', 'a INT, b DOUBLE') AS v)"
        )
        .await,
        ["struct<a:int,b:double>", "1", "0.8"]
    );
    assert_eq!(
        first_row(
            "SELECT CAST(v.time AS STRING) FROM (SELECT from_csv('26/08/2015', 'time Timestamp', \
             map('timestampFormat', 'dd/MM/yyyy')) AS v)"
        )
        .await,
        ["2015-08-26 00:00:00"]
    );
    assert_eq!(
        first_row(
            "SELECT schema_of_csv('1,abc'), to_csv(named_struct('a', 1, 'b', 2)), \
             to_csv(named_struct('time', to_timestamp('2015-08-26', 'yyyy-MM-dd')), \
             map('timestampFormat', 'dd/MM/yyyy')), to_csv(named_struct('s', 'a,b', 'n', CAST(NULL AS INT)))"
        )
        .await,
        ["STRUCT<_c0: INT, _c1: STRING>", "1,2", "26/08/2015", "\"a,b\","]
    );
}

#[tokio::test]
async fn to_csv_rejects_an_invalid_format_without_panicking() {
    let result = NativeSession::new()
        .sql("SELECT to_csv(named_struct('t', TIMESTAMP '2015-08-26 00:00:00'), map('timestampFormat', 'yyyy SS'))")
        .await
        .expect("query should plan")
        .collect()
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn from_csv_timestamp_schema_matches_spark_ltz_type_and_text() {
    assert_eq!(
        first_row(
            "SELECT typeof(v), CAST(v AS STRING) FROM (SELECT from_csv(\
             '26/08/2015', 'time Timestamp', map('timestampFormat', 'dd/MM/yyyy')) AS v)"
        )
        .await,
        ["struct<time:timestamp>", "{2015-08-26 00:00:00}"]
    );
}
