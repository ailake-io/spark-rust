use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Spark's `!` is `NOT` with the same precedence. Expected values come from
/// Spark 4.3.0 `spark-sql`.
#[tokio::test]
async fn bang_is_spark_not() {
    let batches = NativeSession::new()
        .sql(
            "SELECT !true AS a, ! false AND false AS b, !NULL AS c, \
                !(1 = 1) OR true AS d, 1 != 2 AS e",
        )
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");

    let batch = &batches[0];
    let expected = ["false", "false", "", "true", "true"];
    for (index, expected) in expected.iter().enumerate() {
        let value = array_value_to_string(batch.column(index), 0).unwrap();
        assert_eq!(value, *expected, "column {index}");
    }
    assert!(batch.column(2).is_null(0));
}
