use datafusion::arrow::array::{Array, Int32Array};
use engine_sql::NativeSession;

#[tokio::test]
async fn try_element_at_returns_values_or_null_for_array_and_map() {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.ansi.enabled", "true")
        .expect("enable ANSI mode");
    let batches = session
        .sql(
            "SELECT \
                try_element_at(array(CAST(10 AS INT), CAST(20 AS INT)), 1) AS first, \
                try_element_at(array(CAST(10 AS INT), CAST(20 AS INT)), -1) AS last, \
                try_element_at(array(CAST(10 AS INT), CAST(20 AS INT)), 3) AS positive_oob, \
                try_element_at(array(CAST(10 AS INT), CAST(20 AS INT)), -3) AS negative_oob, \
                try_element_at(array(CAST(10 AS INT), CAST(NULL AS INT)), 2) AS null_element, \
                try_element_at(CAST(NULL AS ARRAY<INT>), 1) AS null_array, \
                try_element_at(map('a', CAST(7 AS INT)), 'a') AS map_value, \
                try_element_at(map('a', CAST(7 AS INT)), 'missing') AS missing_key, \
                try_element_at(CAST(NULL AS MAP<STRING, INT>), 'a') AS null_map, \
                try_element_at(map('a', CAST(7 AS INT)), CAST(NULL AS STRING)) AS null_key",
        )
        .await
        .expect("try_element_at should plan")
        .collect()
        .await
        .expect("try_element_at should execute with ANSI enabled");

    let values = batches[0]
        .columns()
        .iter()
        .map(|column| column.as_any().downcast_ref::<Int32Array>().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(values[0].value(0), 10);
    assert_eq!(values[1].value(0), 20);
    for value in &values[2..6] {
        assert!(value.is_null(0));
    }
    assert_eq!(values[6].value(0), 7);
    for value in &values[7..10] {
        assert!(value.is_null(0));
    }
}

#[tokio::test]
async fn try_element_at_still_rejects_zero_index_in_both_ansi_modes() {
    for ansi in ["false", "true"] {
        let session = NativeSession::new();
        session
            .set_spark_config("spark.sql.ansi.enabled", ansi)
            .expect("set ANSI mode");
        let error = session
            .sql("SELECT try_element_at(array(CAST(10 AS INT)), 0)")
            .await
            .expect("zero index should plan")
            .collect()
            .await
            .expect_err("Spark rejects index zero even in try_element_at");
        assert!(
            error.to_string().contains("INVALID_INDEX_OF_ZERO"),
            "{error}"
        );
    }
}
