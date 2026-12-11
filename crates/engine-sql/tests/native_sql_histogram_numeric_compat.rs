use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Values from Spark 4.3.0, including bin merging.
#[tokio::test]
async fn histogram_numeric_matches_spark() {
    for (sql, expected) in [
        (
            "SELECT CAST(histogram_numeric(col, 5) AS STRING) FROM VALUES (0), (1), (2), (10) AS tab(col)",
            "[{0, 1.0}, {1, 1.0}, {2, 1.0}, {10, 1.0}]",
        ),
        (
            "SELECT CAST(histogram_numeric(col, 3) AS STRING) FROM VALUES (0),(1),(2),(3),(4),(5),(6),(10),(20),(21) AS tab(col)",
            "[{3, 7.0}, {10, 1.0}, {20, 2.0}]",
        ),
    ] {
        let batches = NativeSession::new()
            .sql(sql)
            .await
            .expect("query should plan")
            .collect()
            .await
            .expect("query should execute");
        assert_eq!(
            array_value_to_string(batches[0].column(0), 0).unwrap(),
            expected
        );
    }
}

#[tokio::test]
async fn histogram_numeric_rejects_null_bins_without_panicking() {
    let result = NativeSession::new()
        .sql("SELECT histogram_numeric(col, CAST(NULL AS INT)) FROM VALUES (1), (2), (3) AS tab(col)")
        .await
        .expect("query should plan")
        .collect()
        .await;
    assert!(result.is_err());
}
