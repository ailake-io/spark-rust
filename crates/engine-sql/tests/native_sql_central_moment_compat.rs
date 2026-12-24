use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Expected values come from Spark 4.3.0 `spark-sql --master local[1]`: with
/// more cores Spark splits VALUES rows across partitions and the merge order
/// changes the last digits.
async fn rows(sql: &str) -> Vec<Vec<String>> {
    let batches = {
        // Values from `local[1]`: one slice per VALUES.
        std::env::set_var("SPARK_RUST_DEFAULT_PARALLELISM", "1");
        NativeSession::new()
    }
    .sql(sql)
    .await
    .expect("query should plan")
    .collect()
    .await
    .expect("query should execute");
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(move |row| {
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        if column.is_null(row) {
                            "NULL".to_owned()
                        } else {
                            array_value_to_string(column, row).unwrap()
                        }
                    })
                    .collect()
            })
        })
        .collect()
}

#[tokio::test]
async fn skewness_and_kurtosis_match_spark_values() {
    assert_eq!(
        rows("SELECT skewness(col), kurtosis(col) FROM VALUES (-10), (-20), (100), (1000) AS tab(col)")
            .await,
        [["1.1135657469022011", "-0.7014368047529609"]]
    );
    assert_eq!(
        rows("SELECT skewness(col), kurtosis(col) FROM VALUES (-1000), (-100), (10), (20) AS tab(col)")
            .await[0][0],
        "-1.113565746902201"
    );
    assert_eq!(
        rows("SELECT kurtosis(col) FROM VALUES (1), (10), (100), (10), (1) AS tab(col)").await,
        [["0.19432323191698986"]]
    );
    assert_eq!(
        rows("SELECT skewness(x), kurtosis(x) FROM VALUES (1.5), (2.25), (CAST(NULL AS DECIMAL(3,2))), (10.0) AS t(x)")
            .await,
        [["0.68695489383165", "-1.500000000000001"]]
    );
}

#[tokio::test]
async fn skewness_and_kurtosis_edges_match_spark() {
    // Zero variance, NULL-only and empty input are NULL, not NaN.
    for sql in [
        "SELECT skewness(x), kurtosis(x) FROM VALUES (5), (5) AS t(x)",
        "SELECT skewness(x), kurtosis(x) FROM VALUES (CAST(NULL AS INT)) AS t(x)",
        "SELECT skewness(x), kurtosis(x) FROM VALUES (1) AS t(x) WHERE x > 5",
    ] {
        assert_eq!(rows(sql).await, [["NULL", "NULL"]], "{sql}");
    }
    // Separate queries: skewness(1Y) and skewness('1') currently collide on
    // the engine's internal aggregate name when planned together.
    assert_eq!(rows("SELECT typeof(skewness(1Y))").await, [["double"]]);
    assert_eq!(rows("SELECT skewness('1')").await, [["NULL"]]);
    assert_eq!(rows("SELECT kurtosis(CAST(1 AS FLOAT))").await, [["NULL"]]);
    assert_eq!(
        rows(
            "SELECT g, skewness(x), kurtosis(x) FROM VALUES (1, 1.0D), (1, 2.0D), (1, 7.0D), \
              (2, 3.0D), (2, CAST('NaN' AS DOUBLE)) AS t(g, x) GROUP BY g ORDER BY g"
        )
        .await,
        [
            ["1", "0.6309038567106235", "-1.4999999999999993"],
            ["2", "NaN", "NaN"],
        ]
    );
}

#[tokio::test]
async fn skewness_and_kurtosis_work_as_window_functions() {
    assert_eq!(
        rows(
            "SELECT x, skewness(x) OVER (ORDER BY x), \
              kurtosis(x) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) \
              FROM VALUES (1), (2), (4), (8) AS t(x) ORDER BY x"
        )
        .await,
        [
            ["1", "NULL", "-2.0"],
            ["2", "0.0", "-1.5000000000000009"],
            ["4", "0.3818017741606068", "-1.5000000000000009"],
            ["8", "0.656807734499699", "-2.0"],
        ]
    );
}
