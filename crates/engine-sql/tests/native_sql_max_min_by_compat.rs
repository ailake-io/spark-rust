use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Expected values come from Spark 4.3.0 `spark-sql --master local[1]`.
async fn rows(sql: &str) -> Vec<Vec<String>> {
    let batches = NativeSession::new()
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
async fn max_by_and_min_by_follow_spark_ties_and_nulls() {
    // The last row wins ties.
    assert_eq!(
        rows("SELECT max_by(x, y), min_by(x, y) FROM VALUES ('a', 10), ('b', 50), ('c', 50), ('d', 10) AS t(x, y)").await,
        [["c", "d"]]
    );
    // NULL orderings are skipped; a NULL value can still be the answer.
    assert_eq!(
        rows("SELECT max_by(x, y), min_by(x, y) FROM VALUES ('a', CAST(NULL AS INT)), (CAST(NULL AS STRING), 5), ('c', 1) AS t(x, y)").await,
        [["NULL", "c"]]
    );
    assert_eq!(
        rows("SELECT max_by(x, y), typeof(max_by(x, y)) FROM VALUES ('a', CAST(NULL AS INT)) AS t(x, y)").await,
        [["NULL", "string"]]
    );
    assert_eq!(
        rows("SELECT max_by(x, y) FROM VALUES ('a', 1) AS t(x, y) WHERE y > 5").await,
        [["NULL"]]
    );
    // NaN orders above every other double.
    assert_eq!(
        rows("SELECT max_by(x, y) FROM VALUES (1, 1.0D), (2, CAST('NaN' AS DOUBLE)), (3, 5.0D) AS t(x, y)").await,
        [["2"]]
    );
}

#[tokio::test]
async fn max_by_and_min_by_with_k_follow_spark_heap_order() {
    assert_eq!(
        rows("SELECT max_by(x, y, 2), min_by(x, y, 3), typeof(max_by(x, y, 2)) FROM VALUES ('a', 10), ('b', 50), ('c', 50), ('d', 10), ('e', CAST(NULL AS INT)) AS t(x, y)").await,
        [["[c, b]", "[a, d, c]", "array<string>"]]
    );
    assert_eq!(
        rows("SELECT max_by(x, y, 5) FROM VALUES ('a', 10), ('b', 50) AS t(x, y)").await,
        [["[b, a]"]]
    );
    assert_eq!(
        rows("SELECT max_by(x, y, 1) FROM VALUES ('a', 10) AS t(x, y) WHERE y > 50").await,
        [["NULL"]]
    );
    let error = NativeSession::new()
        .sql("SELECT max_by(x, y, 0) FROM VALUES ('a', 1) AS t(x, y)")
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect_err("k = 0 is out of range");
    assert!(error.to_string().contains("[1, 100000]"), "{error}");
}

#[tokio::test]
async fn max_by_and_min_by_group_and_window_like_spark() {
    assert_eq!(
        rows("SELECT g, max_by(x, y), min_by(x, y, 2) FROM VALUES (1, 'a', 3), (1, 'b', 1), (2, 'c', 7) AS t(g, x, y) GROUP BY g ORDER BY g").await,
        [["1", "a", "[b, a]"], ["2", "c", "[c]"]]
    );
    assert_eq!(
        rows("SELECT x, max_by(x, y) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM VALUES ('a', 1), ('b', 3), ('c', 2) AS t(x, y) ORDER BY y").await,
        [["a", "a"], ["c", "c"], ["b", "b"]]
    );
}
