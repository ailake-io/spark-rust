use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Expected values come from Spark 4.3.0 `spark-sql --master local[1]`.
/// Spark returns its HashSet iteration order, which is unspecified; the
/// engine sorts, which matches these small-integer cases.
async fn first(sql: &str) -> Vec<String> {
    let batches = NativeSession::new()
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql} should plan: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql} should execute: {error}"));
    let batch = &batches[0];
    batch
        .columns()
        .iter()
        .map(|column| array_value_to_string(column, 0).unwrap())
        .collect()
}

#[tokio::test]
async fn collect_union_matches_spark() {
    assert_eq!(
        first("SELECT collect_union(col) FROM VALUES (array(1, 2)), (array(2, 3)), (array(1)) AS tab(col)").await,
        ["[1, 2, 3]"]
    );
    assert_eq!(
        first("SELECT collect_union(col) FROM VALUES (array(3, 1)), (array(2, 3)), (array(1, 5, 1)) AS tab(col)").await,
        ["[1, 2, 3, 5]"]
    );
    // NULL arrays and NULL elements are skipped.
    assert_eq!(
        first("SELECT collect_union(col), typeof(collect_union(col)) FROM VALUES (array(1, NULL)), (CAST(NULL AS ARRAY<INT>)), (array(NULL, 2)) AS tab(col)").await,
        ["[1, 2]", "array<int>"]
    );
    // No elements is an empty array, not NULL.
    assert_eq!(
        first("SELECT collect_union(col) FROM VALUES (CAST(NULL AS ARRAY<INT>)) AS tab(col)").await,
        ["[]"]
    );
    assert_eq!(
        first("SELECT collect_union(col) FROM VALUES (array(1)) AS tab(col) WHERE size(col) > 5")
            .await,
        ["[]"]
    );
    // -0.0 and 0.0, and all NaNs, are one element each.
    assert_eq!(
        first("SELECT collect_union(col) FROM VALUES (array(CAST('NaN' AS DOUBLE), 0.0D)), (array(CAST('NaN' AS DOUBLE), -0.0D)) AS tab(col)").await,
        ["[0.0, NaN]"]
    );
    assert_eq!(
        first("SELECT collect_union(col) FROM VALUES (array('b')), (array('a', 'b')) AS tab(col)")
            .await,
        ["[a, b]"]
    );
}
