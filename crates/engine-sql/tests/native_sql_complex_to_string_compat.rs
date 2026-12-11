use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// `CAST(<array|map|struct> AS STRING)`. Expected values come from Spark
/// 4.3.0 `spark-sql`.
#[tokio::test]
async fn complex_casts_to_string_match_spark() {
    let cases = [
        ("CAST(map(1, 'a', 2, 'b') AS STRING)", "{1 -> a, 2 -> b}"),
        ("CAST(named_struct('x', 1, 'y', 'b') AS STRING)", "{1, b}"),
        ("CAST(array(1, NULL, 3) AS STRING)", "[1, null, 3]"),
        ("CAST(map('k', array(1, 2)) AS STRING)", "{k -> [1, 2]}"),
        (
            "CAST(named_struct('x', NULL, 'y', map(1, NULL)) AS STRING)",
            "{null, {1 -> null}}",
        ),
        ("CAST(array(array(1), NULL) AS STRING)", "[[1], null]"),
    ];
    let select = cases
        .iter()
        .enumerate()
        .map(|(index, (expression, _))| format!("{expression} AS c{index}"))
        .collect::<Vec<_>>()
        .join(", ");
    let batches = NativeSession::new()
        .sql(&format!("SELECT {select}"))
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
    for (index, (expression, expected)) in cases.iter().enumerate() {
        let value = array_value_to_string(batches[0].column(index), 0).unwrap();
        assert_eq!(value, *expected, "{expression}");
    }
}

#[tokio::test]
async fn complex_column_casts_keep_rows_and_nulls() {
    let batches = NativeSession::new()
        .sql(
            "SELECT CAST(a AS STRING) AS s FROM \
                (SELECT array(1, 2) AS a UNION ALL SELECT CAST(NULL AS ARRAY<INT>)) \
             ORDER BY s NULLS LAST",
        )
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
    let column = batches[0].column(0);
    assert_eq!(array_value_to_string(column, 0).unwrap(), "[1, 2]");
    assert!(column.is_null(1));
}
