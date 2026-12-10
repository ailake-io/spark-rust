use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// ROWS frame offsets are bare integer literals; the engine's Spark INT
/// literal typing must not wrap them in CAST. Expected values come from
/// Spark 4.3.0 `spark-sql`.
#[tokio::test]
async fn rows_frame_integer_offsets_plan_and_match_spark() {
    let batches = NativeSession::new()
        .sql(
            "SELECT x, sum(x) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS s, \
                typeof(sum(x) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)) AS t, \
                count(x) OVER (ORDER BY x ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS c \
             FROM VALUES (1), (2), (4) AS t(x) ORDER BY x",
        )
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");

    let actual = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(move |row| {
                (0..batch.num_columns())
                    .map(|column| array_value_to_string(batch.column(column), row).unwrap())
                    .collect::<Vec<_>>()
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        [
            ["1", "3", "bigint", "1"],
            ["2", "7", "bigint", "2"],
            ["4", "6", "bigint", "3"],
        ]
    );
}
