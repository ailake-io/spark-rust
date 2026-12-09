use datafusion::common::ScalarValue;
use engine_sql::NativeSession;

#[tokio::test]
async fn common_spark_window_functions_execute_with_order_and_ties() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT x, row_number() OVER (ORDER BY x) AS rn, rank() OVER (ORDER BY x) AS r, dense_rank() OVER (ORDER BY x) AS dr, lag(x) OVER (ORDER BY x) AS prev, lead(x) OVER (ORDER BY x) AS next, percent_rank() OVER (ORDER BY x) AS pr, cume_dist() OVER (ORDER BY x) AS cd, ntile(2) OVER (ORDER BY x) AS bucket, lag(x, 2, -1) OVER (ORDER BY x) AS prev2, lead(x, 2, -1) OVER (ORDER BY x) AS next2 FROM (SELECT 10 AS x UNION ALL SELECT 10 AS x UNION ALL SELECT 30 AS x)")
        .await
        .expect("window query should plan")
        .collect()
        .await
        .expect("window query should execute");
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        3
    );

    let actual = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| {
                batch
                    .columns()
                    .iter()
                    .map(|column| ScalarValue::try_from_array(column, row).unwrap())
                    .collect::<Vec<_>>()
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        vec![
            vec![
                ScalarValue::Int64(Some(10)),
                ScalarValue::UInt64(Some(1)),
                ScalarValue::UInt64(Some(1)),
                ScalarValue::UInt64(Some(1)),
                ScalarValue::Int64(None),
                ScalarValue::Int64(Some(10)),
                ScalarValue::Float64(Some(0.0)),
                ScalarValue::Float64(Some(2.0 / 3.0)),
                ScalarValue::UInt64(Some(1)),
                ScalarValue::Int64(Some(-1)),
                ScalarValue::Int64(Some(30)),
            ],
            vec![
                ScalarValue::Int64(Some(10)),
                ScalarValue::UInt64(Some(2)),
                ScalarValue::UInt64(Some(1)),
                ScalarValue::UInt64(Some(1)),
                ScalarValue::Int64(Some(10)),
                ScalarValue::Int64(Some(30)),
                ScalarValue::Float64(Some(0.0)),
                ScalarValue::Float64(Some(2.0 / 3.0)),
                ScalarValue::UInt64(Some(1)),
                ScalarValue::Int64(Some(-1)),
                ScalarValue::Int64(Some(-1)),
            ],
            vec![
                ScalarValue::Int64(Some(30)),
                ScalarValue::UInt64(Some(3)),
                ScalarValue::UInt64(Some(3)),
                ScalarValue::UInt64(Some(2)),
                ScalarValue::Int64(Some(10)),
                ScalarValue::Int64(None),
                ScalarValue::Float64(Some(1.0)),
                ScalarValue::Float64(Some(1.0)),
                ScalarValue::UInt64(Some(2)),
                ScalarValue::Int64(Some(10)),
                ScalarValue::Int64(Some(-1)),
            ],
        ]
    );
}
