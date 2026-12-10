use datafusion::arrow::array::{Array, Int32Array};
use engine_sql::NativeSession;

#[tokio::test]
async fn datediff_matches_date_diff_for_dates_timestamps_nulls_and_direction() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT date_diff(DATE '2024-01-03', DATE '2024-01-01') AS date_diff_forward, datediff(DATE '2024-01-03', DATE '2024-01-01') AS forward, datediff(DATE '2024-01-01', DATE '2024-01-03') AS reverse, datediff(TIMESTAMP '2024-01-03 00:01:00', TIMESTAMP '2024-01-01 23:59:00') AS timestamp_days, datediff(DATE '2024-01-03', TIMESTAMP '2024-01-01 23:59:00') AS mixed_days, datediff(CAST(NULL AS DATE), DATE '2024-01-01') AS null_end, datediff(DATE '2024-01-03', CAST(NULL AS DATE)) AS null_start")
        .await
        .expect("datediff should plan")
        .collect()
        .await
        .expect("datediff should execute");
    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("datediff returns INT")
        })
        .collect::<Vec<_>>();
    assert_eq!(values[0].value(0), 2);
    assert_eq!(values[1].value(0), 2);
    assert_eq!(values[2].value(0), -2);
    assert_eq!(values[3].value(0), 2);
    assert_eq!(values[4].value(0), 2);
    assert!(values[5].is_null(0));
    assert!(values[6].is_null(0));
}
