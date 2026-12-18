use datafusion::arrow::array::{Array, Float64Array, StringArray};
use engine_sql::NativeSession;

/// Spark widens DECIMAL meeting DOUBLE to DOUBLE in VALUES rows and UNION
/// inputs too. Expected values come from Spark 3.5.8 `spark-sql`.
async fn doubles(sql: &str) -> Vec<f64> {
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
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("column should be DOUBLE")
                .clone();
            (0..column.len()).map(move |row| column.value(row))
        })
        .collect()
}

#[tokio::test]
async fn values_rows_widen_decimal_and_double_to_double() {
    let values = doubles("SELECT c FROM (VALUES (1.5), (CAST('NaN' AS DOUBLE))) t(c)").await;
    assert_eq!(values[0], 1.5);
    assert!(values[1].is_nan());
}

#[tokio::test]
async fn union_inputs_widen_decimal_and_double_to_double() {
    let values = doubles("SELECT 1.5 AS c UNION ALL SELECT 1e300D").await;
    assert_eq!(values, vec![1.5, 1e300]);

    let batches = NativeSession::new()
        .sql("SELECT typeof(c) FROM (SELECT 1.5 c UNION ALL SELECT CAST(2 AS DOUBLE)) LIMIT 1")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let types = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(types.value(0), "double");
}
