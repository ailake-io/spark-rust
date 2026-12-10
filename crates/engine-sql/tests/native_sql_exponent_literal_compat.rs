//! Spark types numeric literals with an exponent (`1.0E308`, `1e2`) as DOUBLE;
//! only plain fractional literals (`1.5`) are DECIMAL.

use datafusion::arrow::array::Float64Array;
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn exponent_literals_are_double() {
    let batches = NativeSession::new()
        .sql("SELECT 1.0E308 AS a, -1.5e-3 AS b, 1e2 AS c, 2E0 * 3 AS d")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            assert_eq!(column.data_type(), &DataType::Float64);
            column
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0)
        })
        .collect::<Vec<_>>();
    assert_eq!(values, [1.0e308, -1.5e-3, 100.0, 6.0]);
}
