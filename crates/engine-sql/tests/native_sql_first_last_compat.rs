use datafusion::arrow::array::{Array, Int32Array};
use engine_sql::NativeSession;

#[tokio::test]
async fn first_and_last_respect_nulls_unless_ignore_null_is_true() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                first(value) AS first_respecting_nulls, \
                first(value, true) AS first_ignoring_nulls, \
                last(value) AS last_respecting_nulls, \
                last(value, true) AS last_ignoring_nulls \
             FROM VALUES \
                (CAST(NULL AS INT)), \
                (CAST(5 AS INT)), \
                (CAST(NULL AS INT)) AS t(value)",
        )
        .await
        .expect("first/last SQL should plan")
        .collect()
        .await
        .expect("first/last SQL should execute");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("first and last should preserve input INT type")
        })
        .collect::<Vec<_>>();
    assert!(values[0].is_null(0));
    assert_eq!(values[1].value(0), 5);
    assert!(values[2].is_null(0));
    assert_eq!(values[3].value(0), 5);
}

#[tokio::test]
async fn first_and_last_return_null_for_empty_input() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                first(value) AS first_value, \
                last(value) AS last_value, \
                first(value, true) AS first_non_null, \
                last(value, true) AS last_non_null \
             FROM (SELECT CAST(NULL AS INT) AS value WHERE FALSE) AS t",
        )
        .await
        .expect("empty first/last SQL should plan")
        .collect()
        .await
        .expect("empty first/last SQL should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    for column in batch.columns() {
        let values = column
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("first and last should preserve input INT type");
        assert!(values.is_null(0));
    }
}
