use datafusion::arrow::array::{Array, Int32Array};
use engine_sql::NativeSession;

#[tokio::test]
async fn get_uses_zero_based_index_and_nulls_out_of_bounds() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                get(array(CAST(10 AS INT), CAST(20 AS INT), CAST(30 AS INT)), 0) AS first, \
                get(array(CAST(10 AS INT), CAST(20 AS INT), CAST(30 AS INT)), 2) AS last, \
                get(array(CAST(10 AS INT), CAST(20 AS INT), CAST(30 AS INT)), -1) AS negative, \
                get(array(CAST(10 AS INT), CAST(20 AS INT), CAST(30 AS INT)), 3) AS too_large, \
                get(array(CAST(10 AS INT), CAST(NULL AS INT), CAST(30 AS INT)), 1) AS null_element, \
                get(CAST(NULL AS ARRAY<INT>), 0) AS null_array, \
                get(array(CAST(10 AS INT), CAST(20 AS INT), CAST(30 AS INT)), CAST(NULL AS INT)) AS null_index",
        )
        .await
        .expect("get should plan")
        .collect()
        .await
        .expect("get should execute");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap_or_else(|| panic!("get should return INT, got {}", column.data_type()))
        })
        .collect::<Vec<_>>();

    assert_eq!(values[0].value(0), 10);
    assert_eq!(values[1].value(0), 30);
    assert!(values[2].is_null(0));
    assert!(values[3].is_null(0));
    assert!(values[4].is_null(0));
    assert!(values[5].is_null(0));
    assert!(values[6].is_null(0));
}
