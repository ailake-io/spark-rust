use datafusion::arrow::array::{Array, Int32Array, ListArray};
use engine_sql::NativeSession;

fn values(array: &ListArray, row: usize) -> Vec<Option<i32>> {
    let child = array.value(row);
    let values = child
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("array_insert returns INT elements");
    (0..values.len())
        .map(|index| (!values.is_null(index)).then(|| values.value(index)))
        .collect()
}

#[tokio::test]
async fn array_insert_matches_spark_positive_negative_padding_and_null_rules() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                array_insert(array(CAST(1 AS INT), CAST(2 AS INT), CAST(3 AS INT), CAST(4 AS INT)), 2, 9) AS middle, \
                array_insert(array(CAST(1 AS INT), CAST(2 AS INT), CAST(3 AS INT), CAST(4 AS INT)), 7, 7) AS positive_padding, \
                array_insert(array(CAST(1 AS INT), CAST(2 AS INT), CAST(3 AS INT), CAST(4 AS INT)), -1, 9) AS after_last, \
                array_insert(array(CAST(1 AS INT), CAST(2 AS INT), CAST(3 AS INT), CAST(4 AS INT)), -4, 9) AS negative_position, \
                array_insert(array(CAST(1 AS INT), CAST(2 AS INT), CAST(3 AS INT), CAST(4 AS INT)), -5, 9) AS negative_boundary, \
                array_insert(array(CAST(1 AS INT), CAST(2 AS INT), CAST(3 AS INT), CAST(4 AS INT)), -6, 9) AS negative_padding, \
                array_insert(CAST(NULL AS ARRAY<INT>), 1, 9) AS null_array, \
                array_insert(array(CAST(1 AS INT)), CAST(NULL AS INT), 9) AS null_position, \
                array_insert(array(CAST(1 AS INT)), 1, CAST(NULL AS INT)) AS null_value",
        )
        .await
        .expect("array_insert should plan")
        .collect()
        .await
        .expect("array_insert should execute");

    let batch = &batches[0];
    let arrays = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("array_insert returns ARRAY")
        })
        .collect::<Vec<_>>();

    assert_eq!(
        values(arrays[0], 0),
        [Some(1), Some(9), Some(2), Some(3), Some(4)]
    );
    assert_eq!(
        values(arrays[1], 0),
        [Some(1), Some(2), Some(3), Some(4), None, None, Some(7)]
    );
    assert_eq!(
        values(arrays[2], 0),
        [Some(1), Some(2), Some(3), Some(4), Some(9)]
    );
    assert_eq!(
        values(arrays[3], 0),
        [Some(1), Some(9), Some(2), Some(3), Some(4)]
    );
    assert_eq!(
        values(arrays[4], 0),
        [Some(9), Some(1), Some(2), Some(3), Some(4)]
    );
    assert_eq!(
        values(arrays[5], 0),
        // Spark 4.3: the item first, then the padding.
        [Some(9), None, Some(1), Some(2), Some(3), Some(4)]
    );
    assert!(arrays[6].is_null(0));
    assert!(arrays[7].is_null(0));
    assert_eq!(values(arrays[8], 0), [None, Some(1)]);
}

#[tokio::test]
async fn array_insert_rejects_zero_index() {
    let error = NativeSession::new()
        .sql("SELECT array_insert(array(CAST(1 AS INT)), 0, CAST(2 AS INT))")
        .await
        .expect("array_insert zero index should plan")
        .collect()
        .await
        .expect_err("Spark array_insert rejects index zero");
    assert!(error.to_string().contains("index 0 is invalid"));
}
