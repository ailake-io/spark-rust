use datafusion::arrow::array::{Array, Int32Array, ListArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn array_append_and_prepend_match_spark_null_and_order_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                array_append(array(CAST(1 AS INT), CAST(NULL AS INT)), CAST(3 AS INT)) AS appended, \
                array_prepend(array(CAST(1 AS INT), CAST(NULL AS INT)), CAST(0 AS INT)) AS prepended, \
                array_append(CAST(NULL AS ARRAY<INT>), CAST(3 AS INT)) AS null_append, \
                array_prepend(array(CAST(1 AS INT)), CAST(NULL AS INT)) AS null_element, \
                array_append(array(CAST(1 AS INT)), CAST(2 AS BIGINT)) AS widened_append, \
                array_prepend(array(CAST(1 AS INT)), CAST(0 AS BIGINT)) AS widened_prepend",
        )
        .await
        .expect("array append/prepend should plan")
        .collect()
        .await
        .expect("array append/prepend should execute");

    let batch = &batches[0];
    let arrays = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("array append/prepend returns ARRAY")
        })
        .collect::<Vec<_>>();

    let appended = arrays[0].value(0);
    assert_eq!(
        appended
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("INT array")
            .values(),
        &[1, 0, 3]
    );
    assert!(appended.is_null(1));

    let prepended = arrays[1].value(0);
    let prepended = prepended
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT array");
    assert_eq!(prepended.value(0), 0);
    assert_eq!(prepended.value(1), 1);
    assert!(prepended.is_null(2));

    assert!(arrays[2].is_null(0));
    let null_element = arrays[3].value(0);
    assert!(null_element.is_null(0));
    assert_eq!(
        null_element
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("INT array")
            .value(1),
        1
    );

    for (index, expected) in [(4, &[1_i64, 2][..]), (5, &[0_i64, 1][..])] {
        let array = batch
            .column(index)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let values = array.value(0);
        let values = values
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .unwrap();
        assert_eq!(values.values(), expected);
    }
}
