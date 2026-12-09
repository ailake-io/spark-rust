use datafusion::arrow::array::{Array, Int32Array, Int64Array};
use engine_sql::NativeSession;

#[tokio::test]
async fn aggregate_handles_finish_empty_null_arrays_and_typed_state() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                aggregate(array(1, 2, 3), 0, (acc, x) -> acc + x, acc -> acc * 10) AS finished, \
                aggregate(CAST(array() AS ARRAY<INT>), 7, (acc, x) -> acc + x, acc -> acc * 2) AS empty_finished, \
                aggregate(CAST(NULL AS ARRAY<INT>), 7, (acc, x) -> acc + x, acc -> acc * 2) AS null_array, \
                aggregate(array(1, 2), CAST(0 AS BIGINT), (acc, x) -> acc + x, acc -> acc) AS bigint_state, \
                aggregate(array(1, CAST(NULL AS INT), 3), 0, (acc, x) -> acc + IF(x IS NULL, 1, 0)) AS null_element_count",
        )
        .await
        .expect("aggregate should plan")
        .collect()
        .await
        .expect("aggregate should execute");

    let batch = &batches[0];
    let int_value = |index| {
        batch
            .column(index)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("aggregate INT state should return INT")
    };
    let bigint = batch
        .column(3)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("BIGINT accumulator should remain BIGINT");

    assert_eq!(int_value(0).value(0), 60);
    assert_eq!(int_value(1).value(0), 14);
    assert!(int_value(2).is_null(0));
    assert_eq!(bigint.value(0), 3);
    // Spark passes NULL array elements into the merge lambda. They are not
    // dropped before evaluating the lambda.
    assert_eq!(int_value(4).value(0), 1);
}

#[tokio::test]
async fn reduce_alias_preserves_null_elements_and_initial_state_on_empty_array() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                reduce(array(1, CAST(NULL AS INT), 3), 0, (acc, x) -> IF(x IS NULL, acc + 10, acc + x)) AS null_element, \
                reduce(CAST(array() AS ARRAY<INT>), 7, (acc, x) -> acc + x) AS empty_array, \
                reduce(CAST(NULL AS ARRAY<INT>), 7, (acc, x) -> acc + x) AS null_array",
        )
        .await
        .expect("reduce should resolve to aggregate")
        .collect()
        .await
        .expect("reduce should execute");

    let values = batches[0]
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("reduce should return INT")
        })
        .collect::<Vec<_>>();
    assert_eq!(values[0].value(0), 14);
    assert_eq!(values[1].value(0), 7);
    assert!(values[2].is_null(0));
}

#[tokio::test]
async fn aggregate_try_add_returns_null_on_integer_overflow() {
    let batches = NativeSession::new()
        .sql("SELECT aggregate(array(2147483647, 1), 0, (acc, x) -> try_add(acc, x)) AS overflowed")
        .await
        .expect("aggregate with try_add should plan")
        .collect()
        .await
        .expect("try_add should preserve its NULL-on-overflow behavior inside aggregate");
    let value = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("overflow accumulator should remain INT");
    assert!(value.is_null(0));
}
