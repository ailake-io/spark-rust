use datafusion::arrow::array::{Array, Float64Array, Int32Array, StringArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn array_min_max_match_spark_null_ordering_nan_and_element_ordering() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                array_min(array(CAST(3 AS INT), CAST(NULL AS INT), CAST(-1 AS INT))) AS min_int, \
                array_max(array(CAST(3 AS INT), CAST(NULL AS INT), CAST(-1 AS INT))) AS max_int, \
                array_min(CAST(array() AS ARRAY<INT>)) AS empty_min, \
                array_max(CAST(NULL AS ARRAY<INT>)) AS null_max, \
                array_min(array(CAST('NaN' AS DOUBLE), CAST(1.0 AS DOUBLE))) AS min_double, \
                array_max(array(CAST(1.0 AS DOUBLE), CAST('NaN' AS DOUBLE))) AS max_double, \
                array_min(array('z', 'a', 'm')) AS min_string, \
                array_max(array('z', 'a', 'm')) AS max_string, \
                array_min(array(CAST(NULL AS INT))) AS all_null_min",
        )
        .await
        .expect("array_min/array_max should plan")
        .collect()
        .await
        .expect("array_min/array_max should execute");

    let batch = &batches[0];
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("INT result")
            .value(0),
        -1
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("INT result")
            .value(0),
        3
    );
    assert!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("INT result")
            .is_null(0)
    );
    assert!(
        batch
            .column(3)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("INT result")
            .is_null(0)
    );

    let min_double = batch
        .column(4)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("DOUBLE result");
    let max_double = batch
        .column(5)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("DOUBLE result");
    assert_eq!(min_double.value(0), 1.0);
    assert!(max_double.value(0).is_nan());

    assert_eq!(
        batch
            .column(6)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("STRING result")
            .value(0),
        "a"
    );
    assert_eq!(
        batch
            .column(7)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("STRING result")
            .value(0),
        "z"
    );
    assert!(
        batch
            .column(8)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("INT result")
            .is_null(0)
    );
}
