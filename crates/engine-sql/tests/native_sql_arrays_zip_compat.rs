use datafusion::arrow::array::{Array, Int32Array, ListArray, StringArray, StructArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn arrays_zip_pads_short_arrays_and_propagates_null_arrays() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                arrays_zip(\
                    array(CAST(10 AS INT), CAST(NULL AS INT), CAST(30 AS INT)), \
                    array('a')\
                ) AS zipped, \
                arrays_zip(array(CAST(1 AS INT)), CAST(NULL AS ARRAY<STRING>)) AS null_input, \
                arrays_zip(CAST(array() AS ARRAY<INT>), array('x')) AS empty_left",
        )
        .await
        .expect("arrays_zip should plan")
        .collect()
        .await
        .expect("arrays_zip should execute");

    let batch = &batches[0];
    let zipped = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("arrays_zip returns ARRAY")
        .value(0);
    let zipped = zipped
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("arrays_zip elements are STRUCTs");
    assert_eq!(zipped.len(), 3);
    assert_eq!(zipped.column_names(), vec!["0", "1"]);

    let integers = zipped
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("first array field is INT");
    let strings = zipped
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("second array field is STRING");
    assert_eq!(integers.value(0), 10);
    assert_eq!(strings.value(0), "a");
    assert!(integers.is_null(1));
    assert!(strings.is_null(1));
    assert_eq!(integers.value(2), 30);
    assert!(strings.is_null(2));

    assert!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("arrays_zip returns ARRAY")
            .is_null(0)
    );

    let empty_left = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("arrays_zip returns ARRAY")
        .value(0);
    let empty_left = empty_left
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("arrays_zip elements are STRUCTs");
    assert_eq!(empty_left.len(), 1);
    assert!(empty_left.column(0).is_null(0));
    assert_eq!(
        empty_left
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("second array field is STRING")
            .value(0),
        "x"
    );
}
