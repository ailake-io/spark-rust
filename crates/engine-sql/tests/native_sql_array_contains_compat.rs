use datafusion::arrow::array::{Array, BooleanArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn array_contains_matches_spark_null_empty_and_nan_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                array_contains(array(CAST(NULL AS INT)), 1) AS null_only_no_match, \
                array_contains(array(CAST(NULL AS INT)), CAST(NULL AS INT)) AS null_needle, \
                array_contains(array(CAST(1 AS INT), CAST(NULL AS INT)), 1) AS match_before_null, \
                array_contains(array(CAST(1 AS INT), CAST(NULL AS INT)), 2) AS no_match_with_null, \
                array_contains(array(CAST(1 AS INT)), 2) AS ordinary_no_match, \
                array_contains(CAST(NULL AS ARRAY<INT>), 1) AS null_array, \
                array_contains(CAST(array() AS ARRAY<INT>), 1) AS empty_array, \
                array_contains(array(CAST('NaN' AS DOUBLE)), CAST('NaN' AS DOUBLE)) AS nan_matches, \
                array_contains(array(1), CAST(1.34 AS DOUBLE)) AS widened_non_match, \
                array_contains(array(1), CAST(1.0 AS DOUBLE)) AS widened_match",
        )
        .await
        .expect("array_contains compatibility query should plan")
        .collect()
        .await
        .expect("array_contains compatibility query should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 10);
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Boolean);
    }
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("array_contains returns BOOLEAN")
        })
        .collect::<Vec<_>>();

    assert!(values[0].is_null(0));
    assert!(values[1].is_null(0));
    assert_eq!(values[2].value(0), true);
    assert!(values[3].is_null(0));
    assert_eq!(values[4].value(0), false);
    assert!(values[5].is_null(0));
    assert_eq!(values[6].value(0), false);
    assert_eq!(values[7].value(0), true);
    assert_eq!(values[8].value(0), false);
    assert_eq!(values[9].value(0), true);
}

#[tokio::test]
async fn array_contains_rejects_lossy_numeric_string_coercion() {
    assert!(
        NativeSession::new()
            .sql("SELECT array_contains(array(1), '1')")
            .await
            .is_err(),
        "Spark does not implicitly coerce STRING to an array's numeric element type"
    );
}

#[tokio::test]
async fn array_contains_rejects_untyped_null_value() {
    assert!(
        NativeSession::new()
            .sql("SELECT array_contains(array(1), NULL)")
            .await
            .is_err(),
        "Spark requires a typed NULL value for array_contains"
    );
}

#[tokio::test]
async fn array_contains_compares_nested_struct_values() {
    let batches = NativeSession::new()
        .sql(
            "SELECT array_contains( \
                array( \
                    named_struct('id', CAST(1 AS INT), 'label', 'first'), \
                    named_struct('id', CAST(2 AS INT), 'label', CAST(NULL AS STRING)) \
                ), \
                named_struct('id', CAST(2 AS INT), 'label', CAST(NULL AS STRING)) \
             ) AS found",
        )
        .await
        .expect("array_contains over STRUCT values should plan")
        .collect()
        .await
        .expect("array_contains over STRUCT values should execute");

    let found = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .expect("array_contains returns BOOLEAN");
    assert_eq!(found.value(0), true);
}
