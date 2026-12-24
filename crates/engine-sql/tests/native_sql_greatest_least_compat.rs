use datafusion::arrow::array::{Array, Float64Array, Int32Array, StringArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn greatest_and_least_skip_nulls_and_return_null_when_all_inputs_are_null() {
    let session = NativeSession::new();
    let batches = session
        .sql(
            "SELECT greatest(a, b, c) AS greatest_value, least(a, b, c) AS least_value \
             FROM VALUES \
                (CAST(3 AS INT), CAST(NULL AS INT), CAST(4 AS INT)), \
                (CAST(NULL AS INT), CAST(7 AS INT), CAST(2 AS INT)), \
                (CAST(NULL AS INT), CAST(NULL AS INT), CAST(NULL AS INT)) \
             AS t(a, b, c)",
        )
        .await
        .expect("greatest/least should plan")
        .collect()
        .await
        .expect("greatest/least should skip individual NULL arguments");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 3);
    assert_eq!(batch.column(0).data_type(), &DataType::Int32);
    assert_eq!(batch.column(1).data_type(), &DataType::Int32);

    let greatest = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("greatest should preserve INT type");
    let least = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("least should preserve INT type");

    assert_eq!(greatest.value(0), 4);
    assert_eq!(least.value(0), 3);
    assert_eq!(greatest.value(1), 7);
    assert_eq!(least.value(1), 2);
    assert!(greatest.is_null(2));
    assert!(least.is_null(2));
}

#[tokio::test]
async fn greatest_and_least_apply_spark_numeric_coercion() {
    let session = NativeSession::new();
    let batches = session
        .sql(
            "SELECT greatest(CAST(2 AS INT), CAST(2.75 AS DOUBLE)) AS greatest_value, \
                    least(CAST(2 AS INT), CAST(2.75 AS DOUBLE)) AS least_value",
        )
        .await
        .expect("mixed numeric greatest/least should plan")
        .collect()
        .await
        .expect("mixed numeric greatest/least should execute");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Float64);
    assert_eq!(batch.column(1).data_type(), &DataType::Float64);

    let greatest = batch
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("greatest common type should be DOUBLE");
    let least = batch
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("least common type should be DOUBLE");
    assert_eq!(greatest.value(0), 2.75);
    assert_eq!(least.value(0), 2.0);
}

#[tokio::test]
async fn greatest_and_least_compare_strings_lexicographically() {
    let session = NativeSession::new();
    let batches = session
        .sql(
            "SELECT greatest(a, b, c) AS greatest_value, least(a, b, c) AS least_value \
             FROM VALUES ('spark', 'sql', 'rust'), ('café', 'cafe', 'caff') \
             AS t(a, b, c)",
        )
        .await
        .expect("string greatest/least should plan")
        .collect()
        .await
        .expect("string greatest/least should execute");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Utf8);
    assert_eq!(batch.column(1).data_type(), &DataType::Utf8);

    let greatest = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("greatest string result");
    let least = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("least string result");
    assert_eq!(
        greatest.iter().collect::<Vec<_>>(),
        vec![Some("sql"), Some("café")]
    );
    assert_eq!(
        least.iter().collect::<Vec<_>>(),
        vec![Some("rust"), Some("cafe")]
    );
}
