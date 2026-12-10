use datafusion::arrow::array::{Array, Float64Array, Int32Array, Int64Array, ListArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn array_constructor_coerces_elements_to_a_shared_spark_type() {
    let batches = NativeSession::new()
        .sql(
            "SELECT array(CAST(1 AS INT), CAST(2 AS BIGINT)) AS widened_integer, \
                    array(CAST(1 AS INT), CAST(2.5 AS DOUBLE)) AS widened_float, \
                    array(CAST(1 AS INT), CAST(NULL AS INT)) AS nullable_values, \
                    array(array(1), array(2, 3)) AS nested_values, \
                    array() AS empty_values",
        )
        .await
        .expect("Spark array arguments should resolve a common element type")
        .collect()
        .await
        .expect("Spark array constructor should execute");

    let batch = &batches[0];
    let widened_integer = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("INT and BIGINT should produce an array");
    assert!(matches!(
        widened_integer.data_type(),
        DataType::List(field) if field.data_type() == &DataType::Int64
    ));
    let integer_values = widened_integer.value(0);
    let integers = integer_values
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(integers.values(), &[1, 2]);

    let widened_float = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("INT and DOUBLE should produce an array");
    let float_values = widened_float.value(0);
    let floats = float_values
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(floats.values(), &[1.0, 2.5]);

    let nullable = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let nullable_values = nullable.value(0);
    let values = nullable_values
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(values.value(0), 1);
    assert!(values.is_null(1));

    let nested = batch
        .column(3)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array should support nested array elements");
    let nested_values = nested.value(0);
    let inner = nested_values.as_any().downcast_ref::<ListArray>().unwrap();
    let first_inner = inner.value(0);
    let second_inner = inner.value(1);
    assert_eq!(
        first_inner
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values(),
        &[1]
    );
    assert_eq!(
        second_inner
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values(),
        &[2, 3]
    );

    let empty = batch
        .column(4)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("zero-argument array should return an empty ARRAY");
    assert_eq!(empty.value_length(0), 0);
}
