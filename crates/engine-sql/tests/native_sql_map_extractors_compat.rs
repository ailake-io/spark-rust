use datafusion::arrow::array::{Array, Int32Array, ListArray, StringArray, StringViewArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn map_extractors_preserve_entries_and_null_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                map_keys(map(CAST(2 AS INT), 'b', CAST(1 AS INT), 'a')) AS keys, \
                map_values(map(CAST(2 AS INT), 'b', CAST(1 AS INT), 'a')) AS values, \
                map_values(map(CAST(1 AS INT), CAST(NULL AS STRING), CAST(2 AS INT), 'b')) AS null_value, \
                map_keys(map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<STRING>))) AS empty_keys, \
                map_values(CAST(NULL AS MAP<INT, STRING>)) AS null_values",
        )
        .await
        .expect("map extractors should plan")
        .collect()
        .await
        .expect("map extractors should execute");

    let batch = &batches[0];
    let key_field = match batch.column(0).data_type() {
        datafusion::arrow::datatypes::DataType::List(field) => field,
        other => panic!("map_keys should return ARRAY<INT>, got {other}"),
    };
    assert_eq!(
        key_field.data_type(),
        &datafusion::arrow::datatypes::DataType::Int32
    );
    // Spark's map_keys reports containsNull = true.
    assert!(key_field.is_nullable());
    let value_field = match batch.column(1).data_type() {
        datafusion::arrow::datatypes::DataType::List(field) => field,
        other => panic!("map_values should return ARRAY<STRING>, got {other}"),
    };
    assert!(matches!(
        value_field.data_type(),
        datafusion::arrow::datatypes::DataType::Utf8
            | datafusion::arrow::datatypes::DataType::Utf8View
    ));
    // So does map_values (`ArrayType(valueType)`).
    assert!(value_field.is_nullable());

    let keys = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let key_values = keys.values().as_any().downcast_ref::<Int32Array>().unwrap();
    let mut observed_keys = key_values.values().to_vec();
    observed_keys.sort_unstable();
    assert_eq!(observed_keys, [1, 2]);

    let values = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let values_array = values.values();
    let value_items: Vec<Option<String>> =
        if let Some(items) = values_array.as_any().downcast_ref::<StringArray>() {
            (0..items.len())
                .map(|i| (!items.is_null(i)).then(|| items.value(i).to_owned()))
                .collect()
        } else {
            let items = values_array
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            (0..items.len())
                .map(|i| (!items.is_null(i)).then(|| items.value(i).to_owned()))
                .collect()
        };
    let mut observed_values = value_items;
    observed_values.sort();
    assert_eq!(observed_values, [Some("a".into()), Some("b".into())]);

    let null_value = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert!(matches!(
        null_value.data_type(),
        datafusion::arrow::datatypes::DataType::List(field) if field.is_nullable()
    ));
    assert!(null_value.values().is_null(0));
    let null_value_items = null_value
        .values()
        .as_any()
        .downcast_ref::<StringViewArray>();
    if let Some(items) = null_value_items {
        assert!(items.is_null(0));
    } else {
        assert!(
            null_value
                .values()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .is_null(0)
        );
    }

    let empty = batch
        .column(3)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert_eq!(empty.value_length(0), 0);
    let null = batch
        .column(4)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert!(null.is_null(0));
}
