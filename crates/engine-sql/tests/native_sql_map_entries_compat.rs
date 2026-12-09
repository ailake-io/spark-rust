use datafusion::arrow::array::{
    Array, Int32Array, ListArray, StringArray, StringViewArray, StructArray,
};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

fn string_value(array: &dyn Array, row: usize) -> Option<&str> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else {
        panic!("expected a string array, got {}", array.data_type());
    }
}

#[tokio::test]
async fn map_entries_returns_key_value_structs_and_preserves_null_and_empty_maps() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                map_entries(map(2, 'b', 1, CAST(NULL AS STRING))) AS entries, \
                map_entries(map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<STRING>))) AS empty_entries, \
                map_entries(CAST(NULL AS MAP<INT, STRING>)) AS null_entries",
        )
        .await
        .expect("map_entries should plan for MAP input")
        .collect()
        .await
        .expect("map_entries should execute for populated, empty and NULL maps");

    let batch = &batches[0];
    let DataType::List(item_field) = batch.column(0).data_type() else {
        panic!(
            "map_entries should return ARRAY, got {}",
            batch.column(0).data_type()
        );
    };
    let DataType::Struct(item_fields) = item_field.data_type() else {
        panic!(
            "map_entries should return ARRAY<STRUCT>, got {}",
            item_field.data_type()
        );
    };
    assert_eq!(item_fields[0].name(), "key");
    assert_eq!(item_fields[1].name(), "value");

    let entries = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("map_entries returns ARRAY of structs");
    assert!(!entries.is_null(0));
    let entry_values = entries.value(0);
    let structs = entry_values
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("array elements are key/value structs");
    let keys = structs
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("map keys keep their INT type");
    let mut observed = (0..structs.len())
        .map(|row| {
            (
                keys.value(row),
                string_value(structs.column(1).as_ref(), row).map(str::to_owned),
            )
        })
        .collect::<Vec<_>>();
    observed.sort_by_key(|entry| entry.0);
    assert_eq!(observed, vec![(1, None), (2, Some("b".to_owned()))]);

    let empty = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("empty map also returns an array");
    assert!(!empty.is_null(0));
    assert_eq!(empty.value_length(0), 0);

    let null = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("NULL map result retains the array output type");
    assert!(null.is_null(0));
}
