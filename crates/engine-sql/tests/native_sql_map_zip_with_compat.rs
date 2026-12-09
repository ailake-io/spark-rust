use datafusion::arrow::array::{Array, Int32Array, MapArray, StringArray, StringViewArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;
use std::collections::HashMap;

fn string_at(array: &dyn Array, index: usize) -> Option<String> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(index)).then(|| values.value(index).to_owned())
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(index)).then(|| values.value(index).to_owned())
    } else {
        panic!("expected string map values, got {}", array.data_type());
    }
}

fn int_string_entries(map: &MapArray, row: usize) -> HashMap<i32, Option<String>> {
    let keys = map
        .keys()
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("map_zip_with should return INT keys");
    let values = map.values();
    let start = map.value_offsets()[row] as usize;
    let end = map.value_offsets()[row + 1] as usize;
    (start..end)
        .map(|index| (keys.value(index), string_at(values.as_ref(), index)))
        .collect()
}

#[tokio::test]
async fn map_zip_with_unions_keys_and_passes_null_for_missing_values() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                map_zip_with(\
                    map(CAST(1 AS INT), 'left-one', CAST(2 AS INT), 'left-two'), \
                    map(CAST(2 AS INT), 'right-two', CAST(3 AS INT), 'right-three'), \
                    (k, left_value, right_value) -> concat(\
                        coalesce(left_value, '<missing-left>'), ':', \
                        coalesce(right_value, '<missing-right>'))) AS zipped, \
                map_zip_with(\
                    map(CAST(1 AS INT), 'left-one'), \
                    map(CAST(2 AS INT), 'right-two'), \
                    (k, left_value, right_value) -> CAST(NULL AS STRING)) AS null_values",
        )
        .await
        .expect("map_zip_with should plan for two maps and a three-argument lambda")
        .collect()
        .await
        .expect("map_zip_with should execute on overlapping and disjoint keys");

    let batch = &batches[0];
    assert!(matches!(batch.column(0).data_type(), DataType::Map(_, _)));
    assert!(matches!(batch.column(1).data_type(), DataType::Map(_, _)));
    let zipped = batch
        .column(0)
        .as_any()
        .downcast_ref::<MapArray>()
        .expect("map_zip_with should preserve MAP output type");
    assert_eq!(
        int_string_entries(zipped, 0),
        HashMap::from([
            (1, Some("left-one:<missing-right>".to_owned())),
            (2, Some("left-two:right-two".to_owned())),
            (3, Some("<missing-left>:right-three".to_owned())),
        ])
    );

    let null_values = batch
        .column(1)
        .as_any()
        .downcast_ref::<MapArray>()
        .expect("map_zip_with should preserve MAP output type");
    assert_eq!(null_values.value_length(0), 2);
    assert_eq!(
        int_string_entries(null_values, 0),
        HashMap::from([(1, None), (2, None)])
    );
}

#[tokio::test]
async fn map_zip_with_propagates_null_maps_and_preserves_empty_maps() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                map_zip_with(\
                    CAST(NULL AS MAP<INT, STRING>), \
                    map(CAST(1 AS INT), 'right'), \
                    (k, left_value, right_value) -> coalesce(left_value, right_value)) AS null_left, \
                map_zip_with(\
                    map(CAST(1 AS INT), 'left'), \
                    CAST(NULL AS MAP<INT, STRING>), \
                    (k, left_value, right_value) -> coalesce(left_value, right_value)) AS null_right, \
                map_zip_with(\
                    CAST(map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<STRING>)) AS MAP<INT, STRING>), \
                    map(CAST(2 AS INT), 'right'), \
                    (k, left_value, right_value) -> coalesce(left_value, right_value)) AS empty_left, \
                map_zip_with(\
                    map(CAST(1 AS INT), 'left'), \
                    CAST(map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<STRING>)) AS MAP<INT, STRING>), \
                    (k, left_value, right_value) -> coalesce(left_value, right_value)) AS empty_right, \
                map_zip_with(\
                    CAST(map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<STRING>)) AS MAP<INT, STRING>), \
                    CAST(map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<STRING>)) AS MAP<INT, STRING>), \
                    (k, left_value, right_value) -> coalesce(left_value, right_value)) AS both_empty",
        )
        .await
        .expect("map_zip_with should plan for NULL and empty maps")
        .collect()
        .await
        .expect("map_zip_with should execute for NULL and empty maps");

    let batch = &batches[0];
    let maps = batch
        .columns()
        .iter()
        .map(|column| {
            assert!(matches!(column.data_type(), DataType::Map(_, _)));
            column
                .as_any()
                .downcast_ref::<MapArray>()
                .expect("map_zip_with should return MAP")
        })
        .collect::<Vec<_>>();
    assert!(maps[0].is_null(0));
    assert!(maps[1].is_null(0));
    assert_eq!(
        int_string_entries(maps[2], 0),
        HashMap::from([(2, Some("right".to_owned()))])
    );
    assert_eq!(
        int_string_entries(maps[3], 0),
        HashMap::from([(1, Some("left".to_owned()))])
    );
    assert!(!maps[4].is_null(0));
    assert_eq!(maps[4].value_length(0), 0);
}
