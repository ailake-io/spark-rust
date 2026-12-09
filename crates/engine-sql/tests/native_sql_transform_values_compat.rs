use datafusion::arrow::array::{Array, Int32Array, MapArray, StringArray, StringViewArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

fn string_value(array: &dyn Array, index: usize) -> Option<&str> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(index)).then(|| values.value(index))
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(index)).then(|| values.value(index))
    } else {
        panic!("expected string values, got {}", array.data_type());
    }
}

fn int_string_entries(map: &MapArray, row: usize) -> Vec<(i32, Option<String>)> {
    let keys = map
        .keys()
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("transform_values should preserve INT map keys");
    let values = map.values();
    let start = map.value_offsets()[row] as usize;
    let end = map.value_offsets()[row + 1] as usize;
    (start..end)
        .map(|index| {
            (
                keys.value(index),
                string_value(values.as_ref(), index).map(str::to_owned),
            )
        })
        .collect()
}

#[tokio::test]
async fn transform_values_preserves_keys_and_order_and_maps_values() {
    let batches = NativeSession::new()
        .sql(
            "SELECT transform_values(\
                map(CAST(3 AS INT), 'three', CAST(1 AS INT), CAST(NULL AS STRING), CAST(2 AS INT), 'two'), \
                (k, v) -> CASE WHEN v IS NULL THEN CAST(NULL AS STRING) ELSE concat(v, '!') END\
             ) AS transformed, \
             transform_values(CAST(map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<STRING>)) AS MAP<INT, STRING>), (k, v) -> concat(v, '!')) AS empty_map, \
             transform_values(CAST(NULL AS MAP<INT, STRING>), (k, v) -> concat(v, '!')) AS null_map",
        )
        .await
        .expect("transform_values should plan for a map and a two-argument lambda")
        .collect()
        .await
        .expect("transform_values should execute for populated, empty and NULL maps");

    let batch = &batches[0];
    for column in batch.columns() {
        assert!(matches!(column.data_type(), DataType::Map(_, _)));
    }

    let transformed = batch
        .column(0)
        .as_any()
        .downcast_ref::<MapArray>()
        .expect("transform_values should preserve MAP output type");
    assert_eq!(
        int_string_entries(transformed, 0),
        vec![
            (3, Some("three!".to_owned())),
            (1, None),
            (2, Some("two!".to_owned())),
        ],
        "keys and their original entry order are retained while values are transformed"
    );
    let DataType::Map(entries, _) = transformed.data_type() else {
        unreachable!();
    };
    assert!(entries.is_nullable() == false);
    let DataType::Struct(fields) = entries.data_type() else {
        unreachable!();
    };
    assert!(
        fields[1].is_nullable(),
        "lambda NULLs must be representable"
    );

    let empty = batch
        .column(1)
        .as_any()
        .downcast_ref::<MapArray>()
        .expect("empty transform_values result should remain MAP");
    assert!(!empty.is_null(0));
    assert_eq!(empty.value_length(0), 0);

    let null_map = batch
        .column(2)
        .as_any()
        .downcast_ref::<MapArray>()
        .expect("NULL transform_values result should remain MAP");
    assert!(null_map.is_null(0));
}

#[tokio::test]
async fn transform_values_null_lambda_result_does_not_drop_key() {
    let batches = NativeSession::new()
        .sql(
            "SELECT transform_values(map(CAST(7 AS INT), 'keep', CAST(8 AS INT), 'null'), \
                (k, v) -> CASE WHEN v = 'null' THEN CAST(NULL AS STRING) ELSE v END) AS mapped",
        )
        .await
        .expect("transform_values with nullable lambda should plan")
        .collect()
        .await
        .expect("transform_values should preserve entries whose transformed value is NULL");
    let map = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<MapArray>()
        .expect("transform_values should return MAP");
    assert_eq!(
        int_string_entries(map, 0),
        vec![(7, Some("keep".to_owned())), (8, None)]
    );
}
