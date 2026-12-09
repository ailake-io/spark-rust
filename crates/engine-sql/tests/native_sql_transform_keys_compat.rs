use datafusion::arrow::array::{Array, Int32Array, MapArray, StringArray, StringViewArray};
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
        .expect("transform_keys should produce INT map keys");
    let values = map.values();
    let start = map.value_offsets()[row] as usize;
    let end = map.value_offsets()[row + 1] as usize;
    (start..end)
        .map(|index| (keys.value(index), string_at(values.as_ref(), index)))
        .collect()
}

#[tokio::test]
async fn transform_keys_preserves_values_nulls_empty_and_null_maps() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                transform_keys(map(CAST(1 AS INT), 'one', CAST(2 AS INT), CAST(NULL AS STRING)), (k, v) -> k + CAST(10 AS INT)) AS shifted, \
                transform_keys(CAST(map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<STRING>)) AS MAP<INT, STRING>), (k, v) -> k + CAST(10 AS INT)) AS empty_map, \
                transform_keys(CAST(NULL AS MAP<INT, STRING>), (k, v) -> k + CAST(10 AS INT)) AS null_map",
        )
        .await
        .expect("transform_keys should plan")
        .collect()
        .await
        .expect("transform_keys should execute for populated, empty and NULL maps");

    let batch = &batches[0];
    for column in batch.columns() {
        assert!(matches!(
            column.data_type(),
            datafusion::arrow::datatypes::DataType::Map(_, _)
        ));
    }
    let shifted = batch
        .column(0)
        .as_any()
        .downcast_ref::<MapArray>()
        .expect("transform_keys should preserve MAP output type");
    assert_eq!(
        int_string_entries(shifted, 0),
        HashMap::from([(11, Some("one".to_owned())), (12, None)])
    );

    let empty = batch.column(1).as_any().downcast_ref::<MapArray>().unwrap();
    assert!(!empty.is_null(0));
    assert_eq!(empty.value_length(0), 0);

    let null_map = batch.column(2).as_any().downcast_ref::<MapArray>().unwrap();
    assert!(null_map.is_null(0));
}

#[tokio::test]
async fn transform_keys_obeys_map_key_dedup_policy() {
    let session = NativeSession::new();
    let duplicate = session
        .sql("SELECT transform_keys(map(CAST(1 AS INT), 'first', CAST(2 AS INT), 'last'), (k, v) -> CAST(0 AS INT))")
        .await
        .expect("duplicate transformed keys should plan")
        .collect()
        .await
        .expect_err("Spark rejects duplicate transformed map keys by default");
    assert!(duplicate.to_string().contains("DUPLICATED_MAP_KEY"));

    session
        .set_spark_config("spark.sql.mapKeyDedupPolicy", "LAST_WIN")
        .expect("set LAST_WIN map key policy");
    let batches = session
        .sql("SELECT transform_keys(map(CAST(1 AS INT), 'first', CAST(2 AS INT), 'last'), (k, v) -> CAST(0 AS INT)) AS transformed")
        .await
        .expect("LAST_WIN transform_keys should plan")
        .collect()
        .await
        .expect("LAST_WIN transform_keys should execute");
    let map = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<MapArray>()
        .expect("transform_keys should return MAP");
    assert_eq!(map.value_length(0), 1);
    assert_eq!(
        int_string_entries(map, 0),
        HashMap::from([(0, Some("last".to_owned()))])
    );
}
