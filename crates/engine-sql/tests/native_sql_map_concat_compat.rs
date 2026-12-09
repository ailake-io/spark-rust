use datafusion::arrow::array::{
    Array, Int32Array, MapArray, StringArray, StringViewArray, StructArray,
};
use engine_sql::NativeSession;
use std::collections::HashMap;

fn string_at(array: &dyn Array, index: usize) -> Option<String> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(index)).then(|| values.value(index).to_owned())
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(index)).then(|| values.value(index).to_owned())
    } else {
        panic!("expected string array, got {}", array.data_type());
    }
}

fn int_string_entries(map: &MapArray, row: usize) -> HashMap<i32, Option<String>> {
    let entries = map
        .entries()
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("MAP entries should be a struct");
    let keys = entries
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("map keys should be INT");
    let values = entries.column(1);
    let start = map.value_offsets()[row] as usize;
    let end = map.value_offsets()[row + 1] as usize;
    (start..end)
        .map(|index| (keys.value(index), string_at(values.as_ref(), index)))
        .collect()
}

#[tokio::test]
async fn map_concat_combines_maps_and_propagates_null_and_empty_maps() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                map_concat(map(CAST(1 AS INT), 'a'), map(CAST(2 AS INT), 'b'), map(CAST(3 AS INT), CAST(NULL AS STRING))) AS combined, \
                map_concat(map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<STRING>)), map(CAST(4 AS INT), 'd')) AS empty_left, \
                map_concat(map(CAST(4 AS INT), 'd'), map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<STRING>))) AS empty_right, \
                map_concat(CAST(NULL AS MAP<INT, STRING>), map(CAST(5 AS INT), 'e')) AS null_input",
        )
        .await
        .expect("map_concat should plan")
        .collect()
        .await
        .expect("map_concat should execute");

    let batch = &batches[0];
    let combined = batch.column(0).as_any().downcast_ref::<MapArray>().unwrap();
    assert_eq!(
        int_string_entries(combined, 0),
        HashMap::from([
            (1, Some("a".to_owned())),
            (2, Some("b".to_owned())),
            (3, None),
        ])
    );
    for column in [batch.column(1), batch.column(2)] {
        let map = column.as_any().downcast_ref::<MapArray>().unwrap();
        assert_eq!(map.value_length(0), 1);
        assert_eq!(
            int_string_entries(map, 0).get(&4),
            Some(&Some("d".to_owned()))
        );
    }
    let null_input = batch.column(3).as_any().downcast_ref::<MapArray>().unwrap();
    assert!(null_input.is_null(0));
}

#[tokio::test]
async fn map_concat_obeys_map_key_dedup_policy() {
    let session = NativeSession::new();
    assert_eq!(
        session
            .get_spark_config("spark.sql.mapKeyDedupPolicy")
            .as_deref(),
        Some("EXCEPTION")
    );
    assert!(
        session
            .set_spark_config("spark.sql.mapKeyDedupPolicy", "UNSUPPORTED")
            .is_err()
    );
    let exception = session
        .sql("SELECT map_concat(map(1, 'first'), map(2, 'two', 1, 'last'))")
        .await
        .expect("duplicate-key map_concat should plan")
        .collect()
        .await
        .expect_err("default mapKeyDedupPolicy should reject duplicate keys");
    assert!(exception.to_string().contains("DUPLICATED_MAP_KEY"));

    session
        .set_spark_config("spark.sql.mapKeyDedupPolicy", "LAST_WIN")
        .expect("set LAST_WIN map key policy");
    assert_eq!(
        session
            .get_spark_config("spark.sql.mapKeyDedupPolicy")
            .as_deref(),
        Some("LAST_WIN")
    );
    let batches = session
        .sql("SELECT map_concat(map(1, 'first', 2, CAST(NULL AS STRING)), map(2, 'last', 1, 'final')) AS merged")
        .await
        .expect("LAST_WIN map_concat should plan")
        .collect()
        .await
        .expect("LAST_WIN map_concat should execute");
    let map = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<MapArray>()
        .unwrap();
    assert_eq!(
        int_string_entries(map, 0),
        HashMap::from([(1, Some("final".to_owned())), (2, Some("last".to_owned()))])
    );
}
