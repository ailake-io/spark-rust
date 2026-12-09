use datafusion::arrow::array::{
    Array, Int32Array, MapArray, StringArray, StringViewArray, StructArray,
};
use engine_sql::NativeSession;
use std::collections::HashMap;

fn map_i32_string(array: &MapArray) -> HashMap<i32, Option<String>> {
    let entries = array
        .entries()
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("map entries should be a struct array");
    let keys = entries
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("map keys should be INT");
    let values = entries.column(1);
    let mut pairs = HashMap::new();
    for row in 0..array.len() {
        if array.is_null(row) {
            continue;
        }
        let start = array.value_offsets()[row] as usize;
        let end = array.value_offsets()[row + 1] as usize;
        for index in start..end {
            let value = if let Some(values) = values.as_any().downcast_ref::<StringArray>() {
                (!values.is_null(index)).then(|| values.value(index).to_owned())
            } else {
                let values = values
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .expect("map values should be STRING");
                (!values.is_null(index)).then(|| values.value(index).to_owned())
            };
            pairs.insert(keys.value(index), value);
        }
    }
    pairs
}

async fn collect_map_columns(query: &str) -> Vec<datafusion::arrow::array::ArrayRef> {
    let batches = NativeSession::new()
        .sql(query)
        .await
        .expect("map constructor query should plan")
        .collect()
        .await
        .expect("map constructor query should execute");
    batches[0].columns().to_vec()
}

#[tokio::test]
async fn map_from_arrays_matches_pairs_null_values_empty_and_null_inputs() {
    let columns = collect_map_columns(
        "SELECT \
            map_from_arrays(array(2, 1), array('b', CAST(NULL AS STRING))) AS populated, \
            map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<STRING>)) AS empty, \
            map_from_arrays(CAST(NULL AS ARRAY<INT>), CAST(NULL AS ARRAY<STRING>)) AS null_map",
    )
    .await;

    let populated = columns[0]
        .as_any()
        .downcast_ref::<MapArray>()
        .expect("map_from_arrays should return MAP");
    assert_eq!(
        map_i32_string(populated),
        HashMap::from([(2, Some("b".into())), (1, None)])
    );

    let empty = columns[1].as_any().downcast_ref::<MapArray>().unwrap();
    assert!(!empty.is_null(0));
    assert_eq!(empty.value_length(0), 0);

    let null_map = columns[2].as_any().downcast_ref::<MapArray>().unwrap();
    assert!(null_map.is_null(0));
}

#[tokio::test]
async fn map_from_entries_matches_pairs_null_values_null_entry_empty_and_null_array() {
    let columns = collect_map_columns(
        "SELECT \
            map_from_entries(array( \
                named_struct('key', 2, 'value', 'b'), \
                named_struct('key', 1, 'value', CAST(NULL AS STRING)))) AS populated, \
            map_from_entries(CAST(array() AS ARRAY<STRUCT<key:INT,value:STRING>>)) AS empty, \
            map_from_entries(CAST(NULL AS ARRAY<STRUCT<key:INT,value:STRING>>)) AS null_map, \
            map_from_entries(array( \
                CAST(NULL AS STRUCT<key:INT,value:STRING>), \
                named_struct('key', 3, 'value', 'ignored'))) AS null_entry_map",
    )
    .await;

    let populated = columns[0]
        .as_any()
        .downcast_ref::<MapArray>()
        .expect("map_from_entries should return MAP");
    assert_eq!(
        map_i32_string(populated),
        HashMap::from([(2, Some("b".into())), (1, None)])
    );

    let empty = columns[1].as_any().downcast_ref::<MapArray>().unwrap();
    assert!(!empty.is_null(0));
    assert_eq!(empty.value_length(0), 0);

    let null_map = columns[2].as_any().downcast_ref::<MapArray>().unwrap();
    assert!(null_map.is_null(0));
    let null_entry_map = columns[3].as_any().downcast_ref::<MapArray>().unwrap();
    assert!(null_entry_map.is_null(0));
}

#[tokio::test]
async fn map_constructors_reject_length_mismatch_null_keys_and_duplicate_keys() {
    let session = NativeSession::new();
    let mismatch = session
        .sql("SELECT map_from_arrays(array(1, 2), array('only-one'))")
        .await
        .expect("mismatch query should plan")
        .collect()
        .await
        .expect_err("Spark rejects key/value arrays with different lengths");
    assert!(mismatch.to_string().contains("same length"));

    for query in [
        "SELECT map_from_arrays(array(CAST(NULL AS INT)), array('null-key'))",
        "SELECT map_from_entries(array(named_struct('key', CAST(NULL AS INT), 'value', 'null-key')))",
    ] {
        let error = session
            .sql(query)
            .await
            .expect("null-key query should plan")
            .collect()
            .await
            .expect_err("Spark map keys must not be NULL");
        assert!(error.to_string().contains("NULL_MAP_KEY"));
    }

    for query in [
        "SELECT map_from_arrays(array(1, 1), array('first', 'last'))",
        "SELECT map_from_entries(array(named_struct('key', 1, 'value', 'first'), named_struct('key', 1, 'value', 'last')))",
    ] {
        let error = session
            .sql(query)
            .await
            .expect("duplicate-key query should plan")
            .collect()
            .await
            .expect_err("duplicate keys should error under the default policy");
        assert!(error.to_string().contains("DUPLICATED_MAP_KEY"));
    }
}
