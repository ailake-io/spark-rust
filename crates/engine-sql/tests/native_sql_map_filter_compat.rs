use datafusion::arrow::array::{Array, Int32Array, MapArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

fn map_i32_i32(array: &MapArray, row: usize) -> Option<Vec<(i32, Option<i32>)>> {
    if array.is_null(row) {
        return None;
    }
    let start = array.value_offsets()[row] as usize;
    let end = array.value_offsets()[row + 1] as usize;
    let keys = array
        .keys()
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("map key type should stay INT");
    let values = array
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("map value type should stay INT");
    Some(
        (start..end)
            .map(|index| {
                (
                    keys.value(index),
                    (!values.is_null(index)).then(|| values.value(index)),
                )
            })
            .collect(),
    )
}

#[tokio::test]
async fn map_filter_matches_spark_predicate_null_and_map_null_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                map_filter(map(1, 10, 2, 20, 3, 30), (k, v) -> k > 1) AS selected, \
                map_filter(map(1, CAST(NULL AS INT), 2, 2), (k, v) -> v > 1) AS null_predicate, \
                map_filter(map(1, CAST(NULL AS INT), 2, 2), (k, v) -> v IS NULL) AS null_value, \
                map_filter(CAST(NULL AS MAP<INT, INT>), (k, v) -> k > 1) AS null_map, \
                map_filter(CAST(map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<INT>)) AS MAP<INT, INT>), (k, v) -> k > 1) AS empty_map",
        )
        .await
        .expect("map_filter should plan for a map and a two-argument lambda")
        .collect()
        .await
        .expect("map_filter should execute for populated, empty and NULL maps");

    let batch = &batches[0];
    for column in batch.columns() {
        assert!(matches!(column.data_type(), DataType::Map(_, _)));
    }
    let maps = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<MapArray>()
                .expect("map_filter preserves MAP output type")
        })
        .collect::<Vec<_>>();

    let mut selected = map_i32_i32(maps[0], 0).expect("non-NULL input returns a map");
    selected.sort_by_key(|(key, _)| *key);
    assert_eq!(selected, vec![(2, Some(20)), (3, Some(30))]);

    assert_eq!(
        map_i32_i32(maps[1], 0),
        Some(vec![(2, Some(2))]),
        "NULL lambda results are excluded, as in Spark"
    );
    assert_eq!(map_i32_i32(maps[2], 0), Some(vec![(1, None)]));
    assert_eq!(map_i32_i32(maps[3], 0), None);
    assert_eq!(map_i32_i32(maps[4], 0), Some(vec![]));
}
