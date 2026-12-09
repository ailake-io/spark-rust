use datafusion::arrow::array::{Array, BooleanArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn map_contains_key_matches_spark_membership_and_null_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                map_contains_key(map(1, 'one', 2, 'two'), 1) AS present, \
                map_contains_key(map(1, 'one', 2, 'two'), 3) AS absent, \
                map_contains_key(CAST(NULL AS MAP<INT, STRING>), 1) AS null_map, \
                map_contains_key(map(1, 'one'), CAST(NULL AS INT)) AS null_key, \
                map_contains_key(CAST(map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<STRING>)) AS MAP<INT, STRING>), 1) AS empty_map, \
                map_contains_key(map(named_struct('k', CAST(1 AS INT)), array(CAST(7 AS INT))), named_struct('k', CAST(1 AS INT))) AS nested_key",
        )
        .await
        .expect("map_contains_key should plan for matching and coercible map keys")
        .collect()
        .await
        .expect("map_contains_key should execute for present, absent, empty and NULL inputs");

    let batch = &batches[0];
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Boolean);
    }
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("map_contains_key returns BOOLEAN")
        })
        .collect::<Vec<_>>();

    assert_eq!(values[0].value(0), true);
    assert_eq!(values[1].value(0), false);
    assert!(values[2].is_null(0), "NULL map should produce NULL");
    assert!(values[3].is_null(0), "NULL key should produce NULL");
    assert_eq!(values[4].value(0), false);
    assert_eq!(values[5].value(0), true, "struct keys compare structurally");
}

#[tokio::test]
async fn map_contains_key_membership_is_independent_of_ansi_mode() {
    for ansi in ["false", "true"] {
        let session = NativeSession::new();
        session
            .set_spark_config("spark.sql.ansi.enabled", ansi)
            .expect("ANSI config should be accepted");
        let batches = session
            .sql("SELECT map_contains_key(map(1, 'one'), 1) AS found")
            .await
            .expect("valid membership lookup should plan under either ANSI setting")
            .collect()
            .await
            .expect("valid membership lookup should execute under either ANSI setting");
        let value = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("map_contains_key returns BOOLEAN");
        assert!(value.value(0), "found key should be true with ANSI={ansi}");
    }
}
