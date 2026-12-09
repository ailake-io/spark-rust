use datafusion::arrow::array::{Array, Int32Array};
use engine_sql::NativeSession;

fn int_values(batch: &datafusion::arrow::record_batch::RecordBatch) -> Vec<Option<i32>> {
    batch
        .columns()
        .iter()
        .map(|column| {
            assert_eq!(
                column.data_type(),
                &datafusion::arrow::datatypes::DataType::Int32
            );
            let values = column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("cardinality/size should return INT");
            (!values.is_null(0)).then(|| values.value(0))
        })
        .collect()
}

async fn evaluate_null_collections(session: &NativeSession) -> Vec<Option<i32>> {
    let batches = session
        .sql(
            "SELECT \
                cardinality(CAST(NULL AS ARRAY<INT>)) AS cardinality_null_array, \
                size(CAST(NULL AS ARRAY<INT>)) AS size_null_array, \
                cardinality(CAST(NULL AS MAP<INT, STRING>)) AS cardinality_null_map, \
                size(CAST(NULL AS MAP<INT, STRING>)) AS size_null_map",
        )
        .await
        .expect("NULL collection cardinality/size should plan")
        .collect()
        .await
        .expect("NULL collection cardinality/size should execute");
    int_values(&batches[0])
}

#[tokio::test]
async fn cardinality_and_size_count_array_elements_and_map_entries() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                cardinality(array(CAST(NULL AS INT), 2)) AS cardinality_array, \
                size(array(CAST(NULL AS INT), 2)) AS size_array, \
                cardinality(CAST(array() AS ARRAY<INT>)) AS cardinality_empty_array, \
                size(CAST(array() AS ARRAY<INT>)) AS size_empty_array, \
                cardinality(map(1, CAST(NULL AS STRING), 2, 'x')) AS cardinality_map, \
                size(map(1, CAST(NULL AS STRING), 2, 'x')) AS size_map, \
                cardinality(map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<STRING>))) AS cardinality_empty_map, \
                size(map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<STRING>))) AS size_empty_map",
        )
        .await
        .expect("cardinality/size should plan")
        .collect()
        .await
        .expect("cardinality/size should execute");

    assert_eq!(
        int_values(&batches[0]),
        vec![
            Some(2),
            Some(2),
            Some(0),
            Some(0),
            Some(2),
            Some(2),
            Some(0),
            Some(0)
        ]
    );
}

#[tokio::test]
async fn null_cardinality_and_size_obey_legacy_and_ansi_configuration() {
    let session = NativeSession::new();
    assert_eq!(
        session
            .get_spark_config("spark.sql.ansi.enabled")
            .as_deref(),
        Some("true")
    );
    assert_eq!(
        session
            .get_spark_config("spark.sql.legacy.sizeOfNull")
            .as_deref(),
        Some("true")
    );

    // ANSI mode wins over the legacy Hive-compatible -1 behavior.
    assert_eq!(evaluate_null_collections(&session).await, vec![None; 4]);

    session
        .set_spark_config("spark.sql.ansi.enabled", "false")
        .expect("disable ANSI mode");
    assert_eq!(evaluate_null_collections(&session).await, vec![Some(-1); 4]);

    session
        .set_spark_config("spark.sql.legacy.sizeOfNull", "false")
        .expect("disable legacy null size");
    assert_eq!(evaluate_null_collections(&session).await, vec![None; 4]);

    session
        .set_spark_config("spark.sql.ansi.enabled", "true")
        .expect("enable ANSI mode");
    session
        .set_spark_config("spark.sql.legacy.sizeOfNull", "true")
        .expect("enable legacy null size");
    assert_eq!(evaluate_null_collections(&session).await, vec![None; 4]);
}
