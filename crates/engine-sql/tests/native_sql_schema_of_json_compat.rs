use datafusion::arrow::array::StringArray;
use engine_sql::NativeSession;

#[tokio::test]
async fn schema_of_json_infers_sorted_spark_ddl_for_constants() {
    let batches = NativeSession::new()
        .sql(
            "SELECT schema_of_json('{\"id\":1,\"active\":true,\"items\":[1,2.5]}') AS nested, \
                    schema_of_json('[{\"left\":1},{\"right\":\"x\"}]') AS merged, \
                    schema_of_json('{\"n\":1}', map('primitivesAsString', 'true')) AS stringified",
        )
        .await
        .expect("schema_of_json constants should plan")
        .collect()
        .await
        .expect("schema_of_json constants should execute");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("schema_of_json returns STRING")
        })
        .collect::<Vec<_>>();
    assert_eq!(
        values[0].value(0),
        "STRUCT<active: BOOLEAN, id: BIGINT, items: ARRAY<DOUBLE>>"
    );
    assert_eq!(
        values[1].value(0),
        "ARRAY<STRUCT<left: BIGINT, right: STRING>>"
    );
    assert_eq!(values[2].value(0), "STRUCT<n: STRING>");
    assert!(!batch.schema().field(0).is_nullable());
}

#[tokio::test]
async fn schema_of_json_rejects_null_and_malformed_constant_inputs() {
    let null_input = NativeSession::new()
        .sql("SELECT schema_of_json(CAST(NULL AS STRING))")
        .await;
    assert!(null_input.is_err(), "Spark rejects a NULL JSON input");

    let invalid_json = NativeSession::new()
        .sql("SELECT schema_of_json('{invalid')")
        .await
        .expect("malformed JSON is a foldable STRING expression")
        .collect()
        .await;
    assert!(invalid_json.is_err(), "malformed JSON must fail inference");
}
