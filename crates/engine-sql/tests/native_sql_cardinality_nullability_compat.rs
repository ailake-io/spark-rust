use datafusion::arrow::array::{Array, Int32Array};
use engine_sql::NativeSession;

#[tokio::test]
async fn cardinality_nullability_tracks_legacy_and_ansi_configuration() {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.ansi.enabled", "false")
        .expect("disable ANSI mode");

    let query = session
        .sql(
            "SELECT \
                cardinality(CAST(NULL AS ARRAY<INT>)) AS cardinality_value, \
                size(CAST(NULL AS ARRAY<INT>)) AS size_value",
        )
        .await
        .expect("legacy cardinality query should plan");
    assert!(!query.schema().field(0).is_nullable());
    assert!(!query.schema().field(1).is_nullable());
    let batches = query
        .collect()
        .await
        .expect("legacy null collection sizes should evaluate to -1");
    let values = batches[0]
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("cardinality and size return INT")
                .value(0)
        })
        .collect::<Vec<_>>();
    assert_eq!(values, vec![-1, -1]);

    session
        .set_spark_config("spark.sql.ansi.enabled", "true")
        .expect("enable ANSI mode");
    let query = session
        .sql("SELECT cardinality(CAST(NULL AS ARRAY<INT>)) AS cardinality_value")
        .await
        .expect("ANSI cardinality query should plan");
    assert!(query.schema().field(0).is_nullable());
    let batches = query
        .collect()
        .await
        .expect("ANSI null collection cardinality should return NULL");
    assert!(batches[0].column(0).is_null(0));
}
