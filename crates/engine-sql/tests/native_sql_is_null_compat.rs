use datafusion::arrow::array::{Array, BooleanArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn isnull_and_isnotnull_accept_null_and_non_null_spark_types() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                isnull(NULL) AS untyped_null, \
                isnotnull(NULL) AS untyped_null_not, \
                isnull(CAST(NULL AS INT)) AS null_integer, \
                isnotnull(CAST(NULL AS STRING)) AS null_string_not, \
                isnull(CAST(NULL AS BOOLEAN)) AS null_boolean, \
                isnotnull(1) AS non_null_integer, \
                isnull('spark') AS non_null_string, \
                isnotnull(true) AS non_null_boolean, \
                isnull(DATE '2024-01-01') AS non_null_date",
        )
        .await
        .expect("isnull/isnotnull query should plan")
        .collect()
        .await
        .expect("isnull/isnotnull query should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 9);
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Boolean);
    }
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            let values = column
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("isnull/isnotnull should return BOOLEAN");
            (!values.is_null(0)).then(|| values.value(0))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        values,
        [
            Some(true),
            Some(false),
            Some(true),
            Some(false),
            Some(true),
            Some(true),
            Some(false),
            Some(true),
            Some(false),
        ]
    );
}

#[tokio::test]
async fn isnull_and_isnotnull_reject_wrong_arity() {
    for query in [
        "SELECT isnull()",
        "SELECT isnull(1, 2)",
        "SELECT isnotnull()",
        "SELECT isnotnull(1, 2)",
    ] {
        let result = NativeSession::new().sql(query).await;
        assert!(result.is_err(), "expected wrong arity to fail: {query}");
    }
}
