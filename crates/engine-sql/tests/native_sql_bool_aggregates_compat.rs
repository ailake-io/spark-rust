use datafusion::arrow::array::{Array, BooleanArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn bool_or_and_bool_and_follow_spark_group_and_empty_input_semantics() {
    let session = NativeSession::new();
    let batches = session
        .sql(
            "WITH input(flag, grp) AS (VALUES \
                (TRUE, 1), (FALSE, 1), (CAST(NULL AS BOOLEAN), 2)) \
             SELECT grp, bool_or(flag) AS any_true, bool_and(flag) AS all_true \
             FROM input GROUP BY grp ORDER BY grp",
        )
        .await
        .expect("boolean aggregate aliases should plan")
        .collect()
        .await
        .expect("boolean aggregate aliases should execute");

    let batch = &batches[0];
    assert_eq!(batch.column(1).data_type(), &DataType::Boolean);
    assert_eq!(batch.column(2).data_type(), &DataType::Boolean);
    let any_true = batch
        .column(1)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .expect("bool_or output");
    let all_true = batch
        .column(2)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .expect("bool_and output");
    assert!(any_true.value(0));
    assert!(!all_true.value(0));
    assert!(any_true.is_null(1));
    assert!(all_true.is_null(1));

    let empty = session
        .sql(
            "SELECT bool_or(flag) AS any_true, bool_and(flag) AS all_true \
             FROM (SELECT CAST(TRUE AS BOOLEAN) AS flag) input WHERE FALSE",
        )
        .await
        .expect("empty boolean aggregate should plan")
        .collect()
        .await
        .expect("empty boolean aggregate should execute");
    assert!(empty[0].column(0).is_null(0));
    assert!(empty[0].column(1).is_null(0));
}
