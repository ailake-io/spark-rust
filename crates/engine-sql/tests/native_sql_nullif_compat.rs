use datafusion::arrow::array::{Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn nullif_preserves_first_argument_type_and_sql_null_semantics() {
    let session = NativeSession::new();
    let batches = session
        .sql("WITH input(seq, first_value, second_value) AS (VALUES (0, CAST(1 AS INT), CAST(2.1 AS DOUBLE)), (1, CAST(1 AS INT), CAST(1.0 AS DOUBLE)), (2, CAST(NULL AS INT), CAST(1.0 AS DOUBLE)), (3, CAST(1 AS INT), CAST(NULL AS DOUBLE))) SELECT seq, nullif(first_value, second_value) AS result FROM input ORDER BY seq")
        .await
        .expect("nullif should plan")
        .collect()
        .await
        .expect("nullif should execute");

    let batch = &batches[0];
    assert_eq!(batch.column(1).data_type(), &DataType::Int32);
    assert!(batch.schema().field(1).is_nullable());
    let values = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("nullif retains the first argument type")
        .iter()
        .collect::<Vec<_>>();
    assert_eq!(values, vec![Some(1), None, None, Some(1)]);
}
