use datafusion::arrow::array::{Array, Float64Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn nvl_short_circuits_fallback_and_coerces_to_common_type() {
    let session = NativeSession::new();
    let batches = session
        .sql("WITH input(primary_value, fallback_text) AS (VALUES (CAST(1 AS INT), 'invalid'), (CAST(NULL AS INT), '42')) SELECT nvl(primary_value, CAST(fallback_text AS INT)) AS fallback_result, nvl(CAST(NULL AS INT), CAST(NULL AS INT)) AS both_null FROM input")
        .await
        .expect("nvl should plan")
        .collect()
        .await
        .expect("nvl should skip the invalid fallback when the first argument is non-null");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(batch.column(0).data_type(), &DataType::Int32);
    assert_eq!(batch.column(1).data_type(), &DataType::Int32);
    let result = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("nvl integer result");
    let both_null = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("nvl NULL result");
    assert_eq!(result.value(0), 1);
    assert_eq!(result.value(1), 42);
    assert!(both_null.is_null(0));
    assert!(both_null.is_null(1));

    let promoted = session
        .sql("SELECT nvl(CAST(NULL AS SMALLINT), CAST(2.5 AS DOUBLE)) AS promoted")
        .await
        .expect("numeric nvl should plan")
        .collect()
        .await
        .expect("numeric nvl should execute");
    assert_eq!(promoted[0].column(0).data_type(), &DataType::Float64);
    let promoted = promoted[0]
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("nvl common numeric type");
    assert_eq!(promoted.value(0), 2.5);
}
