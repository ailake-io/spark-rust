use datafusion::arrow::array::{Array, Float64Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn nvl2_checks_only_expr1_and_returns_the_selected_coerced_branch() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT nvl2(7, CAST(20 AS INT), CAST(30 AS INT)) AS non_null_test, nvl2(CAST(NULL AS INT), CAST(20 AS INT), CAST(30 AS INT)) AS null_test, nvl2(7, CAST(NULL AS INT), CAST(30 AS INT)) AS selected_null, nvl2(CAST(NULL AS INT), CAST(20 AS INT), CAST(NULL AS INT)) AS null_fallback, nvl2(7, CAST(2 AS SMALLINT), CAST(3.5 AS DOUBLE)) AS common_numeric_type")
        .await
        .expect("nvl2 should plan")
        .collect()
        .await
        .expect("nvl2 should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.column(0).data_type(), &DataType::Int32);
    assert_eq!(batch.column(1).data_type(), &DataType::Int32);
    assert_eq!(batch.column(2).data_type(), &DataType::Int32);
    assert_eq!(batch.column(3).data_type(), &DataType::Int32);
    assert_eq!(batch.column(4).data_type(), &DataType::Float64);

    let ints = batch.columns()[..4]
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("integer nvl2 result")
        })
        .collect::<Vec<_>>();
    assert_eq!(ints[0].value(0), 20);
    assert_eq!(ints[1].value(0), 30);
    assert!(ints[2].is_null(0));
    assert!(ints[3].is_null(0));

    let promoted = batch
        .column(4)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(promoted.value(0), 2.0);
}
