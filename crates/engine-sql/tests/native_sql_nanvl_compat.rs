use datafusion::arrow::array::{Array, Float32Array, Float64Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn nanvl_preserves_first_float_type_and_spark_nan_null_selection() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT nanvl(CAST('NaN' AS FLOAT), CAST(1.234567890123 AS DOUBLE)) AS mixed_float, nanvl(CAST(1.25 AS FLOAT), CAST(NULL AS DOUBLE)) AS finite_float, nanvl(CAST(NULL AS FLOAT), CAST(3.0 AS DOUBLE)) AS null_float, nanvl(CAST('NaN' AS DOUBLE), CAST('NaN' AS FLOAT)) AS mixed_double, nanvl(CAST('NaN' AS DOUBLE), CAST(NULL AS DOUBLE)) AS nan_to_null, nanvl(CAST(NULL AS DOUBLE), CAST(4.0 AS DOUBLE)) AS null_input")
        .await
        .expect("nanvl should plan")
        .collect()
        .await
        .expect("nanvl should execute");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Float32);
    assert_eq!(batch.column(1).data_type(), &DataType::Float32);
    assert_eq!(batch.column(2).data_type(), &DataType::Float32);
    assert_eq!(batch.column(3).data_type(), &DataType::Float64);
    assert_eq!(batch.column(4).data_type(), &DataType::Float64);
    assert_eq!(batch.column(5).data_type(), &DataType::Float64);

    let float_values = batch.columns()[..3]
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Float32Array>()
                .expect("FLOAT nanvl result")
        })
        .collect::<Vec<_>>();
    assert_eq!(float_values[0].value(0), 1.234567890123_f64 as f32);
    assert_eq!(float_values[1].value(0), 1.25);
    assert!(float_values[2].is_null(0));

    let double_values = batch.columns()[3..]
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("DOUBLE nanvl result")
        })
        .collect::<Vec<_>>();
    assert!(double_values[0].value(0).is_nan());
    assert!(double_values[1].is_null(0));
    assert!(double_values[2].is_null(0));
}
