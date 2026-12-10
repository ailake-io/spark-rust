use datafusion::arrow::array::Int8Array;
use engine_sql::NativeSession;

#[tokio::test]
async fn getbit_accepts_spark_numeric_position_coercion() {
    let session = NativeSession::new();
    let batches = session
        .sql(
            "SELECT \
                getbit(CAST(11 AS BIGINT), CAST(3 AS BIGINT)) AS high_bit, \
                getbit(CAST(11 AS INT), CAST(2 AS BIGINT)) AS low_bit",
        )
        .await
        .expect("Spark accepts BIGINT positions and coerces them to INT")
        .collect()
        .await
        .expect("getbit should execute with a BIGINT position");

    let batch = &batches[0];
    assert_eq!(
        batch.schema().field(0).data_type(),
        &datafusion::arrow::datatypes::DataType::Int8
    );
    let high_bit = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int8Array>()
        .expect("Spark getbit returns TINYINT");
    let low_bit = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int8Array>()
        .expect("Spark getbit returns TINYINT");
    assert_eq!(high_bit.value(0), 1);
    assert_eq!(low_bit.value(0), 0);
}

#[tokio::test]
async fn getbit_rejects_fractional_positions_in_default_ansi_mode() {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.ansi.enabled", "true")
        .expect("Spark ANSI mode should be configurable");

    for position in [
        "CAST(1.5 AS FLOAT)",
        "CAST(1.5 AS DOUBLE)",
        "CAST(1.5 AS DECIMAL(2, 1))",
    ] {
        let sql = format!("SELECT getbit(11, {position})");
        let query = session
            .sql(&sql)
            .await
            .expect("fractional input type is retained through analysis");
        let error = query
            .collect()
            .await
            .expect_err("Spark ANSI mode must reject fractional-to-integral implicit casts");
        assert!(
            error
                .to_string()
                .to_ascii_lowercase()
                .contains("integral position"),
            "unexpected error for {position}: {error}"
        );
    }
}

#[tokio::test]
async fn getbit_legacy_mode_truncates_fractional_positions_to_int() {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.ansi.enabled", "false")
        .expect("legacy Spark SQL mode should be configurable");

    let batches = session
        .sql(
            "SELECT getbit(11, CAST(2.9 AS FLOAT)) AS float_pos, \
                    getbit(11, CAST(2.9 AS DOUBLE)) AS double_pos, \
                    getbit(11, CAST(2.9 AS DECIMAL(2, 1))) AS decimal_pos",
        )
        .await
        .expect("legacy mode should accept numeric positions")
        .collect()
        .await
        .expect("legacy mode should coerce numeric positions to INT");

    let batch = &batches[0];
    for column in batch.columns() {
        let values = column
            .as_any()
            .downcast_ref::<Int8Array>()
            .expect("getbit returns TINYINT");
        assert_eq!(values.value(0), 0, "2.9 truncates to bit position 2");
    }
}
