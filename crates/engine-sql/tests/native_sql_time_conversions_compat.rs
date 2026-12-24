use datafusion::arrow::array::{
    Array, Decimal128Array, Int64Array, Time64MicrosecondArray, Time64NanosecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use engine_sql::NativeSession;
use std::sync::Arc;

fn time_session() -> NativeSession {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.timeType.enabled", "true")
        .unwrap();
    session
}

#[tokio::test]
async fn time_from_converters_cover_units_and_last_microsecond_of_day() {
    let batches = time_session()
        .sql(
            "SELECT \
                time_from_micros(52200500000) AS from_micros, \
                time_from_millis(52200500) AS from_millis, \
                time_from_seconds(CAST('52200.5' AS DECIMAL(8, 1))) AS from_seconds, \
                time_from_micros(86399999999) AS micros_day_end, \
                time_from_millis(86399999) AS millis_day_end, \
                time_from_seconds(CAST('86399.999999' AS DECIMAL(11, 6))) AS seconds_day_end ",
        )
        .await
        .expect("TIME-from query should plan")
        .collect()
        .await
        .expect("TIME-from converters should execute");

    let batch = &batches[0];
    let times = batch
        .columns()
        .iter()
        .map(|column| {
            assert_eq!(column.data_type(), &DataType::Time64(TimeUnit::Microsecond));
            column
                .as_any()
                .downcast_ref::<Time64MicrosecondArray>()
                .expect("TIME-from converters return microsecond TIME")
        })
        .collect::<Vec<_>>();
    assert_eq!(times[0].value(0), 52_200_500_000);
    assert_eq!(times[1].value(0), 52_200_500_000);
    assert_eq!(times[2].value(0), 52_200_500_000);
    assert_eq!(times[3].value(0), 86_399_999_999);
    assert_eq!(times[4].value(0), 86_399_999_000);
    assert_eq!(times[5].value(0), 86_399_999_999);
}

#[tokio::test]
async fn time_to_converters_cover_units_fractional_truncation_and_day_end() {
    let batches = time_session()
        .sql(
            "SELECT \
                time_to_micros(TIME '00:00:00') AS micros_zero, \
                time_to_millis(TIME '00:00:00') AS millis_zero, \
                time_to_seconds(TIME '00:00:00') AS seconds_zero, \
                time_to_micros(TIME '14:30:00.500000') AS micros_fraction, \
                time_to_millis(TIME '14:30:00.501999') AS millis_truncated, \
                time_to_seconds(TIME '14:30:00.500000') AS seconds_fraction, \
                time_to_micros(TIME '23:59:59.999999') AS micros_day_end, \
                time_to_millis(TIME '23:59:59.999999') AS millis_day_end, \
                time_to_seconds(TIME '23:59:59.999999') AS seconds_day_end ",
        )
        .await
        .expect("TIME-to query should plan")
        .collect()
        .await
        .expect("TIME-to converters should execute");

    let batch = &batches[0];
    for index in [0, 1, 3, 4, 6, 7] {
        assert_eq!(batch.column(index).data_type(), &DataType::Int64);
    }
    for index in [2, 5, 8] {
        assert_eq!(
            batch.column(index).data_type(),
            &DataType::Decimal128(14, 6)
        );
    }
    let int_values = [0, 1, 3, 4, 6, 7]
        .iter()
        .map(|index| {
            batch
                .column(*index)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("microsecond/millisecond conversion returns BIGINT")
                .value(0)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        int_values,
        [0, 0, 52_200_500_000, 52_200_501, 86_399_999_999, 86_399_999]
    );
    let seconds_values = [2, 5, 8]
        .iter()
        .map(|index| {
            batch
                .column(*index)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("time_to_seconds returns DECIMAL(14, 6)")
                .value(0)
        })
        .collect::<Vec<_>>();
    assert_eq!(seconds_values, [0, 52_200_500_000, 86_399_999_999]);
}

#[tokio::test]
async fn time_to_converters_truncate_time_nanos_and_propagate_nulls() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "time_value",
        DataType::Time64(TimeUnit::Nanosecond),
        true,
    )]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(Time64NanosecondArray::from(vec![
            Some(1_234_567_899),
            Some(86_399_999_999_999),
            None,
        ]))],
    )
    .expect("TIME(9) Arrow batch should be valid");
    let session = time_session();
    session
        .register_batch("time_nanos_input", batch)
        .expect("TIME(9) input should register");
    let batches = session
        .sql(
            "SELECT time_to_micros(time_value) AS micros, \
                    time_to_millis(time_value) AS millis, \
                    time_to_seconds(time_value) AS seconds \
             FROM time_nanos_input ORDER BY micros NULLS LAST",
        )
        .await
        .expect("TIME(9) conversion query should plan")
        .collect()
        .await
        .expect("TIME(9) conversions should truncate to their result precision");

    let output = &batches[0];
    let micros = output
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("time_to_micros returns BIGINT");
    let millis = output
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("time_to_millis returns BIGINT");
    let seconds = output
        .column(2)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("time_to_seconds returns DECIMAL(14, 6)");
    assert_eq!(micros.value(0), 1_234_567);
    assert_eq!(millis.value(0), 1_234);
    assert_eq!(seconds.value(0), 1_234_567);
    assert_eq!(micros.value(1), 86_399_999_999);
    assert_eq!(millis.value(1), 86_399_999);
    assert_eq!(seconds.value(1), 86_399_999_999);
    assert!(micros.is_null(2));
    assert!(millis.is_null(2));
    assert!(seconds.is_null(2));
}

#[tokio::test]
async fn time_to_converters_reject_time_values_at_or_after_next_day() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "time_value",
        DataType::Time64(TimeUnit::Nanosecond),
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(Time64NanosecondArray::from(vec![Some(
            86_400_000_000_000,
        )]))],
    )
    .expect("raw Arrow batch can carry an invalid TIME value for validation");
    let session = time_session();
    session
        .register_batch("invalid_time_nanos_input", batch)
        .expect("invalid TIME input should register");

    for function in ["time_to_micros", "time_to_millis", "time_to_seconds"] {
        let result = session
            .sql(&format!(
                "SELECT {function}(time_value) FROM invalid_time_nanos_input"
            ))
            .await
            .expect("invalid TIME query should plan")
            .collect()
            .await;
        assert!(result.is_err(), "{function} must reject a value at 24:00");
    }
}

#[tokio::test]
async fn time_epoch_converters_propagate_nulls() {
    let batches = time_session()
        .sql(
            "SELECT \
                time_from_micros(CAST(NULL AS BIGINT)) AS from_micros, \
                time_from_millis(CAST(NULL AS BIGINT)) AS from_millis, \
                time_from_seconds(CAST(NULL AS DOUBLE)) AS from_seconds, \
                time_to_micros(CAST(NULL AS TIME)) AS to_micros, \
                time_to_millis(CAST(NULL AS TIME)) AS to_millis, \
                time_to_seconds(CAST(NULL AS TIME)) AS to_seconds ",
        )
        .await
        .expect("NULL TIME conversion query should plan")
        .collect()
        .await
        .expect("TIME epoch converters should propagate NULL");

    for column in batches[0].columns() {
        assert!(column.is_null(0));
    }
}

#[tokio::test]
async fn time_from_converters_reject_negative_and_next_day_values() {
    for sql in [
        "SELECT time_from_micros(-1)",
        "SELECT time_from_micros(86400000000)",
        "SELECT time_from_millis(-1)",
        "SELECT time_from_millis(86400000)",
        "SELECT time_from_seconds(-0.000001)",
        "SELECT time_from_seconds(86400.0)",
    ] {
        let result = time_session()
            .sql(sql)
            .await
            .expect("out-of-range TIME conversion should plan")
            .collect()
            .await;
        assert!(
            result.is_err(),
            "{sql} should reject values outside one day"
        );
    }
}

#[tokio::test]
async fn time_from_seconds_preserves_decimal_nanoseconds_before_time_precision() {
    let batches = time_session()
        .sql(
            "SELECT \
                time_from_seconds(CAST('4.074081' AS DECIMAL(8, 6))) AS exact_microsecond, \
                time_from_seconds(CAST('1.000000001' AS DECIMAL(11, 9))) AS submicrosecond, \
                time_from_seconds(CAST('1.0000000000' AS DECIMAL(11, 10))) AS trailing_zero",
        )
        .await
        .expect("decimal TIME conversion should plan")
        .collect()
        .await
        .expect("decimal TIME conversion should execute");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            assert_eq!(column.data_type(), &DataType::Time64(TimeUnit::Microsecond));
            column
                .as_any()
                .downcast_ref::<Time64MicrosecondArray>()
                .expect("time_from_seconds should return TIME(6)")
                .value(0)
        })
        .collect::<Vec<_>>();
    assert_eq!(values, [4_074_081, 1_000_000, 1_000_000]);

    let invalid = time_session()
        .sql("SELECT time_from_seconds(CAST('0.0000000001' AS DECIMAL(11, 10)))")
        .await
        .expect("sub-nanosecond decimal should plan")
        .collect()
        .await;
    assert!(invalid.is_err(), "sub-nanosecond decimal must be rejected");
}
