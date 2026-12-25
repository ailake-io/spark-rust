use datafusion::arrow::array::{Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn hour_minute_second_accept_time_and_string_inputs() {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.timeType.enabled", "true")
        .unwrap();
    let batches = session
        .sql(
            "SELECT \
                hour(TIME '13:59:59.999999') AS time_hour, \
                minute(TIME '13:59:59.999999') AS time_minute, \
                second(TIME '13:59:59.999999') AS time_second, \
                hour(DATE '2018-02-14') AS date_hour, \
                hour(TIMESTAMP '2018-02-14 12:58:59') AS timestamp_hour, \
                hour('2018-02-14 12:58:59') AS string_hour, \
                minute('2009-07-30 12:58:59') AS string_minute, \
                second('2018-02-14 12:58:59') AS string_second, \
                minute('10:11:12') AS time_only_minute, \
                hour(' 2024-01-01T7 ') AS spark_form_hour",
        )
        .await
        .expect("Spark time-part functions should accept TIME and STRING")
        .collect()
        .await
        .expect("time-part extraction should execute");

    let batch = &batches[0];
    for field in batch.schema().fields() {
        assert_eq!(field.data_type(), &DataType::Int32);
    }
    let parts = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("hour/minute/second should return INT")
        })
        .collect::<Vec<_>>();
    assert_eq!(parts[0].value(0), 13);
    assert_eq!(parts[1].value(0), 59);
    assert_eq!(parts[2].value(0), 59);
    assert_eq!(parts[3].value(0), 0);
    assert_eq!(parts[4].value(0), 12);
    assert_eq!(parts[5].value(0), 12);
    assert_eq!(parts[6].value(0), 58);
    assert_eq!(parts[7].value(0), 59);
    // Spark's string-to-timestamp forms: a time alone is today.
    assert_eq!(parts[8].value(0), 11);
    assert_eq!(parts[9].value(0), 7);
}
