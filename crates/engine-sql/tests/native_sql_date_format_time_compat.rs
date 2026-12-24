use datafusion::arrow::array::{Array, StringArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn date_format_accepts_time_values() {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.timeType.enabled", "true")
        .unwrap();
    let batches = session
        .sql(
            "SELECT \
                date_format(TIME '14:30:45.500', 'HH:mm:ss') AS whole_seconds, \
                date_format(TIME '14:30:45.500', 'HH:mm:ss.SSS') AS milliseconds, \
                date_format(CAST('12:34:56.123456789' AS TIME(3)), 'HH:mm:ss.SSS') AS precision_time, \
                date_format(CAST(NULL AS TIME), 'HH:mm:ss') AS null_time",
        )
        .await
        .expect("date_format should plan for TIME")
        .collect()
        .await
        .expect("date_format should execute for TIME");

    let batch = &batches[0];
    for field in batch.schema().fields() {
        assert_eq!(field.data_type(), &DataType::Utf8);
    }
    let values = batch
        .columns()
        .iter()
        .map(|column| column.as_any().downcast_ref::<StringArray>().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(values[0].value(0), "14:30:45");
    assert_eq!(values[1].value(0), "14:30:45.500");
    assert_eq!(values[2].value(0), "12:34:56.123");
    assert!(values[3].is_null(0));
}
