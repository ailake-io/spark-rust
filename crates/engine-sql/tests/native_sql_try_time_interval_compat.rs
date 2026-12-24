use datafusion::arrow::array::{Array, Time64MicrosecondArray};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use engine_sql::NativeSession;

#[tokio::test]
async fn try_add_and_subtract_support_time_and_day_time_intervals() {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.timeType.enabled", "true")
        .unwrap();
    let batches = session
        .sql(
            "SELECT \
                try_add(TIME '09:00:00', INTERVAL '1' HOUR) AS added, \
                try_subtract(TIME '09:00:00', INTERVAL '1' HOUR) AS subtracted, \
                try_add(TIME '23:00:00', INTERVAL '2' HOUR) AS overflowed",
        )
        .await
        .expect("TIME try arithmetic should plan")
        .collect()
        .await
        .expect("TIME try arithmetic should execute");

    let batch = &batches[0];
    for field in batch.schema().fields() {
        assert_eq!(field.data_type(), &DataType::Time64(TimeUnit::Microsecond));
    }
    let added = batch
        .column(0)
        .as_any()
        .downcast_ref::<Time64MicrosecondArray>()
        .expect("TIME addition should preserve TIME type");
    let subtracted = batch
        .column(1)
        .as_any()
        .downcast_ref::<Time64MicrosecondArray>()
        .expect("TIME subtraction should preserve TIME type");
    assert_eq!(added.value(0), 36_000_000_000);
    assert_eq!(subtracted.value(0), 28_800_000_000);
    assert!(
        batch.column(2).is_null(0),
        "TIME overflow should become NULL"
    );
}
