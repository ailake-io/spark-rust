use datafusion::arrow::array::{Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn weekofyear_matches_spark_iso_week_boundaries() {
    let batches = NativeSession::new()
        .sql(
            "SELECT weekofyear(d) AS week_number FROM VALUES \
                (DATE '2005-01-02'), \
                (DATE '2012-12-31'), \
                (DATE '2008-02-20'), \
                (CAST(NULL AS DATE)) \
             AS t(d)",
        )
        .await
        .expect("weekofyear query should plan")
        .collect()
        .await
        .expect("weekofyear query should execute");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Int32);
    let weeks = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("weekofyear should return INT");
    assert_eq!(weeks.len(), 4);
    assert_eq!(weeks.value(0), 53);
    assert_eq!(weeks.value(1), 1);
    assert_eq!(weeks.value(2), 8);
    assert!(weeks.is_null(3));
}

#[tokio::test]
async fn weekofyear_uses_session_timezone_for_ltz_values() {
    use datafusion::arrow::array::TimestampMicrosecondArray;
    use datafusion::arrow::datatypes::{Field, Schema, TimeUnit};
    use datafusion::arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    let schema = Arc::new(Schema::new(vec![Field::new(
        "instant",
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        false,
    )]));
    // 2021-01-04 00:30:00 UTC is still 2021-01-03 in Los Angeles.
    let instants =
        TimestampMicrosecondArray::from(vec![Some(1_609_720_200_000_000)]).with_timezone("UTC");
    let input = RecordBatch::try_new(schema, vec![Arc::new(instants)])
        .expect("timestamp input batch should be valid");

    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.session.timeZone", "America/Los_Angeles")
        .expect("set Spark session timezone");
    session
        .register_batch("weekofyear_timestamp_input", input)
        .expect("register timestamp input");
    let batches = session
        .sql("SELECT weekofyear(instant) FROM weekofyear_timestamp_input")
        .await
        .expect("timezone weekofyear query should plan")
        .collect()
        .await
        .expect("timezone weekofyear query should execute");

    let weeks = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("weekofyear should return INT");
    assert_eq!(weeks.value(0), 53);
}
