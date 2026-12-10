use datafusion::arrow::array::{Array, Date32Array, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use engine_sql::{NativeSession, SparkSessionOptions};

#[tokio::test]
async fn current_date_and_timestamp_are_typed_and_stable_within_query() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("Asia/Tokyo".into()),
        ..SparkSessionOptions::default()
    });
    let batches = session
        .sql(
            "SELECT current_date() AS date_a, current_date() AS date_b, current_date AS date_c, \
                    current_timestamp() AS timestamp_a, current_timestamp() AS timestamp_b, \
                    current_timestamp AS timestamp_c \
             FROM VALUES (1), (2), (3) AS t(id)",
        )
        .await
        .expect("current clock query should plan")
        .collect()
        .await
        .expect("current clock query should execute");

    for batch in &batches {
        assert_eq!(batch.column(0).data_type(), &DataType::Date32);
        assert_eq!(batch.column(1).data_type(), &DataType::Date32);
        assert_eq!(batch.column(2).data_type(), &DataType::Date32);
        let expected_timestamp_type =
            DataType::Timestamp(TimeUnit::Microsecond, Some("Asia/Tokyo".into()));
        assert_eq!(batch.column(3).data_type(), &expected_timestamp_type);
        assert_eq!(batch.column(4).data_type(), &expected_timestamp_type);
        assert_eq!(batch.column(5).data_type(), &expected_timestamp_type);

        let date_a = batch
            .column(0)
            .as_any()
            .downcast_ref::<Date32Array>()
            .expect("current_date should return DATE");
        let date_b = batch
            .column(1)
            .as_any()
            .downcast_ref::<Date32Array>()
            .expect("repeated current_date should return DATE");
        let date_c = batch
            .column(2)
            .as_any()
            .downcast_ref::<Date32Array>()
            .expect("bare current_date should return DATE");
        let timestamp_a = batch
            .column(3)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("current_timestamp should return a microsecond TIMESTAMP");
        let timestamp_b = batch
            .column(4)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("repeated current_timestamp should return a microsecond TIMESTAMP");
        let timestamp_c = batch
            .column(5)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("bare current_timestamp should return a microsecond TIMESTAMP");
        for row in 0..batch.num_rows() {
            assert_eq!(date_a.value(row), date_b.value(row));
            assert_eq!(date_a.value(row), date_c.value(row));
            assert_eq!(timestamp_a.value(row), timestamp_b.value(row));
            assert_eq!(timestamp_a.value(row), timestamp_c.value(row));
            if row > 0 {
                assert_eq!(date_a.value(row), date_a.value(0));
                assert_eq!(timestamp_a.value(row), timestamp_a.value(0));
            }
        }
    }
}
