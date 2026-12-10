use datafusion::arrow::array::{
    Array, Date32Array, StringArray, Time64MicrosecondArray, TimestampMicrosecondArray,
};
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

#[tokio::test]
async fn clock_aliases_use_session_timezone_and_are_stable_within_query() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("Asia/Tokyo".into()),
        ..SparkSessionOptions::default()
    });
    let batches = session
        .sql(
            "SELECT current_time() AS current_time_a, localtime() AS localtime_a, \
                    current_time() AS current_time_b, localtime() AS localtime_b, \
                    localtimestamp() AS localtimestamp_a, localtimestamp() AS localtimestamp_b, \
                    now() AS now_a, now() AS now_b, \
                    curdate() AS curdate_a, curdate() AS curdate_b, \
                    current_date() AS date_reference, \
                    current_timezone() AS timezone_a, current_timezone() AS timezone_b \
             FROM VALUES (1), (2), (3) AS t(id)",
        )
        .await
        .expect("clock alias query should plan")
        .collect()
        .await
        .expect("clock aliases should execute");

    for batch in &batches {
        assert_eq!(batch.num_columns(), 13);
        let expected_timestamp_type =
            DataType::Timestamp(TimeUnit::Microsecond, Some("Asia/Tokyo".into()));
        assert_eq!(
            batch.column(0).data_type(),
            &DataType::Time64(TimeUnit::Microsecond)
        );
        assert_eq!(
            batch.column(1).data_type(),
            &DataType::Time64(TimeUnit::Microsecond)
        );
        assert_eq!(
            batch.column(2).data_type(),
            &DataType::Time64(TimeUnit::Microsecond)
        );
        assert_eq!(
            batch.column(3).data_type(),
            &DataType::Time64(TimeUnit::Microsecond)
        );
        assert_eq!(
            batch.column(4).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert_eq!(
            batch.column(5).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert_eq!(batch.column(6).data_type(), &expected_timestamp_type);
        assert_eq!(batch.column(7).data_type(), &expected_timestamp_type);
        assert_eq!(batch.column(8).data_type(), &DataType::Date32);
        assert_eq!(batch.column(9).data_type(), &DataType::Date32);
        assert_eq!(batch.column(10).data_type(), &DataType::Date32);
        assert_eq!(batch.column(11).data_type(), &DataType::Utf8);
        assert_eq!(batch.column(12).data_type(), &DataType::Utf8);

        let current_time_a = batch
            .column(0)
            .as_any()
            .downcast_ref::<Time64MicrosecondArray>()
            .unwrap();
        let localtime_a = batch
            .column(1)
            .as_any()
            .downcast_ref::<Time64MicrosecondArray>()
            .unwrap();
        let current_time_b = batch
            .column(2)
            .as_any()
            .downcast_ref::<Time64MicrosecondArray>()
            .unwrap();
        let localtime_b = batch
            .column(3)
            .as_any()
            .downcast_ref::<Time64MicrosecondArray>()
            .unwrap();
        let localtimestamp_a = batch
            .column(4)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        let localtimestamp_b = batch
            .column(5)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        let now_a = batch
            .column(6)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        let now_b = batch
            .column(7)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        let curdate_a = batch
            .column(8)
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        let curdate_b = batch
            .column(9)
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        let timezone_a = batch
            .column(11)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let timezone_b = batch
            .column(12)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        for row in 0..batch.num_rows() {
            assert_eq!(current_time_a.value(row), current_time_b.value(row));
            assert_eq!(current_time_a.value(row), localtime_a.value(row));
            assert_eq!(current_time_a.value(row), localtime_b.value(row));
            assert_eq!(localtimestamp_a.value(row), localtimestamp_b.value(row));
            assert_eq!(now_a.value(row), now_b.value(row));
            assert_eq!(curdate_a.value(row), curdate_b.value(row));
            assert_eq!(curdate_a.value(row), date_value(batch, row));
            assert_eq!(timezone_a.value(row), "Asia/Tokyo");
            assert_eq!(timezone_a.value(row), timezone_b.value(row));
            assert_eq!(
                localtimestamp_a.value(row) - now_a.value(row),
                9 * 60 * 60 * 1_000_000,
                "localtimestamp should use the fixed Asia/Tokyo wall clock"
            );
            assert_eq!(
                current_time_a.value(row),
                localtimestamp_a.value(row).rem_euclid(86_400_000_000),
                "current_time and localtimestamp should share the local time of day"
            );
            if row > 0 {
                assert_eq!(current_time_a.value(row), current_time_a.value(0));
                assert_eq!(localtimestamp_a.value(row), localtimestamp_a.value(0));
                assert_eq!(now_a.value(row), now_a.value(0));
                assert_eq!(curdate_a.value(row), curdate_a.value(0));
            }
        }
    }
}

fn date_value(batch: &datafusion::arrow::record_batch::RecordBatch, row: usize) -> i32 {
    batch
        .column(10)
        .as_any()
        .downcast_ref::<Date32Array>()
        .expect("current_date should return DATE")
        .value(row)
}
