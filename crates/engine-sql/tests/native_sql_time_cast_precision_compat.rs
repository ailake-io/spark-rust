use datafusion::arrow::array::Time64MicrosecondArray;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use engine_sql::NativeSession;

#[tokio::test]
async fn spark_time_parsers_and_truncation_return_microsecond_precision() {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.timeType.enabled", "true")
        .unwrap();
    let batches = session
        .sql(
            "SELECT \
                to_time('12:00:00') AS parsed, \
                try_to_time('00:12:00.001') AS try_parsed, \
                try_to_time('12.10.05.999999', 'HH.mm.ss.SSSSSS') AS try_fraction, \
                time_trunc('HOUR', TIME '09:32:05.359') AS truncated",
        )
        .await
        .expect("TIME conversion query should plan")
        .collect()
        .await
        .expect("TIME conversions should execute");

    let batch = &batches[0];
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Time64(TimeUnit::Microsecond));
    }

    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Time64MicrosecondArray>()
                .expect("Spark TIME precision is microseconds")
                .value(0)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        values,
        [43_200_000_000, 720_001_000, 43_805_999_999, 32_400_000_000]
    );
}
