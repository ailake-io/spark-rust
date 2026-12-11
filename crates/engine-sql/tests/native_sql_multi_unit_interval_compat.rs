use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::{NativeSession, SparkSessionOptions};

/// Spark's multi-unit interval literals, quoted and unquoted. Expected values
/// come from Spark 4.3.0 `spark-sql` (UTC session).
#[tokio::test]
async fn multi_unit_intervals_match_spark() {
    let base = "TIMESTAMP_NTZ '2020-01-01 00:00:00'";
    let cases = [
        ("interval 5 days 3 hours 7 minutes", "2020-01-06 03:07:00"),
        ("interval '1 day 2 hours'", "2020-01-02 02:00:00"),
        ("interval 1 day -2 hours", "2020-01-01 22:00:00"),
        (
            "interval 5 hours 30 seconds 1 milliseconds 1 microseconds",
            "2020-01-01 05:00:30.001001",
        ),
        ("interval 2 hours", "2020-01-01 02:00:00"),
        ("interval '3' hour", "2020-01-01 03:00:00"),
    ];
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("UTC".into()),
        ..SparkSessionOptions::default()
    });
    for (interval, expected) in cases {
        let batches = session
            .sql(&format!(
                "SELECT {base} + {interval} = TIMESTAMP_NTZ '{expected}'"
            ))
            .await
            .unwrap_or_else(|error| panic!("{interval}: {error}"))
            .collect()
            .await
            .unwrap_or_else(|error| panic!("{interval}: {error}"));
        let value = array_value_to_string(batches[0].column(0), 0).unwrap();
        assert_eq!(value, "true", "{interval}");
    }
}
