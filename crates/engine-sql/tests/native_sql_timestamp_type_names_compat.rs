use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::{NativeSession, SparkSessionOptions};

/// Spark's TIMESTAMP_NTZ/TIMESTAMP_LTZ type names in casts and typed
/// literals. Expected values come from Spark 4.3.0 `spark-sql` (UTC session).
#[tokio::test]
async fn timestamp_type_names_match_spark() {
    let cases = [
        (
            "typeof(CAST('2020-01-01 10:00:00' AS TIMESTAMP_NTZ))",
            "timestamp_ntz",
        ),
        (
            "typeof(CAST('2020-01-01 10:00:00' AS TIMESTAMP_LTZ))",
            "timestamp",
        ),
        (
            "typeof(TIMESTAMP_NTZ '2020-01-01 10:00:00')",
            "timestamp_ntz",
        ),
        ("typeof(TIMESTAMP_LTZ '2020-01-01 10:00:00')", "timestamp"),
        (
            "unix_micros(TIMESTAMP_LTZ '2020-01-01 10:00:00')",
            "1577872800000000",
        ),
        ("hour(TIMESTAMP_NTZ '2020-01-01 10:00:00')", "10"),
        (
            "typeof(CAST('2020-01-01 10:00:00.123456789' AS TIMESTAMP_NTZ(9)))",
            "timestamp_ntz(9)",
        ),
    ];
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("UTC".into()),
        ..SparkSessionOptions::default()
    });
    for (expression, expected) in cases {
        let batches = session
            .sql(&format!("SELECT {expression}"))
            .await
            .unwrap_or_else(|error| panic!("{expression}: {error}"))
            .collect()
            .await
            .unwrap_or_else(|error| panic!("{expression}: {error}"));
        let value = array_value_to_string(batches[0].column(0), 0).unwrap();
        assert_eq!(value, expected, "{expression}");
    }
}
