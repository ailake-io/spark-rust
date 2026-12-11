use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::{NativeSession, SparkSessionOptions};

/// Expected values come from Spark 4.3.0 `spark-sql --master local[1]`
/// with `spark.sql.session.timeZone=UTC`.
#[tokio::test]
async fn hash_matches_spark_murmur3_for_every_type() {
    let cases = [
        ("hash('Spark', array(123), 2)", "-1321691492"),
        ("hash(NULL)", "42"),
        ("hash(1)", "-559580957"),
        ("hash(1L)", "-1712319331"),
        ("hash(true)", "-559580957"),
        ("hash(1Y)", "-559580957"),
        ("hash(1S)", "-559580957"),
        ("hash(1.5D)", "1290763749"),
        ("hash(-0.0D)", "-1670924195"),
        ("hash(0.0D)", "-1670924195"),
        ("hash(CAST('NaN' AS DOUBLE))", "-1281358385"),
        ("hash(1.5F)", "-221251528"),
        ("hash(1.5BD)", "-18083236"),
        (
            "hash(CAST(12345678901234567890.123 AS DECIMAL(30,3)))",
            "-434902821",
        ),
        ("hash(CAST(-5 AS DECIMAL(25,0)))", "295544547"),
        ("hash('')", "142593372"),
        ("hash('a')", "1485273170"),
        ("hash('abcde')", "814637928"),
        ("hash('çã日本')", "-1243231318"),
        ("hash(X'0102')", "1964783052"),
        ("hash(DATE'2024-01-15')", "1697177293"),
        // Session time zone UTC on both sides.
        ("hash(TIMESTAMP'2024-01-15 10:00:00')", "-2079482790"),
        ("hash(array(1, NULL, 2))", "-222940379"),
        ("hash(named_struct('x', 1, 'y', 'z'))", "1768728021"),
        ("hash(1, NULL, 'a')", "-936062819"),
        ("typeof(hash(1))", "int"),
    ];
    let select = cases
        .iter()
        .enumerate()
        .map(|(index, (expression, _))| format!("{expression} AS c{index}"))
        .collect::<Vec<_>>()
        .join(", ");
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("UTC".into()),
        ..SparkSessionOptions::default()
    });
    let batches = session
        .sql(&format!("SELECT {select}"))
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
    for (index, (expression, expected)) in cases.iter().enumerate() {
        let value = array_value_to_string(batches[0].column(index), 0).unwrap();
        assert_eq!(value, *expected, "{expression}");
    }
}

#[tokio::test]
async fn hash_rejects_maps_like_spark() {
    let Err(error) = NativeSession::new().sql("SELECT hash(map('a', 1))").await else {
        panic!("Spark rejects MAP inputs");
    };
    assert!(error.to_string().contains("HASH_MAP_TYPE"), "{error}");
}
