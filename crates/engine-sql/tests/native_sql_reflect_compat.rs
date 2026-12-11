//! Spark `reflect`/`java_method`/`try_reflect` subset without a JVM;
//! expectations from Spark 4.3.0 examples.

use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

async fn run(sql: &str) -> Result<String, String> {
    let batches = NativeSession::new()
        .sql(sql)
        .await
        .map_err(|error| error.to_string())?;
    let batches = batches.collect().await.map_err(|error| error.to_string())?;
    Ok(array_value_to_string(batches[0].column(0), 0).unwrap())
}

#[tokio::test]
async fn uuid_from_string_matches_java_semantics() {
    let cases = [
        (
            "SELECT reflect('java.util.UUID', 'fromString', 'a5cf6c42-0c85-418f-af6c-3e4e5b1328f2')",
            "a5cf6c42-0c85-418f-af6c-3e4e5b1328f2",
        ),
        (
            "SELECT java_method('java.util.UUID', 'fromString', 'a5cf6c42-0c85-418f-af6c-3e4e5b1328f2')",
            "a5cf6c42-0c85-418f-af6c-3e4e5b1328f2",
        ),
        (
            "SELECT try_reflect('java.util.UUID', 'fromString', 'A5CF6C42-0C85-418F-AF6C-3E4E5B1328F2')",
            "a5cf6c42-0c85-418f-af6c-3e4e5b1328f2",
        ),
        (
            "SELECT reflect('java.util.UUID', 'fromString', '1-1-1-1-1')",
            "00000001-0001-0001-0001-000000000001",
        ),
        (
            "SELECT reflect('java.net.URLDecoder', 'decode', 'a+b%20c')",
            "a b c",
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(run(sql).await.unwrap(), expected, "{sql}");
    }
}

#[tokio::test]
async fn random_uuid_has_version4_shape() {
    let value = run("SELECT reflect('java.util.UUID', 'randomUUID')")
        .await
        .unwrap();
    let bytes = value.as_bytes();
    assert_eq!(bytes.len(), 36, "{value}");
    assert_eq!(bytes[14], b'4', "{value}");
    assert!(matches!(bytes[19], b'8' | b'9' | b'a' | b'b'), "{value}");
}

#[tokio::test]
async fn failures_error_or_null_in_try_mode() {
    for sql in [
        "SELECT reflect('java.util.UUID', 'fromString', 'not-a-uuid')",
        "SELECT reflect('java.net.URLDecoder', 'decode', '%')",
        "SELECT reflect('com.example.Missing', 'run')",
        "SELECT java_method('com.example.Missing', 'run')",
    ] {
        assert!(run(sql).await.is_err(), "{sql}");
    }
    for sql in [
        "SELECT try_reflect('java.util.UUID', 'fromString', 'not-a-uuid')",
        "SELECT try_reflect('java.net.URLDecoder', 'decode', '%')",
        "SELECT try_reflect('com.example.Missing', 'run')",
    ] {
        assert_eq!(run(sql).await.unwrap(), "", "{sql}");
    }
}
