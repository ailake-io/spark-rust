//! Spark `listagg(DISTINCT ...)`: first-occurrence order (Spark 4.3.0).

use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

async fn value(sql: &str) -> String {
    let batches = NativeSession::new()
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql} should plan: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql} should execute: {error}"));
    array_value_to_string(batches[0].column(0), 0).unwrap()
}

#[tokio::test]
async fn listagg_distinct_keeps_first_seen_order() {
    let cases = [
        (
            "SELECT listagg(DISTINCT col) FROM VALUES ('a'), ('a'), ('b') AS tab(col)",
            "ab",
        ),
        (
            "SELECT listagg(DISTINCT col, ',') FROM VALUES ('z'), ('m'), ('z'), ('a') AS tab(col)",
            "z,m,a",
        ),
        (
            "SELECT listagg(DISTINCT col) FROM VALUES (CAST(NULL AS STRING)) AS tab(col)",
            "",
        ),
        (
            "SELECT listagg(col) FROM VALUES ('a'), ('a'), ('b') AS tab(col)",
            "aab",
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(value(sql).await, expected, "{sql}");
    }
}
