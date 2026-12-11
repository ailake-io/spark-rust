//! Spark 4.3 LIKE escape validation; expectations probed on Spark 4.3.0.

use engine_sql::NativeSession;

async fn run(sql: &str) -> Result<String, String> {
    let batches = NativeSession::new()
        .sql(sql)
        .await
        .map_err(|error| error.to_string())?;
    let batches = batches.collect().await.map_err(|error| error.to_string())?;
    use datafusion::arrow::util::display::array_value_to_string;
    Ok(array_value_to_string(batches[0].column(0), 0).unwrap())
}

#[tokio::test]
async fn valid_escapes_still_match() {
    let cases = [
        (r"SELECT 'a%b' LIKE 'a\%b'", "true"),
        (r"SELECT 'a_b' LIKE 'a\_b'", "true"),
        (r"SELECT 'a\\b' LIKE 'a\\\\b'", "true"),
        (r"SELECT 'a!x' LIKE 'a!!x' ESCAPE '!'", "true"),
        (r"SELECT 'a%' LIKE 'a!%' ESCAPE '!'", "true"),
        // Spark's literal parser drops `\` before ordinary letters (`\x` -> `x`),
        // so no escape reaches the LIKE pattern here.
        (r"SELECT 'axb' LIKE 'a\xb'", "true"),
        (
            r"SELECT '%SystemDrive%\Users\John' LIKE '\%SystemDrive\%\\Users%'",
            "ERR",
        ),
    ];
    for (sql, expected) in cases {
        let got = run(sql).await.unwrap_or_else(|_| "ERR".to_string());
        assert_eq!(got, expected, "{sql}");
    }
}

#[tokio::test]
async fn escape_before_ordinary_char_or_at_end_is_error() {
    let cases = [
        r"SELECT 'ax' LIKE 'a!x' ESCAPE '!'",
        r"SELECT 'a\\' LIKE 'a\\'",
        r"SELECT '%SystemDrive%\Users\John' LIKE '\%SystemDrive\%\\Users%'",
        r"SELECT '%SystemDrive%\Users\John' ILIKE '\%SystemDrive\%\\users%'",
    ];
    for sql in cases {
        let error = run(sql).await.expect_err(sql);
        assert!(
            error.contains("ESC_IN_THE_MIDDLE") || error.contains("ESC_AT_THE_END"),
            "{sql}: unexpected error {error}"
        );
    }
}
