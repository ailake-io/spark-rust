//! Spark 4.3 miscellaneous functions; expected values come from Spark 4.3.0.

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
async fn session_and_source_constants_match_spark() {
    let cases = [
        (
            "SELECT current_path()",
            "system.builtin,system.session,spark_catalog.default",
        ),
        ("SELECT spark_partition_id()", "0"),
        ("SELECT input_file_name()", ""),
        ("SELECT input_file_block_length()", "-1"),
        ("SELECT input_file_block_start()", "-1"),
        (
            "SELECT collation('Spark SQL')",
            "SYSTEM.BUILTIN.UTF8_BINARY",
        ),
        (
            "SELECT collation('Spark SQL' collate UTF8_LCASE)",
            "SYSTEM.BUILTIN.UTF8_LCASE",
        ),
        (
            "SELECT collation('Spark SQL' collate UTF8_BINARY)",
            "SYSTEM.BUILTIN.UTF8_BINARY",
        ),
        (
            "SELECT collation(CAST(NULL AS STRING))",
            "SYSTEM.BUILTIN.UTF8_BINARY",
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(value(sql).await, expected, "{sql}");
    }
}

#[tokio::test]
async fn chr_regexp_group_and_convert_timezone_match_spark() {
    let cases = [
        ("SELECT length(chr(-1))", "0"),
        ("SELECT chr(321)", "A"),
        ("SELECT hex(chr(512))", "00"),
        ("SELECT hex(chr(255))", "C3BF"),
        ("SELECT char(65.7)", "A"),
        ("SELECT chr('66')", "B"),
        // The group index is only checked once the pattern matches.
        ("SELECT length(regexp_extract('xyz', '(a)', 2))", "0"),
        ("SELECT size(regexp_extract_all('xyz', '(a)', 2))", "0"),
        // regexp_instr ignores the group index.
        ("SELECT regexp_instr('xab', 'a(b)', 1)", "2"),
        // An LTZ input is its wall clock in the session time zone.
        (
            "SELECT hour(convert_timezone('UTC', 'America/New_York', TIMESTAMP '2020-01-01 00:00:00'))",
            "19",
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(value(sql).await, expected, "{sql}");
    }
    let error = match NativeSession::new()
        .sql("SELECT regexp_extract('abc', '(a)', 2)")
        .await
    {
        Ok(query) => query.collect().await.unwrap_err().to_string(),
        Err(error) => error.to_string(),
    };
    assert!(
        error.contains("Expects group index between 0 and 1, but got 2."),
        "{error}"
    );
}

#[tokio::test]
async fn sql_keywords_table_matches_spark_catalog() {
    let batches = NativeSession::new()
        .sql("SELECT * FROM sql_keywords() LIMIT 2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let first: Vec<String> = (0..2)
        .map(|row| array_value_to_string(batches[0].column(0), row).unwrap())
        .collect();
    let second: Vec<String> = (0..2)
        .map(|row| array_value_to_string(batches[0].column(1), row).unwrap())
        .collect();
    assert_eq!(first, ["ADD", "AFTER"]);
    assert_eq!(second, ["false", "false"]);
    assert_eq!(value("SELECT count(*) FROM sql_keywords()").await, "444");
}

#[tokio::test]
async fn collations_table_lists_builtin_utf8_collations() {
    let batches = NativeSession::new()
        .sql("SELECT * FROM collations() WHERE NAME = 'UTF8_BINARY'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rendered: Vec<String> = (0..9)
        .map(|col| array_value_to_string(batches[0].column(col), 0).unwrap())
        .collect();
    assert_eq!(
        rendered,
        [
            "SYSTEM",
            "BUILTIN",
            "UTF8_BINARY",
            "",
            "",
            "ACCENT_SENSITIVE",
            "CASE_SENSITIVE",
            "NO_PAD",
            ""
        ]
    );
    assert_eq!(value("SELECT count(*) FROM collations()").await, "1164");
    assert_eq!(
        value(
            "SELECT language, country, accent_sensitivity, case_sensitivity, pad_attribute, icu_version              FROM collations() WHERE name = 'fr_AI'"
        )
        .await,
        "French"
    );
}

#[tokio::test]
async fn monotonically_increasing_id_numbers_rows() {
    let batches = NativeSession::new()
        .sql("SELECT monotonically_increasing_id() FROM VALUES (10), (20), (30) tab(col)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rendered: Vec<String> = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| array_value_to_string(batch.column(0), row).unwrap())
        })
        .collect();
    assert_eq!(rendered, ["0", "1", "2"]);
}

#[tokio::test]
async fn sign_and_signum_accept_intervals() {
    let cases = [
        ("SELECT sign(INTERVAL -'100' YEAR)", "-1.0"),
        ("SELECT signum(INTERVAL -'100' YEAR)", "-1.0"),
        ("SELECT sign(INTERVAL '5' MONTH)", "1.0"),
        ("SELECT sign(INTERVAL '0' DAY)", "0.0"),
        ("SELECT sign(-2.5)", "-1.0"),
        ("SELECT signum(3)", "1.0"),
    ];
    for (sql, expected) in cases {
        assert_eq!(value(sql).await, expected, "{sql}");
    }
}
