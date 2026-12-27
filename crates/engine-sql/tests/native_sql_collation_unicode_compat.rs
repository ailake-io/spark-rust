//! Spark 4.3.0 collation probes, including ICU locale rules.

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

async fn ordered(collation: &str, words: &[&str]) -> Vec<String> {
    let rows = words
        .iter()
        .map(|word| format!("('{}')", word.replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT w FROM VALUES {rows} AS t(w) ORDER BY w COLLATE {collation}, w COLLATE UTF8_BINARY"
    );
    let batches = NativeSession::new()
        .sql(&sql)
        .await
        .unwrap_or_else(|error| panic!("{sql} should plan: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql} should execute: {error}"));
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| array_value_to_string(batch.column(0), row).unwrap())
        })
        .collect()
}

#[tokio::test]
async fn unicode_and_locale_collations_match_spark_430_probe_p127() {
    let cases = [
        ("SELECT 'ﬁ' = 'fi' COLLATE UNICODE_CI", "true"),
        ("SELECT 'ß' = 'ss' COLLATE de_CI", "false"),
        ("SELECT 'İ' = 'i' COLLATE tr_CI", "true"),
        ("SELECT 'ı' = 'I' COLLATE tr_CI", "true"),
        ("SELECT 'I' = 'i' COLLATE tr_CI", "false"),
        (
            "SELECT contains('Straße' COLLATE de_CI_AI, 'STRASSE')",
            "true",
        ),
        ("SELECT replace('Ääa' COLLATE UNICODE_CI, 'ä', 'x')", "xxa"),
        ("SELECT startswith('Æble' COLLATE da_CI, 'æ')", "true"),
        ("SELECT instr('hello İ' COLLATE tr_CI, 'i')", "7"),
        (
            "SELECT ('z' < 'å' COLLATE sv) AND ('z' > 'å' COLLATE UNICODE)",
            "true",
        ),
        (
            "SELECT ('z' < 'æ' COLLATE da) AND ('z' > 'æ' COLLATE UNICODE)",
            "true",
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(value(sql).await, expected, "{sql}");
    }
}

#[tokio::test]
async fn invalid_locale_suggestion_and_locate_type_error_match_spark() {
    for (sql, expected) in [
        ("SELECT 'x' COLLATE en_US", "[COLLATION_INVALID_NAME]"),
        (
            "SELECT locate('ä' COLLATE UNICODE_AI, 'xxax')",
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE]",
        ),
        (
            "SELECT POSITION('ä' COLLATE UNICODE_AI IN 'xxax')",
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE]",
        ),
    ] {
        let error = match NativeSession::new().sql(sql).await {
            Ok(query) => query.collect().await.unwrap_err().to_string(),
            Err(error) => error.to_string(),
        };
        assert!(error.contains(expected), "{sql}: {error}");
        if sql.contains("en_US") {
            assert!(error.contains("[en_USA]"), "{error}");
        }
        if sql.contains("locate") {
            assert!(error.contains("STRING COLLATE UNICODE_AI"), "{error}");
        }
    }
}

#[tokio::test]
async fn unicode_and_locale_ordering_match_spark_430_probe_p127() {
    let nordic = ["z", "æ", "Æ", "ø", "å", "ä", "ö", "a", "á", "ch", "c"];
    for (collation, expected) in [
        (
            "sv",
            vec!["a", "á", "c", "ch", "z", "å", "ä", "æ", "Æ", "ö", "ø"],
        ),
        (
            "da",
            vec!["a", "á", "c", "ch", "z", "Æ", "æ", "ä", "ø", "ö", "å"],
        ),
        (
            "is",
            vec!["a", "á", "c", "ch", "z", "æ", "Æ", "ä", "ö", "ø", "å"],
        ),
    ] {
        assert_eq!(ordered(collation, &nordic).await, expected, "{collation}");
    }

    let chinese = ["中", "阿", "八", "重", "安", "张", "长", "啊", "白", "赵"];
    assert_eq!(
        ordered("zh", &chinese).await,
        ["阿", "啊", "安", "八", "白", "张", "长", "赵", "中", "重"],
        "zh uses Spark's pinyin ordering"
    );

    let unicode = ["ﬁ", "ø", "æ", "ß", "ss", "fi"];
    assert_eq!(
        ordered("UNICODE", &unicode).await,
        ["æ", "fi", "ﬁ", "ø", "ss", "ß"]
    );
}
