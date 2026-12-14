//! Spark 4.3.0 implicit input casts for built-ins (values from Spark 4.3.0,
//! spark-shell local[1]).

use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

async fn value(sql: &str) -> Result<String, String> {
    let batches = NativeSession::new()
        .sql(sql)
        .await
        .map_err(|error| error.to_string())?
        .collect()
        .await
        .map_err(|error| error.to_string())?;
    Ok(array_value_to_string(batches[0].column(0), 0).unwrap())
}

#[tokio::test]
async fn builtins_cast_inputs_like_spark() {
    for (sql, expected) in [
        ("SELECT sqrt('2')", "1.4142135623730951"),
        ("SELECT atan2('2', '2')", "0.7853981633974483"),
        ("SELECT ceil('2')", "2"),
        ("SELECT factorial(2.5D)", "2"),
        ("SELECT bin('2')", "10"),
        ("SELECT lower(123)", "123"),
        ("SELECT upper(X'6162')", "AB"),
        ("SELECT hex(true)", "74727565"),
        ("SELECT unhex(2L)", "02"),
        ("SELECT substring_index(123, 123, 123)", "123"),
        ("SELECT ln(-3)", ""),
        ("SELECT log(-3, -3)", ""),
        ("SELECT isnan(NULL)", "false"),
        ("SELECT sqrt(-3)", "NaN"),
        ("SELECT CAST(unbase64('abc') AS STRING)", "i\u{fffd}"),
        ("SELECT validate_utf8(123)", "123"),
    ] {
        assert_eq!(value(sql).await.as_deref(), Ok(expected), "{sql}");
    }
}

#[tokio::test]
async fn booleans_are_not_numbers() {
    for sql in [
        "SELECT sqrt(true)",
        "SELECT factorial(true)",
        "SELECT bin(true)",
    ] {
        assert!(value(sql).await.is_err(), "{sql} must fail like Spark");
    }
}

#[tokio::test]
async fn cast_and_case_follow_spark_ansi_rules() {
    for (sql, expected) in [
        ("SELECT decimal(true)", "1"),
        ("SELECT boolean(CAST(12.5 AS DECIMAL(4,1)))", "true"),
        (
            "SELECT typeof(CASE WHEN true THEN 1 ELSE '2' END)",
            "bigint",
        ),
        (
            "SELECT typeof(CASE WHEN true THEN 1.5D ELSE '2' END)",
            "double",
        ),
        (
            "SELECT typeof(CASE WHEN true THEN DATE'2020-01-01' ELSE TIMESTAMP'2020-01-01 01:00:00' END)",
            "timestamp",
        ),
        ("SELECT typeof(if(true, 1, '2'))", "bigint"),
        ("SELECT CAST(slice(array(1, 2, 3), '2', '1') AS STRING)", "[2]"),
        ("SELECT typeof(ifnull(1, '2'))", "bigint"),
        (
            "SELECT typeof(if(true, DATE'2020-01-01', TIMESTAMP'2020-01-01 01:00:00'))",
            "timestamp",
        ),
    ] {
        assert_eq!(value(sql).await.as_deref(), Ok(expected), "{sql}");
    }
    for sql in [
        "SELECT CASE WHEN 1 THEN 'a' END",
        "SELECT CASE WHEN 'true' THEN 'a' ELSE 'b' END",
    ] {
        assert!(value(sql).await.is_err(), "{sql} must fail like Spark");
    }
}

#[tokio::test]
async fn aggregates_coerce_and_validate_like_spark() {
    for (sql, expected) in [
        (
            "SELECT regr_count(y, x) FROM VALUES ('2', '2'), ('3', '3') AS t(y, x)",
            "2",
        ),
        (
            "SELECT regr_sxx(y, x) FROM VALUES ('2', '2'), ('3', '3') AS t(y, x)",
            "0.5",
        ),
        (
            "SELECT try_sum(c) FROM VALUES ('2'), ('3'), ('5') AS t(c)",
            "10.0",
        ),
        (
            "SELECT array_agg(c) FROM VALUES (CAST(NULL AS INT)), (1) AS t(c)",
            "[1]",
        ),
        (
            "SELECT array_agg(c) FROM VALUES (1) AS t(c) WHERE false",
            "[]",
        ),
    ] {
        assert_eq!(value(sql).await.as_deref(), Ok(expected), "{sql}");
    }
    for sql in [
        "SELECT bitmap_or_agg(c) FROM VALUES (1L) AS t(c)",
        "SELECT bitmap_construct_agg(c) FROM VALUES (true) AS t(c)",
        "SELECT theta_union_agg(c) FROM VALUES (1) AS t(c)",
    ] {
        assert!(value(sql).await.is_err(), "{sql} must fail like Spark");
    }
}

#[tokio::test]
async fn version_reports_the_emulated_spark_release() {
    assert_eq!(
        value("SELECT version()").await.as_deref(),
        Ok("4.3.0 98bc0212c94705434471627068f41e374ccab143")
    );
}

#[tokio::test]
async fn misc_edges_match_spark() {
    for (sql, expected) in [
        (
            "SELECT schema_of_xml('abc')",
            "STRUCT<_corrupt_record: STRING>",
        ),
        ("SELECT typeof(date_part(NULL, NULL))", "double"),
        ("SELECT coalesce(to_csv(NULL), 'null')", "null"),
        ("SELECT coalesce(to_xml(NULL), 'null')", "null"),
    ] {
        assert_eq!(value(sql).await.as_deref(), Ok(expected), "{sql}");
    }
    assert_eq!(
        value(
            "SELECT schema_of_variant_agg(parse_json(s)) FROM VALUES (CAST(NULL AS STRING)) AS t(s)"
        )
        .await
        .as_deref(),
        Ok("VOID")
    );
    for sql in [
        "SELECT parse_json(123)",
        "SELECT try_parse_json(X'61')",
        "SELECT to_variant_object(123)",
    ] {
        assert!(value(sql).await.is_err(), "{sql} must fail like Spark");
    }
}

#[tokio::test]
async fn timestamp_variants_fail_on_invalid_input_under_ansi() {
    for sql in [
        "SELECT to_timestamp_ntz('x')",
        "SELECT to_timestamp_ltz('x')",
    ] {
        assert!(
            value(sql).await.is_err(),
            "{sql} must fail like Spark (ANSI)"
        );
    }
}

#[tokio::test]
async fn numbers_and_timestamps_cast_like_spark() {
    for (sql, expected) in [
        ("SELECT CAST(1.5e9D AS STRING)", "1.5E9"),
        ("SELECT CAST(0.0001D AS STRING)", "1.0E-4"),
        ("SELECT CAST(1234567.0D AS STRING)", "1234567.0"),
        (
            "SELECT CAST(CAST('Infinity' AS DOUBLE) AS STRING)",
            "Infinity",
        ),
        ("SELECT CAST(array(1.5e9D, 0.5D) AS STRING)", "[1.5E9, 0.5]"),
        // Seconds since the epoch both ways (independent of the session zone).
        (
            "SELECT CAST(bigint(timestamp(1577934245)) AS STRING)",
            "1577934245",
        ),
        ("SELECT CAST(double(timestamp(2.7D)) AS STRING)", "2.7"),
        ("SELECT CAST(bigint(timestamp(-2.5D)) AS STRING)", "-3"),
    ] {
        assert_eq!(value(sql).await.as_deref(), Ok(expected), "{sql}");
    }
}

#[tokio::test]
async fn derived_table_keeps_its_order_like_spark() {
    assert_eq!(
        value("SELECT upper(k) FROM (SELECT k FROM VALUES ('b'), ('c'), ('a') AS t(k) ORDER BY k)")
            .await
            .as_deref(),
        Ok("A")
    );
}

#[tokio::test]
async fn offset_and_rank_windows_reject_custom_frames_like_spark() {
    let over = "OVER (ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)";
    for function in ["lag(v)", "lead(v, 2)", "ntile(2)", "cume_dist()", "percent_rank()"] {
        let sql = format!("SELECT {function} {over} FROM VALUES (1), (2) AS t(v)");
        assert!(value(&sql).await.is_err(), "{sql} must fail like Spark");
    }
    assert_eq!(
        value("SELECT lag(v) OVER (ORDER BY v) FROM VALUES (1), (2) AS t(v) ORDER BY v DESC")
            .await
            .as_deref(),
        Ok("1")
    );
}
