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
        ("SELECT abs('-2')", "2.0"),
        ("SELECT typeof(pmod('7', 2))", "bigint"),
        ("SELECT pmod('7', 2.5D)", "2.0"),
        ("SELECT shiftleft('3', 1)", "6"),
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
        (
            "SELECT CAST(slice(array(1, 2, 3), '2', '1') AS STRING)",
            "[2]",
        ),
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
    for function in [
        "lag(v)",
        "lead(v, 2)",
        "ntile(2)",
        "cume_dist()",
        "percent_rank()",
    ] {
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

#[tokio::test]
async fn generators_and_inputs_match_spark() {
    for (sql, expected) in [
        (
            r#"SELECT c1 FROM (SELECT json_tuple('{"a":1,"b":{"x":1.50,"y":1e2}}', 'a', 'b'))"#,
            r#"{"x":1.5,"y":100.0}"#,
        ),
        (
            "SELECT count(*) FROM (SELECT inline_outer(CAST(NULL AS ARRAY<STRUCT<a:INT>>)))",
            "1",
        ),
        (
            "SELECT CAST(session_window(TIMESTAMP'2020-01-02 00:00:00', '5 minutes').end AS STRING)",
            "2020-01-02 00:05:00",
        ),
        (
            "SELECT count(*) FROM (SELECT session_window(NULL, NULL))",
            "0",
        ),
        (
            "SELECT CAST(try_make_timestamp(DATE'2020-01-02') AS STRING)",
            "2020-01-02 00:00:00",
        ),
        (
            "SELECT coalesce(CAST(unix_nanos(NULL) AS STRING), 'null')",
            "null",
        ),
        (
            "SELECT coalesce(CAST(time_bucket(NULL, NULL) AS STRING), 'null')",
            "null",
        ),
    ] {
        assert_eq!(value(sql).await.as_deref(), Ok(expected), "{sql}");
    }
    for sql in [
        "SELECT stack(2, 1, 2L, 3, 4)",
        "SELECT json_tuple(NULL, 'a')",
        "SELECT to_time(TIMESTAMP'2020-01-02 03:04:05')",
        "SELECT schema_of_csv(123)",
        "SELECT hmac(123, 123)",
        "SELECT try_aes_decrypt(123, 123)",
        "SELECT bitmap_count(NULL)",
        "SELECT try_make_timestamp('x')",
        "SELECT to_timestamp_ntz(20200102)",
        "SELECT int(DATE'2020-01-02')",
        "SELECT binary(300)",
        "SELECT date(300)",
    ] {
        assert!(value(sql).await.is_err(), "{sql} must fail like Spark");
    }
}

async fn columns(sql: &str) -> Vec<String> {
    NativeSession::new()
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect()
}

#[tokio::test]
async fn generator_columns_are_named_like_spark() {
    for (sql, expected) in [
        (
            r#"SELECT json_tuple('{"a":1}', 'a', 'b')"#,
            vec!["c0", "c1"],
        ),
        (
            r#"SELECT json_tuple('{"a":1}', 'a', 'b') AS (x, y)"#,
            vec!["x", "y"],
        ),
        ("SELECT stack(2, 1, 'a', 2, 'b')", vec!["col0", "col1"]),
        (
            "SELECT inline(array(named_struct('a', 1, 'b', 'x')))",
            vec!["a", "b"],
        ),
        ("SELECT * FROM explode(array(1, 2))", vec!["col"]),
        ("SELECT * FROM range(3)", vec!["id"]),
        (
            "SELECT t.k, e.v FROM VALUES (1, array(1, 2)) AS t(k, arr) \
             LATERAL VIEW explode(arr) e AS v",
            vec!["k", "v"],
        ),
        (
            r#"SELECT k, c0 FROM VALUES (1, '{"a":1}') AS t(k, j) LATERAL VIEW json_tuple(j, 'a') jt"#,
            vec!["k", "c0"],
        ),
        (
            "SELECT k, v FROM VALUES (1, array(1, 2)) AS t(k, arr), LATERAL explode(t.arr) AS e(v)",
            vec!["k", "v"],
        ),
    ] {
        assert_eq!(columns(sql).await, expected, "{sql}");
    }
    assert_eq!(
        value(
            "SELECT count(*) FROM VALUES (1, CAST(array() AS ARRAY<INT>)) AS t(k, arr) \
             LATERAL VIEW OUTER explode(arr) e AS v"
        )
        .await
        .as_deref(),
        Ok("1")
    );
}

/// Spark 4 ANSI binary operators: a string next to an integral operand is
/// BIGINT, next to a fractional one DOUBLE; two strings do not resolve.
#[tokio::test]
async fn string_operands_coerce_like_spark_ansi() {
    for (sql, expected) in [
        ("SELECT typeof('3' * CAST(2 AS SMALLINT))", "bigint"),
        ("SELECT '3' * 2L", "6"),
        ("SELECT typeof('2' + 1.5D)", "double"),
        ("SELECT '7' div 2", "3"),
        ("SELECT 7 div '2'", "3"),
        ("SELECT 2 | '3'", "3"),
        ("SELECT NULL div NULL", ""),
        ("SELECT '3000000000' > 1", "true"),
    ] {
        assert_eq!(value(sql).await.as_deref(), Ok(expected), "{sql}");
    }
    for (sql, class) in [
        ("SELECT '2' + '3'", "BINARY_OP_WRONG_TYPE"),
        ("SELECT '2' - NULL", "BINARY_OP_WRONG_TYPE"),
        ("SELECT 7 div 2.5F", "BINARY_OP_DIFF_TYPES"),
        ("SELECT 1.5D div 1.5D", "BINARY_OP_WRONG_TYPE"),
        ("SELECT 2 & 3.0D", "BINARY_OP_DIFF_TYPES"),
        ("SELECT true + 1", "BINARY_OP_DIFF_TYPES"),
        ("SELECT ~1.5D", "requires the \"INTEGRAL\" type"),
        (
            "SELECT DATE'2020-01-01' - 1.5D",
            "date_sub(DATE '2020-01-01', 1.5)",
        ),
        (
            "SELECT 2L + DATE'2020-01-01'",
            "date_add(DATE '2020-01-01', 2)",
        ),
    ] {
        let error = value(sql).await.expect_err(sql);
        assert!(error.contains(class), "{sql}: {error}");
    }
}

/// DataFrame `col("s") + col("i")` coerces like SQL.
#[tokio::test]
async fn dataframe_string_operands_coerce_like_spark() {
    use datafusion::prelude::col;
    let session = NativeSession::new();
    let frame = session
        .sql("SELECT '2' AS s, 3 AS i, true AS b")
        .await
        .unwrap();
    let batches = frame
        .select(vec![col("s") + col("i")])
        .unwrap()
        .collect()
        .await
        .unwrap();
    let field = batches[0].schema().field(0).clone();
    assert_eq!(field.name(), "s + i");
    assert_eq!(
        field.data_type(),
        &datafusion::arrow::datatypes::DataType::Int64
    );
    assert_eq!(array_value_to_string(batches[0].column(0), 0).unwrap(), "5");
    let error = frame
        .select(vec![col("b") + col("i")])
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("BINARY_OP_DIFF_TYPES"), "{error}");
}

/// Spark's unary `-`/`+` cast a string to DOUBLE; without ANSI, implicit
/// string casts are legacy casts (NULL when malformed, integral truncates).
#[tokio::test]
async fn unary_signs_and_legacy_implicit_casts_follow_spark() {
    for (sql, expected) in [
        ("SELECT -'2'", "-2.0"),
        ("SELECT +'3'", "3.0"),
        ("SELECT - -s FROM VALUES ('7') AS t(s)", "7.0"),
        ("SELECT +i FROM VALUES (1) AS t(i)", "1"),
        ("SELECT typeof(-'1')", "double"),
        ("SELECT substring('hello', '2', '2')", "el"),
        ("SELECT date_add('2024-01-01', '1')", "2024-01-02"),
        ("SELECT sign(INTERVAL -'100' YEAR)", "-1.0"),
    ] {
        assert_eq!(value(sql).await.as_deref(), Ok(expected), "{sql}");
    }
    assert_eq!(
        columns("SELECT -'2', - -s, +'3', -NULL FROM VALUES ('7') AS t(s)").await,
        ["(- 2)", "(- (- s))", "(+ 3)", "(- NULL)"]
    );
    let error = value("SELECT -true").await.expect_err("-true");
    assert!(error.contains("UNEXPECTED_INPUT_TYPE"), "{error}");
    let overflow = NativeSession::new()
        .sql("SELECT -CAST(-128 AS TINYINT)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err();
    let message = engine_sql::user_error_message(&overflow);
    assert!(message.starts_with("[ARITHMETIC_OVERFLOW]"), "{message}");
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.ansi.enabled", "false")
        .unwrap();
    let batches = session
        .sql("SELECT -'x', abs('x'), '1.5' = 1, '2.7' > 2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let row = (0..4)
        .map(|column| array_value_to_string(batches[0].column(column), 0).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(row, ["", "", "true", "false"]);
    let error = match session.sql("SELECT date_add('2024-01-01', 'x')").await {
        Ok(query) => query.collect().await.err().map(|error| error.to_string()),
        Err(error) => Some(error.to_string()),
    }
    .unwrap_or_default();
    assert!(
        error.contains("SECOND_FUNCTION_ARGUMENT_NOT_INTEGER"),
        "{error}"
    );
}

/// `date ± n` is named after Spark's `date_add`/`date_sub`; `date - date`
/// is an `INTERVAL DAY`; a narrowing DECIMAL cast names its input.
#[tokio::test]
async fn date_arithmetic_and_decimal_casts_follow_spark() {
    assert_eq!(
        columns("SELECT d + i, i + d, d - i, (d + 1) + 1, typeof(d + 1), i + 1 FROM VALUES (DATE'2024-01-01', 2) AS t(d, i)").await,
        [
            "date_add(d, i)",
            "date_add(d, i)\u{1}2",
            "date_sub(d, i)",
            "date_add(date_add(d, 1), 1)",
            "typeof(date_add(d, 1))",
            "(i + 1)"
        ]
    );
    // `date - date` is an INTERVAL DAY; `date + INTERVAL DAY` a date.
    assert_eq!(
        value("SELECT CAST(DATE'2024-01-05' - DATE'2024-01-01' AS STRING)")
            .await
            .unwrap(),
        "INTERVAL '4' DAY"
    );
    assert_eq!(
        value("SELECT typeof(DATE'2024-01-05' - DATE'2024-01-01')")
            .await
            .unwrap(),
        "interval day"
    );
    assert_eq!(
        value("SELECT CAST(DATE'2024-01-01' + (DATE'2024-01-05' - DATE'2024-01-01') AS STRING)")
            .await
            .unwrap(),
        "2024-01-05"
    );
    assert_eq!(
        value("SELECT concat('x', TIMESTAMP_NTZ'2024-01-02 10:00:00', INTERVAL '3' HOUR)")
            .await
            .unwrap(),
        "x2024-01-02 10:00:00INTERVAL '03' HOUR"
    );
    // `timestamp - date` is an INTERVAL DAY TO SECOND (the date at midnight).
    assert_eq!(
        value("SELECT CAST(TIMESTAMP_NTZ'2024-01-02 03:00:00' - DATE'2024-01-01' AS STRING)")
            .await
            .unwrap(),
        "INTERVAL '1 03:00:00' DAY TO SECOND"
    );
    // ANSI: interval and cast overflows raise Spark's errors.
    for (sql, expected) in [
        (
            "SELECT CAST(make_interval(178956970, 12) AS STRING)",
            "[ARITHMETIC_OVERFLOW] overflow.",
        ),
        (
            "SELECT CAST(make_ym_interval(2147483647, 12) AS STRING)",
            "[INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION]",
        ),
    ] {
        let error = value(sql).await.expect_err(sql);
        assert!(error.contains(expected), "{sql}: {error}");
    }
    let error = value("SELECT CAST(99.999 AS DECIMAL(4,2))")
        .await
        .expect_err("overflow");
    assert!(
        error.contains(" 99.999 cannot be represented as Decimal(4, 2)"),
        "{error}"
    );
    assert_eq!(
        value("SELECT CAST(-1.005 AS DECIMAL(3,2))")
            .await
            .as_deref(),
        Ok("-1.01")
    );
    for (sql, expected) in [
        (
            "SELECT (DATE'2024-01-05' - DATE'2024-01-01') > INTERVAL 1 DAY",
            "true",
        ),
        (
            "SELECT CAST(INTERVAL 7 SECOND / 2 AS STRING)",
            "INTERVAL '0 00:00:03.5' DAY TO SECOND",
        ),
    ] {
        assert_eq!(value(sql).await.as_deref(), Ok(expected), "{sql}");
    }
    assert_eq!(
        columns("SELECT 3 * INTERVAL 1 HOUR, INTERVAL -7 SECOND").await,
        ["(INTERVAL '01' HOUR * 3)", "INTERVAL '-07' SECOND"]
    );
    assert_eq!(
        columns("SELECT typeof(make_interval(1)), make_ym_interval() IS NULL").await,
        [
            "typeof(make_interval(1, 0, 0, 0, 0, 0, 0.000000))",
            "(make_ym_interval(0, 0) IS NULL)"
        ]
    );
    let error = value("SELECT INTERVAL 1 DAY / 0")
        .await
        .expect_err("divide");
    assert!(error.contains("INTERVAL_DIVIDED_BY_ZERO"), "{error}");
}
