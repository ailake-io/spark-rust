//! More Spark output names; expected values come from Spark 4.3.0.

use engine_sql::spark_expression_name;

#[test]
fn names_match_spark() {
    let cases = [
        ("7 div 2", "(7 div 2)"),
        ("extract(DOW FROM d)", "extract(DOW FROM d)"),
        ("extract(Year FROM d)", "extract(Year FROM d)"),
        ("extract(minute FROM\n  ts)", "extract(minute FROM ts)"),
        ("DATE'2024' + 1", "date_add(DATE '2024-01-01', 1)"),
        ("1 + DATE'2024-1-5'", "date_add(DATE '2024-01-05', 1)"),
        ("DATE'2024' - 1", "date_sub(DATE '2024-01-01', 1)"),
        (
            "datediff(DAY, TIMESTAMP'2024-01-31', TIMESTAMP'2024-02-29')",
            "timestampdiff(DAY, TIMESTAMP '2024-01-31 00:00:00', TIMESTAMP '2024-02-29 00:00:00')",
        ),
        (
            "convert_timezone('UTC', TIMESTAMP_NTZ'2024-01-01 10:00:00')",
            "convert_timezone(current_timezone(), UTC, TIMESTAMP_NTZ '2024-01-01 10:00:00')",
        ),
        ("round(2.5)", "round(2.5, 0)"),
        ("bround(2.5)", "bround(2.5, 0)"),
        ("floor(-1.5)", "FLOOR(-1.5)"),
        ("ceil(1.2)", "CEIL(1.2)"),
        (
            "months_between(DATE'2024-03-31', DATE'2024-01-31')",
            "months_between(DATE '2024-03-31', DATE '2024-01-31', true)",
        ),
        (
            "sum(CAST(id AS DECIMAL(10,2)))",
            "sum(CAST(id AS DECIMAL(10,2)))",
        ),
        ("typeof(1L)", "typeof(1)"),
        ("CAST(id AS DOUBLE) / 3", "(CAST(id AS DOUBLE) / 3)"),
        ("max(CAST(id AS INT) + 1)", "max((CAST(id AS INT) + 1))"),
        ("CAST(id AS INT)", "id"),
        ("id NOT BETWEEN 1 AND 2", "(NOT between(id, 1, 2))"),
        (
            "lag(id) OVER (ORDER BY id)",
            "lag(id, 1, NULL) OVER (ORDER BY id ASC NULLS FIRST ROWS BETWEEN -1 FOLLOWING AND -1 FOLLOWING)",
        ),
        (
            "lead(id, 2, 0) OVER (PARTITION BY k ORDER BY id DESC)",
            "lead(id, 2, 0) OVER (PARTITION BY k ORDER BY id DESC NULLS LAST ROWS BETWEEN 2 FOLLOWING AND 2 FOLLOWING)",
        ),
        ("double('1.5')", "1.5"),
        ("CAST(double('NaN') AS DECIMAL(5,1))", "CAST(NaN AS DECIMAL(5,1))"),
        ("1.5f + 2f", "(1.5 + 2.0)"),
        ("typeof(1e0)", "typeof(1.0)"),
        ("2.5e10 + 1", "(2.5E10 + 1)"),
        (
            "from_json('{\"x\":2}', 'x INT').x",
            "from_json({\"x\":2}).x",
        ),
    ];
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        let got = spark_expression_name(sql);
        if got.as_deref() != Some(expected) {
            wrong.push(format!("{sql}: got {got:?}, want {expected}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// `round`/`bround` of a DECIMAL without a scale keep a DECIMAL result.
#[tokio::test]
async fn round_decimal_without_scale() {
    use datafusion::arrow::util::display::array_value_to_string;
    let session = engine_sql::NativeSession::new();
    let cases = [
        ("typeof(round(2.5))", "decimal(2,0)"),
        ("round(2.5)", "3"),
        ("round(-2.5)", "-3"),
        ("typeof(bround(2.5))", "decimal(2,0)"),
        ("bround(2.5)", "2"),
        ("typeof(round(2.5, 0))", "decimal(2,0)"),
    ];
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        let batches = session
            .sql(&format!("SELECT {sql}"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let got = array_value_to_string(batches[0].column(0), 0).unwrap();
        if got != expected {
            wrong.push(format!("{sql}: got {got}, want {expected}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Spark allows duplicate output names; the marker only lives internally.
#[tokio::test]
async fn duplicate_output_names() {
    let session = engine_sql::NativeSession::new();
    let query = session
        .sql("SELECT typeof(1), typeof(1L), id, id FROM range(1)")
        .await
        .unwrap();
    let schema = engine_sql::spark_output_schema(&query.arrow_schema());
    let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["typeof(1)", "typeof(1)", "id", "id"]);
    let batches = query.collect().await.unwrap();
    assert_eq!(batches[0].num_columns(), 4);
}

// DataFusion drops cast types from internal names; Spark plans these.
#[tokio::test]
async fn aggregates_differing_only_in_cast_types() {
    let session = engine_sql::NativeSession::new();
    let batches = session
        .sql("SELECT max(CAST(id AS SMALLINT)), max(CAST(id AS TINYINT)), sum(CAST(id AS INT)), sum(CAST(id AS DOUBLE)) FROM range(3)")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("execute");
    let schema = batches[0].schema();
    let names: Vec<_> = schema.fields().iter().map(|f| engine_sql::spark_output_name(f.name()).to_string()).collect();
    assert_eq!(
        names,
        ["max(CAST(id AS SMALLINT))", "max(CAST(id AS TINYINT))", "sum(CAST(id AS INT))", "sum(CAST(id AS DOUBLE))"]
    );
    let text = datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string();
    assert!(text.contains("| 2                         | 2                        | 3                    | 3.0"), "{text}");
}

// Spark: round(-0.0d, 1) is 0.0; NaN/Infinity cast to DECIMAL is NULL; a
// column outside an aggregate without GROUP BY is MISSING_GROUP_BY.
#[tokio::test]
async fn round_zero_nan_decimal_and_missing_group_by() {
    let session = engine_sql::NativeSession::new();
    let batches = session
        .sql("SELECT round(-0.0d, 1), round(-0.04d, 1), CAST(double('NaN') AS DECIMAL(5,1)), CAST(double('-Infinity') AS DECIMAL(5,1))")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("execute");
    let text = datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string();
    let row = text.lines().nth(3).unwrap().replace(' ', "");
    assert_eq!(row, "|0.0|0.0|||", "{text}");
    let error = match session.sql("SELECT max(id), id + 1 FROM range(3)").await {
        Ok(frame) => frame.collect().await.err().expect("should fail"),
        Err(error) => error,
    };
    assert!(
        engine_sql::user_error_message(&error).starts_with("[MISSING_GROUP_BY]"),
        "{error}"
    );
}
