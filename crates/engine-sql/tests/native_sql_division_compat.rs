use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Spark 4.3.0 (ANSI) division. Expected values come from `spark-sql`.
#[tokio::test]
async fn division_matches_spark() {
    let cases = [
        ("typeof(3 / 2)", "double"),
        ("3 / 2", "1.5"),
        ("typeof(3 div 2)", "bigint"),
        ("3 div 2", "1"),
        ("-7 div 2", "-3"),
        ("7.5 div 2", "3"),
        ("CAST(1 AS TINYINT) / CAST(2 AS SMALLINT)", "0.5"),
        ("typeof(1 / NULL)", "double"),
        ("typeof(3.0 / 2)", "decimal(6,5)"),
    ];
    let session = NativeSession::new();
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

#[tokio::test]
async fn division_by_zero_fails_like_spark() {
    let session = NativeSession::new();
    for expression in ["3 / 0", "CAST(3 AS DOUBLE) / 0", "3 div 0"] {
        let result = match session.sql(&format!("SELECT {expression}")).await {
            Ok(query) => query.collect().await.map(|_| ()),
            Err(error) => Err(error),
        };
        let Err(error) = result else {
            panic!("{expression} should fail");
        };
        assert!(
            error.to_string().contains("DIVIDE_BY_ZERO"),
            "{expression}: {error}"
        );
    }
}

/// The reported schema must match the data: Connect encodes results with it.
#[tokio::test]
async fn division_schema_is_double() {
    let session = NativeSession::new();
    let query = session.sql("SELECT 3 / 2 AS a").await.unwrap();
    assert_eq!(
        query.arrow_schema().field(0).data_type(),
        &datafusion::arrow::datatypes::DataType::Float64
    );
}
