//! Spark widens DECIMAL with FLOAT/DOUBLE to DOUBLE (`findWiderTypeForTwo`),
//! so fractional DECIMAL literals mix with NaN and large doubles.

use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::pretty::pretty_format_batches;
use engine_sql::NativeSession;

async fn run(query: &str) -> (DataType, String) {
    let batches = NativeSession::new()
        .sql(query)
        .await
        .unwrap_or_else(|error| panic!("{query}: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{query}: {error}"));
    let data_type = batches[0].schema().field(0).data_type().clone();
    let text = pretty_format_batches(&batches).unwrap().to_string();
    let value = text
        .lines()
        .nth(3)
        .unwrap()
        .trim_matches(['|', ' '])
        .to_owned();
    (data_type, value)
}

#[tokio::test]
async fn decimal_literals_widen_to_double_with_floating_operands() {
    let nan = "CAST('NaN' AS DOUBLE)";
    for (query, data_type, value) in [
        (format!("SELECT {nan} = 1.5"), DataType::Boolean, "false"),
        (
            format!("SELECT CAST(1E300 AS DOUBLE) < 1.5"),
            DataType::Boolean,
            "false",
        ),
        (
            format!("SELECT {nan} IN (1.5, 2.5)"),
            DataType::Boolean,
            "false",
        ),
        (
            format!("SELECT CAST(2 AS DOUBLE) BETWEEN 1.5 AND 2.5"),
            DataType::Boolean,
            "true",
        ),
        (
            format!("SELECT coalesce({nan}, 1.5)"),
            DataType::Float64,
            "NaN",
        ),
        (
            format!("SELECT nvl(CAST(NULL AS DOUBLE), 1.5)"),
            DataType::Float64,
            "1.5",
        ),
        (
            format!("SELECT greatest({nan}, 1.5)"),
            DataType::Float64,
            "NaN",
        ),
        (
            format!("SELECT CASE WHEN true THEN {nan} ELSE 1.5 END"),
            DataType::Float64,
            "NaN",
        ),
        (
            format!("SELECT if(false, {nan}, 1.5)"),
            DataType::Float64,
            "1.5",
        ),
        (
            format!("SELECT CAST(1.5 AS FLOAT) = 1.5"),
            DataType::Boolean,
            "true",
        ),
        (format!("SELECT 1.5 = 1.50"), DataType::Boolean, "true"),
    ] {
        assert_eq!(run(&query).await, (data_type, value.to_owned()), "{query}");
    }
    // DECIMAL-only expressions keep DECIMAL.
    assert!(matches!(
        run("SELECT coalesce(1.5, 2.25)").await.0,
        DataType::Decimal128(..)
    ));
}
