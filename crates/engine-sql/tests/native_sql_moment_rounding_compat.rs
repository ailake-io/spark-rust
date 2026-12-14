//! Last-digit rounding of Spark 4.3.0 moment aggregates (values from Spark).

use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

#[tokio::test]
async fn moments_round_like_spark() {
    for (sql, expected) in [
        (
            "SELECT kurtosis(col) FROM VALUES (-10), (-20), (100), (1000) AS tab(col)",
            "-0.7014368047529618",
        ),
        (
            "SELECT skewness(col) FROM VALUES (-10), (-20), (100), (1000) AS tab(col)",
            "1.1135657469022013",
        ),
        (
            "SELECT skewness(col) FROM VALUES (-1000), (-100), (10), (20) AS tab(col)",
            "-1.1135657469022011",
        ),
        (
            "SELECT regr_sxx(y, x) FROM VALUES (1, 2), (2, 2), (2, 3), (2, 4) AS tab(y, x)",
            "2.7499999999999996",
        ),
        (
            "SELECT regr_syy(y, x) FROM VALUES (1, 2), (2, 2), (2, 3), (2, 4) AS tab(y, x)",
            "0.7499999999999999",
        ),
        (
            "SELECT regr_syy(y, x) FROM VALUES (1, 2), (2, null), (2, 3), (2, 4) AS tab(y, x)",
            "0.6666666666666666",
        ),
    ] {
        let batches = NativeSession::new()
            .sql(sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            array_value_to_string(batches[0].column(0), 0).unwrap(),
            expected,
            "{sql}"
        );
    }
}
