use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Values from Spark 4.3.0, to the last digit.
#[tokio::test]
async fn corr_and_regr_r2_match_spark() {
    for (sql, expected) in [
        (
            "SELECT corr(c1, c2) FROM VALUES (3, 2), (3, 3), (6, 4) as tab(c1, c2)",
            Some("0.8660254037844387"),
        ),
        (
            "SELECT regr_r2(y, x) FROM VALUES (1, 2), (2, 2), (2, 3), (2, 4) AS tab(y, x)",
            Some("0.2727272727272726"),
        ),
        (
            "SELECT regr_r2(y, x) FROM VALUES (1, 2), (2, null), (2, 3), (2, 4) AS tab(y, x)",
            Some("0.7500000000000001"),
        ),
        (
            "SELECT corr(c1, c2) FROM VALUES (1, 2) as tab(c1, c2)",
            None,
        ),
        (
            "SELECT regr_sxx(y, x) FROM VALUES (1, 2), (2, 2), (2, 3), (2, 4) AS tab(y, x)",
            Some("2.75"),
        ),
        (
            "SELECT regr_sxy(y, x) FROM VALUES (1, 2), (2, 2), (2, 3), (2, 4) AS tab(y, x)",
            Some("0.7499999999999998"),
        ),
        (
            "SELECT regr_syy(y, x) FROM VALUES (1, 2), (2, null), (2, 3), (2, 4) AS tab(y, x)",
            Some("0.6666666666666667"),
        ),
        (
            "SELECT regr_sxx(y, x) FROM VALUES (1, null) AS tab(y, x)",
            None,
        ),
    ] {
        let batches = {
            // Values from `local[1]`: one slice per VALUES.
            std::env::set_var("SPARK_RUST_DEFAULT_PARALLELISM", "1");
            NativeSession::new()
        }
        .sql(sql)
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
        let column = batches[0].column(0);
        match expected {
            Some(expected) => {
                assert_eq!(array_value_to_string(column, 0).unwrap(), expected, "{sql}")
            }
            None => assert!(column.is_null(0), "{sql}"),
        }
    }
}
