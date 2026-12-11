//! Spark 4.3 sketch functions; expected values come from Spark 4.3.0.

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
async fn distinct_count_sketches_match_spark_on_small_inputs() {
    let cases = [
        (
            "SELECT hll_sketch_estimate(hll_union(hll_sketch_agg(col1), hll_sketch_agg(col2))) FROM VALUES (1, 4), (1, 4), (2, 5), (2, 5), (3, 6) tab(col1, col2)",
            "6",
        ),
        (
            "SELECT hll_sketch_estimate(hll_union_agg(sketch, true)) FROM (SELECT hll_sketch_agg(col) as sketch FROM VALUES (1) tab(col) UNION ALL SELECT hll_sketch_agg(col, 20) as sketch FROM VALUES (1) tab(col))",
            "1",
        ),
        (
            "SELECT theta_sketch_estimate(theta_difference(theta_sketch_agg(col1), theta_sketch_agg(col2))) FROM VALUES (5, 4), (1, 4), (2, 5), (2, 5), (3, 1) tab(col1, col2)",
            "2",
        ),
        (
            "SELECT theta_sketch_estimate(theta_intersection_agg(sketch)) FROM VALUES (CAST(NULL AS BINARY)) tab(sketch)",
            "0",
        ),
        (
            "SELECT tuple_sketch_summary_integer(tuple_sketch_agg_integer(key, summary)) FROM VALUES (1, 1), (1, 2), (2, 3) tab(key, summary)",
            "6",
        ),
        (
            "SELECT tuple_sketch_estimate_double(tuple_intersection_theta_double(tuple_sketch_agg_double(col1, val1), theta_sketch_agg(col2))) FROM VALUES (1, 1.0D, 1), (2, 2.0D, 2), (3, 3.0D, 4) tab(col1, val1, col2)",
            "2.0",
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(value(sql).await, expected, "{sql}");
    }
}

#[tokio::test]
async fn quantile_frequency_and_bitmap_sketches_match_spark() {
    let cases = [
        (
            "SELECT kll_sketch_get_n_bigint(kll_merge_agg_bigint(sketch)) FROM (SELECT kll_sketch_agg_bigint(col) as sketch FROM VALUES (1), (2), (3) tab(col) UNION ALL SELECT kll_sketch_agg_bigint(col) as sketch FROM VALUES (4), (5), (6) tab(col))",
            "6",
        ),
        (
            "SELECT kll_sketch_get_quantile_double(kll_sketch_agg_double(col), 0.5) FROM VALUES (CAST(1.0 AS DOUBLE)), (CAST(2.0 AS DOUBLE)), (CAST(3.0 AS DOUBLE)) tab(col)",
            "2.0",
        ),
        (
            "SELECT approx_top_k(expr, 10, 100) FROM VALUES (0), (1), (1), (2), (2), (2) AS tab(expr)",
            "[{item: 2, count: 3}, {item: 1, count: 2}, {item: 0, count: 1}]",
        ),
        (
            "SELECT hex(count_min_sketch(col, 0.5d, 0.5d, 1)) FROM VALUES (1), (2), (1) AS tab(col)",
            "0000000100000000000000030000000100000004000000005D8D6AB90000000000000000000000000000000200000000000000010000000000000000",
        ),
        (
            "SELECT substring(hex(bitmap_and_agg(col)), 0, 6) FROM VALUES (X 'F0'), (X '70'), (X '30') AS tab(col)",
            "300000",
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(value(sql).await, expected, "{sql}");
    }
}
