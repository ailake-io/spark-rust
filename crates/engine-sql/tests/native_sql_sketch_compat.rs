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

#[tokio::test]
async fn theta_sketches_serialize_like_spark() {
    // Spark 4.3 writes CompactSketch.toByteArrayCompressed(): serial
    // version 4 (bit-packed hash deltas), or version 3 when empty or holding
    // one hash. Expected bytes come from Spark 4.3.
    let cases = [
        ("SELECT hex(theta_sketch_agg(col, 4)) FROM range(100) tab(col)", "0204033A011ACC936A918B0B0BE72C0F1057E1C72DF6C88282F9CF6D19E16F188993241A609050D48321D8AC4AD90E37B3CDC48CBE847CF84CD7D310B26B31AD78C3B4A027F8C606FBD5E208E2A84314369CDF9230678CF87F915EBA7A2652B374198CEEB08AAD29BC2F2322B464D242759FD19422FAF31A4354A9E08545494BE26BED49D1"),
        ("SELECT hex(theta_sketch_agg(col)) FROM range(5) tab(col)", "0104033E011ACC930516861AF72DF7E45429C550C15B0E52B597E52DCC736E60C1A71047DB64D422F49218474D475354"),
        ("SELECT hex(theta_sketch_agg(col)) FROM range(1) tab(col)", "01030300003ACC93E56B61EEC8804420"),
        ("SELECT hex(theta_sketch_agg(col)) FROM range(0) tab(col)", "01030300001E0000"),
    ];
    for (sql, expected) in cases {
        assert_eq!(value(sql).await, expected, "{sql}");
        // Spark's bytes read back with the same estimate.
        let estimate = sql.replace("hex(theta_sketch_agg", "theta_sketch_estimate(theta_sketch_agg");
        let read = format!("SELECT theta_sketch_estimate(unhex('{expected}'))");
        assert_eq!(value(&read).await, value(&estimate).await, "{sql}");
    }
    assert_eq!(
        value("SELECT theta_sketch_estimate(theta_sketch_agg(col, 4)) FROM range(100) tab(col)").await,
        "135"
    );
    // An intersection of only NULL sketches is empty (estimate 0).
    assert_eq!(
        value("SELECT tuple_sketch_estimate_double(tuple_intersection_agg_double(sketch)) FROM VALUES (CAST(NULL AS BINARY)) tab(sketch)").await,
        "0.0"
    );
    // 100000 values at lgK 12: Spark's sketch is 25618 bytes.
    let large = value("SELECT hex(theta_sketch_agg(col, 12)) FROM range(100000) tab(col)").await;
    assert_eq!(large.len(), 2 * 25618);
    assert!(large.starts_with("02040332021ACC934CB24F6C66ED580500100E01700DE2A4857F7E57BE8B7163E9EBDD68F80CC761"), "{large}");
}

#[tokio::test]
async fn hll_sketches_serialize_like_spark() {
    // Spark writes Apache DataSketches HLL_8 updatable sketches.
    let cases = [
        (
            "SELECT hex(hll_sketch_agg(id)) FROM range(5)",
            "0201070C03000508CBD7C2042BF2FB06862FF90D7581660781BC5D06000000000000000000000000",
        ),
        (
            "SELECT hex(hll_sketch_agg(id, 10)) FROM range(0)",
            "0201070A030400080000000000000000000000000000000000000000000000000000000000000000",
        ),
        (
            "SELECT hex(hll_union(hll_sketch_agg(id), hll_sketch_agg(id + 3))) FROM range(5)",
            "0301070C05000009080000000000000081BC5D0600000000000000000000000000000000862FF90D00000000000000000000000000000000CBD7C20400000000000000000000000000000000C1E91705000000000000000000000000000000007581660700000000000000000000000000000000FC2D420A7B65E6082BF2FB06000000000000000000000000",
        ),
        (
            "SELECT hex(hll_sketch_agg(s)) FROM VALUES ('a'), (''), (NULL) t(s)",
            "0201070C030001082F823B0400000000000000000000000000000000000000000000000000000000",
        ),
        (
            "SELECT hll_sketch_estimate(X'0201070C03000508CBD7C2042BF2FB06862FF90D7581660781BC5D06000000000000000000000000')",
            "5",
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(value(sql).await, expected, "{sql}");
    }
    let error = NativeSession::new()
        .sql("SELECT hll_sketch_estimate(X'0102')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("[HLL_INVALID_INPUT_SKETCH_BUFFER]"), "{error}");
}
