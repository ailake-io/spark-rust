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
async fn theta_sketch_trim_matches_datasketches_retention() {
    // DS6 UpdateSketch (nominal=16) over longs 0..100 retains 23 entries
    // with estimate 136.1583366568041 (probed from datasketches-java);
    // our DS-exact trim must reproduce the retained set size and estimate.
    let sketch = value("SELECT hex(theta_sketch_agg(col, 4)) FROM range(100) tab(col)").await;
    // First bytes: preamble 03 03 03 00 00 1a cc93, retained=23 (0x17).
    assert!(sketch.starts_with("03030300001ACC9317000000"), "{sketch}");
    // Full byte-identical serialization vs datasketches-java (probe2.out).
    let ds_hex = "03030300001ACC93170000000000803FCA0361AAE7339F150A22DBB71C875F01FB38798913248F010F5D1190DC88B103E8A7BD68FE0B8604E2DACF9FCDEABE04ED0B4D6D52BA060515F97DCBBD86A105F7CE79D2837FC9056AA9CADE240AED0563319A572B2DE60740DE2EE1C9DB3D08698BB991B8685708B21E8B1C4525480B614ECD35427F6F0BB26F45601710360C83B932CCF95B7F0D6A918B0B0BE72C0F435B5536EEF09B0FFE162113FB98BC106F2BBCE0F96B5D11919DF55CF66FBA11F328775E8C381F13BD3273724691CC14";
    assert_eq!(sketch, ds_hex);
    // Spark SQL theta_sketch_estimate returns BIGINT (truncated estimate).
    let estimate =
        value("SELECT theta_sketch_estimate(theta_sketch_agg(col, 4)) FROM range(100) tab(col)")
            .await;
    assert_eq!(estimate, "136");
}
