use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Seeded random functions reproduce Spark 4.3.0 values (single partition).
#[tokio::test]
async fn seeded_random_functions_match_spark() {
    let batches = NativeSession::new()
        .sql(
            "SELECT rand(0), rand(null), randn(0), random(0), randstr(3, 0), \
             uniform(10, 20, 0) > 0",
        )
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];
    let expected = [
        "0.7604953758285915",
        "0.7604953758285915",
        "1.6034991609278433",
        "0.7604953758285915",
        "ceV",
        "true",
    ];
    for (index, expected) in expected.iter().enumerate() {
        let value = array_value_to_string(batches[0].column(index), 0).unwrap();
        assert_eq!(value, *expected, "column {index}");
    }
}

#[tokio::test]
async fn seeded_rand_continues_the_stream_across_rows() {
    let batches = NativeSession::new()
        .sql("SELECT rand(1) FROM VALUES (1), (2), (3) t(a)")
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];
    let values = (0..3)
        .map(|row| array_value_to_string(batches[0].column(0), row).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        values,
        [
            "0.6363787615254752",
            "0.5993846534021868",
            "0.134842710012538"
        ]
    );
}
