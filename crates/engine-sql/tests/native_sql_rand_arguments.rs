use engine_sql::NativeSession;

// rand's internal (seed, partition, row) form must not be reachable from
// SQL: the row argument drives the generator's skip loop.
#[tokio::test]
async fn user_written_rand_rejects_extra_arguments() {
    let session = NativeSession::new();
    for query in [
        "SELECT rand(1, 0, 9000000000000000000)",
        "SELECT randn(1, 0, 5) FROM range(2)",
    ] {
        let error = match session.sql(query).await {
            Ok(frame) => frame.collect().await.err(),
            Err(error) => Some(error),
        }
        .expect("extra rand arguments must fail");
        assert!(error.to_string().contains("WRONG_NUM_ARGS"), "{error}");
    }
    let rows = session.sql("SELECT rand(7) FROM range(3)").await.unwrap().collect().await.unwrap();
    assert_eq!(rows.iter().map(|batch| batch.num_rows()).sum::<usize>(), 3);
}
