use engine_sql::NativeSession;

// rand's internal (seed, partition, row) form must not be reachable from
// SQL: the row argument drives the generator's skip loop.
#[tokio::test]
async fn user_written_rand_rejects_extra_arguments() {
    let session = NativeSession::new();
    for query in [
        "SELECT rand(1, 0, 9000000000000000000)",
        "SELECT randn(1, 0, 5) FROM range(2)",
        // Aliases with the rewrite's helper names do not unlock the form.
        "SELECT rand(1, __spark_partition_id, __spark_partition_row) FROM (SELECT 0 AS __spark_partition_id, 9000000000000000000 AS __spark_partition_row)",
    ] {
        let error = match session.sql(query).await {
            Ok(frame) => frame.collect().await.err(),
            Err(error) => Some(error),
        }
        .expect("extra rand arguments must fail");
        assert!(error.to_string().contains("WRONG_NUM_ARGS"), "{query}: {error}");
    }
    // User columns with the helper names stay user data (as in Spark): the
    // helpers take free names and the generator ignores the user values.
    let text = |sql: &'static str| {
        let session = &session;
        async move {
            let batches = session.sql(sql).await.unwrap().collect().await.unwrap();
            datafusion::arrow::util::pretty::pretty_format_batches(&batches)
                .unwrap()
                .to_string()
                .lines()
                .nth(3)
                .unwrap()
                .to_string()
        }
    };
    let shadowed = text("SELECT __spark_partition_id AS u, __spark_partition_row AS r, spark_partition_id() AS p, rand(1) AS x FROM (SELECT 5 AS __spark_partition_id, 9000000000000000000 AS __spark_partition_row)").await;
    let plain = text("SELECT 5 AS u, 9000000000000000000 AS r, spark_partition_id() AS p, rand(1) AS x FROM (SELECT 0 AS a)").await;
    assert_eq!(shadowed, plain);
    assert!(shadowed.starts_with("| 5 | 9000000000000000000 | 0 |"), "{shadowed}");
    let rows = session.sql("SELECT rand(7) FROM range(3)").await.unwrap().collect().await.unwrap();
    assert_eq!(rows.iter().map(|batch| batch.num_rows()).sum::<usize>(), 3);
}
