use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

// Spark merges partial aggregates in partition order, so order-sensitive
// aggregates over a multi-partition range keep the rows' order.
#[tokio::test]
async fn order_sensitive_aggregates_merge_in_partition_order() {
    let session = NativeSession::new();
    for _ in 0..5 {
        let batches = session
            .sql("SELECT k, collect_list(id), first(id), last(id) FROM (SELECT id, id % 2 AS k FROM range(0, 10, 1, 4)) GROUP BY k ORDER BY k")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let rows = batches
            .iter()
            .flat_map(|batch| {
                (0..batch.num_rows()).map(move |row| {
                    (1..4)
                        .map(|column| array_value_to_string(batch.column(column), row).unwrap())
                        .collect::<Vec<_>>()
                        .join(" ")
                })
            })
            .collect::<Vec<_>>();
        assert_eq!(rows, ["[0, 2, 4, 6, 8] 0 8", "[1, 3, 5, 7, 9] 1 9"]);
    }
}

async fn column_strings(session: &NativeSession, sql: &str) -> Vec<String> {
    let batches = session.sql(sql).await.unwrap().collect().await.unwrap();
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(move |row| {
                (0..batch.num_columns())
                    .map(|column| array_value_to_string(batch.column(column), row).unwrap())
                    .collect::<Vec<_>>()
                    .join(" ")
            })
        })
        .collect()
}

// Spark keeps a sort below an order-sensitive aggregate, and its sorts keep
// ties in input order (a NULL key moves the first record, as Spark's
// UnsafeInMemorySorter does).
#[tokio::test]
async fn sorts_are_stable_and_kept_under_order_sensitive_aggregates() {
    let session = NativeSession::new();
    assert_eq!(
        column_strings(
            &session,
            "SELECT collect_list(id) FROM (SELECT id % 3 AS k, id FROM range(0, 12, 1, 4) ORDER BY k)"
        )
        .await,
        ["[0, 3, 6, 9, 1, 4, 7, 10, 2, 5, 8, 11]"]
    );
    assert_eq!(
        column_strings(
            &session,
            "SELECT s FROM VALUES (1, 'a'), (1, 'c'), (NULL, 'd'), (1, 'f') AS t(k, s) ORDER BY k"
        )
        .await,
        ["d", "c", "a", "f"]
    );
}

// Catalyst's MaxMinBy evaluates the value only for rows with an ordering.
#[tokio::test]
async fn max_by_skips_the_value_of_rows_without_ordering() {
    let session = NativeSession::new();
    assert_eq!(
        column_strings(
            &session,
            "SELECT max_by(d / d, l) FROM VALUES (0.0D, CAST(NULL AS BIGINT)), (1.0D, 1L) AS t(d, l)"
        )
        .await,
        ["1.0"]
    );
}

// A string buffer makes Spark plan a SortAggregate: partials leave each map
// by shuffle partition and the final sort moves records for the NULL key.
#[tokio::test]
async fn first_over_a_sort_aggregate_follows_spark() {
    let session = NativeSession::new();
    let mut rows = column_strings(
        &session,
        "SELECT i % 2, first(s) FROM VALUES (1, 'abc'), (2, 'B'), (3, ''), (NULL, NULL), (2, 'abc'), (5, 'xYz ') AS t(i, s) GROUP BY 1",
    )
    .await;
    rows.sort();
    // NULL renders as "": the NULL group is " ", group 1 keeps '' (i = 3).
    assert_eq!(rows, [" ", "0 B", "1 "]);
}
