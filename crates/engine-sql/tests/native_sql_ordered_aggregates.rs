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

/// Small joins follow Spark's broadcast joins: the streamed side's order,
/// a row's matches newest first, unmatched rows in place.
#[tokio::test]
async fn joins_follow_spark_broadcast_order() {
    let session = NativeSession::new();
    assert_eq!(
        column_strings(
            &session,
            "SELECT b.id, a.v FROM range(10) b JOIN VALUES (1L, 'x'), (1L, 'y'), (2L, 'q'), (1L, 'z') a(id, v) ON a.id = b.id"
        )
        .await,
        ["1 x", "1 y", "2 q", "1 z"]
    );
    assert_eq!(
        column_strings(
            &session,
            "SELECT b.k, a.v FROM VALUES ('p', 1), ('q', 2), ('p', 3), ('r', 4), ('s', 5), ('t', 6) b(k, n) JOIN VALUES ('p', 'x'), ('p', 'y'), ('p', 'z') a(k, v) ON a.k = b.k"
        )
        .await,
        ["p z", "p y", "p x", "p z", "p y", "p x"]
    );
    assert_eq!(
        column_strings(
            &session,
            "SELECT b.id, a.v FROM range(5) b LEFT JOIN VALUES (1L, 'x'), (1L, 'y'), (3L, 'z') a(id, v) ON a.id = b.id"
        )
        .await,
        ["0 ", "1 y", "1 x", "2 ", "3 z", "4 "]
    );
    assert_eq!(
        column_strings(
            &session,
            "SELECT a.k, b.k FROM VALUES ('a'), ('b') a(k) CROSS JOIN VALUES ('x'), ('y'), ('z') b(k)"
        )
        .await,
        ["a x", "b x", "a y", "b y", "a z", "b z"]
    );
    assert_eq!(
        column_strings(
            &session,
            "SELECT a.id, b.id FROM range(4) a JOIN range(4) b ON a.id < b.id"
        )
        .await,
        ["0 1", "0 2", "0 3", "1 2", "1 3", "2 3"]
    );
    // Full outer: Spark's sort merge join, by key.
    assert_eq!(
        column_strings(
            &session,
            "SELECT a.id, b.id FROM range(6) a FULL JOIN (SELECT id * 2 id FROM range(5)) b ON a.id = b.id"
        )
        .await,
        ["0 0", "1 ", "2 2", "3 ", "4 4", "5 ", " 6", " 8"]
    );
    // Grouped by a range's id: no exchange in Spark, the range's order.
    assert_eq!(
        column_strings(
            &session,
            "SELECT id FROM range(10) INTERSECT SELECT id FROM range(4, 12)"
        )
        .await,
        ["4", "5", "6", "7", "8", "9"]
    );
}

/// Without ORDER BY, the output aggregate's groups come out like Spark's
/// HashAggregate: each map's partials by shuffle partition, first seen.
#[tokio::test]
async fn group_by_output_follows_spark_hash_aggregate() {
    let session = NativeSession::new();
    assert_eq!(
        column_strings(&session, "SELECT id % 7 FROM range(100) GROUP BY 1").await,
        ["0", "6", "5", "1", "3", "2", "4"]
    );
    assert_eq!(
        column_strings(
            &session,
            "SELECT k FROM VALUES ('a'), ('b'), ('c'), ('a'), ('d'), ('e') t(k) GROUP BY k"
        )
        .await,
        ["a", "b", "c", "d", "e"]
    );
    // Without aggregate functions, groups with a NULL key come last (Spark
    // keeps the others in its fast hash map, emitted first).
    assert_eq!(
        column_strings(
            &session,
            "SELECT k FROM VALUES (NULL), ('a'), ('b'), (NULL), ('c') t(k) GROUP BY k"
        )
        .await,
        ["a", "b", "c", ""]
    );
    assert_eq!(
        column_strings(
            &session,
            "SELECT id % 3 FROM range(9) GROUP BY ROLLUP(id % 3)"
        )
        .await,
        ["0", "1", "2", ""]
    );
    // A window's output: one coalesced reduce partition sorted by the
    // partition keys (NULLs first), ties in map order.
    assert_eq!(
        column_strings(
            &session,
            "SELECT id, count(*) OVER (PARTITION BY cast(id % 3 AS string)) FROM range(9)"
        )
        .await,
        [
            "0 3", "3 3", "6 3", "1 3", "4 3", "7 3", "2 3", "5 3", "8 3"
        ]
    );
    // Windows over other partitionings: ties follow the window beneath.
    assert_eq!(
        column_strings(
            &session,
            "SELECT id, count(*) OVER (PARTITION BY id % 3) a, \
             count(*) OVER (PARTITION BY id % 2) b FROM range(12)"
        )
        .await,
        [
            "0 4 6", "6 4 6", "4 4 6", "10 4 6", "2 4 6", "8 4 6", "3 4 6", "9 4 6", "1 4 6",
            "7 4 6", "5 4 6", "11 4 6"
        ]
    );
    // Spark runs it as two aggregates; the inner one is the outer's map.
    assert_eq!(
        column_strings(
            &session,
            "SELECT id % 7, count(DISTINCT id % 3) FROM range(100) GROUP BY 1"
        )
        .await,
        ["0 3", "6 3", "5 3", "1 3", "3 3", "2 3", "4 3"]
    );
}

/// Several SELECT-list generators nest like Spark 4 (first outermost);
/// one nested in an expression is Spark's error; repeated aliases stay.
#[tokio::test]
async fn select_generators_and_repeated_aliases_follow_spark() {
    let session = NativeSession::new();
    assert_eq!(
        column_strings(
            &session,
            "SELECT explode(array(1, 2)), explode(array('a', 'b'))"
        )
        .await,
        ["1 a", "1 b", "2 a", "2 b"]
    );
    assert_eq!(
        column_strings(
            &session,
            "SELECT g1.c, g2.c FROM range(2) LATERAL VIEW explode(array(id)) g1 AS c \
             LATERAL VIEW explode(array(0)) g2 AS c"
        )
        .await,
        ["0 0", "1 0"]
    );
    assert_eq!(
        column_strings(&session, "SELECT 1 AS a, 2 AS a").await,
        ["1 2"]
    );
    // Quoted names stay quoted through the rewrite.
    assert_eq!(
        column_strings(
            &session,
            "SELECT g1.`x``y`, g2.`x``y` FROM range(1) LATERAL VIEW explode(array(1)) g1 AS `x``y` \
             LATERAL VIEW explode(array(2)) g2 AS `x``y`"
        )
        .await,
        ["1 2"]
    );
    session
        .set_spark_config("spark.sql.pyspark.worker.logging.enabled", "true")
        .unwrap();
    assert!(
        column_strings(&session, "SELECT * FROM python_worker_logs()")
            .await
            .is_empty()
    );
    let error = session
        .sql("SELECT 1 + explode(array(1, 2))")
        .await
        .err()
        .expect("nested generator")
        .to_string();
    assert!(
        error.contains("UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS"),
        "{error}"
    );
}
