//! `range()` table function with ordinal GROUP BY and in CTAS sources.

use datafusion::arrow::util::pretty::pretty_format_batches;
use engine_sql::NativeSession;

async fn run(session: &NativeSession, sql: &str) -> String {
    let batches = session
        .sql(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .collect()
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    pretty_format_batches(&batches).unwrap().to_string()
}

#[tokio::test]
async fn range_with_ordinal_group_by() {
    let session = NativeSession::new();
    let out = run(
        &session,
        "SELECT id % 3 k, count(*) c FROM range(0, 100000, 1, 8) GROUP BY 1 ORDER BY 1",
    )
    .await;
    assert!(out.contains("| 0 | 33334 |"), "{out}");
}

#[tokio::test]
async fn ordinal_group_by_with_values_and_mixed_keys() {
    let session = NativeSession::new();
    let out = run(
        &session,
        "SELECT id % 2 k, count(*) c FROM VALUES (1),(2),(3) AS t(id) GROUP BY 1 ORDER BY 1",
    )
    .await;
    assert!(
        out.contains("| 0 | 1 |") && out.contains("| 1 | 2 |"),
        "{out}"
    );
    let out = run(&session, "SELECT 'x' AS s, id % 2 k, sum(id) FROM VALUES (1),(2),(3) AS t(id) GROUP BY 1, 2 ORDER BY 2").await;
    assert!(out.contains("| x | 1 | 4 "), "{out}");
}

#[tokio::test]
async fn range_inside_ctas() {
    let session = NativeSession::new();
    run(
        &session,
        "CREATE TABLE r AS SELECT id, id * 2 AS v FROM range(10)",
    )
    .await;
    let out = run(&session, "SELECT sum(v) AS s FROM r").await;
    assert!(out.contains("| 90 |"), "{out}");
}

#[tokio::test]
async fn range_in_union_branches() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT id FROM range(3) UNION ALL SELECT id FROM range(2) ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 5);
    assert_eq!(batches[0].schema().field(0).name(), "id");
}
