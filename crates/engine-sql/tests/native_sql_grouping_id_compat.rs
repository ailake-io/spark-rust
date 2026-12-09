use std::collections::BTreeSet;

use datafusion::arrow::array::{Array, Int32Array, Int64Array};
use engine_sql::NativeSession;

type GroupingRow = (Option<i32>, Option<i32>, i64, i64, i64);

async fn grouping_rows(sql: &str) -> BTreeSet<GroupingRow> {
    let batches = NativeSession::new()
        .sql(sql)
        .await
        .expect("grouping_id SQL should plan")
        .collect()
        .await
        .expect("grouping_id SQL should execute");
    let mut rows = BTreeSet::new();
    for batch in &batches {
        let a = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("grouping expression a should remain INT");
        let b = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("grouping expression b should remain INT");
        let implicit_id = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("grouping_id should return BIGINT");
        let explicit_id = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("grouping_id should return BIGINT");
        let count = batch
            .column(4)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count should return BIGINT");

        rows.extend((0..batch.num_rows()).map(|row| {
            (
                (!a.is_null(row)).then(|| a.value(row)),
                (!b.is_null(row)).then(|| b.value(row)),
                implicit_id.value(row),
                explicit_id.value(row),
                count.value(row),
            )
        }));
    }
    rows
}

fn expected_all_sets() -> BTreeSet<GroupingRow> {
    [
        (Some(1), Some(10), 0, 0, 1),
        (Some(1), Some(20), 0, 0, 1),
        (Some(2), Some(10), 0, 0, 1),
        (Some(1), None, 1, 1, 2),
        (Some(2), None, 1, 1, 1),
        (None, Some(10), 2, 2, 2),
        (None, Some(20), 2, 2, 1),
        (None, None, 3, 3, 3),
    ]
    .into_iter()
    .collect()
}

#[tokio::test]
async fn grouping_id_grouping_sets_match_spark_bit_positions() {
    let actual = grouping_rows(
        "SELECT a, b, grouping_id() AS implicit_id, grouping_id(a, b) AS explicit_id, count(*) AS n \
         FROM VALUES (1, 10), (1, 20), (2, 10) AS t(a, b) \
         GROUP BY GROUPING SETS ((a, b), (a), (b), ())",
    )
    .await;
    assert_eq!(actual, expected_all_sets());
}

#[tokio::test]
async fn grouping_id_cube_and_rollup_follow_the_group_expression_order() {
    let cube = grouping_rows(
        "SELECT a, b, grouping_id() AS implicit_id, grouping_id(a, b) AS explicit_id, count(*) AS n \
         FROM VALUES (1, 10), (1, 20), (2, 10) AS t(a, b) \
         GROUP BY CUBE(a, b)",
    )
    .await;
    assert_eq!(cube, expected_all_sets());

    let rollup = grouping_rows(
        "SELECT a, b, grouping_id() AS implicit_id, grouping_id(a, b) AS explicit_id, count(*) AS n \
         FROM VALUES (1, 10), (1, 20), (2, 10) AS t(a, b) \
         GROUP BY ROLLUP(a, b)",
    )
    .await;
    let expected_rollup = [
        (Some(1), Some(10), 0, 0, 1),
        (Some(1), Some(20), 0, 0, 1),
        (Some(2), Some(10), 0, 0, 1),
        (Some(1), None, 1, 1, 2),
        (Some(2), None, 1, 1, 1),
        (None, None, 3, 3, 3),
    ]
    .into_iter()
    .collect();
    assert_eq!(rollup, expected_rollup);
}

#[tokio::test]
async fn grouping_id_rejects_mismatched_arguments_and_regular_group_by() {
    for sql in [
        "SELECT grouping_id(a) FROM VALUES (1, 2) AS t(a, b) GROUP BY CUBE(a, b)",
        "SELECT grouping_id(b, a) FROM VALUES (1, 2) AS t(a, b) GROUP BY CUBE(a, b)",
        "SELECT grouping_id(a, c) FROM VALUES (1, 2, 3) AS t(a, b, c) GROUP BY CUBE(a, b)",
        "SELECT grouping_id(a) FROM VALUES (1) AS t(a) GROUP BY a",
    ] {
        let error = NativeSession::new()
            .sql(sql)
            .await
            .expect("invalid grouping_id query should parse")
            .collect()
            .await
            .err()
            .unwrap_or_else(|| panic!("Spark should reject invalid grouping_id usage: {sql}"));
        assert!(error.to_string().contains("grouping_id"), "{error}");
    }
}

#[tokio::test]
async fn grouping_id_rejects_more_than_64_grouping_expressions() {
    let aliases = (0..65)
        .map(|index| format!("1 AS c{index}"))
        .collect::<Vec<_>>()
        .join(", ");
    let columns = (0..65)
        .map(|index| format!("c{index}"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT grouping_id() FROM (SELECT {aliases}) AS t GROUP BY GROUPING SETS (({columns}), ())"
    );
    let error = NativeSession::new()
        .sql(&sql)
        .await
        .expect("wide grouping_id query should parse")
        .collect()
        .await
        .err()
        .expect("Spark grouping_id supports at most 64 grouping expressions");
    assert!(error.to_string().contains("64"), "{error}");
}

#[tokio::test]
async fn ordinary_aggregate_without_grouping_id_is_unchanged() {
    let batches = NativeSession::new()
        .sql("SELECT a, count(*) AS n FROM VALUES (1), (1), (2) AS t(a) GROUP BY a")
        .await
        .expect("ordinary aggregate should plan")
        .collect()
        .await
        .expect("ordinary aggregate should execute");
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
}
