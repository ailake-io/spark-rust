//! SQL text expressions built before their input is known (`F.expr`).

use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

#[tokio::test]
async fn unbound_expressions_resolve_in_the_plan() {
    let session = NativeSession::new();
    let query = session.sql("SELECT id FROM range(4)").await.unwrap();
    let doubled = session
        .parse_sql_expr_unbound("id * 2 + length('ab')")
        .unwrap();
    let filter = session.parse_sql_expr_unbound("id > 1").unwrap();
    let batches = query
        .filter(filter)
        .unwrap()
        .select([doubled.alias("x")])
        .unwrap()
        .collect()
        .await
        .unwrap();
    let values: Vec<_> = (0..batches[0].num_rows())
        .map(|row| array_value_to_string(batches[0].column(0), row).unwrap())
        .collect();
    assert_eq!(values, ["6", "8"]);
}
