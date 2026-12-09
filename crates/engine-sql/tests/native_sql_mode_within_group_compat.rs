use datafusion::arrow::array::{Array, Int32Array};
use engine_sql::NativeSession;

#[tokio::test]
async fn mode_within_group_uses_sort_direction_for_ties_and_ignores_nulls() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                mode() WITHIN GROUP (ORDER BY value ASC) AS ascending_mode, \
                mode() WITHIN GROUP (ORDER BY value DESC) AS descending_mode \
             FROM VALUES \
                (CAST(1 AS INT)), (CAST(1 AS INT)), \
                (CAST(2 AS INT)), (CAST(2 AS INT)), \
                (CAST(NULL AS INT)) AS t(value)",
        )
        .await
        .expect("mode WITHIN GROUP should plan")
        .collect()
        .await
        .expect("mode WITHIN GROUP should execute");

    let batch = &batches[0];
    for column in batch.columns() {
        assert_eq!(
            column.data_type(),
            &datafusion::arrow::datatypes::DataType::Int32,
            "mode should preserve the ordered value type"
        );
    }
    let ascending = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("ascending mode should return INT");
    let descending = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("descending mode should return INT");
    assert_eq!(ascending.value(0), 1);
    assert_eq!(descending.value(0), 2);
}

#[tokio::test]
async fn mode_within_group_returns_null_for_all_null_and_empty_inputs() {
    let all_null = NativeSession::new()
        .sql(
            "SELECT mode() WITHIN GROUP (ORDER BY value DESC) AS result \
             FROM VALUES (CAST(NULL AS INT)), (CAST(NULL AS INT)) AS t(value)",
        )
        .await
        .expect("all-NULL ordered mode should plan")
        .collect()
        .await
        .expect("all-NULL ordered mode should execute");
    let all_null = all_null[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("mode should preserve INT type");
    assert!(all_null.is_null(0));

    let empty = NativeSession::new()
        .sql(
            "SELECT mode() WITHIN GROUP (ORDER BY value ASC) AS result \
             FROM (SELECT CAST(NULL AS INT) AS value) AS t WHERE FALSE",
        )
        .await
        .expect("empty ordered mode should plan")
        .collect()
        .await
        .expect("empty ordered mode should execute");
    let empty = empty[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("mode should preserve INT type");
    assert!(empty.is_null(0));
}

#[tokio::test]
async fn mode_within_group_rejects_missing_or_multiple_ordering_expressions() {
    let missing_order = NativeSession::new()
        .sql("SELECT mode()")
        .await
        .err()
        .expect("mode without an input or WITHIN GROUP ordering must fail");
    assert!(missing_order.to_string().contains("mode"));

    let multiple_order = NativeSession::new()
        .sql(
            "SELECT mode() WITHIN GROUP (ORDER BY value, value) \
             FROM VALUES (1) AS t(value)",
        )
        .await
        .err()
        .expect("Spark ordered-set mode accepts a single ordering expression");
    assert!(
        multiple_order
            .to_string()
            .contains("single ordering expression")
    );
}
