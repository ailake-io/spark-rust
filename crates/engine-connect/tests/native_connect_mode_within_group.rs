use datafusion::arrow::array::{Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
use engine_connect::{ConnectSession, proto};

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

async fn execute(query: &str) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>, String> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(query))),
            }),
            ..Default::default()
        })
        .await
        .map_err(|error| error.to_string())
}

#[tokio::test]
async fn connect_mode_within_group_tie_breaking_follows_order_direction() {
    let batches = execute(
        "SELECT \
            mode() WITHIN GROUP (ORDER BY value ASC) AS ascending_mode, \
            mode() WITHIN GROUP (ORDER BY value DESC) AS descending_mode \
         FROM VALUES \
            (CAST(1 AS INT)), (CAST(1 AS INT)), \
            (CAST(2 AS INT)), (CAST(2 AS INT)), \
            (CAST(NULL AS INT)) AS t(value)",
    )
    .await
    .expect("Connect SQL should execute mode WITHIN GROUP");

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    for batch in &batches {
        for column in batch.columns() {
            assert_eq!(column.data_type(), &DataType::Int32);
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
}

#[tokio::test]
async fn connect_mode_within_group_returns_null_and_rejects_multiple_ordering_columns() {
    let all_null = execute(
        "SELECT mode() WITHIN GROUP (ORDER BY value DESC) AS result \
         FROM VALUES (CAST(NULL AS INT)), (CAST(NULL AS INT)) AS t(value)",
    )
    .await
    .expect("Connect SQL should execute all-NULL ordered mode");
    let values = all_null[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("mode should preserve INT type");
    assert!(values.is_null(0));

    let invalid = execute(
        "SELECT mode() WITHIN GROUP (ORDER BY value, value) \
         FROM VALUES (CAST(1 AS INT)) AS t(value)",
    )
    .await;
    assert!(
        invalid.is_err(),
        "ordered mode should reject multiple ordering expressions"
    );
}
