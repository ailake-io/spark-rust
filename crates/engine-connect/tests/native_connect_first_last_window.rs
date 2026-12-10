use datafusion::arrow::array::{Array, Int32Array};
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

#[tokio::test]
async fn connect_first_last_value_bool_argument_honors_ignore_nulls() {
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(sql_relation(
            "SELECT id, \
                first_value(value, true) OVER ( \
                    ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW \
                ) AS first_value, \
                last_value(value, true) OVER ( \
                    ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW \
                ) AS last_value \
             FROM VALUES \
                (1, CAST(NULL AS INT)), \
                (2, CAST(5 AS INT)), \
                (3, CAST(NULL AS INT)) AS t(id, value) \
             ORDER BY id",
        ))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect should honor Boolean ignoreNulls for window values");

    let batch = &batches[0];
    let first = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("first_value should preserve INT type");
    let last = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("last_value should preserve INT type");

    assert!(first.is_null(0));
    assert_eq!(first.value(1), 5);
    assert_eq!(first.value(2), 5);
    assert!(last.is_null(0));
    assert_eq!(last.value(1), 5);
    assert_eq!(last.value(2), 5);
}
