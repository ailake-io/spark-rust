use datafusion::arrow::array::{Array, Int32Array, Int64Array, ListArray};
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

fn attribute(name: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
            proto::expression::UnresolvedAttribute {
                unparsed_identifier: name.to_owned(),
                ..Default::default()
            },
        )),
    }
}

fn function(left: &str, right: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "array_remove".to_owned(),
                arguments: vec![attribute(left), attribute(right)],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

#[tokio::test]
async fn connect_array_remove_handles_duplicates_nulls_and_coercion() {
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(sql_relation(
                        "SELECT array(CAST(1 AS INT), CAST(3 AS INT), CAST(NULL AS INT), CAST(3 AS INT)) AS values, CAST(3 AS INT) AS needle, CAST(NULL AS INT) AS null_needle, CAST(3 AS BIGINT) AS wide_needle, CAST(NULL AS ARRAY<INT>) AS missing",
                    ))),
                    expressions: vec![
                        function("values", "needle"),
                        function("values", "wide_needle"),
                        function("values", "null_needle"),
                        function("missing", "needle"),
                    ],
                },
            ))),
        })),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect should execute array_remove natively");

    let batch = &batches[0];
    let ordinary = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_remove returns ARRAY")
        .value(0);
    let ordinary = ordinary
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("same-type removal preserves INT");
    assert_eq!(ordinary.len(), 2);
    assert_eq!(ordinary.value(0), 1);
    assert!(ordinary.is_null(1));

    let widened = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("coerced array_remove returns ARRAY")
        .value(0);
    let widened = widened
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("INT/BIGINT coercion widens result to BIGINT");
    assert_eq!(widened.len(), 2);
    assert_eq!(widened.value(0), 1);
    assert!(widened.is_null(1));

    assert!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("array_remove returns ARRAY")
            .is_null(0)
    );
    assert!(
        batch
            .column(3)
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("array_remove returns ARRAY")
            .is_null(0)
    );
}
