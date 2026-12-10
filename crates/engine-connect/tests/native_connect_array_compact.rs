use datafusion::arrow::array::{Array, ListArray};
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

fn function(name: &str, input: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![attribute(input)],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

#[tokio::test]
async fn connect_array_compact_removes_null_elements_and_preserves_null_array() {
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(sql_relation(
                        "SELECT array(CAST(1 AS INT), CAST(NULL AS INT), CAST(3 AS INT)) AS values, CAST(NULL AS ARRAY<INT>) AS missing, array(array(CAST(1 AS INT), CAST(NULL AS INT)), CAST(NULL AS ARRAY<INT>), array(CAST(2 AS INT))) AS nested",
                    ))),
                    expressions: vec![
                        function("array_compact", "values"),
                        function("array_compact", "missing"),
                        function("array_compact", "nested"),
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
        .expect("Connect should resolve array_compact to native Rust");

    let batch = &batches[0];
    let values = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_compact returns ARRAY");
    let output = values.value(0);
    assert_eq!(output.len(), 2);
    assert!(!output.is_null(0));
    assert!(!output.is_null(1));
    assert!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("array_compact returns ARRAY")
            .is_null(0)
    );
    let nested = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_compact returns nested ARRAY");
    let nested_values = nested.value(0);
    let nested_values = nested_values
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("nested ARRAY values");
    assert_eq!(nested_values.len(), 2);
    let first_nested = nested_values.value(0);
    assert_eq!(first_nested.len(), 2);
    assert!(first_nested.is_null(1));
    assert_eq!(nested_values.value_length(1), 1);
}
