use datafusion::arrow::array::{Array, Int32Array, ListArray};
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

fn flatten(name: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "flatten".to_owned(),
                arguments: vec![attribute(name)],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

#[tokio::test]
async fn connect_flatten_matches_nested_and_null_array_semantics() {
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(sql_relation(
                        "SELECT \
                            array(array(CAST(1 AS INT), CAST(2 AS INT)), array(CAST(3 AS INT), CAST(4 AS INT))) AS ordinary, \
                            array(array(CAST(1 AS INT)), CAST(NULL AS ARRAY<INT>), array(CAST(2 AS INT))) AS null_inner, \
                            CAST(NULL AS ARRAY<ARRAY<INT>>) AS null_outer",
                    ))),
                    expressions: vec![
                        flatten("ordinary"),
                        flatten("null_inner"),
                        flatten("null_outer"),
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
        .expect("Connect should execute flatten");

    let batch = &batches[0];
    let ordinary = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("flatten returns ARRAY");
    let ordinary_values = ordinary.value(0);
    let flattened = ordinary_values
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("flatten returns INT elements");
    assert_eq!(flattened.values(), &[1, 2, 3, 4]);

    let null_inner = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert!(null_inner.is_null(0));
    let null_outer = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert!(null_outer.is_null(0));
}
