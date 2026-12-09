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

fn get(array: &str, index: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "get".to_owned(),
                arguments: vec![attribute(array), attribute(index)],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

#[tokio::test]
async fn connect_get_uses_zero_based_index_and_nulls_out_of_bounds() {
    let input = sql_relation(
        "SELECT array(CAST(10 AS INT), CAST(20 AS INT), CAST(30 AS INT)) AS values, \
            array(CAST(10 AS INT), CAST(NULL AS INT), CAST(30 AS INT)) AS with_null, \
            CAST(NULL AS ARRAY<INT>) AS missing, \
            0 AS zero, 2 AS last, -1 AS negative, 3 AS too_large, \
            1 AS null_element_index, CAST(NULL AS INT) AS null_index",
    );
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![
                        get("values", "zero"),
                        get("values", "last"),
                        get("values", "negative"),
                        get("values", "too_large"),
                        get("with_null", "null_element_index"),
                        get("missing", "zero"),
                        get("values", "null_index"),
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
        .expect("Connect should execute get");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("get returns INT")
        })
        .collect::<Vec<_>>();

    assert_eq!(values[0].value(0), 10);
    assert_eq!(values[1].value(0), 30);
    for value in &values[2..] {
        assert!(value.is_null(0));
    }
}
