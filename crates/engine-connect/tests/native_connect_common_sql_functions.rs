use datafusion::arrow::array::{Float64Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
use engine_connect::{proto, ConnectSession};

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

fn integer(value: i32) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: None,
                literal_type: Some(proto::expression::literal::LiteralType::Integer(value)),
            },
        )),
    }
}

fn function(name: &str, arguments: Vec<proto::Expression>) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments,
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

#[tokio::test]
async fn common_pyspark_sql_functions_resolve_through_connect_expressions() {
    let project = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(
            proto::Project {
                input: Some(Box::new(sql_relation(
                    "SELECT CAST(-3 AS INT) AS negative, CAST(NULL AS INT) AS missing, CAST(7 AS INT) AS fallback, CAST(2.26 AS DOUBLE) AS amount",
                ))),
                expressions: vec![
                    function("abs", vec![attribute("negative")]),
                    function(
                        "coalesce",
                        vec![attribute("missing"), attribute("fallback")],
                    ),
                    function("round", vec![attribute("amount"), integer(1)]),
                ],
            },
        ))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(project)),
            }),
            ..Default::default()
        })
        .await
        .expect("common SQL functions should resolve through Connect");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Int32);
    assert_eq!(batch.column(1).data_type(), &DataType::Int32);
    assert_eq!(batch.column(2).data_type(), &DataType::Float64);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("abs should return INT")
            .value(0),
        3
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("coalesce should return INT")
            .value(0),
        7
    );
    assert_eq!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("round should return DOUBLE")
            .value(0),
        2.3
    );
}
