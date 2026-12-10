use datafusion::arrow::array::StringArray;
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

fn string_literal(value: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: None,
                literal_type: Some(proto::expression::literal::LiteralType::String(
                    value.to_owned(),
                )),
            },
        )),
    }
}

fn function(arguments: Vec<proto::Expression>) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "array_join".to_owned(),
                arguments,
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

fn alias(expression: proto::Expression, name: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Alias(Box::new(
            proto::expression::Alias {
                expr: Some(Box::new(expression)),
                name: vec![name.to_owned()],
                metadata: None,
            },
        ))),
    }
}

#[tokio::test]
async fn connect_array_join_skips_or_replaces_null_array_members() {
    let input = sql_relation(
        "SELECT array('hello', CAST(NULL AS STRING), 'world') AS values, array(1, CAST(NULL AS INT), 2) AS numbers",
    );
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![
                        alias(
                            function(vec![attribute("values"), string_literal(" ")]),
                            "skipped",
                        ),
                        alias(
                            function(vec![
                                attribute("values"),
                                string_literal(" "),
                                string_literal(","),
                            ]),
                            "replaced",
                        ),
                        alias(
                            function(vec![
                                attribute("numbers"),
                                string_literal(","),
                                string_literal("null"),
                            ]),
                            "numeric_elements",
                        ),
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
        .expect("Connect should resolve array_join to native Rust");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    let skipped = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("array_join returns STRING");
    let replaced = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("array_join returns STRING");
    let numeric = batch
        .column(2)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("array_join casts numeric array members to STRING");
    assert_eq!(skipped.value(0), "hello world");
    assert_eq!(replaced.value(0), "hello , world");
    assert_eq!(numeric.value(0), "1,null,2");
}
