use datafusion::arrow::array::{Array, Int32Array, StringArray};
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

fn int_literal(value: i32) -> proto::Expression {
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

fn alias(expression: proto::Expression, name: &str) -> proto::expression::Alias {
    proto::expression::Alias {
        expr: Some(Box::new(expression)),
        name: vec![name.to_owned()],
        metadata: None,
    }
}

fn with_columns(input: proto::Relation, aliases: Vec<proto::expression::Alias>) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::WithColumns(Box::new(
            proto::WithColumns {
                input: Some(Box::new(input)),
                aliases,
            },
        ))),
    }
}

#[tokio::test]
async fn connect_filter_with_column_and_select_match_spark_schema_and_rows() {
    let input = sql_relation(
        "SELECT CAST(1 AS INT) AS id, 'alpha' AS name \
         UNION ALL SELECT CAST(2 AS INT), 'beta' \
         UNION ALL SELECT CAST(3 AS INT), 'gamma' \
         UNION ALL SELECT CAST(NULL AS INT), 'unknown'",
    );
    let filtered = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Filter(Box::new(proto::Filter {
            input: Some(Box::new(input)),
            condition: Some(function(">", vec![attribute("id"), int_literal(1)])),
        }))),
    };
    let with_next = with_columns(
        filtered,
        vec![alias(
            function("+", vec![attribute("id"), int_literal(1)]),
            "next",
        )],
    );
    let with_replacement = with_columns(
        with_next,
        vec![alias(
            function("*", vec![attribute("id"), int_literal(10)]),
            "id",
        )],
    );
    let output = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(
            proto::Project {
                input: Some(Box::new(with_replacement)),
                expressions: vec![
                    proto::Expression {
                        common: None,
                        expr_type: Some(proto::expression::ExprType::Alias(Box::new(alias(
                            attribute("id"),
                            "scaled_id",
                        )))),
                    },
                    attribute("name"),
                    proto::Expression {
                        common: None,
                        expr_type: Some(proto::expression::ExprType::Alias(Box::new(alias(
                            attribute("next"),
                            "next_id",
                        )))),
                    },
                ],
            },
        ))),
    };
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(output)),
    };

    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect should execute filter/withColumn/select");

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
    let mut rows = Vec::new();
    for batch in &batches {
        assert_eq!(batch.schema().field(0).name(), "scaled_id");
        assert_eq!(
            batch.schema().field(0).data_type(),
            &datafusion::arrow::datatypes::DataType::Int32
        );
        assert_eq!(batch.schema().field(1).name(), "name");
        assert_eq!(batch.schema().field(2).name(), "next_id");
        assert_eq!(
            batch.schema().field(2).data_type(),
            &datafusion::arrow::datatypes::DataType::Int32
        );
        let scaled = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("scaled_id is INT");
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("name is STRING");
        let next = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("next_id is INT");
        for index in 0..batch.num_rows() {
            assert!(!scaled.is_null(index));
            assert!(!names.is_null(index));
            assert!(!next.is_null(index));
            rows.push((
                scaled.value(index),
                names.value(index).to_owned(),
                next.value(index),
            ));
        }
    }
    rows.sort_by_key(|row| row.0);
    assert_eq!(
        rows,
        [(20, "beta".to_owned(), 3), (30, "gamma".to_owned(), 4)]
    );
}
