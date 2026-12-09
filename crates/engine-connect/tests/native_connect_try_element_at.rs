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
async fn connect_try_element_at_array_and_map_obeys_null_and_ansi_semantics() {
    for ansi in ["false", "true"] {
        let session = ConnectSession::new();
        session
            .sql_session()
            .set_spark_config("spark.sql.ansi.enabled", ansi)
            .expect("set ANSI mode");
        let expressions = vec![
            ("first", "values", "first"),
            ("last", "values", "last"),
            ("out_of_range", "values", "out_of_range"),
            ("null_element", "with_null", "null_element"),
            ("null_array", "null_array", "first"),
            ("map_value", "mapping", "key_a"),
            ("missing_key", "mapping", "missing_key"),
            ("null_key", "mapping", "null_key"),
            ("null_index", "values", "null_index"),
        ];
        let mut project = Vec::new();
        for (name, container, extraction) in expressions {
            project.push(alias(
                function(
                    "try_element_at",
                    vec![attribute(container), attribute(extraction)],
                ),
                name,
            ));
        }
        let input = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT *, 'a' AS key_a, 'missing' AS missing_key, CAST(NULL AS STRING) AS null_key FROM (SELECT array(CAST(10 AS INT), CAST(20 AS INT)) AS values, array(CAST(10 AS INT), CAST(NULL AS INT)) AS with_null, CAST(NULL AS ARRAY<INT>) AS null_array, map('a', CAST(7 AS INT)) AS mapping, 1 AS first, -1 AS last, 3 AS out_of_range, 2 AS null_element, CAST(NULL AS INT) AS null_index) t".to_owned(),
                ..Default::default()
            })),
        };
        let plan = proto::Plan {
            op_type: Some(proto::plan::OpType::Root(proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::Project(Box::new(
                    proto::Project {
                        input: Some(Box::new(input)),
                        expressions: project,
                    },
                ))),
            })),
        };
        let batches = session
            .execute_plan_batches(&proto::ExecutePlanRequest {
                plan: Some(plan),
                ..Default::default()
            })
            .await
            .expect("Connect try_element_at should execute");
        let columns = batches[0]
            .columns()
            .iter()
            .map(|column| column.as_any().downcast_ref::<Int32Array>().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(columns[0].value(0), 10);
        assert_eq!(columns[1].value(0), 20);
        for column in &columns[2..5] {
            assert!(column.is_null(0));
        }
        assert_eq!(columns[5].value(0), 7);
        for column in &columns[6..9] {
            assert!(column.is_null(0));
        }
    }
}

#[tokio::test]
async fn connect_try_element_at_rejects_zero_index_in_both_ansi_modes() {
    for ansi in ["false", "true"] {
        let session = ConnectSession::new();
        session
            .sql_session()
            .set_spark_config("spark.sql.ansi.enabled", ansi)
            .expect("set ANSI mode");
        let input = sql_relation("SELECT array(CAST(10 AS INT)) AS values");
        let plan = proto::Plan {
            op_type: Some(proto::plan::OpType::Root(proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::Project(Box::new(
                    proto::Project {
                        input: Some(Box::new(input)),
                        expressions: vec![function(
                            "try_element_at",
                            vec![attribute("values"), int_literal(0)],
                        )],
                    },
                ))),
            })),
        };
        let error = session
            .execute_plan_batches(&proto::ExecutePlanRequest {
                plan: Some(plan),
                ..Default::default()
            })
            .await
            .expect_err("Connect try_element_at rejects index zero");
        assert!(error.to_string().contains("must not be 0"));
    }
}
