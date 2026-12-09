use datafusion::arrow::array::{Array, BooleanArray};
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

fn plan() -> proto::Plan {
    let input = sql_relation(
        "SELECT map(1, 'one', 2, 'two') AS populated, \
                CAST(NULL AS MAP<INT, STRING>) AS missing, \
                CAST(NULL AS INT) AS null_key, \
                CAST(map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<STRING>)) AS MAP<INT, STRING>) AS empty_map",
    );
    let expressions = vec![
        alias(
            function(
                "map_contains_key",
                vec![attribute("populated"), int_literal(1)],
            ),
            "present",
        ),
        alias(
            function(
                "map_contains_key",
                vec![attribute("populated"), int_literal(3)],
            ),
            "absent",
        ),
        alias(
            function(
                "map_contains_key",
                vec![attribute("missing"), int_literal(1)],
            ),
            "null_map",
        ),
        alias(
            function(
                "map_contains_key",
                vec![attribute("populated"), attribute("null_key")],
            ),
            "null_key_result",
        ),
        alias(
            function(
                "map_contains_key",
                vec![attribute("empty_map"), int_literal(1)],
            ),
            "empty_map",
        ),
    ];
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions,
                },
            ))),
        })),
    }
}

#[tokio::test]
async fn connect_map_contains_key_matches_null_and_membership_semantics_with_ansi_on_or_off() {
    for ansi in ["false", "true"] {
        let session = ConnectSession::new();
        session
            .sql_session()
            .set_spark_config("spark.sql.ansi.enabled", ansi)
            .expect("set ANSI mode");
        let batches = session
            .execute_plan_batches(&proto::ExecutePlanRequest {
                plan: Some(plan()),
                ..Default::default()
            })
            .await
            .expect("Connect should resolve map_contains_key natively");

        let batch = &batches[0];
        assert_eq!(batch.num_columns(), 5);
        for column in batch.columns() {
            assert_eq!(column.data_type(), &DataType::Boolean);
        }
        let values = batch
            .columns()
            .iter()
            .map(|column| {
                column
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .expect("map_contains_key returns BOOLEAN")
            })
            .collect::<Vec<_>>();
        assert!(values[0].value(0), "present key with ANSI={ansi}");
        assert!(!values[1].value(0), "absent key with ANSI={ansi}");
        assert!(values[2].is_null(0), "NULL map with ANSI={ansi}");
        assert!(values[3].is_null(0), "NULL key with ANSI={ansi}");
        assert!(!values[4].value(0), "empty map with ANSI={ansi}");
    }
}
