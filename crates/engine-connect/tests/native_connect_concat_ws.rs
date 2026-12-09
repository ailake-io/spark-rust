use datafusion::arrow::array::{Array, StringArray};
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
                // This is the Spark Connect expression shape emitted by
                // PySpark's functions.concat_ws API.
                function_name: "concat_ws".to_owned(),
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
async fn connect_concat_ws_handles_strings_arrays_and_nulls() {
    let input = sql_relation(
        "SELECT 'left' AS left_value, CAST(NULL AS STRING) AS null_value, array('a', CAST(NULL AS STRING), 'b') AS parts, CAST(NULL AS STRING) AS null_separator, 42 AS number_value, true AS bool_value",
    );
    let expressions = vec![
        alias(
            function(vec![
                string_literal("-"),
                attribute("left_value"),
                attribute("null_value"),
                string_literal("right"),
            ]),
            "scalar_values",
        ),
        alias(
            function(vec![
                string_literal(","),
                attribute("parts"),
                attribute("left_value"),
            ]),
            "array_values",
        ),
        alias(
            function(vec![attribute("null_separator"), attribute("left_value")]),
            "null_separator_result",
        ),
        alias(function(vec![string_literal(";")]), "separator_only"),
        alias(
            function(vec![
                string_literal(":"),
                attribute("number_value"),
                attribute("bool_value"),
            ]),
            "coerced_values",
        ),
    ];
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions,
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
        .expect("Connect should resolve concat_ws to the native SQL provider");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("concat_ws should return STRING")
        })
        .collect::<Vec<_>>();
    assert_eq!(values[0].value(0), "left-right");
    assert_eq!(values[1].value(0), "a,b,left");
    assert!(values[2].is_null(0));
    assert_eq!(values[3].value(0), "");
    assert_eq!(values[4].value(0), "42:true");
}
