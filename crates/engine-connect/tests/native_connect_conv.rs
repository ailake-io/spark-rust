use datafusion::arrow::array::{Array, StringArray, StringViewArray};
use engine_connect::{ConnectSession, proto};
use engine_sql::NativeSession;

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

fn project(input: proto::Relation, expressions: Vec<proto::Expression>) -> proto::Plan {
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

fn string_value(array: &dyn Array, row: usize) -> Option<&str> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else {
        panic!("conv should return STRING, got {}", array.data_type());
    }
}

#[tokio::test]
async fn connect_conv_matches_spark_base_sign_null_and_non_ansi_overflow_behavior() {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.ansi.enabled", "false")
        .expect("disable ANSI mode for saturating conv overflow");
    let connect = ConnectSession::from_native_session(session);
    let input = sql_relation(
        "SELECT '100' AS binary_value, 'ff' AS hex_value, CAST(-10 AS INT) AS negative_number, \
                '-10' AS negative_text, '10000000000000000' AS overflow_hex, \
                CAST(2 AS INT) AS base2, CAST(10 AS INT) AS base10, \
                CAST(16 AS INT) AS base16, CAST(-10 AS INT) AS negative_base, \
                CAST(1 AS INT) AS invalid_base, CAST(NULL AS STRING) AS null_text, \
                CAST(NULL AS INT) AS null_base",
    );
    let expressions = vec![
        alias(
            function(
                "conv",
                vec![
                    attribute("binary_value"),
                    attribute("base2"),
                    attribute("base10"),
                ],
            ),
            "binary_to_decimal",
        ),
        alias(
            function(
                "conv",
                vec![
                    attribute("hex_value"),
                    attribute("base16"),
                    attribute("base2"),
                ],
            ),
            "hex_to_binary",
        ),
        alias(
            function(
                "conv",
                vec![
                    attribute("negative_number"),
                    attribute("base16"),
                    attribute("negative_base"),
                ],
            ),
            "signed_negative",
        ),
        alias(
            function(
                "conv",
                vec![
                    attribute("negative_text"),
                    attribute("base16"),
                    attribute("base10"),
                ],
            ),
            "unsigned_negative",
        ),
        alias(
            function(
                "conv",
                vec![
                    attribute("binary_value"),
                    attribute("invalid_base"),
                    attribute("base10"),
                ],
            ),
            "invalid_base_result",
        ),
        alias(
            function(
                "conv",
                vec![
                    attribute("null_text"),
                    attribute("base2"),
                    attribute("base10"),
                ],
            ),
            "null_number",
        ),
        alias(
            function(
                "conv",
                vec![
                    attribute("binary_value"),
                    attribute("null_base"),
                    attribute("base10"),
                ],
            ),
            "null_base_arg",
        ),
        alias(
            function(
                "conv",
                vec![
                    attribute("overflow_hex"),
                    attribute("base16"),
                    attribute("base16"),
                ],
            ),
            "saturated_overflow",
        ),
    ];
    let batches = connect
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(project(input, expressions)),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve conv with ANSI disabled");

    let batch = &batches[0];
    let strings = batch
        .columns()
        .iter()
        .map(|column| string_value(column.as_ref(), 0))
        .collect::<Vec<_>>();
    assert_eq!(strings[0], Some("4"));
    assert_eq!(strings[1], Some("11111111"));
    assert_eq!(strings[2], Some("-16"));
    assert_eq!(strings[3], Some("18446744073709551600"));
    assert_eq!(strings[4], None);
    assert_eq!(strings[5], None);
    assert_eq!(strings[6], None);
    assert_eq!(strings[7], Some("FFFFFFFFFFFFFFFF"));
}

#[tokio::test]
async fn connect_conv_raises_for_unsigned_64_bit_overflow_in_ansi_mode() {
    let connect = ConnectSession::new();
    let input =
        sql_relation("SELECT '10000000000000000' AS overflow_hex, CAST(16 AS INT) AS base16");
    let expression = alias(
        function(
            "conv",
            vec![
                attribute("overflow_hex"),
                attribute("base16"),
                attribute("base16"),
            ],
        ),
        "result",
    );
    let error = connect
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(project(input, vec![expression])),
            ..Default::default()
        })
        .await
        .expect_err("Connect ANSI mode should raise on conv overflow");
    assert!(error.to_string().contains("numeric overflow in conv"));
}
