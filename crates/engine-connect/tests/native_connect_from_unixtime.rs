use datafusion::arrow::array::{Array, StringArray};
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
async fn connect_from_unixtime_formats_seconds_custom_patterns_nulls_and_timezone() {
    let session = ConnectSession::new();
    session
        .sql_session()
        .set_spark_config("spark.sql.session.timeZone", "America/Los_Angeles")
        .expect("Connect session should accept a valid Spark timezone");

    let input = sql_relation(
        "SELECT CAST(-1 AS BIGINT) AS before_epoch, \
                CAST(0 AS BIGINT) AS epoch, \
                CAST(1 AS BIGINT) AS after_epoch, \
                CAST(NULL AS BIGINT) AS null_seconds",
    );
    let expressions = vec![
        alias(
            function("from_unixtime", vec![attribute("before_epoch")]),
            "before_epoch_text",
        ),
        alias(
            function("from_unixtime", vec![attribute("epoch")]),
            "epoch_text",
        ),
        alias(
            function("from_unixtime", vec![attribute("after_epoch")]),
            "after_epoch_text",
        ),
        alias(
            function(
                "from_unixtime",
                vec![attribute("epoch"), string_literal("yyyy/MM/dd HH:mm:ss")],
            ),
            "custom_text",
        ),
        alias(
            function("from_unixtime", vec![attribute("null_seconds")]),
            "null_text",
        ),
    ];
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(
            proto::Project {
                input: Some(Box::new(input)),
                expressions,
            },
        ))),
    };
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve from_unixtime through the native Rust provider");

    let batch = &batches[0];
    let expected = [
        Some("1969-12-31 15:59:59"),
        Some("1969-12-31 16:00:00"),
        Some("1969-12-31 16:00:01"),
        Some("1969/12/31 16:00:00"),
        None,
    ];
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(column.data_type(), &DataType::Utf8);
        let values = column
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("from_unixtime should return STRING");
        assert_eq!((!values.is_null(0)).then(|| values.value(0)), expected);
    }
}
