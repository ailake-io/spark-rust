use datafusion::arrow::array::{Array, Int32Array};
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

fn function(input: proto::Expression) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "char_length".to_owned(),
                arguments: vec![input],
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

fn root_project(input: proto::Relation, expressions: Vec<proto::Expression>) -> proto::Plan {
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
async fn connect_char_length_uses_native_spark_length_semantics() {
    let input = sql_relation(
        "SELECT \
            'Aé🙂 ' AS unicode_with_trailing_space, \
            CAST(NULL AS STRING) AS null_string, \
            unhex('410042') AS binary_with_zero, \
            CAST(NULL AS BINARY) AS null_binary",
    );
    let expressions = vec![
        alias(
            function(attribute("unicode_with_trailing_space")),
            "unicode_length",
        ),
        alias(function(attribute("null_string")), "null_string_length"),
        alias(function(attribute("binary_with_zero")), "binary_length"),
        alias(function(attribute("null_binary")), "null_binary_length"),
    ];
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(root_project(input, expressions)),
            ..Default::default()
        })
        .await
        .expect("Connect char_length should resolve to the native Spark length function");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 4);
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Int32);
    }
    let lengths = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("Spark char_length returns INT")
        })
        .collect::<Vec<_>>();

    assert_eq!(lengths[0].value(0), 4);
    assert!(lengths[1].is_null(0));
    assert_eq!(lengths[2].value(0), 3);
    assert!(lengths[3].is_null(0));
}
