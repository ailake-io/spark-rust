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

fn function(name: &str, argument: proto::Expression) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![argument],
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
async fn connect_bit_and_octet_length_use_native_rust_byte_counts() {
    let input = sql_relation(
        "SELECT 'café' AS text, x'c3a900' AS bytes, CAST(NULL AS STRING) AS null_text, CAST(NULL AS BINARY) AS null_bytes",
    );
    let expressions = vec![
        alias(function("bit_length", attribute("text")), "text_bits"),
        alias(function("octet_length", attribute("text")), "text_bytes"),
        alias(function("bit_length", attribute("bytes")), "binary_bits"),
        alias(function("octet_length", attribute("bytes")), "binary_bytes"),
        alias(
            function("bit_length", attribute("null_text")),
            "null_text_bits",
        ),
        alias(
            function("octet_length", attribute("null_bytes")),
            "null_binary_bytes",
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
        .expect("Connect should resolve byte length functions natively");
    let batch = &batches[0];
    let expected = [Some(40), Some(5), Some(24), Some(3), None, None];
    for (column, expected) in batch.columns().iter().zip(expected) {
        let values = column
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("Spark byte length functions should return INT");
        assert_eq!((!values.is_null(0)).then(|| values.value(0)), expected);
    }
}
