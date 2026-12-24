use datafusion::arrow::array::{Array, StringArray, StringViewArray};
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

fn function(name: &str, args: Vec<proto::Expression>) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: args,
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

fn string_value(array: &dyn Array) -> Option<&str> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(0)).then(|| values.value(0))
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(0)).then(|| values.value(0))
    } else {
        panic!("trim should return STRING, got {:?}", array.data_type());
    }
}

#[tokio::test]
async fn connect_trim_family_resolves_native_udfs_with_nulls_and_custom_sets() {
    let input = sql_relation(
        "SELECT '  Spark SQL  ' AS spaces, 'SSparkSQLS' AS marked, 'xxxéx' AS leading, 'abcxyx' AS trailing, CAST(NULL AS STRING) AS null_source, CAST(NULL AS STRING) AS null_set",
    );
    let expressions = vec![
        alias(function("trim", vec![attribute("spaces")]), "default_trim"),
        alias(
            function("btrim", vec![attribute("marked"), string_literal("SL")]),
            "custom_both",
        ),
        alias(
            // PySpark sends (trim characters, column), Spark's order.
            function("ltrim", vec![string_literal("x"), attribute("leading")]),
            "custom_leading",
        ),
        alias(
            function("rtrim", vec![string_literal("xy"), attribute("trailing")]),
            "custom_trailing",
        ),
        alias(
            function("trim", vec![attribute("null_source")]),
            "null_source",
        ),
        alias(
            function("btrim", vec![attribute("marked"), attribute("null_set")]),
            "null_set",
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
        .expect("Connect should resolve trim family functions through NativeSession");
    let columns = batches[0].columns();
    let actual = columns
        .iter()
        .map(|column| string_value(column.as_ref()))
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        [
            Some("Spark SQL"),
            Some("parkSQ"),
            Some("éx"),
            Some("abc"),
            None,
            None
        ]
    );
}
