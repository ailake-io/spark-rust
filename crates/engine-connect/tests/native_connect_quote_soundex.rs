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

fn function(name: &str, input: proto::Expression) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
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
async fn connect_quote_and_soundex_return_spark_string_results() {
    let input = sql_relation(
        "SELECT \
            'Don''t' AS apostrophe, \
            '' AS empty, \
            '猫''犬😀' AS unicode_with_apostrophe, \
            CAST(NULL AS STRING) AS null_string, \
            'Robert' AS robert, \
            'Rupert' AS rupert, \
            'Ashcraft' AS ashcraft, \
            'AéB' AS accent_inside_ascii",
    );
    let expressions = vec![
        alias(
            function("quote", attribute("apostrophe")),
            "quoted_apostrophe",
        ),
        alias(function("quote", attribute("empty")), "quoted_empty"),
        alias(
            function("quote", attribute("unicode_with_apostrophe")),
            "quoted_unicode",
        ),
        alias(function("quote", attribute("null_string")), "quoted_null"),
        alias(function("soundex", attribute("robert")), "soundex_robert"),
        alias(function("soundex", attribute("rupert")), "soundex_rupert"),
        alias(
            function("soundex", attribute("ashcraft")),
            "soundex_ashcraft",
        ),
        alias(
            function("soundex", attribute("accent_inside_ascii")),
            "soundex_accent",
        ),
        alias(
            function("soundex", attribute("null_string")),
            "soundex_null",
        ),
    ];
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(root_project(input, expressions)),
            ..Default::default()
        })
        .await
        .expect("Connect should evaluate quote and soundex natively");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 9);
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Utf8);
    }
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("quote and soundex should return STRING")
        })
        .collect::<Vec<_>>();

    assert_eq!(values[0].value(0), "'Don\\'t'");
    assert_eq!(values[1].value(0), "''");
    assert_eq!(values[2].value(0), "'猫\\'犬😀'");
    assert!(values[3].is_null(0));
    assert_eq!(values[4].value(0), "R163");
    assert_eq!(values[5].value(0), "R163");
    assert_eq!(values[6].value(0), "A261");
    assert_eq!(values[7].value(0), "A100");
    assert!(values[8].is_null(0));
}
