use datafusion::arrow::array::{Array, Int64Array};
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

fn regexp_count(input: &str, pattern: &str, output_name: &str) -> proto::Expression {
    alias(
        function("regexp_count", vec![attribute(input), attribute(pattern)]),
        output_name,
    )
}

#[tokio::test]
async fn connect_regexp_count_matches_non_overlapping_unicode_zero_width_and_null_semantics() {
    let input = sql_relation(
        "SELECT \
            'Steven Jones and Stephen Smith are the best players' AS names, \
            'Ste(v|ph)en' AS names_pattern, \
            'abcdefghijklmnopqrstuvwxyz' AS alphabet, '[a-z]{3}' AS triple_pattern, \
            '😀a😀' AS unicode_text, '😀' AS unicode_pattern, \
            'aaa' AS zero_width_text, '(?=a)' AS zero_width_pattern, \
            'banana' AS lookahead_text, '(?=(ana))' AS lookahead_pattern, \
            CAST(NULL AS STRING) AS null_text, 'a' AS simple_pattern, \
            'abc' AS text_value, CAST(NULL AS STRING) AS null_pattern",
    );
    let expressions = vec![
        regexp_count("names", "names_pattern", "spark_example"),
        regexp_count("alphabet", "triple_pattern", "non_overlapping"),
        regexp_count("unicode_text", "unicode_pattern", "unicode_matches"),
        regexp_count(
            "zero_width_text",
            "zero_width_pattern",
            "zero_width_matches",
        ),
        regexp_count("lookahead_text", "lookahead_pattern", "lookahead_matches"),
        regexp_count("null_text", "simple_pattern", "null_input"),
        regexp_count("text_value", "null_pattern", "null_pattern"),
    ];
    let project = proto::Project {
        input: Some(Box::new(input)),
        expressions,
    };
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(project))),
        })),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve regexp_count natively");
    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 7);
    let expected = [Some(2), Some(8), Some(2), Some(3), Some(2), None, None];
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(column.data_type(), &DataType::Int64);
        let values = column
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("regexp_count should return BIGINT");
        assert_eq!((!values.is_null(0)).then(|| values.value(0)), expected);
    }
}
