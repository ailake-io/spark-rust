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

fn function(name: &str, arguments: &[&str]) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: arguments.iter().map(|name| attribute(name)).collect(),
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
async fn connect_locate_and_position_match_native_order_start_unicode_and_null_semantics() {
    let input = sql_relation(
        "SELECT \
            'abcabc' AS source, 'b' AS needle, \
            CAST(3 AS INT) AS start_three, \
            CAST(2 AS INT) AS start_two, \
            CAST(0 AS INT) AS start_zero, CAST(-1 AS INT) AS start_negative, \
            CAST(NULL AS INT) AS null_start, \
            'aaa' AS overlap_source, 'aa' AS overlap_needle, \
            '😀a😀a' AS unicode_source, 'a' AS unicode_needle, \
            CAST(NULL AS STRING) AS null_source, CAST(NULL AS STRING) AS null_needle, \
            'xyz' AS absent_source, 'q' AS absent_needle, \
            '' AS empty_needle",
    );
    let expressions = vec![
        alias(function("locate", &["needle", "source"]), "locate_default"),
        alias(
            function("locate", &["needle", "source", "start_three"]),
            "locate_from_three",
        ),
        alias(
            function("position", &["needle", "source"]),
            "position_default",
        ),
        alias(
            function("position", &["needle", "source", "start_three"]),
            "position_from_three",
        ),
        alias(
            function("locate", &["overlap_needle", "overlap_source"]),
            "overlap_default",
        ),
        alias(
            function("locate", &["overlap_needle", "overlap_source", "start_two"]),
            "overlap_from_two",
        ),
        alias(
            function("locate", &["unicode_needle", "unicode_source"]),
            "unicode_first",
        ),
        alias(
            function(
                "position",
                &["unicode_needle", "unicode_source", "start_three"],
            ),
            "unicode_from_three",
        ),
        alias(
            function("locate", &["absent_needle", "absent_source"]),
            "not_found",
        ),
        alias(
            function("position", &["empty_needle", "source"]),
            "empty_needle",
        ),
        alias(
            function("locate", &["needle", "source", "start_zero"]),
            "zero_start",
        ),
        alias(
            function("position", &["needle", "source", "start_negative"]),
            "negative_start",
        ),
        alias(
            function("locate", &["needle", "source", "null_start"]),
            "null_start",
        ),
        alias(function("locate", &["needle", "null_source"]), "null_input"),
        alias(
            function("position", &["null_needle", "source"]),
            "null_needle",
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
        .expect("Connect should resolve locate and position through native Rust providers");
    let batch = &batches[0];
    let expected = [
        Some(2),
        Some(5),
        Some(2),
        Some(5),
        Some(1),
        Some(2),
        Some(2),
        Some(4),
        Some(0),
        Some(1),
        Some(0),
        Some(0),
        Some(0),
        None,
        None,
    ];
    assert_eq!(batch.num_columns(), expected.len());
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(column.data_type(), &DataType::Int32);
        let values = column
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("Spark locate/position return INT");
        assert_eq!((!values.is_null(0)).then(|| values.value(0)), expected);
    }
}
