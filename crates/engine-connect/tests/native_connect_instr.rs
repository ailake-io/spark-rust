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
async fn connect_instr_matches_sql_overlap_direction_occurrence_unicode_and_nulls() {
    let input = sql_relation(
        "SELECT \
            'abcabc' AS source, 'b' AS needle, \
            CAST(1 AS INT) AS start_one, CAST(3 AS INT) AS start_three, \
            CAST(-1 AS INT) AS start_backwards, CAST(0 AS INT) AS start_zero, \
            CAST(2 AS INT) AS second_occurrence, \
            'aaa' AS overlap_source, 'aa' AS overlap_needle, \
            '😀a😀a' AS unicode_source, 'a' AS unicode_needle, \
            CAST(NULL AS STRING) AS null_source, CAST(NULL AS STRING) AS null_needle, \
            CAST(NULL AS INT) AS null_start, CAST(NULL AS INT) AS null_occurrence",
    );
    let expressions = vec![
        alias(function("instr", &["source", "needle"]), "default_start"),
        alias(
            function("instr", &["source", "needle", "start_three"]),
            "default_occurrence",
        ),
        alias(
            function(
                "instr",
                &[
                    "overlap_source",
                    "overlap_needle",
                    "start_one",
                    "second_occurrence",
                ],
            ),
            "overlap_second",
        ),
        alias(
            function(
                "instr",
                &["source", "needle", "start_one", "second_occurrence"],
            ),
            "forward_second",
        ),
        alias(
            function(
                "instr",
                &["source", "needle", "start_backwards", "start_one"],
            ),
            "backward_first",
        ),
        alias(
            function(
                "instr",
                &["source", "needle", "start_backwards", "second_occurrence"],
            ),
            "backward_second",
        ),
        alias(
            function("instr", &["source", "needle", "start_zero", "start_one"]),
            "zero_start",
        ),
        alias(
            function(
                "instr",
                &[
                    "unicode_source",
                    "unicode_needle",
                    "start_backwards",
                    "second_occurrence",
                ],
            ),
            "unicode_backward_second",
        ),
        alias(
            function(
                "instr",
                &["null_source", "needle", "start_one", "start_one"],
            ),
            "null_input",
        ),
        alias(
            function(
                "instr",
                &["source", "null_needle", "start_one", "start_one"],
            ),
            "null_substring",
        ),
        alias(
            function("instr", &["source", "needle", "null_start", "start_one"]),
            "null_start_result",
        ),
        alias(
            function(
                "instr",
                &["source", "needle", "start_one", "null_occurrence"],
            ),
            "null_occurrence_result",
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
        .expect("Connect should resolve instr through the native Rust function registry");
    let batch = &batches[0];
    let expected = [
        Some(2),
        Some(5),
        Some(2),
        Some(5),
        Some(5),
        Some(2),
        Some(0),
        Some(2),
        None,
        None,
        None,
        None,
    ];
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(
            column.data_type(),
            &datafusion::arrow::datatypes::DataType::Int32
        );
        let values = column
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("Spark instr returns INT");
        assert_eq!((!values.is_null(0)).then(|| values.value(0)), expected);
    }
}
