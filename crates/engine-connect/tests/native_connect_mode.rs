use datafusion::arrow::array::{Array, Int32Array, StringArray};
use engine_connect::{ConnectSession, proto};
use std::collections::HashMap;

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

fn boolean_literal(value: bool) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: None,
                literal_type: Some(proto::expression::literal::LiteralType::Boolean(value)),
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

fn mode_expression() -> proto::Expression {
    alias(
        function("mode", vec![attribute("value"), boolean_literal(true)]),
        "most_frequent",
    )
}

fn mode_expression_with_default_tie_policy() -> proto::Expression {
    alias(function("mode", vec![attribute("value")]), "most_frequent")
}

async fn execute(relation: proto::Relation) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect Aggregate should execute native mode")
}

#[tokio::test]
async fn connect_mode_ignores_nulls_and_uses_lowest_value_for_ties() {
    let input = sql_relation(
        "SELECT * FROM VALUES \
            ('tie', CAST(-10 AS INT)), \
            ('tie', CAST(0 AS INT)), \
            ('tie', CAST(10 AS INT)), \
            ('tie', CAST(NULL AS INT)), \
            ('tie', CAST(NULL AS INT)), \
            ('majority', CAST(7 AS INT)), \
            ('majority', CAST(7 AS INT)), \
            ('majority', CAST(8 AS INT)), \
            ('majority', CAST(NULL AS INT)), \
            ('all_null', CAST(NULL AS INT)) AS t(group_name, value)",
    );
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                grouping_expressions: vec![attribute("group_name")],
                aggregate_expressions: vec![mode_expression()],
                ..Default::default()
            },
        ))),
    };
    let batches = execute(relation).await;
    let mut result = HashMap::new();
    for batch in &batches {
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["group_name", "most_frequent"]
        );
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("group name should remain STRING");
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("mode should preserve INT input type");
        for row in 0..batch.num_rows() {
            result.insert(
                groups.value(row).to_owned(),
                (!values.is_null(row)).then(|| values.value(row)),
            );
        }
    }
    assert_eq!(result.get("tie"), Some(&Some(-10)));
    assert_eq!(result.get("majority"), Some(&Some(7)));
    assert_eq!(result.get("all_null"), Some(&None));
}

#[tokio::test]
async fn connect_mode_returns_null_for_empty_global_aggregate() {
    let input = sql_relation("SELECT CAST(NULL AS INT) AS value WHERE FALSE");
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                aggregate_expressions: vec![mode_expression()],
                ..Default::default()
            },
        ))),
    };
    let batches = execute(relation).await;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    let values = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("mode should preserve INT input type");
    assert!(values.is_null(0));
}

#[tokio::test]
async fn connect_mode_without_deterministic_argument_returns_a_tied_mode() {
    let input = sql_relation(
        "SELECT * FROM VALUES \
            (CAST(1 AS INT)), (CAST(2 AS INT)), (CAST(1 AS INT)), \
            (CAST(2 AS INT)), (CAST(NULL AS INT)) AS t(value)",
    );
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                aggregate_expressions: vec![mode_expression_with_default_tie_policy()],
                ..Default::default()
            },
        ))),
    };
    let batches = execute(relation).await;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    let values = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("mode should preserve INT input type when deterministic is omitted");
    assert!(!values.is_null(0), "NULL inputs should be ignored");
    assert!(matches!(values.value(0), 1 | 2));
}
