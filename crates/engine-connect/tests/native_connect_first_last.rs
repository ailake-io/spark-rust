use datafusion::arrow::array::{Array, Int32Array, StringArray};
use datafusion::arrow::datatypes::DataType;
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

fn aggregate_plan(
    input: proto::Relation,
    grouping_expressions: Vec<proto::Expression>,
    aggregate_expressions: Vec<proto::Expression>,
) -> proto::Plan {
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
                proto::Aggregate {
                    input: Some(Box::new(input)),
                    group_type: proto::aggregate::GroupType::Groupby as i32,
                    grouping_expressions,
                    aggregate_expressions,
                    ..Default::default()
                },
            ))),
        })),
    }
}

async fn execute(plan: proto::Plan) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect should execute native first/last aggregates")
}

fn first_last_expressions() -> Vec<proto::Expression> {
    vec![
        alias(function("first", vec![attribute("value")]), "first_default"),
        alias(
            function("first", vec![attribute("value"), boolean_literal(true)]),
            "first_ignore_nulls",
        ),
        alias(function("last", vec![attribute("value")]), "last_default"),
        alias(
            function("last", vec![attribute("value"), boolean_literal(true)]),
            "last_ignore_nulls",
        ),
    ]
}

#[tokio::test]
async fn connect_first_and_last_support_null_policies_in_groups() {
    let input = sql_relation(
        "SELECT * FROM VALUES \
            ('a', CAST(NULL AS INT)), ('a', 5), ('a', CAST(NULL AS INT)), \
            ('b', 2), ('b', CAST(NULL AS INT)), ('b', 3), \
            ('all_null', CAST(NULL AS INT)), ('all_null', CAST(NULL AS INT)) \
         AS t(group_name, value)",
    );
    let batches = execute(aggregate_plan(
        input,
        vec![attribute("group_name")],
        first_last_expressions(),
    ))
    .await;

    let mut results = HashMap::new();
    for batch in &batches {
        assert_eq!(batch.column(0).data_type(), &DataType::Utf8);
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("group names should remain STRING");
        for (field, column) in batch.schema().fields()[1..]
            .iter()
            .zip(&batch.columns()[1..])
        {
            assert_eq!(column.data_type(), &DataType::Int32);
            assert!(field.is_nullable(), "first/last may return NULL");
        }
        let values = batch.columns()[1..]
            .iter()
            .map(|column| {
                column
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("first/last should preserve INT type")
            })
            .collect::<Vec<_>>();
        for row in 0..batch.num_rows() {
            let aggregate_values = values
                .iter()
                .map(|array| (!array.is_null(row)).then(|| array.value(row)))
                .collect::<Vec<_>>();
            results.insert(groups.value(row).to_owned(), aggregate_values);
        }
    }

    assert_eq!(results.get("a"), Some(&vec![None, Some(5), None, Some(5)]));
    assert_eq!(
        results.get("b"),
        Some(&vec![Some(2), Some(2), Some(3), Some(3)])
    );
    assert_eq!(results.get("all_null"), Some(&vec![None, None, None, None]));
}

#[tokio::test]
async fn connect_first_and_last_return_typed_null_for_empty_global_input() {
    let input = sql_relation("SELECT CAST(NULL AS INT) AS value WHERE FALSE");
    let batches = execute(aggregate_plan(input, vec![], first_last_expressions())).await;

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 4);
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        assert_eq!(column.data_type(), &DataType::Int32);
        assert!(
            field.is_nullable(),
            "empty first/last result should be nullable"
        );
        let values = column
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("first/last should preserve INT type for empty input");
        assert!(values.is_null(0));
    }
}
