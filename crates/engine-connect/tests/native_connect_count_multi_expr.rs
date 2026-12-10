use datafusion::arrow::array::Int64Array;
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

fn count(arguments: Vec<&str>, name: &str) -> proto::Expression {
    let expression = proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "count".to_owned(),
                arguments: arguments.into_iter().map(attribute).collect(),
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    };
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
async fn connect_count_multiple_arguments_requires_every_value_non_null() {
    let input = sql_relation(
        "SELECT * FROM VALUES \
            (1, 1, 1), \
            (1, CAST(NULL AS INT), 1), \
            (CAST(NULL AS INT), 1, 1), \
            (3, 3, CAST(NULL AS INT)), \
            (CAST(NULL AS INT), CAST(NULL AS INT), CAST(NULL AS INT)) \
            AS t(a, b, c)",
    );
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                aggregate_expressions: vec![
                    count(vec!["a"], "non_null_a"),
                    count(vec!["a", "b"], "non_null_pair"),
                    count(vec!["a", "b", "c"], "non_null_triple"),
                ],
                ..Default::default()
            },
        ))),
    };
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(relation)),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect count with multiple expressions should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    assert!(
        batch
            .columns()
            .iter()
            .all(|column| column.data_type() == &DataType::Int64)
    );
    let counts = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count returns BIGINT")
                .value(0)
        })
        .collect::<Vec<_>>();
    assert_eq!(counts, [3, 2, 1]);
}
