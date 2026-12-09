use datafusion::arrow::array::{Array, Int32Array, Int64Array};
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

fn function(name: &str, argument: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![attribute(argument)],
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
async fn connect_groupby_aggregates_null_keys_and_preserves_aliases() {
    let input = sql_relation(
        "SELECT CAST(1 AS INT) AS key, CAST(2 AS INT) AS value \
         UNION ALL SELECT CAST(1 AS INT), CAST(NULL AS INT) \
         UNION ALL SELECT CAST(NULL AS INT), CAST(5 AS INT) \
         UNION ALL SELECT CAST(NULL AS INT), CAST(NULL AS INT) \
         UNION ALL SELECT CAST(2 AS INT), CAST(NULL AS INT)",
    );
    let aggregate = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                grouping_expressions: vec![attribute("key")],
                aggregate_expressions: vec![
                    alias(function("count", "value"), "value_count"),
                    alias(function("sum", "value"), "value_sum"),
                ],
                ..Default::default()
            },
        ))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(aggregate)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect Aggregate should execute");

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        3
    );
    let mut groups = HashMap::new();
    for batch in &batches {
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["key", "value_count", "value_sum"]
        );

        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("group key is INT");
        let counts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count returns BIGINT");
        let sums = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum(INT) returns BIGINT");

        for row in 0..batch.num_rows() {
            let key = (!keys.is_null(row)).then(|| keys.value(row));
            groups.insert(
                key,
                (
                    counts.value(row),
                    (!sums.is_null(row)).then(|| sums.value(row)),
                ),
            );
        }
    }

    assert_eq!(groups.get(&Some(1)), Some(&(1, Some(2))));
    assert_eq!(groups.get(&None), Some(&(1, Some(5))));
    assert_eq!(groups.get(&Some(2)), Some(&(0, None)));
}
