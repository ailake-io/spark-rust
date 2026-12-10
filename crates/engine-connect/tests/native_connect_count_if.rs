use std::collections::HashMap;

use datafusion::arrow::array::{Array, Int64Array, StringArray};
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

fn aggregate(input: proto::Relation, grouped: bool) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                grouping_expressions: grouped.then(|| attribute("grp")).into_iter().collect(),
                aggregate_expressions: vec![alias(function("count_if", "predicate"), "matches")],
                ..Default::default()
            },
        ))),
    }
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
        .expect("Connect Aggregate should execute count_if")
}

#[tokio::test]
async fn connect_count_if_counts_true_rows_by_group_and_ignores_false_and_null() {
    let input = sql_relation(
        "SELECT * FROM VALUES \
            ('a', TRUE), \
            ('a', FALSE), \
            ('a', CAST(NULL AS BOOLEAN)), \
            ('b', FALSE), \
            ('b', TRUE), \
            ('c', CAST(NULL AS BOOLEAN)) AS t(grp, predicate)",
    );
    let batches = execute(aggregate(input, true)).await;

    let mut groups = HashMap::new();
    for batch in &batches {
        assert_eq!(batch.column(0).data_type(), &DataType::Utf8);
        assert_eq!(batch.column(1).data_type(), &DataType::Int64);
        assert!(!batch.schema().field(1).is_nullable());
        let names = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("group key should be STRING");
        let counts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count_if should return BIGINT");
        for row in 0..batch.num_rows() {
            assert!(!counts.is_null(row));
            groups.insert(names.value(row).to_owned(), counts.value(row));
        }
    }

    assert_eq!(groups.get("a"), Some(&1));
    assert_eq!(groups.get("b"), Some(&1));
    assert_eq!(groups.get("c"), Some(&0));
}

#[tokio::test]
async fn connect_count_if_returns_zero_for_empty_global_aggregate() {
    let input = sql_relation("SELECT CAST(NULL AS BOOLEAN) AS predicate WHERE FALSE");
    let batches = execute(aggregate(input, false)).await;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 1);
    assert_eq!(batch.column(0).data_type(), &DataType::Int64);
    assert!(!batch.schema().field(0).is_nullable());
    let result = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count_if should return BIGINT");
    assert!(!result.is_null(0));
    assert_eq!(result.value(0), 0);
}
