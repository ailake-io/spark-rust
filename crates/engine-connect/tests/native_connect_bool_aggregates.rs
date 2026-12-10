use std::collections::HashMap;

use datafusion::arrow::array::{Array, BooleanArray, StringArray};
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
                aggregate_expressions: vec![
                    alias(function("bool_or", "flag"), "any_true"),
                    alias(function("bool_and", "flag"), "all_true"),
                    alias(function("some", "flag"), "some_true"),
                    alias(function("every", "flag"), "every_true"),
                ],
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
        .expect("Connect Aggregate should execute boolean aliases")
}

#[tokio::test]
async fn connect_bool_aggregates_resolve_separate_aliases_and_preserve_nulls() {
    let input = sql_relation(
        "SELECT * FROM VALUES \
            ('mixed', TRUE), \
            ('mixed', CAST(NULL AS BOOLEAN)), \
            ('mixed_false', FALSE), \
            ('mixed_false', TRUE), \
            ('nulls', CAST(NULL AS BOOLEAN)) AS t(grp, flag)",
    );
    let batches = execute(aggregate(input, true)).await;
    let mut groups = HashMap::new();
    for batch in &batches {
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["grp", "any_true", "all_true", "some_true", "every_true"]
        );
        assert_eq!(
            batch.column(1).data_type(),
            &datafusion::arrow::datatypes::DataType::Boolean
        );
        assert_eq!(
            batch.column(2).data_type(),
            &datafusion::arrow::datatypes::DataType::Boolean
        );
        assert_eq!(
            batch.column(3).data_type(),
            &datafusion::arrow::datatypes::DataType::Boolean
        );
        assert_eq!(
            batch.column(4).data_type(),
            &datafusion::arrow::datatypes::DataType::Boolean
        );
        let names = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("group name should be STRING");
        let any_values = batch
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("bool_or output should be BOOLEAN");
        let all_values = batch
            .column(2)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("bool_and output should be BOOLEAN");
        let some_values = batch
            .column(3)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("some output should be BOOLEAN");
        let every_values = batch
            .column(4)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("every output should be BOOLEAN");
        for row in 0..batch.num_rows() {
            groups.insert(
                names.value(row).to_owned(),
                (
                    (!any_values.is_null(row)).then(|| any_values.value(row)),
                    (!all_values.is_null(row)).then(|| all_values.value(row)),
                    (!some_values.is_null(row)).then(|| some_values.value(row)),
                    (!every_values.is_null(row)).then(|| every_values.value(row)),
                ),
            );
        }
    }

    assert_eq!(
        groups.get("mixed"),
        Some(&(Some(true), Some(true), Some(true), Some(true)))
    );
    assert_eq!(
        groups.get("mixed_false"),
        Some(&(Some(true), Some(false), Some(true), Some(false)))
    );
    assert_eq!(groups.get("nulls"), Some(&(None, None, None, None)));
}

#[tokio::test]
async fn connect_bool_aggregates_return_null_for_empty_global_input() {
    let input = sql_relation("SELECT CAST(NULL AS BOOLEAN) AS flag WHERE FALSE");
    let batches = execute(aggregate(input, false)).await;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    let batch = &batches[0];
    assert_eq!(
        batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["any_true", "all_true", "some_true", "every_true"]
    );
    for column in batch.columns() {
        assert_eq!(
            column.data_type(),
            &datafusion::arrow::datatypes::DataType::Boolean
        );
        assert!(column.is_null(0));
    }
}
