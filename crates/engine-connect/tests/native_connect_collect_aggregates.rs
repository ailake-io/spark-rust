use datafusion::arrow::array::{Array, Int32Array, ListArray};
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

fn function(name: &str, column: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![attribute(column)],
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

fn aggregate_plan(input: proto::Relation, column: &str) -> proto::Plan {
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                aggregate_expressions: vec![
                    alias(function("collect_list", column), "collected_list"),
                    alias(function("collect_set", column), "collected_set"),
                ],
                ..Default::default()
            },
        ))),
    };
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(relation)),
    }
}

async fn execute(
    input: proto::Relation,
    column: &str,
) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(aggregate_plan(input, column)),
            ..Default::default()
        })
        .await
        .expect("Connect Aggregate should execute native collect_list/collect_set")
}

fn int_values(outer: &ListArray) -> Vec<i32> {
    let array = outer.value(0);
    let values = array
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("collected scalar values should remain INT");
    (0..values.len()).map(|row| values.value(row)).collect()
}

fn nested_int_values(outer: &ListArray) -> Vec<Vec<i32>> {
    let array = outer.value(0);
    let nested = array
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("collected array values should remain ARRAY<INT>");
    (0..nested.len())
        .map(|row| {
            let array = nested.value(row);
            let values = array
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("nested collected array elements should remain INT");
            (0..values.len()).map(|index| values.value(index)).collect()
        })
        .collect()
}

#[tokio::test]
async fn connect_collect_aggregates_skip_nulls_and_preserve_list_duplicates() {
    let input = sql_relation(
        "SELECT * FROM VALUES \
            (CAST(1 AS INT)), (CAST(NULL AS INT)), (CAST(1 AS INT)), \
            (CAST(2 AS INT)), (CAST(2 AS INT)), (CAST(NULL AS INT)) AS t(value)",
    );
    let batches = execute(input, "value").await;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    let batch = &batches[0];
    for column in batch.columns() {
        assert!(matches!(column.data_type(), DataType::List(_)));
    }

    let collected_list = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("collect_list should return ARRAY");
    let collected_set = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("collect_set should return ARRAY");
    let mut list_values = int_values(collected_list);
    list_values.sort_unstable();
    assert_eq!(list_values, [1, 1, 2, 2]);
    let mut set_values = int_values(collected_set);
    set_values.sort_unstable();
    assert_eq!(set_values, [1, 2]);
}

#[tokio::test]
async fn connect_collect_aggregates_support_array_elements_and_deduplicate_them() {
    let input = sql_relation(
        "SELECT array(CAST(1 AS INT), CAST(2 AS INT)) AS value \
         UNION ALL SELECT array(CAST(1 AS INT), CAST(2 AS INT)) \
         UNION ALL SELECT array(CAST(3 AS INT)) \
         UNION ALL SELECT CAST(NULL AS ARRAY<INT>)",
    );
    let batches = execute(input, "value").await;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    let batch = &batches[0];
    assert!(matches!(batch.column(0).data_type(), DataType::List(_)));
    assert!(matches!(batch.column(1).data_type(), DataType::List(_)));

    let collected_list = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("collect_list should return ARRAY of arrays");
    let collected_set = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("collect_set should return ARRAY of arrays");
    let mut list_values = nested_int_values(collected_list);
    list_values.sort();
    assert_eq!(list_values, [vec![1, 2], vec![1, 2], vec![3]]);
    let mut set_values = nested_int_values(collected_set);
    set_values.sort();
    assert_eq!(set_values, [vec![1, 2], vec![3]]);
}

#[tokio::test]
async fn connect_collect_aggregates_return_empty_arrays_for_empty_global_input() {
    let input = sql_relation("SELECT CAST(NULL AS INT) AS value WHERE FALSE");
    let batches = execute(input, "value").await;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );

    for column in &batches[0].columns()[..2] {
        let collected = column
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("collect aggregate should return ARRAY for empty input");
        assert!(!collected.is_null(0));
        assert_eq!(collected.value(0).len(), 0);
    }
}
