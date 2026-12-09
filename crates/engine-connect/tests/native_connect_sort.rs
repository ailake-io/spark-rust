use datafusion::arrow::array::{Array, Int32Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{proto, ConnectSession};
use std::sync::Arc;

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

fn sort_plan(is_global: bool) -> proto::Plan {
    let input = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: "SELECT value FROM sort_input".to_owned(),
            ..Default::default()
        })),
    };
    let sort = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sort(Box::new(proto::Sort {
            input: Some(Box::new(input)),
            order: vec![proto::expression::SortOrder {
                child: Some(Box::new(attribute("value"))),
                direction: 1,
                null_ordering: 1,
            }],
            is_global: Some(is_global),
        }))),
    };
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(sort)),
    }
}

fn sorted_values(batches: &[RecordBatch]) -> Vec<Option<i32>> {
    batches
        .iter()
        .flat_map(|batch| {
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("sorted column remains INT");
            (0..values.len())
                .map(|row| (!values.is_null(row)).then(|| values.value(row)))
                .collect::<Vec<_>>()
        })
        .collect()
}

async fn run_sort(is_global: bool) -> Vec<RecordBatch> {
    let session = ConnectSession::new();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int32,
        true,
    )]));
    let left = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![
            Some(3),
            None,
            Some(1),
            Some(3),
        ]))],
    )
    .expect("left partition");
    let right = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![
            Some(4),
            Some(2),
            None,
            Some(2),
        ]))],
    )
    .expect("right partition");
    session
        .register_batches("sort_input", schema, vec![vec![left], vec![right]])
        .expect("register input partitions");
    session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(sort_plan(is_global)),
            ..Default::default()
        })
        .await
        .expect("Connect sort should execute")
}

#[tokio::test]
async fn sort_within_partitions_keeps_partition_order_and_global_sort_merges() {
    let local = run_sort(false).await;
    assert_eq!(
        sorted_values(&local),
        vec![
            None,
            Some(1),
            Some(3),
            Some(3),
            None,
            Some(2),
            Some(2),
            Some(4)
        ]
    );

    let global = run_sort(true).await;
    assert_eq!(
        sorted_values(&global),
        vec![
            None,
            None,
            Some(1),
            Some(2),
            Some(2),
            Some(3),
            Some(3),
            Some(4)
        ]
    );
}
