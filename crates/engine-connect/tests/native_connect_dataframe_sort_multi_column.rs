use datafusion::arrow::array::{Array, Int32Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};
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

fn order(name: &str, direction: i32, null_ordering: i32) -> proto::expression::SortOrder {
    proto::expression::SortOrder {
        child: Some(Box::new(attribute(name))),
        direction,
        null_ordering,
    }
}

fn multi_column_global_sort_plan() -> proto::Plan {
    let input = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: "SELECT grp, score FROM multi_sort_input".to_owned(),
            ..Default::default()
        })),
    };
    let sort = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sort(Box::new(proto::Sort {
            input: Some(Box::new(input)),
            // Spark SortOrder: 1=ASC, 2=DESC; 1=NULLS_FIRST, 2=NULLS_LAST.
            order: vec![order("grp", 1, 2), order("score", 2, 1)],
            is_global: Some(true),
        }))),
    };
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(sort)),
    }
}

#[tokio::test]
async fn global_sort_uses_all_keys_and_each_key_null_order_across_partitions() {
    let session = ConnectSession::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("grp", DataType::Utf8, true),
        Field::new("score", DataType::Int32, true),
    ]));
    let first_partition = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![Some("b"), None, Some("a")])),
            Arc::new(Int32Array::from(vec![Some(1), Some(8), Some(3)])),
        ],
    )
    .expect("first partition");
    let second_partition = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![Some("b"), Some("a"), None])),
            Arc::new(Int32Array::from(vec![None, Some(1), None])),
        ],
    )
    .expect("second partition");
    session
        .register_batches(
            "multi_sort_input",
            schema,
            vec![vec![first_partition], vec![second_partition]],
        )
        .expect("register input partitions");

    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(multi_column_global_sort_plan()),
            ..Default::default()
        })
        .await
        .expect("multi-column global sort should execute");

    let rows = batches
        .iter()
        .flat_map(|batch| {
            let groups = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("group column remains STRING");
            let scores = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("score column remains INT");
            (0..batch.num_rows())
                .map(|row| {
                    (
                        (!groups.is_null(row)).then(|| groups.value(row).to_owned()),
                        (!scores.is_null(row)).then(|| scores.value(row)),
                    )
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();

    assert_eq!(
        rows,
        vec![
            (Some("a".to_owned()), Some(3)),
            (Some("a".to_owned()), Some(1)),
            (Some("b".to_owned()), None),
            (Some("b".to_owned()), Some(1)),
            (None, None),
            (None, Some(8)),
        ]
    );
}
