use datafusion::arrow::array::{Array, Int32Array, StringArray, StringViewArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};
use std::collections::HashSet;

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn alias_relation(input: proto::Relation, alias: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::SubqueryAlias(Box::new(
            proto::SubqueryAlias {
                input: Some(Box::new(input)),
                alias: alias.to_owned(),
                qualifier: Vec::new(),
            },
        ))),
    }
}

fn join_plan(join_type: i32) -> proto::Plan {
    let left = alias_relation(
        sql_relation(
            "SELECT CAST(1 AS INT) AS id, 'left-a' AS left_label \
             UNION ALL SELECT CAST(1 AS INT), 'left-b' \
             UNION ALL SELECT CAST(2 AS INT), 'left-unmatched' \
             UNION ALL SELECT CAST(NULL AS INT), 'left-null-key'",
        ),
        "left_side",
    );
    let right = alias_relation(
        sql_relation(
            "SELECT CAST(1 AS INT) AS id, 'right-a' AS right_label \
             UNION ALL SELECT CAST(1 AS INT), 'right-b' \
             UNION ALL SELECT CAST(3 AS INT), 'right-unmatched' \
             UNION ALL SELECT CAST(NULL AS INT), 'right-null-key'",
        ),
        "right_side",
    );
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Join(Box::new(proto::Join {
                left: Some(Box::new(left)),
                right: Some(Box::new(right)),
                join_condition: None,
                join_type,
                using_columns: vec!["id".to_owned()],
                join_data_type: None,
            }))),
        })),
    }
}

fn string_value(array: &dyn Array, row: usize) -> Option<String> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(row)).then(|| values.value(row).to_owned())
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(row)).then(|| values.value(row).to_owned())
    } else {
        panic!("expected string array, got {}", array.data_type());
    }
}

fn records(batches: &[RecordBatch]) -> HashSet<(Option<i32>, String, Option<String>)> {
    let mut rows = HashSet::new();
    for batch in batches {
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["id", "left_label", "right_label"]
        );
        assert_eq!(batch.schema().field(0).data_type(), &DataType::Int32);
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("join key should be INT");
        for row in 0..batch.num_rows() {
            rows.insert((
                (!ids.is_null(row)).then(|| ids.value(row)),
                string_value(batch.column(1).as_ref(), row).expect("left alias is non-NULL"),
                string_value(batch.column(2).as_ref(), row),
            ));
        }
    }
    rows
}

#[tokio::test]
async fn connect_inner_join_using_aliases_matches_duplicates_and_null_keys() {
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(join_plan(1)),
            ..Default::default()
        })
        .await
        .expect("Connect inner Join should execute");

    let rows = records(&batches);
    assert_eq!(rows.len(), 4);
    assert_eq!(
        rows,
        HashSet::from([
            (Some(1), "left-a".to_owned(), Some("right-a".to_owned())),
            (Some(1), "left-a".to_owned(), Some("right-b".to_owned())),
            (Some(1), "left-b".to_owned(), Some("right-a".to_owned())),
            (Some(1), "left-b".to_owned(), Some("right-b".to_owned())),
        ])
    );
}

#[tokio::test]
async fn connect_left_outer_join_using_emits_unmatched_and_null_keys_once() {
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(join_plan(3)),
            ..Default::default()
        })
        .await
        .expect("Connect left outer Join should execute");

    let rows = records(&batches);
    assert_eq!(rows.len(), 6);
    assert!(rows.contains(&(Some(2), "left-unmatched".to_owned(), None)));
    assert!(rows.contains(&(None, "left-null-key".to_owned(), None)));
    assert_eq!(
        rows.iter()
            .filter(|(id, _, right)| *id == Some(1) && right.is_some())
            .count(),
        4
    );
}
