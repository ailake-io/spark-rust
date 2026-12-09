use datafusion::arrow::array::{Array, Int32Array, StringArray, StringViewArray};
use datafusion::arrow::record_batch::RecordBatch;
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

fn plan(join_type: i32) -> proto::Plan {
    let left = alias_relation(
        sql_relation(
            "SELECT CAST(1 AS INT) AS id, 'same-left' AS shared, 'L1' AS left_label \
             UNION ALL SELECT CAST(2 AS INT), 'unmatched-left', 'L2'",
        ),
        "l",
    );
    let right = alias_relation(
        sql_relation(
            "SELECT CAST(1 AS INT) AS id, 'same-right' AS shared, 'R1' AS right_label \
             UNION ALL SELECT CAST(3 AS INT), 'unmatched-right', 'R3'",
        ),
        "r",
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

fn string_at(array: &dyn Array, row: usize) -> Option<String> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(row)).then(|| values.value(row).to_owned())
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(row)).then(|| values.value(row).to_owned())
    } else {
        panic!("expected string array, got {}", array.data_type());
    }
}

fn assert_schema(batch: &RecordBatch, expected: &[&str]) {
    assert_eq!(
        batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        expected
    );
}

async fn execute(join_type: i32) -> Vec<RecordBatch> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan(join_type)),
            ..Default::default()
        })
        .await
        .expect("Connect Join should execute")
}

#[tokio::test]
#[ignore = "known gap: DataFusion DFSchema rejects duplicate output field names; pending Spark-compatible result schema support"]
async fn right_outer_using_coalesces_the_right_key_and_keeps_duplicate_non_key_names() {
    let batches = execute(4).await;
    let rows: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            assert_schema(
                batch,
                &["id", "shared", "left_label", "shared", "right_label"],
            );
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            (0..batch.num_rows())
                .map(|row| {
                    (
                        (!ids.is_null(row)).then(|| ids.value(row)),
                        string_at(batch.column(1).as_ref(), row),
                        string_at(batch.column(2).as_ref(), row),
                        string_at(batch.column(3).as_ref(), row),
                        string_at(batch.column(4).as_ref(), row),
                    )
                })
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(rows.len(), 2);
    assert!(rows.contains(&(
        Some(1),
        Some("same-left".into()),
        Some("L1".into()),
        Some("same-right".into()),
        Some("R1".into())
    )));
    assert!(rows.contains(&(
        Some(3),
        None,
        None,
        Some("unmatched-right".into()),
        Some("R3".into())
    )));
}

#[tokio::test]
#[ignore = "known gap: DataFusion DFSchema rejects duplicate output field names; pending Spark-compatible result schema support"]
async fn full_outer_using_coalesces_keys_from_both_sides() {
    let batches = execute(2).await;
    let mut ids = Vec::new();
    for batch in &batches {
        assert_schema(
            batch,
            &["id", "shared", "left_label", "shared", "right_label"],
        );
        let key = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            ids.push((
                (!key.is_null(row)).then(|| key.value(row)),
                string_at(batch.column(2).as_ref(), row),
                string_at(batch.column(4).as_ref(), row),
            ));
        }
    }
    assert_eq!(ids.len(), 3);
    assert!(ids.contains(&(Some(1), Some("L1".into()), Some("R1".into()))));
    assert!(ids.contains(&(Some(2), Some("L2".into()), None)));
    assert!(ids.contains(&(Some(3), None, Some("R3".into()))));
}

#[tokio::test]
async fn semi_and_anti_using_return_only_left_columns() {
    let semi = execute(6).await;
    let semi_rows: Vec<_> = semi
        .iter()
        .flat_map(|batch| {
            assert_schema(batch, &["id", "shared", "left_label"]);
            (0..batch.num_rows())
                .map(|row| string_at(batch.column(2).as_ref(), row).unwrap())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(semi_rows, ["L1"]);

    let anti = execute(5).await;
    let anti_rows: Vec<_> = anti
        .iter()
        .flat_map(|batch| {
            assert_schema(batch, &["id", "shared", "left_label"]);
            (0..batch.num_rows())
                .map(|row| string_at(batch.column(2).as_ref(), row).unwrap())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(anti_rows, ["L2"]);
}
