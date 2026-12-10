use datafusion::arrow::array::{Array, Int32Array, StringArray, StringViewArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::record_batch::RecordBatch;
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

fn cross_join_plan(left_query: &str, right_query: &str) -> proto::Plan {
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Join(Box::new(proto::Join {
            left: Some(Box::new(sql_relation(left_query))),
            right: Some(Box::new(sql_relation(right_query))),
            join_condition: None,
            join_type: 7,
            using_columns: Vec::new(),
            join_data_type: None,
        }))),
    };
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(relation)),
    }
}

async fn execute_cross_join(left_query: &str, right_query: &str) -> Vec<RecordBatch> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(cross_join_plan(left_query, right_query)),
            ..Default::default()
        })
        .await
        .expect("Connect crossJoin should execute a Join relation with type CROSS")
}

fn string_value(array: &dyn Array, row: usize) -> String {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        values.value(row).to_owned()
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        values.value(row).to_owned()
    } else {
        panic!("expected string array, got {}", array.data_type());
    }
}

#[tokio::test]
async fn connect_dataframe_cross_join_preserves_cartesian_duplicates_and_schema() {
    let left = "SELECT CAST(1 AS INT) AS left_key, 'dup' AS left_value \
                UNION ALL SELECT CAST(1 AS INT), 'dup' \
                UNION ALL SELECT CAST(2 AS INT), 'left-only'";
    let right = "SELECT CAST(1 AS INT) AS right_key, 'r' AS right_value \
                 UNION ALL SELECT CAST(1 AS INT), 'r' \
                 UNION ALL SELECT CAST(3 AS INT), 'right-only'";
    let batches = execute_cross_join(left, right).await;

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        9
    );
    let mut rows = HashMap::<(i32, String, i32, String), usize>::new();
    for batch in &batches {
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["left_key", "left_value", "right_key", "right_value"]
        );
        assert_eq!(batch.column(0).data_type(), &DataType::Int32);
        assert!(matches!(
            batch.column(1).data_type(),
            DataType::Utf8 | DataType::Utf8View
        ));
        assert_eq!(batch.column(2).data_type(), &DataType::Int32);
        assert!(matches!(
            batch.column(3).data_type(),
            DataType::Utf8 | DataType::Utf8View
        ));

        let left_keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("left key should remain INT");
        let right_keys = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("right key should remain INT");
        for row in 0..batch.num_rows() {
            *rows
                .entry((
                    left_keys.value(row),
                    string_value(batch.column(1).as_ref(), row),
                    right_keys.value(row),
                    string_value(batch.column(3).as_ref(), row),
                ))
                .or_default() += 1;
        }
    }

    assert_eq!(rows.len(), 4);
    assert_eq!(
        rows.get(&(1, "dup".to_owned(), 1, "r".to_owned())),
        Some(&4)
    );
    assert_eq!(
        rows.get(&(1, "dup".to_owned(), 3, "right-only".to_owned())),
        Some(&2)
    );
    assert_eq!(
        rows.get(&(2, "left-only".to_owned(), 1, "r".to_owned())),
        Some(&2)
    );
    assert_eq!(
        rows.get(&(2, "left-only".to_owned(), 3, "right-only".to_owned())),
        Some(&1)
    );
}

#[tokio::test]
async fn connect_dataframe_cross_join_with_an_empty_side_returns_no_rows() {
    let empty_left = "SELECT CAST(NULL AS INT) AS left_key, \
                      CAST(NULL AS STRING) AS left_value WHERE FALSE";
    let nonempty_left = "SELECT CAST(1 AS INT) AS left_key, 'left' AS left_value";
    let right = "SELECT CAST(2 AS INT) AS right_key, 'right' AS right_value \
                 UNION ALL SELECT CAST(3 AS INT), 'other'";

    for (left, right) in [
        (empty_left, right),
        (
            nonempty_left,
            "SELECT CAST(NULL AS INT) AS right_key, CAST(NULL AS STRING) AS right_value WHERE FALSE",
        ),
    ] {
        let session = ConnectSession::new();
        let plan = cross_join_plan(left, right);
        let schema = session
            .analyze_plan_schema(&plan)
            .await
            .expect("Connect crossJoin should retain its schema when empty");
        assert_eq!(
            schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["left_key", "left_value", "right_key", "right_value"]
        );
        assert_eq!(schema.field(0).data_type(), &DataType::Int32);
        assert!(matches!(
            schema.field(1).data_type(),
            DataType::Utf8 | DataType::Utf8View
        ));
        assert_eq!(schema.field(2).data_type(), &DataType::Int32);
        assert!(matches!(
            schema.field(3).data_type(),
            DataType::Utf8 | DataType::Utf8View
        ));

        let batches = session
            .execute_plan_batches(&proto::ExecutePlanRequest {
                plan: Some(plan),
                ..Default::default()
            })
            .await
            .expect("Connect crossJoin should return zero rows for an empty side");
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            0
        );
    }
}
