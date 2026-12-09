use datafusion::arrow::array::{Array, Int32Array, StringArray, StringViewArray};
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

fn set_op(left_sql: &str, right_sql: &str, allow_missing: bool) -> proto::Plan {
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::SetOp(Box::new(
                proto::SetOperation {
                    left_input: Some(Box::new(sql_relation(left_sql))),
                    right_input: Some(Box::new(sql_relation(right_sql))),
                    set_op_type: 2,
                    is_all: Some(true),
                    by_name: Some(true),
                    allow_missing_columns: Some(allow_missing),
                },
            ))),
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

#[tokio::test]
async fn union_by_name_allow_missing_aligns_schema_and_pads_nulls() {
    let left = "SELECT CAST(1 AS INT) AS left_only, 'left' AS shared";
    let right = "SELECT 'right' AS shared, CAST(2 AS INT) AS right_only";
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(set_op(left, right, true)),
            ..Default::default()
        })
        .await
        .expect("UNION BY NAME with missing columns should execute");

    let mut rows = Vec::new();
    for batch in &batches {
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["left_only", "shared", "right_only"]
        );
        for column in batch.columns() {
            assert!(matches!(
                column.data_type(),
                datafusion::arrow::datatypes::DataType::Int32
                    | datafusion::arrow::datatypes::DataType::Utf8
                    | datafusion::arrow::datatypes::DataType::Utf8View
            ));
        }
        let left_only = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let right_only = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                (!left_only.is_null(row)).then(|| left_only.value(row)),
                string_at(batch.column(1).as_ref(), row),
                (!right_only.is_null(row)).then(|| right_only.value(row)),
            ));
        }
    }
    assert_eq!(rows.len(), 2);
    assert!(rows.contains(&(Some(1), Some("left".to_owned()), None)));
    assert!(rows.contains(&(None, Some("right".to_owned()), Some(2))));
}

#[tokio::test]
async fn union_by_name_without_missing_columns_reorders_right_by_column_name() {
    let left = "SELECT CAST(1 AS INT) AS id, 'left' AS label";
    let right = "SELECT 'right' AS label, CAST(2 AS INT) AS id";
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(set_op(left, right, false)),
            ..Default::default()
        })
        .await
        .expect("UNION BY NAME should reorder matching columns");

    let mut rows = Vec::new();
    for batch in &batches {
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["id", "label"]
        );
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                ids.value(row),
                string_at(batch.column(1).as_ref(), row).unwrap(),
            ));
        }
    }
    assert!(rows.contains(&(1, "left".to_owned())));
    assert!(rows.contains(&(2, "right".to_owned())));
}
