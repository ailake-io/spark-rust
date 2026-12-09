use datafusion::arrow::array::{Array, Int32Array, StringArray};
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

#[tokio::test]
async fn dataframe_with_column_renamed_preserves_values_and_schema_order() {
    let input = sql_relation(
        "SELECT CAST(7 AS INT) AS id, 'alpha' AS old_name \
         UNION ALL SELECT CAST(8 AS INT), 'beta'",
    );
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::WithColumnsRenamed(Box::new(
            proto::WithColumnsRenamed {
                input: Some(Box::new(input)),
                rename_columns_map: Default::default(),
                renames: vec![proto::with_columns_renamed::Rename {
                    col_name: "old_name".to_owned(),
                    new_col_name: "label".to_owned(),
                }],
            },
        ))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("DataFrame.withColumnRenamed should execute");

    assert!(!batches.is_empty());
    let batch = &batches[0];
    assert_eq!(
        batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["id", "label"]
    );
    let mut ids = Vec::new();
    let mut labels = Vec::new();
    for batch in &batches {
        let id = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("renaming must preserve the INT column type");
        let label = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("renaming must preserve the STRING column type");
        for row in 0..batch.num_rows() {
            assert!(!id.is_null(row) && !label.is_null(row));
            ids.push(id.value(row));
            labels.push(label.value(row).to_owned());
        }
    }
    assert_eq!(ids, [7, 8]);
    assert_eq!(labels, ["alpha", "beta"]);
}

#[tokio::test]
async fn dataframe_with_column_renamed_missing_name_is_noop() {
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::WithColumnsRenamed(Box::new(
            proto::WithColumnsRenamed {
                input: Some(Box::new(sql_relation(
                    "SELECT CAST(4 AS INT) AS id, 'delta' AS label",
                ))),
                rename_columns_map: Default::default(),
                renames: vec![proto::with_columns_renamed::Rename {
                    col_name: "missing".to_owned(),
                    new_col_name: "renamed".to_owned(),
                }],
            },
        ))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("renaming a missing column should be a no-op");

    let batch = &batches[0];
    assert_eq!(
        batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["id", "label"]
    );
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("no-op must preserve the INT column")
            .value(0),
        4
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("no-op must preserve the STRING column")
            .value(0),
        "delta"
    );
}
