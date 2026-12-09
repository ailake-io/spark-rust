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

#[tokio::test]
async fn dataframe_distinct_uses_all_columns_and_collapses_duplicate_null_rows() {
    let input = sql_relation(
        "SELECT CAST(NULL AS INT) AS key, 'null' AS label \
         UNION ALL SELECT CAST(NULL AS INT), 'null' \
         UNION ALL SELECT CAST(1 AS INT), 'one' \
         UNION ALL SELECT CAST(1 AS INT), 'one' \
         UNION ALL SELECT CAST(1 AS INT), 'different'",
    );
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Deduplicate(Box::new(
            proto::Deduplicate {
                input: Some(Box::new(input)),
                column_names: Vec::new(),
                all_columns_as_keys: Some(true),
                within_watermark: Some(false),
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
        .expect("DataFrame.distinct should execute");

    let mut rows = Vec::new();
    for batch in &batches {
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["key", "label"]
        );
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let labels = batch.column(1);
        for row in 0..batch.num_rows() {
            let label = if let Some(values) = labels.as_any().downcast_ref::<StringArray>() {
                values.value(row).to_owned()
            } else {
                labels
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap()
                    .value(row)
                    .to_owned()
            };
            rows.push(((!keys.is_null(row)).then(|| keys.value(row)), label));
        }
    }
    assert_eq!(rows.len(), 3);
    assert!(rows.contains(&(None, "null".to_owned())));
    assert!(rows.contains(&(Some(1), "one".to_owned())));
    assert!(rows.contains(&(Some(1), "different".to_owned())));
}
