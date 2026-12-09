use datafusion::arrow::array::{Array, Int32Array, StringArray};
use engine_connect::{ConnectError, ConnectSession, proto};

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn to_df(input: proto::Relation, column_names: &[&str]) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::ToDf(Box::new(proto::ToDf {
            input: Some(Box::new(input)),
            column_names: column_names.iter().map(|name| (*name).to_owned()).collect(),
        }))),
    }
}

async fn execute(
    relation: proto::Relation,
) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>, ConnectError> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
}

#[tokio::test]
async fn dataframe_to_df_renames_columns_by_position_and_preserves_rows_types_and_order() {
    let input = sql_relation(
        "SELECT CAST(7 AS INT) AS old_id, 'alpha' AS old_label \
         UNION ALL SELECT CAST(8 AS INT), 'beta'",
    );
    let batches = execute(to_df(input, &["id", "label"]))
        .await
        .expect("ToDF relation should rename the schema");
    assert!(!batches.is_empty());
    assert_eq!(
        batches[0]
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["id", "label"]
    );
    assert_eq!(
        batches[0].schema().field(0).data_type(),
        &datafusion::arrow::datatypes::DataType::Int32
    );
    assert_eq!(
        batches[0].schema().field(1).data_type(),
        &datafusion::arrow::datatypes::DataType::Utf8
    );

    let mut ids = Vec::new();
    let mut labels = Vec::new();
    for batch in &batches {
        let id = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("toDF preserves the first column's INT type");
        let label = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("toDF preserves the second column's STRING type");
        for row in 0..batch.num_rows() {
            assert!(!id.is_null(row));
            assert!(!label.is_null(row));
            ids.push(id.value(row));
            labels.push(label.value(row).to_owned());
        }
    }
    assert_eq!(ids, [7, 8]);
    assert_eq!(labels, ["alpha", "beta"]);
}

#[tokio::test]
async fn dataframe_to_df_rejects_a_name_count_different_from_the_schema_width() {
    let input = sql_relation("SELECT CAST(7 AS INT) AS old_id, 'alpha' AS old_label");
    let error = execute(to_df(input, &["id"]))
        .await
        .expect_err("ToDF requires one output name per input column");
    assert!(matches!(error, ConnectError::Sql(_)));
    assert!(
        error
            .to_string()
            .contains("rename requires 2 names, received 1")
    );
}
