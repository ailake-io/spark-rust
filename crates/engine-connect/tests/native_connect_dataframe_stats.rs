use datafusion::arrow::array::{Array, Float64Array, Int32Array, ListArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};
use std::sync::Arc;

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn approx_quantile(input: proto::Relation, columns: &[&str]) -> proto::Plan {
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::ApproxQuantile(Box::new(
                proto::StatApproxQuantile {
                    input: Some(Box::new(input)),
                    cols: columns.iter().map(|column| (*column).to_owned()).collect(),
                    probabilities: vec![0.0, 0.5, 1.0],
                    relative_error: 0.0,
                },
            ))),
        })),
    }
}

fn freq_items(input: proto::Relation, support: f64) -> proto::Plan {
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::FreqItems(Box::new(
                proto::StatFreqItems {
                    input: Some(Box::new(input)),
                    cols: vec!["value".to_owned()],
                    support: Some(support),
                },
            ))),
        })),
    }
}

fn local_relation_with_duplicate_case_names() -> proto::Relation {
    let schema = Arc::new(Schema::new(vec![
        Field::new("Value", DataType::Int32, false),
        Field::new("value", DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![1])) as _,
            Arc::new(Int32Array::from(vec![2])) as _,
        ],
    )
    .expect("Arrow batch with duplicate case variants");
    let mut data = Vec::new();
    {
        let mut writer =
            StreamWriter::try_new(&mut data, schema.as_ref()).expect("Arrow IPC writer");
        writer.write(&batch).expect("write local relation batch");
        writer.finish().expect("finish local relation stream");
    }
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::LocalRelation(
            proto::LocalRelation {
                data: Some(data),
                schema: None,
            },
        )),
    }
}

fn local_relation_with_unicode_column() -> proto::Relation {
    let schema = Arc::new(Schema::new(vec![Field::new("Σ", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![7])) as _],
    )
    .expect("Arrow batch with a Unicode column name");
    let mut data = Vec::new();
    {
        let mut writer =
            StreamWriter::try_new(&mut data, schema.as_ref()).expect("Arrow IPC writer");
        writer.write(&batch).expect("write local relation batch");
        writer.finish().expect("finish local relation stream");
    }
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::LocalRelation(
            proto::LocalRelation {
                data: Some(data),
                schema: None,
            },
        )),
    }
}

#[tokio::test]
async fn approx_quantile_resolves_column_names_case_insensitively() {
    let session = ConnectSession::new();
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(approx_quantile(
                sql_relation("SELECT * FROM (VALUES (1), (2), (3)) AS t(Value)"),
                &["value"],
            )),
            ..Default::default()
        })
        .await
        .expect("approxQuantile should resolve Spark column names");

    let batch = &batches[0];
    let columns = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("outer column list");
    let quantiles = columns
        .values()
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("quantile list");
    let values = quantiles
        .values()
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("quantile values");
    assert_eq!(values.values(), &[1.0, 2.0, 3.0]);
}

#[tokio::test]
async fn approx_quantile_rejects_ambiguous_names_under_case_insensitive_resolution() {
    let session = ConnectSession::new();
    let result = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(approx_quantile(
                local_relation_with_duplicate_case_names(),
                &["VALUE"],
            )),
            ..Default::default()
        })
        .await;

    let error = result.expect_err("case-insensitive duplicate columns are ambiguous");
    assert!(error.to_string().contains("ambiguous"), "{error}");
}

#[tokio::test]
async fn approx_quantile_resolves_unicode_case_variants() {
    let session = ConnectSession::new();
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(approx_quantile(
                local_relation_with_unicode_column(),
                &["ς"],
            )),
            ..Default::default()
        })
        .await
        .expect("Spark resolver should match Greek sigma case variants");

    let batch = &batches[0];
    let columns = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("outer column list");
    let quantiles = columns
        .values()
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("quantile list");
    let values = quantiles
        .values()
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("quantile values");
    assert_eq!(values.values(), &[7.0, 7.0, 7.0]);
}

#[tokio::test]
async fn freq_items_rejects_support_equal_to_minimum_boundary() {
    let session = ConnectSession::new();
    let result = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(freq_items(
                sql_relation("SELECT * FROM (VALUES (1), (2)) AS t(value)"),
                1e-4,
            )),
            ..Default::default()
        })
        .await;

    let error = result.expect_err("freqItems support must be strictly greater than 1e-4");
    assert!(error.to_string().contains("greater than 1e-4"), "{error}");
}
