use datafusion::arrow::array::Float64Array;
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

fn corr_plan(method: Option<&str>) -> proto::Plan {
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Corr(Box::new(proto::StatCorr {
                input: Some(Box::new(sql_relation(
                    "SELECT * FROM (VALUES (1, 1), (2, 2), (CAST(NULL AS INT), 999)) AS t(x, y)",
                ))),
                col1: "x".to_owned(),
                col2: "y".to_owned(),
                method: method.map(str::to_owned),
            }))),
        })),
    }
}

#[tokio::test]
async fn dataframe_corr_uses_spark_null_replacement_and_result_schema() {
    let session = ConnectSession::new();
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(corr_plan(None)),
            ..Default::default()
        })
        .await
        .expect("default Pearson correlation should run natively");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.schema().field(0).name(), "corr");
    let result = batch
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("Spark corr returns DOUBLE");
    // Spark 4.3 converts NULL inputs to 0.0 before computing this statistic.
    assert!((result.value(0) - -0.865590979612034).abs() < 1e-12);
}

#[tokio::test]
async fn dataframe_corr_rejects_noncanonical_method_casing() {
    let session = ConnectSession::new();
    let error = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(corr_plan(Some("PEARSON"))),
            ..Default::default()
        })
        .await
        .expect_err("Spark validates corr method with exact lowercase spelling");

    assert!(
        error.to_string().contains("supports Pearson only"),
        "{error}"
    );
}
