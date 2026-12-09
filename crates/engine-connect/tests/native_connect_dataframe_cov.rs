use datafusion::arrow::array::Float64Array;
use datafusion::arrow::datatypes::DataType;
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

fn cov_plan(query: &str) -> proto::Plan {
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Cov(Box::new(proto::StatCov {
                input: Some(Box::new(sql_relation(query))),
                col1: "x".to_owned(),
                col2: "y".to_owned(),
            }))),
        })),
    }
}

#[tokio::test]
async fn dataframe_cov_uses_spark_null_replacement_and_sample_covariance() {
    let session = ConnectSession::new();
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(cov_plan(
                "SELECT * FROM (VALUES (1, 1), (2, 2), (CAST(NULL AS INT), 999)) AS t(x, y)",
            )),
            ..Default::default()
        })
        .await
        .expect("numeric sample covariance should run natively");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.schema().field(0).name(), "cov");
    assert_eq!(batch.schema().field(0).data_type(), &DataType::Float64);
    let result = batch
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("Spark cov returns DOUBLE");
    // Spark replaces NULL inputs with 0.0 before the sample covariance.
    assert_eq!(result.value(0), -498.5);
}

#[tokio::test]
async fn dataframe_cov_returns_zero_for_empty_or_single_row_input() {
    let session = ConnectSession::new();
    for query in [
        "SELECT * FROM (VALUES (1, 1)) AS t(x, y)",
        "SELECT * FROM (VALUES (1, 1), (2, 2)) AS t(x, y) WHERE false",
    ] {
        let batches = session
            .execute_plan_batches(&proto::ExecutePlanRequest {
                plan: Some(cov_plan(query)),
                ..Default::default()
            })
            .await
            .expect("undefined covariance should become Spark's zero result");
        let result = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("Spark cov returns DOUBLE");
        assert_eq!(result.value(0), 0.0, "query: {query}");
    }
}

#[tokio::test]
async fn dataframe_cov_rejects_non_numeric_columns() {
    let session = ConnectSession::new();
    let error = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(cov_plan(
                "SELECT * FROM (VALUES ('1', 1), ('2', 2)) AS t(x, y)",
            )),
            ..Default::default()
        })
        .await
        .expect_err("Spark covariance rejects STRING columns");

    assert!(
        error
            .to_string()
            .contains("cov column \"x\" must be numeric"),
        "{error}"
    );
}
