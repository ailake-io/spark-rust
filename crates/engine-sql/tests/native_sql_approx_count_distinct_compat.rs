use datafusion::arrow::array::{Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn approx_count_distinct_matches_spark_small_cardinality_and_null_rules() {
    let batches = NativeSession::new()
        .sql(
            "SELECT approx_count_distinct(v) AS default_sd, \
                    approx_count_distinct(v, 0.1) AS custom_sd, \
                    approx_count_distinct(CAST(NULL AS INT)) AS all_null \
             FROM (VALUES (1), (2), (2), (3), (CAST(NULL AS INT))) AS input(v)",
        )
        .await
        .expect("approx_count_distinct should plan")
        .collect()
        .await
        .expect("approx_count_distinct should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    assert!(
        batch
            .columns()
            .iter()
            .all(|column| column.data_type() == &DataType::Int64)
    );
    for (column, expected) in [(0, 3), (1, 3), (2, 0)] {
        let actual = batch
            .column(column)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("approx_count_distinct returns BIGINT");
        assert_eq!(actual.value(0), expected);
    }
}

#[tokio::test]
async fn approx_count_distinct_hashes_string_values() {
    let batches = NativeSession::new()
        .sql(
            "SELECT approx_count_distinct(value) AS estimate \
             FROM VALUES ('alpha'), ('beta'), ('alpha'), (CAST(NULL AS STRING)) AS t(value)",
        )
        .await
        .expect("string approx_count_distinct should plan")
        .collect()
        .await
        .expect("string approx_count_distinct should execute");

    let estimate = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("approx_count_distinct returns BIGINT");
    assert_eq!(estimate.value(0), 2);
}

#[tokio::test]
async fn approx_count_distinct_estimate_stays_within_spark_default_error_bound() {
    let values = (0..10_000)
        .map(|value| format!("({value})"))
        .collect::<Vec<_>>()
        .join(", ");
    let query =
        format!("SELECT approx_count_distinct(v) AS estimate FROM (VALUES {values}) AS input(v)");
    let batches = NativeSession::new()
        .sql(&query)
        .await
        .expect("approx_count_distinct should plan")
        .collect()
        .await
        .expect("approx_count_distinct should execute");

    let estimate = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("approx_count_distinct returns BIGINT")
        .value(0);
    let relative_error = (estimate as f64 - 10_000.0).abs() / 10_000.0;
    assert!(
        relative_error <= 0.10,
        "estimated 10,000 distinct values as {estimate} ({relative_error:.1}% relative error)"
    );
}

#[tokio::test]
async fn approx_count_distinct_rejects_invalid_or_nonliteral_relative_sd() {
    for query in [
        "SELECT approx_count_distinct(1, 0.5)",
        "SELECT approx_count_distinct(v, sd) FROM (VALUES (1, 0.05)) AS input(v, sd)",
        "SELECT approx_count_distinct(1, 0.0)",
    ] {
        let result = NativeSession::new().sql(query).await;
        let rejected = match result {
            Err(_) => true,
            Ok(frame) => frame.collect().await.is_err(),
        };
        assert!(rejected, "query should reject invalid relativeSD: {query}");
    }
}

#[tokio::test]
async fn dataframe_summary_uses_the_spark_approx_count_distinct_aggregate() {
    let frame = NativeSession::new()
        .sql("SELECT value FROM (VALUES (1), (2), (2), (3)) AS input(value)")
        .await
        .expect("source query should plan");
    let summary = frame
        .stat_summary(&["approx_count_distinct".to_owned()])
        .expect("summary should plan with the native Spark aggregate")
        .collect()
        .await
        .expect("summary should execute");

    let batch = &summary[0];
    let labels = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("summary labels should be strings");
    let estimates = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("summary statistics should be strings");
    let row = (0..batch.num_rows())
        .find(|row| labels.value(*row) == "approx_count_distinct")
        .expect("summary should include approx_count_distinct");
    assert_eq!(estimates.value(row), "3");
}
