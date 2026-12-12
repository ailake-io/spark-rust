use datafusion::arrow::array::{
    Array, Float64Array, Int32Array, IntervalMonthDayNanoArray, Time64NanosecondArray,
};
use datafusion::arrow::datatypes::{
    DataType, Field, IntervalMonthDayNanoType, IntervalUnit, Schema, TimeUnit,
};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use engine_sql::NativeSession;
use std::sync::Arc;

#[tokio::test]
async fn median_interpolates_ansi_interval_values() {
    let batches = NativeSession::new()
        .sql(
            "SELECT median(value) AS month_median, median(duration) AS duration_median \
             FROM VALUES (INTERVAL 0 MONTH, INTERVAL 0 DAY), \
                         (INTERVAL 10 MONTH, INTERVAL 2 DAY) \
             AS t(value, duration)",
        )
        .await
        .expect("temporal median should plan")
        .collect()
        .await
        .expect("temporal median should execute");

    let batch = &batches[0];
    assert_eq!(
        batch.column(1).data_type(),
        &DataType::Interval(IntervalUnit::MonthDayNano)
    );
    assert_eq!(months(batch.column(0)), 5);
    assert_eq!(
        ScalarValue::try_from_array(batch.column(1), 0).unwrap(),
        ScalarValue::new_interval_mdn(0, 1, 0)
    );
}

#[tokio::test]
async fn median_truncates_negative_and_cross_zero_interval_midpoints_toward_zero() {
    let batches = NativeSession::new()
        .sql(
            "SELECT median(months) AS month_median, median(duration) AS duration_median \
             FROM VALUES (INTERVAL -3 MONTH, INTERVAL -3 MILLISECOND), \
                         (INTERVAL 2 MONTH, INTERVAL 2 MILLISECOND) \
             AS t(months, duration)",
        )
        .await
        .expect("negative temporal median should plan")
        .collect()
        .await
        .expect("negative temporal median should execute");

    let batch = &batches[0];
    assert_eq!(months(batch.column(0)), 0);
    assert_eq!(
        ScalarValue::try_from_array(batch.column(1), 0).unwrap(),
        ScalarValue::new_interval_mdn(0, 0, -500_000)
    );
}

#[tokio::test]
async fn median_interpolates_time_and_preserves_time_unit() {
    let batches = NativeSession::new()
        .sql(
            "SELECT median(value) AS time_median \
             FROM VALUES (TIME '00:00:00.000000'), (TIME '00:00:10.000000') AS t(value)",
        )
        .await
        .expect("TIME median should plan")
        .collect()
        .await
        .expect("TIME median should execute");

    let batch = &batches[0];
    assert_eq!(
        batch.column(0).data_type(),
        &DataType::Time64(TimeUnit::Microsecond)
    );
    assert_eq!(
        ScalarValue::try_from_array(batch.column(0), 0).unwrap(),
        ScalarValue::Time64Microsecond(Some(5_000_000))
    );
}

#[tokio::test]
async fn median_rewrites_temporal_column_from_registered_batch_schema() {
    let session = NativeSession::new();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Time64(TimeUnit::Nanosecond),
        true,
    )]));
    let values = Time64NanosecondArray::from(vec![Some(1_000_000_000), Some(10_000_000_000)]);
    let batch = RecordBatch::try_new(schema, vec![Arc::new(values)])
        .expect("registered TIME batch should be valid");
    session
        .register_batch("registered_time_values", batch)
        .expect("register TIME batch");

    let batches = session
        .sql("SELECT median(value) AS median_value FROM registered_time_values")
        .await
        .expect("median over a registered TIME column should plan")
        .collect()
        .await
        .expect("median over a registered TIME column should execute");

    assert_eq!(
        batches[0].column(0).data_type(),
        &DataType::Time64(TimeUnit::Nanosecond)
    );
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
        ScalarValue::Time64Nanosecond(Some(5_500_000_000))
    );
}

#[tokio::test]
async fn median_rewrite_respects_relation_when_join_columns_share_a_name() {
    let session = NativeSession::new();
    let numeric_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("value", DataType::Int32, false),
    ]));
    let numeric_batch = RecordBatch::try_new(
        numeric_schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(Int32Array::from(vec![0, 10])),
        ],
    )
    .expect("numeric join batch should be valid");
    session
        .register_batch("numeric_median_values", numeric_batch)
        .expect("register numeric table");

    let temporal_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("value", DataType::Time64(TimeUnit::Nanosecond), false),
    ]));
    let temporal_batch = RecordBatch::try_new(
        temporal_schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(Time64NanosecondArray::from(vec![
                Some(1_000_000_000),
                Some(10_000_000_000),
            ])),
        ],
    )
    .expect("temporal join batch should be valid");
    session
        .register_batch("temporal_median_values", temporal_batch)
        .expect("register temporal table");

    let batches = session
        .sql(
            "SELECT median(n.value) AS numeric_median, median(t.value) AS time_median \
             FROM numeric_median_values n \
             JOIN temporal_median_values t ON n.id = t.id",
        )
        .await
        .expect("qualified join medians should plan with their own types")
        .collect()
        .await
        .expect("qualified join medians should execute");

    assert_eq!(batches[0].column(0).data_type(), &DataType::Float64);
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0),
        5.0
    );
    assert_eq!(
        batches[0].column(1).data_type(),
        &DataType::Time64(TimeUnit::Nanosecond)
    );
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(1), 0).unwrap(),
        ScalarValue::Time64Nanosecond(Some(5_500_000_000))
    );
}

#[tokio::test]
async fn median_rewrites_temporal_cte_projection_and_alias_before_planning() {
    let batches = NativeSession::new()
        .sql(
            "WITH source AS ( \
                 SELECT value FROM VALUES \
                     (TIME '00:00:01.000000000'), \
                     (TIME '00:00:10.000000000') AS input(value) \
             ), projected AS ( \
                 SELECT value AS renamed_time FROM source \
             ) \
             SELECT median(renamed_time) AS median_value FROM projected",
        )
        .await
        .expect("temporal CTE median should plan before numeric median resolution")
        .collect()
        .await
        .expect("temporal CTE median should execute");

    assert_eq!(
        batches[0].column(0).data_type(),
        &DataType::Time64(TimeUnit::Microsecond)
    );
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
        ScalarValue::Time64Microsecond(Some(5_500_000))
    );
}

#[tokio::test]
async fn median_rejects_month_day_nano_values_mixing_year_month_and_day_time() {
    let session = NativeSession::new();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Interval(IntervalUnit::MonthDayNano),
        false,
    )]));
    // Spark's ANSI interval type is either year-month or day-time. This Arrow
    // representation can encode both component families in one column, which
    // is outside Spark 4.3's supported interval value domain.
    let values = IntervalMonthDayNanoArray::from(vec![
        Some(IntervalMonthDayNanoType::make_value(1, 0, 0)),
        Some(IntervalMonthDayNanoType::make_value(0, 1, 0)),
    ]);
    let batch = RecordBatch::try_new(schema, vec![Arc::new(values)])
        .expect("mixed interval batch should be valid Arrow data");
    session
        .register_batch("mixed_interval_values", batch)
        .expect("register mixed interval batch");

    let query = session
        .sql("SELECT median(value) FROM mixed_interval_values")
        .await
        .expect("median SQL should plan for the Arrow interval type");
    let result = query.collect().await;
    assert!(
        result.is_err(),
        "mixed YM/DT MonthDayNano values have no Spark 4.3 ANSI interval semantics"
    );
}

#[tokio::test]
async fn median_temporal_ignores_nulls_and_returns_typed_null_for_empty_input() {
    let batches = NativeSession::new()
        .sql(
            "SELECT median(value) AS time_median \
             FROM VALUES (TIME '00:00:00.000000'), \
                         (NULL), \
                         (TIME '00:00:10.000000') AS t(value)",
        )
        .await
        .expect("TIME median with NULL should plan")
        .collect()
        .await
        .expect("TIME median with NULL should execute");
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
        ScalarValue::Time64Microsecond(Some(5_000_000))
    );

    let empty = NativeSession::new()
        .sql(
            "SELECT median(value) AS time_median \
             FROM (SELECT CAST(NULL AS TIME) AS value WHERE FALSE)",
        )
        .await
        .expect("empty TIME median should plan")
        .collect()
        .await
        .expect("empty TIME median should execute");
    // Bare CAST(NULL AS TIME) is rewritten through
    // spark_time_microsecond (Spark TIME precision), so the median
    // output type is Time64(Microsecond) even for empty input.
    assert_eq!(
        empty[0].column(0).data_type(),
        &DataType::Time64(TimeUnit::Microsecond)
    );
    assert!(empty[0].column(0).is_null(0));
}

#[tokio::test]
async fn mixed_temporal_and_numeric_medians_rewrite_only_temporal_arguments() {
    let batches = NativeSession::new()
        .sql(
            "SELECT median(months) AS month_median, \
                    median(numeric_value) AS numeric_median, \
                    'INTERVAL' AS marker \
             FROM VALUES (INTERVAL -3 MONTH, 1), (INTERVAL 2 MONTH, 9) \
             AS t(months, numeric_value)",
        )
        .await
        .expect("mixed temporal and numeric median SQL should plan")
        .collect()
        .await
        .expect("mixed temporal and numeric medians should execute");

    let batch = &batches[0];
    assert_eq!(months(batch.column(0)), 0);
    assert_eq!(batch.column(1).data_type(), &DataType::Float64);
    let numeric = batch
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Float64Array>()
        .expect("numeric median returns DOUBLE");
    assert_eq!(numeric.value(0), 5.0);
    assert_eq!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .unwrap()
            .value(0),
        "INTERVAL"
    );
}

#[tokio::test]
async fn median_numeric_query_ignores_temporal_words_in_string_literals() {
    let batches = NativeSession::new()
        .sql(
            "SELECT median(value) AS numeric_median, 'INTERVAL TIME' AS marker \
             FROM VALUES (1), (9) AS t(value)",
        )
        .await
        .expect("a string literal containing temporal keywords must not rewrite numeric median")
        .collect()
        .await
        .expect("numeric median should execute");

    let batch = &batches[0];
    let median = batch
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Float64Array>()
        .expect("numeric median returns DOUBLE");
    assert_eq!(median.value(0), 5.0);
}

#[tokio::test]
async fn median_accepts_intervals_the_sql_text_cannot_reveal() {
    // Spark 4.3: INTERVAL '0-5' YEAR TO MONTH for both queries. Neither the
    // quoted VALUES literal nor the UNION subquery exposes the type to a SQL
    // text scan, so median must resolve intervals from the planned type.
    let session = NativeSession::new();
    for sql in [
        "SELECT median(col) FROM VALUES (INTERVAL '0' MONTH), (INTERVAL '10' MONTH) AS tab(col)",
        "SELECT median(col) FROM (SELECT INTERVAL '0' MONTH AS col UNION ALL SELECT INTERVAL '10' MONTH)",
    ] {
        let batches = session
            .sql(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql} should plan: {error}"))
            .collect()
            .await
            .unwrap_or_else(|error| panic!("{sql} should execute: {error}"));
        assert_eq!(months(batches[0].column(0)), 5, "{sql}");
    }
}

/// Month-only interval literals type as YEAR TO MONTH or MonthDayNano depending
/// on the literal path; median must preserve the month count either way.
fn months(column: &datafusion::arrow::array::ArrayRef) -> i32 {
    match ScalarValue::try_from_array(column, 0).unwrap() {
        ScalarValue::IntervalYearMonth(Some(months)) => months,
        ScalarValue::IntervalMonthDayNano(Some(value))
            if value.days == 0 && value.nanoseconds == 0 =>
        {
            value.months
        }
        other => panic!("expected a month interval, got {other:?}"),
    }
}
