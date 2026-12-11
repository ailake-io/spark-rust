use datafusion::arrow::array::{Array, Float64Array, ListArray, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use engine_sql::NativeSession;
use std::sync::Arc;

#[tokio::test]
async fn percentile_supports_arrays_frequencies_nulls_and_groups() {
    let batches = NativeSession::new()
        .sql(
            "SELECT group_id, percentile(value, array(0.25, 0.75), frequency) AS percentiles \
             FROM (VALUES \
                ('a', 0.0, 2), ('a', 10.0, 1), ('a', 5.0, 0), ('a', CAST(NULL AS DOUBLE), 7), \
                ('a', 100.0, CAST(NULL AS INT)), ('b', 0.0, 1), ('b', 10.0, 3), \
                ('c', CAST(NULL AS DOUBLE), 1) \
             ) AS input(group_id, value, frequency) \
             GROUP BY group_id ORDER BY group_id",
        )
        .await
        .expect("Spark percentile should plan with an array and frequency")
        .collect()
        .await
        .expect("Spark percentile should execute by group");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 3);
    assert_eq!(batch.column(0).data_type(), &DataType::Utf8);
    let groups = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("group key should remain STRING");
    assert_eq!(groups.value(0), "a");
    assert_eq!(groups.value(1), "b");
    assert_eq!(groups.value(2), "c");

    let percentiles = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array percentage should return ARRAY<DOUBLE>");
    let values = percentiles
        .values()
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("percentile array values should be DOUBLE");
    assert_eq!(values.value(0), 0.0);
    assert_eq!(values.value(1), 5.0);
    assert_eq!(values.value(2), 7.5);
    assert_eq!(values.value(3), 10.0);
    assert!(percentiles.is_null(2), "all-NULL groups return NULL");
}

#[tokio::test]
async fn percentile_scalar_interpolates_and_empty_global_input_is_null() {
    let session = NativeSession::new();
    let batches = session
        .sql(
            "SELECT percentile(value, 0.3) AS p30 \
             FROM (VALUES (0.0), (10.0)) AS input(value)",
        )
        .await
        .expect("scalar percentile should plan")
        .collect()
        .await
        .expect("scalar percentile should execute");
    let p30 = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("scalar percentile should return DOUBLE");
    assert_eq!(p30.value(0), 3.0);

    let empty = session
        .sql(
            "SELECT percentile(value, 0.5) AS median \
             FROM (VALUES (1.0)) AS input(value) WHERE false",
        )
        .await
        .expect("empty percentile should plan")
        .collect()
        .await
        .expect("empty percentile should execute");
    let median = empty[0]
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("empty percentile should retain DOUBLE type");
    assert_eq!(median.len(), 1);
    assert!(median.is_null(0));
}

#[tokio::test]
async fn percentile_rejects_negative_frequency() {
    let error = NativeSession::new()
        .sql(
            "SELECT percentile(value, 0.5, frequency) \
             FROM (VALUES (1.0, -1)) AS input(value, frequency)",
        )
        .await
        .expect("negative frequency should reach execution")
        .collect()
        .await
        .expect_err("negative percentile frequency should fail");
    assert!(error.to_string().contains("non-negative"));
}

#[tokio::test]
async fn percentile_is_monotonic_for_large_values() {
    let values = datafusion::arrow::array::Float64Array::from(
        (0..20)
            .map(|index| Some(1.0e18 + index as f64 * 128.0))
            .collect::<Vec<_>>(),
    );
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("x", DataType::Float64, false)])),
        vec![Arc::new(values)],
    )
    .expect("large percentile input batch should be valid");
    let session = NativeSession::new();
    session
        .register_batch("large_percentile_input", batch)
        .expect("register large percentile values");
    let percentages = (0..=100)
        .map(|index| format!("{}", index as f64 / 100.0))
        .collect::<Vec<_>>()
        .join(", ");
    let query = format!(
        "SELECT percentile(x, 0.04) AS p04, percentile(x, 0.05) AS p05, \
         percentile(x, array({percentages})) AS all_percentiles \
         FROM large_percentile_input"
    );
    let batches = session
        .sql(&query)
        .await
        .expect("large percentile query should plan")
        .collect()
        .await
        .expect("large percentile query should execute");
    let batch = &batches[0];
    let p04 = batch
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("p04 should be DOUBLE")
        .value(0);
    let p05 = batch
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("p05 should be DOUBLE")
        .value(0);
    assert!(p04 <= p05, "percentiles must be monotonic: {p04} > {p05}");

    let all = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array percentages should return ARRAY<DOUBLE>");
    let all = all
        .values()
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("array percentile values should be DOUBLE");
    assert_eq!(all.len(), 101);
    for pair in all.values().windows(2) {
        assert!(
            pair[0] <= pair[1],
            "percentile array is not monotonic: {pair:?}"
        );
    }
}

#[tokio::test]
async fn percentile_rejects_percentages_outside_zero_to_one() {
    let error = NativeSession::new()
        .sql(
            "SELECT percentile(value, 1.1) \
             FROM (VALUES (1.0), (2.0)) AS input(value)",
        )
        .await
        .expect("range errors are checked while executing aggregate rows")
        .collect()
        .await
        .expect_err("percentages above 1.0 should be rejected");
    assert!(error.to_string().contains("0.0 and 1.0"));
}

#[tokio::test]
async fn percentile_extreme_opposite_sign_interpolation_matches_spark_overflow() {
    let batches = NativeSession::new()
        .sql(
            "SELECT percentile(value, 0.5) AS p50 \
             FROM (VALUES (-1.0E308), (1.0E308)) AS input(value)",
        )
        .await
        .expect("extreme percentile query should plan")
        .collect()
        .await
        .expect("Spark-compatible interpolation should execute");
    let median = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("percentile should return DOUBLE");
    assert_eq!(median.value(0), f64::INFINITY);
}

#[tokio::test]
async fn percentile_keeps_ansi_interval_types_like_spark() {
    use datafusion::arrow::util::display::array_value_to_string;
    let session = NativeSession::new();
    // Spark 4.3: INTERVAL '0-5' YEAR TO MONTH and
    // [INTERVAL '0 00:00:02' DAY TO SECOND, INTERVAL '0 00:00:05' DAY TO SECOND].
    let batches = session
        .sql(
            "SELECT percentile(col, 0.5) FROM VALUES (INTERVAL '0' MONTH), (INTERVAL '10' MONTH) AS tab(col)",
        )
        .await
        .expect("year-month percentile should plan")
        .collect()
        .await
        .expect("year-month percentile should execute");
    let column = batches[0].column(0);
    assert!(matches!(column.data_type(), DataType::Interval(_)));
    // Month literals type as YEAR TO MONTH or MonthDayNano depending on the literal path.
    let months = match datafusion::common::ScalarValue::try_from_array(column, 0).unwrap() {
        datafusion::common::ScalarValue::IntervalYearMonth(Some(months)) => months,
        datafusion::common::ScalarValue::IntervalMonthDayNano(Some(value)) => value.months,
        other => panic!("expected a month interval, got {other:?}"),
    };
    assert_eq!(months, 5);

    let batches = session
        .sql(
            "SELECT percentile(col, array(0.2, 0.5)) FROM VALUES (INTERVAL '0' SECOND), (INTERVAL '10' SECOND) AS tab(col)",
        )
        .await
        .expect("day-time percentile should plan")
        .collect()
        .await
        .expect("day-time percentile should execute");
    let column = batches[0].column(0);
    let DataType::List(field) = column.data_type() else {
        panic!(
            "array percentage should return an array, got {}",
            column.data_type()
        );
    };
    assert!(matches!(field.data_type(), DataType::Interval(_)));
    assert_eq!(
        array_value_to_string(column, 0).unwrap(),
        "[2.000000000 secs, 5.000000000 secs]"
    );
}

#[tokio::test]
async fn percentile_interval_array_prints_like_spark() {
    let batches = engine_sql::NativeSession::new()
        .sql("SELECT CAST(percentile(col, array(0.2, 0.5)) AS STRING) FROM VALUES (INTERVAL '0' SECOND), (INTERVAL '10' SECOND) AS tab(col)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        datafusion::arrow::util::display::array_value_to_string(batches[0].column(0), 0).unwrap(),
        "[INTERVAL '0 00:00:02' DAY TO SECOND, INTERVAL '0 00:00:05' DAY TO SECOND]"
    );
}
