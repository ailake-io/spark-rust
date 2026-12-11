use datafusion::arrow::array::{Array, Int32Array, ListArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use engine_sql::NativeSession;
use std::sync::Arc;

fn string_value(array: &dyn Array) -> String {
    match ScalarValue::try_from_array(array, 0).expect("string scalar") {
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => value,
        value => panic!("expected string, received {value:?}"),
    }
}

#[tokio::test]
async fn approximate_percentile_aliases_support_scalars_arrays_and_nulls() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                approx_percentile(value, 0.5, 100) AS median, \
                percentile_approx(value, array(0.0, 0.5, 1.0), 100) AS quantiles \
             FROM (VALUES \
                (0), (10), (20), (30), (40), (CAST(NULL AS INT)) \
             ) AS input(value)",
        )
        .await
        .expect("Spark approximate percentile aliases should plan")
        .collect()
        .await
        .expect("Spark approximate percentile aliases should execute");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Int32);
    let median = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("approx_percentile should preserve the input type");
    assert_eq!(median.value(0), 20);

    let quantiles = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array percentages should return an array");
    assert!(matches!(
        quantiles.data_type(),
        DataType::List(field) if field.data_type() == &DataType::Int32 && !field.is_nullable()
    ));
    assert_eq!(quantiles.value_length(0), 3);
    let values = quantiles
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("approximate percentile array should preserve input type");
    assert_eq!(values.value(0), 0);
    assert_eq!(values.value(1), 20);
    assert_eq!(values.value(2), 40);
}

#[tokio::test]
async fn approximate_percentile_returns_null_for_all_null_and_empty_groups() {
    let session = NativeSession::new();
    for source in [
        "SELECT percentile_approx(value, 0.5) AS p \
         FROM (VALUES (CAST(NULL AS BIGINT))) AS input(value)",
        "SELECT approx_percentile(value, 0.5) AS p \
         FROM (VALUES (1)) AS input(value) WHERE false",
    ] {
        let batches = session
            .sql(source)
            .await
            .expect("empty approximate percentile should plan")
            .collect()
            .await
            .expect("empty approximate percentile should execute");
        assert!(batches[0].column(0).is_null(0));
    }
}

#[tokio::test]
async fn approximate_percentile_supports_time_and_preserves_array_element_type() {
    let batches = NativeSession::new()
        .sql(
            "SELECT percentile_approx(value, array(0.0, 1.0), 100) AS limits \
             FROM VALUES \
                 (TIME '00:00:01.000000000'), \
                 (TIME '00:00:10.000000000') AS input(value)",
        )
        .await
        .expect("Spark approximate percentile should accept TIME")
        .collect()
        .await
        .expect("TIME approximate percentile should execute");

    let batch = &batches[0];
    let expected_element_type =
        DataType::Time64(datafusion::arrow::datatypes::TimeUnit::Microsecond);
    assert!(
        matches!(
            batch.column(0).data_type(),
            DataType::List(field) if field.data_type() == &expected_element_type && !field.is_nullable()
        ),
        "unexpected TIME percentile result type: {:?}",
        batch.column(0).data_type()
    );
    let values = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array percentage should return a list");
    let times = values
        .values()
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Time64MicrosecondArray>()
        .expect("TIME percentile array should preserve TIME values");
    assert_eq!(times.value(0), 1_000_000);
    assert_eq!(times.value(1), 10_000_000);
}

#[tokio::test]
async fn approximate_percentile_preserves_year_month_interval_values() {
    let batches = NativeSession::new()
        .sql(
            "SELECT approx_percentile(value, array(0.0, 1.0), 100) AS limits \
             FROM VALUES (INTERVAL '1' MONTH), (INTERVAL '3' MONTH) AS input(value)",
        )
        .await
        .expect("year-month interval percentile should plan")
        .collect()
        .await
        .expect("year-month interval percentile should execute");

    let batch = &batches[0];
    assert!(
        matches!(
            batch.column(0).data_type(),
            DataType::List(field)
                if field.data_type() == &DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::YearMonth)
                    && !field.is_nullable()
        ),
        "unexpected interval percentile result type: {:?}",
        batch.column(0).data_type()
    );
    let values = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("interval percentile array should be a list");
    let interval_values = values.value(0);
    assert_eq!(
        datafusion::common::ScalarValue::try_from_array(&interval_values, 0)
            .expect("first year-month interval should be readable"),
        datafusion::common::ScalarValue::IntervalYearMonth(Some(1))
    );
    assert_eq!(
        datafusion::common::ScalarValue::try_from_array(&interval_values, 1)
            .expect("last year-month interval should be readable"),
        datafusion::common::ScalarValue::IntervalYearMonth(Some(3))
    );
}

#[tokio::test]
async fn approximate_percentile_preserves_day_time_interval_values() {
    let batches = NativeSession::new()
        .sql(
            "SELECT approx_percentile(value, array(0.0, 1.0), 100) AS limits \
             FROM VALUES (INTERVAL '1' DAY), (INTERVAL '3' DAY) AS input(value)",
        )
        .await
        .expect("day-time interval percentile should plan")
        .collect()
        .await
        .expect("day-time interval percentile should execute");

    let batch = &batches[0];
    assert!(matches!(
        batch.column(0).data_type(),
        DataType::List(field)
            if field.data_type() == &DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano)
                && !field.is_nullable()
    ));
    let values = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("interval percentile array should be a list");
    let interval_values = values.value(0);
    assert_eq!(
        datafusion::common::ScalarValue::try_from_array(&interval_values, 0)
            .expect("first day-time interval should be readable"),
        datafusion::common::ScalarValue::IntervalMonthDayNano(Some(
            datafusion::arrow::datatypes::IntervalMonthDayNanoType::make_value(0, 1, 0)
        ))
    );
    assert_eq!(
        datafusion::common::ScalarValue::try_from_array(&interval_values, 1)
            .expect("last day-time interval should be readable"),
        datafusion::common::ScalarValue::IntervalMonthDayNano(Some(
            datafusion::arrow::datatypes::IntervalMonthDayNanoType::make_value(0, 3, 0)
        ))
    );
}

#[tokio::test]
async fn approximate_percentile_accuracy_controls_rank_error() {
    let session = NativeSession::new();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let values = datafusion::arrow::array::Int64Array::from_iter_values(0..1000);
    let batch = RecordBatch::try_new(schema, vec![Arc::new(values)])
        .expect("accuracy input should be valid");
    session
        .register_batch("percentile_accuracy_input", batch)
        .expect("register accuracy input");

    let batches = session
        .sql(
            "SELECT approx_percentile(id, 0.5, 1) AS low_accuracy, \
                    approx_percentile(id, 0.5, 10000) AS high_accuracy \
             FROM percentile_accuracy_input",
        )
        .await
        .expect("accuracy variants should plan")
        .collect()
        .await
        .expect("accuracy variants should execute");

    let low = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("range percentile should preserve BIGINT");
    let high = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("range percentile should preserve BIGINT");
    assert!((0..1000).contains(&low.value(0)));
    assert!((499..=500).contains(&high.value(0)));
}

#[tokio::test]
async fn approximate_percentile_preserves_decimal_type_and_precision() {
    let batches = NativeSession::new()
        .sql(
            "SELECT approx_percentile(value, 0.5, 100) AS median \
             FROM (VALUES \
                (CAST(1.25 AS DECIMAL(8, 2))), \
                (CAST(2.50 AS DECIMAL(8, 2))), \
                (CAST(3.75 AS DECIMAL(8, 2))) \
             ) AS input(value)",
        )
        .await
        .expect("decimal approximate percentile should plan")
        .collect()
        .await
        .expect("decimal approximate percentile should execute");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Decimal128(8, 2));
    let median = datafusion::common::ScalarValue::try_from_array(batch.column(0), 0)
        .expect("decimal percentile should produce a scalar");
    assert_eq!(
        median,
        datafusion::common::ScalarValue::Decimal128(Some(250), 8, 2)
    );
}

#[tokio::test]
async fn approximate_percentile_rejects_invalid_percentage_and_accuracy() {
    for source in [
        "SELECT approx_percentile(value, 1.1, 100) \
         FROM (VALUES (1), (2)) AS input(value)",
        "SELECT percentile_approx(value, 0.5, 0) \
         FROM (VALUES (1), (2)) AS input(value)",
        "SELECT approx_percentile(value, 0.5, 2147483648) \
         FROM (VALUES (1), (2)) AS input(value)",
        "SELECT approx_percentile(value, CAST(NULL AS DOUBLE)) \
         FROM (VALUES (1), (2)) AS input(value)",
        "SELECT approx_percentile(value, percentage) \
         FROM (VALUES (1, 0.5), (2, 0.5)) AS input(value, percentage)",
        "SELECT percentile_approx(value, 0.5, accuracy) \
         FROM (VALUES (1, 100), (2, 100)) AS input(value, accuracy)",
    ] {
        let result = match NativeSession::new().sql(source).await {
            Ok(dataframe) => dataframe.collect().await,
            Err(error) => Err(error),
        };
        assert!(result.is_err(), "expected execution error for {source}");
    }
}

#[tokio::test]
async fn approximate_percentile_preserves_qualified_interval_types_and_strings() {
    let batches = NativeSession::new()
        .sql(
            "SELECT typeof(c0), CAST(c0 AS STRING), typeof(c1), CAST(c1 AS STRING) FROM ( \
                SELECT approx_percentile(months, 0.5, 100), \
                       percentile_approx(seconds, array(0.5, 0.7), 100) \
                FROM VALUES \
                    (INTERVAL '0' MONTH, INTERVAL '0' SECOND), \
                    (INTERVAL '1' MONTH, INTERVAL '1' SECOND), \
                    (INTERVAL '2' MONTH, INTERVAL '2' SECOND), \
                    (INTERVAL '10' MONTH, INTERVAL '10' SECOND) AS input(months, seconds) \
            ) AS t(c0, c1)",
        )
        .await
        .expect("interval percentile wrapper should plan")
        .collect()
        .await
        .expect("interval percentile wrapper should execute");
    let batch = &batches[0];
    assert_eq!(string_value(batch.column(0)), "interval month");
    assert_eq!(string_value(batch.column(1)), "INTERVAL '1' MONTH");
    assert_eq!(string_value(batch.column(2)), "array<interval second>");
    assert_eq!(
        string_value(batch.column(3)),
        "[INTERVAL '01' SECOND, INTERVAL '02' SECOND]"
    );
}
