use datafusion::arrow::array::{Array, Float64Array, IntervalDayTimeArray, IntervalYearMonthArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use engine_sql::NativeSession;
use std::sync::Arc;

#[tokio::test]
async fn percentile_cont_and_disc_match_spark_numeric_distribution_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                percentile_cont(0.25) WITHIN GROUP (ORDER BY value) AS continuous, \
                percentile_disc(0.25) WITHIN GROUP (ORDER BY value) AS discrete, \
                percentile_cont(0.25) WITHIN GROUP (ORDER BY value DESC) AS descending_cont, \
                percentile_disc(0.25) WITHIN GROUP (ORDER BY value DESC) AS descending_disc \
             FROM VALUES (0), (10), (20), (CAST(NULL AS INT)) AS input(value)",
        )
        .await
        .expect("Spark percentile aggregates should plan")
        .collect()
        .await
        .expect("Spark percentile aggregates should execute");

    let batch = &batches[0];
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Float64);
    }
    let continuous = batch
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("percentile_cont should return DOUBLE for numeric input");
    let discrete = batch
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("percentile_disc should return DOUBLE for numeric input");
    let descending_cont = batch
        .column(2)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("descending percentile_cont should return DOUBLE");
    let descending_disc = batch
        .column(3)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("descending percentile_disc should return DOUBLE");
    assert_eq!(continuous.value(0), 5.0);
    assert_eq!(discrete.value(0), 0.0);
    assert_eq!(descending_cont.value(0), 15.0);
    assert_eq!(descending_disc.value(0), 20.0);
}

#[tokio::test]
async fn percentile_rewrite_preserves_sql_month_interval_qualifier() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                percentile_cont(0.25) WITHIN GROUP (ORDER BY value) AS continuous, \
                percentile_disc(0.25) WITHIN GROUP (ORDER BY value) AS discrete \
             FROM VALUES (INTERVAL '0' MONTH), (INTERVAL '10' MONTH) AS input(value)",
        )
        .await
        .expect("ANSI interval percentiles should plan")
        .collect()
        .await
        .expect("ANSI interval percentiles should execute");

    let batch = &batches[0];
    let expected_type = DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::YearMonth);
    assert_eq!(batch.column(0).data_type(), &expected_type);
    assert_eq!(batch.column(1).data_type(), &expected_type);
    assert_eq!(
        ScalarValue::try_from_array(batch.column(0), 0).expect("continuous result should read"),
        ScalarValue::IntervalYearMonth(Some(2))
    );
    assert_eq!(
        ScalarValue::try_from_array(batch.column(1), 0).expect("discrete result should read"),
        ScalarValue::IntervalYearMonth(Some(0))
    );
}

#[tokio::test]
async fn percentile_rewrite_preserves_sql_second_interval_qualifier() {
    let batches = NativeSession::new()
        .sql(
            "SELECT percentile_cont(0.25) WITHIN GROUP (ORDER BY value) AS p \
             FROM VALUES (INTERVAL '0' SECOND), (INTERVAL '10' SECOND) AS input(value)",
        )
        .await
        .expect("day-time interval percentile should plan")
        .collect()
        .await
        .expect("day-time interval percentile should execute");

    let expected_type =
        DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano);
    assert_eq!(batches[0].column(0).data_type(), &expected_type);
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(0), 0)
            .expect("day-second interval result should read"),
        ScalarValue::IntervalMonthDayNano(Some(
            datafusion::arrow::datatypes::IntervalMonthDayNanoType::make_value(0, 0, 2_500_000_000)
        ))
    );
}

#[tokio::test]
async fn percentile_rewrite_preserves_year_to_month_literals() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                percentile_cont(0.25) WITHIN GROUP (ORDER BY value) AS continuous, \
                percentile_disc(0.25) WITHIN GROUP (ORDER BY value) AS discrete \
             FROM VALUES \
                (INTERVAL '1-2' YEAR TO MONTH), \
                (INTERVAL '2-3' YEAR TO MONTH) AS input(value)",
        )
        .await
        .expect("YEAR TO MONTH percentile literals should plan")
        .collect()
        .await
        .expect("YEAR TO MONTH percentile literals should execute");

    let expected_type = DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::YearMonth);
    assert_eq!(batches[0].column(0).data_type(), &expected_type);
    assert_eq!(batches[0].column(1).data_type(), &expected_type);
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(0), 0)
            .expect("continuous YEAR TO MONTH result should read"),
        ScalarValue::IntervalYearMonth(Some(17))
    );
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(1), 0)
            .expect("discrete YEAR TO MONTH result should read"),
        ScalarValue::IntervalYearMonth(Some(14))
    );
}

#[tokio::test]
async fn percentile_udafs_preserve_typed_year_month_and_day_time_inputs() {
    let session = NativeSession::new();
    let year_month_schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::YearMonth),
        true,
    )]));
    let year_month = RecordBatch::try_new(
        year_month_schema,
        vec![Arc::new(IntervalYearMonthArray::from(vec![
            Some(0),
            Some(10),
        ]))],
    )
    .expect("typed YearMonth batch should be valid");
    session
        .register_batch("typed_year_month_percentiles", year_month)
        .expect("register typed YearMonth batch");

    let year_month = session
        .sql(
            "SELECT percentile_cont(0.25) WITHIN GROUP (ORDER BY value) AS continuous, \
                    percentile_disc(0.25) WITHIN GROUP (ORDER BY value) AS discrete \
             FROM typed_year_month_percentiles",
        )
        .await
        .expect("typed YearMonth percentiles should plan")
        .collect()
        .await
        .expect("typed YearMonth percentiles should execute");
    let year_month_type = DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::YearMonth);
    assert_eq!(year_month[0].column(0).data_type(), &year_month_type);
    assert_eq!(year_month[0].column(1).data_type(), &year_month_type);
    assert_eq!(
        ScalarValue::try_from_array(year_month[0].column(0), 0)
            .expect("typed continuous YearMonth should read"),
        ScalarValue::IntervalYearMonth(Some(2))
    );
    assert_eq!(
        ScalarValue::try_from_array(year_month[0].column(1), 0)
            .expect("typed discrete YearMonth should read"),
        ScalarValue::IntervalYearMonth(Some(0))
    );

    let day_time_schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::DayTime),
        true,
    )]));
    let day_time = RecordBatch::try_new(
        day_time_schema,
        vec![Arc::new(IntervalDayTimeArray::from(vec![
            Some(datafusion::arrow::datatypes::IntervalDayTimeType::make_value(0, 0)),
            Some(datafusion::arrow::datatypes::IntervalDayTimeType::make_value(0, 10_000)),
        ]))],
    )
    .expect("typed DayTime batch should be valid");
    session
        .register_batch("typed_day_time_percentiles", day_time)
        .expect("register typed DayTime batch");

    let day_time = session
        .sql(
            "SELECT percentile_cont(0.25) WITHIN GROUP (ORDER BY value) AS continuous \
             FROM typed_day_time_percentiles",
        )
        .await
        .expect("typed DayTime percentile should plan")
        .collect()
        .await
        .expect("typed DayTime percentile should execute");
    let day_time_type = DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::DayTime);
    assert_eq!(day_time[0].column(0).data_type(), &day_time_type);
    assert_eq!(
        ScalarValue::try_from_array(day_time[0].column(0), 0)
            .expect("typed DayTime result should read"),
        ScalarValue::IntervalDayTime(Some(
            datafusion::arrow::datatypes::IntervalDayTimeType::make_value(0, 2_500)
        ))
    );
}

#[tokio::test]
async fn percentile_cont_and_disc_support_time_values() {
    // Spark refuses a TIME result unless the TIME type is enabled.
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.timeType.enabled", "true")
        .unwrap();
    let batches = session
        .sql(
            "SELECT \
                percentile_cont(0.5) WITHIN GROUP (ORDER BY value) AS continuous, \
                percentile_disc(0.5) WITHIN GROUP (ORDER BY value) AS discrete \
             FROM VALUES \
                (TIME '00:00:01.000000000'), \
                (TIME '00:00:10.000000000') AS input(value)",
        )
        .await
        .expect("TIME percentiles should plan")
        .collect()
        .await
        .expect("TIME percentiles should execute");

    let batch = &batches[0];
    let expected_type = DataType::Time64(datafusion::arrow::datatypes::TimeUnit::Microsecond);
    assert_eq!(batch.column(0).data_type(), &expected_type);
    assert_eq!(batch.column(1).data_type(), &expected_type);
    assert_eq!(
        ScalarValue::try_from_array(batch.column(0), 0).expect("continuous TIME should read"),
        ScalarValue::Time64Microsecond(Some(5_500_000))
    );
    assert_eq!(
        ScalarValue::try_from_array(batch.column(1), 0).expect("discrete TIME should read"),
        ScalarValue::Time64Microsecond(Some(1_000_000))
    );
}

#[tokio::test]
async fn percentile_cont_ignores_nulls_and_returns_null_for_empty_input() {
    let session = NativeSession::new();
    let non_empty = session
        .sql(
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY value) AS p \
             FROM VALUES (0), (CAST(NULL AS INT)), (10) AS input(value)",
        )
        .await
        .expect("percentile with null input should plan")
        .collect()
        .await
        .expect("percentile with null input should execute");
    assert_eq!(
        ScalarValue::try_from_array(non_empty[0].column(0), 0)
            .expect("non-empty percentile result should read"),
        ScalarValue::Float64(Some(5.0))
    );

    let empty = session
        .sql(
            "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY value) AS p \
             FROM VALUES (1) AS input(value) WHERE false",
        )
        .await
        .expect("empty percentile input should plan")
        .collect()
        .await
        .expect("empty percentile input should execute");
    assert!(empty[0].column(0).is_null(0));
}

#[tokio::test]
async fn percentile_within_group_requires_valid_foldable_percentile() {
    for sql in [
        "SELECT percentile_cont(1.1) WITHIN GROUP (ORDER BY value) FROM VALUES (1) AS t(value)",
        "SELECT percentile_disc(value) WITHIN GROUP (ORDER BY value) FROM VALUES (1) AS t(value)",
    ] {
        let result = match NativeSession::new().sql(sql).await {
            Ok(dataframe) => dataframe.collect().await,
            Err(error) => Err(error),
        };
        assert!(result.is_err(), "expected percentile error for {sql}");
    }
}
