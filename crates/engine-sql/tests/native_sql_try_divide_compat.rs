use datafusion::arrow::array::{Array, Float64Array, IntervalDayTimeArray, IntervalYearMonthArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn try_divide_always_returns_floating_point_and_nulls_for_zero_or_null() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                try_divide(3, 2) AS int_division, \
                try_divide(2L, 2L) AS bigint_division, \
                try_divide(-3, 2) AS negative_division, \
                try_divide(1, 0) AS int_zero_divisor, \
                try_divide(1.5, 0.0) AS float_zero_divisor, \
                try_divide(CAST(10.00 AS DECIMAL(5, 2)), CAST(2.0 AS DECIMAL(2, 1))) AS decimal_division, \
                try_divide(CAST(NULL AS INT), 2) AS null_dividend, \
                try_divide(2, CAST(NULL AS INT)) AS null_divisor",
        )
        .await
        .expect("try_divide SQL should plan")
        .collect()
        .await
        .expect("try_divide SQL should execute");

    let batch = &batches[0];
    assert_eq!(batch.schema().field(0).data_type(), &DataType::Float64);
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("try_divide results should be DOUBLE")
        })
        .collect::<Vec<_>>();
    assert_eq!(values[0].value(0), 1.5);
    assert_eq!(values[1].value(0), 1.0);
    assert_eq!(values[2].value(0), -1.5);
    assert!(values[3].is_null(0));
    assert!(values[4].is_null(0));
    assert_eq!(values[5].value(0), 5.0);
    assert!(values[6].is_null(0));
    assert!(values[7].is_null(0));
}

#[tokio::test]
async fn try_divide_supports_year_month_and_day_time_intervals() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                try_divide(spark_interval_year_month(2), 2) AS year_month, \
                try_divide(spark_interval_year_month(-1), 2) AS negative_half_month, \
                try_divide(spark_interval_year_month(3), CAST(2.0 AS DECIMAL(2, 1))) AS decimal_half_up, \
                try_divide(spark_interval_day_time(1000), 2) AS day_time, \
                try_divide(INTERVAL '2' MONTH, 2) AS calendar_interval, \
                try_divide(INTERVAL '1' DAY, 2) AS calendar_day_fraction, \
                try_divide(INTERVAL '2' MONTH, CAST(0 AS DECIMAL(2, 1))) AS decimal_zero",
        )
        .await
        .expect("interval try_divide SQL should plan")
        .collect()
        .await
        .expect("interval try_divide SQL should execute");

    let batch = &batches[0];
    assert_eq!(
        batch.schema().field(0).data_type(),
        &DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::YearMonth)
    );
    assert_eq!(
        batch.schema().field(3).data_type(),
        &DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::DayTime)
    );
    assert_eq!(
        batch.schema().field(4).data_type(),
        &DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano)
    );
    let year_month = batch
        .column(0)
        .as_any()
        .downcast_ref::<IntervalYearMonthArray>()
        .expect("year-month result should remain an interval");
    let negative_half_month = batch
        .column(1)
        .as_any()
        .downcast_ref::<IntervalYearMonthArray>()
        .expect("year-month result should remain an interval");
    let day_time = batch
        .column(3)
        .as_any()
        .downcast_ref::<IntervalDayTimeArray>()
        .expect("day-time result should remain an interval");
    let calendar_interval = batch
        .column(4)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::IntervalMonthDayNanoArray>()
        .expect("calendar interval result should remain an interval");
    assert_eq!(year_month.value(0), 1);
    assert_eq!(negative_half_month.value(0), -1);
    assert_eq!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<IntervalYearMonthArray>()
            .expect("decimal year-month result should remain an interval")
            .value(0),
        2
    );
    assert_eq!(
        datafusion::arrow::datatypes::IntervalDayTimeType::to_parts(day_time.value(0)),
        (0, 500)
    );
    assert_eq!(
        datafusion::arrow::datatypes::IntervalMonthDayNanoType::to_parts(
            calendar_interval.value(0)
        ),
        (1, 0, 0)
    );
    let calendar_day_fraction = batch
        .column(5)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::IntervalMonthDayNanoArray>()
        .expect("calendar interval result should remain an interval");
    assert_eq!(
        datafusion::arrow::datatypes::IntervalMonthDayNanoType::to_parts(
            calendar_day_fraction.value(0)
        ),
        (0, 0, 43_200_000_000_000)
    );
    assert!(batch.column(6).is_null(0));
}
