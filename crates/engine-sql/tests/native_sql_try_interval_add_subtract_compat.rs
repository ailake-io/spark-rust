use datafusion::arrow::array::{Array, IntervalMonthDayNanoArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn try_add_and_subtract_support_spark_intervals_and_null_on_overflow() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                try_add(INTERVAL '1' MONTH, INTERVAL '2' MONTH) AS added, \
                try_subtract(INTERVAL '3' DAY, INTERVAL '1' DAY) AS subtracted, \
                try_add(spark_interval_year_month(1), \
                        spark_interval_year_month(2)) AS typed_year_month, \
                try_subtract(spark_interval_day_time(2000), \
                             spark_interval_day_time(1000)) AS typed_day_time, \
                try_add(spark_interval_year_month(2147483647), \
                        spark_interval_year_month(1)) AS overflowed",
        )
        .await
        .expect("interval try_add/try_subtract SQL should plan")
        .collect()
        .await
        .expect("interval try_add/try_subtract SQL should execute");

    let batch = &batches[0];
    assert_eq!(
        batch.schema().field(0).data_type(),
        &DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::YearMonth)
    );
    assert_eq!(
        batch.schema().field(1).data_type(),
        &DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano)
    );
    assert_eq!(
        batch.schema().field(2).data_type(),
        &DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::YearMonth)
    );
    assert_eq!(
        batch.schema().field(3).data_type(),
        &DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::DayTime)
    );
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::IntervalYearMonthArray>()
            .expect("generic month addition should be year-month")
            .value(0),
        3
    );
    assert_eq!(
        datafusion::arrow::datatypes::IntervalMonthDayNanoType::to_parts(
            batch
                .column(1)
                .as_any()
                .downcast_ref::<IntervalMonthDayNanoArray>()
                .expect("generic day subtraction should preserve generic interval")
                .value(0)
        ),
        (0, 2, 0)
    );
    assert_eq!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::IntervalYearMonthArray>()
            .expect("typed year-month arithmetic should preserve its type")
            .value(0),
        3
    );
    assert_eq!(
        datafusion::arrow::datatypes::IntervalDayTimeType::to_parts(
            batch
                .column(3)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::IntervalDayTimeArray>()
                .expect("typed day-time arithmetic should preserve its type")
                .value(0)
        ),
        (0, 1_000)
    );
    assert!(batch.column(4).is_null(0));
}

#[tokio::test]
async fn try_multiply_supports_spark_intervals_with_numeric_operands() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                try_multiply(INTERVAL '2' YEAR, 3) AS interval_first, \
                try_multiply(3, INTERVAL '2' YEAR) AS interval_second, \
                try_multiply(INTERVAL '1' DAY, CAST(0.5 AS DOUBLE)) AS fractional_day, \
                try_multiply(spark_interval_year_month(2147483647), 2) AS overflowed",
        )
        .await
        .expect("interval try_multiply SQL should plan")
        .collect()
        .await
        .expect("interval try_multiply SQL should execute");

    let batch = &batches[0];
    let interval_first = batch
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::IntervalYearMonthArray>()
        .expect("generic year multiplication should be year-month");
    let interval_second = batch
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::IntervalYearMonthArray>()
        .expect("generic year multiplication should be year-month");
    let fractional_day = batch
        .column(2)
        .as_any()
        .downcast_ref::<IntervalMonthDayNanoArray>()
        .expect("generic day multiplication should preserve generic interval");
    assert_eq!(interval_first.value(0), 72);
    assert_eq!(interval_second.value(0), 72);
    assert_eq!(
        datafusion::arrow::datatypes::IntervalMonthDayNanoType::to_parts(fractional_day.value(0)),
        (0, 0, 43_200_000_000_000)
    );
    assert!(batch.column(3).is_null(0));
}
