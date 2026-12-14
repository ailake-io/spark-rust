use datafusion::arrow::array::{Array, Date32Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn try_add_and_subtract_support_date_days_and_intervals() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                try_add(DATE '2024-01-31', CAST(1 AS TINYINT)) AS added, \
                try_add(CAST(2 AS SMALLINT), DATE '2024-01-31') AS reversed_add, \
                try_subtract(DATE '2024-01-31', CAST(2 AS INT)) AS subtracted, \
                try_add(DATE '2024-01-31', CAST(NULL AS INT)) AS null_days, \
                try_add(date_from_unix_date(2147483647), 1) AS overflowed, \
                try_add(DATE '2024-01-31', spark_interval_year_month(1)) AS added_month, \
                try_add(spark_interval_year_month(1), DATE '2024-01-31') AS reversed_add_month, \
                try_subtract(DATE '2024-03-31', spark_interval_year_month(1)) AS subtracted_month, \
                try_add(DATE '2024-01-31', spark_interval_year_month(CAST(NULL AS INT))) AS null_month, \
                try_add(date_from_unix_date(2147483647), spark_interval_year_month(1)) AS month_overflow, \
                try_add(DATE '2024-01-31', INTERVAL '1' MONTH) AS calendar_added_month, \
                try_subtract(DATE '2024-01-31', INTERVAL '1' MONTH) AS calendar_subtracted_month, \
                try_add(DATE '2024-01-31', spark_interval_day_time(86400000)) AS added_day_time_day, \
                try_subtract(DATE '2024-01-31', spark_interval_day_time(86400000)) AS subtracted_day_time_day, \
                try_add(DATE '2024-01-31', spark_interval_day_time(1)) AS subday_interval",
        )
        .await
        .expect("date try_add/try_subtract SQL should plan")
        .collect()
        .await
        .expect("date try_add/try_subtract SQL should execute");

    let batch = &batches[0];
    for field in batch.schema().fields() {
        assert_eq!(field.data_type(), &DataType::Date32);
    }
    let columns = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Date32Array>()
                .expect("date arithmetic should return DATE")
        })
        .collect::<Vec<_>>();
    assert_eq!(columns[0].value(0), 19754); // 2024-02-01
    assert_eq!(columns[1].value(0), 19755); // 2024-02-02
    assert_eq!(columns[2].value(0), 19751); // 2024-01-29
    assert!(columns[3].is_null(0));
    assert!(columns[4].is_null(0), "date overflow should become NULL");
    assert_eq!(columns[5].value(0), 19782); // 2024-02-29
    assert_eq!(columns[6].value(0), 19782); // 2024-02-29
    assert_eq!(columns[7].value(0), 19782); // 2024-02-29
    assert!(columns[8].is_null(0));
    assert!(
        columns[9].is_null(0),
        "date plus month overflow should be NULL"
    );
    assert_eq!(columns[10].value(0), 19782); // 2024-02-29
    assert_eq!(columns[11].value(0), 19722); // 2023-12-31
    assert_eq!(columns[12].value(0), 19754); // 2024-02-01
    assert_eq!(columns[13].value(0), 19752); // 2024-01-30
    assert!(
        columns[14].is_null(0),
        "sub-day DATE interval should be NULL"
    );
}
