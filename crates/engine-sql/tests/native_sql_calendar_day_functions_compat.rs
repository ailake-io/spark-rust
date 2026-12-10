use datafusion::arrow::array::{Array, Date32Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

fn date(year: i32, month: u32, day: u32) -> i32 {
    chrono::NaiveDate::from_ymd_opt(year, month, day)
        .unwrap()
        .signed_duration_since(chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap())
        .num_days() as i32
}

#[tokio::test]
async fn last_day_handles_month_ends_leap_years_and_nulls() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                last_day(DATE '2023-01-01') AS january_end, \
                last_day(DATE '2024-02-01') AS leap_february_end, \
                last_day(DATE '2023-02-28') AS common_february_end, \
                last_day(DATE '2023-12-31') AS year_end, \
                last_day(CAST(NULL AS DATE)) AS null_date",
        )
        .await
        .expect("last_day should plan")
        .collect()
        .await
        .expect("last_day should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 5);
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            assert_eq!(column.data_type(), &DataType::Date32);
            column
                .as_any()
                .downcast_ref::<Date32Array>()
                .expect("last_day should return DATE")
        })
        .collect::<Vec<_>>();
    let expected = [
        Some(date(2023, 1, 31)),
        Some(date(2024, 2, 29)),
        Some(date(2023, 2, 28)),
        Some(date(2023, 12, 31)),
        None,
    ];
    for (column, expected) in values.into_iter().zip(expected) {
        assert_eq!((!column.is_null(0)).then(|| column.value(0)), expected);
    }
}

#[tokio::test]
async fn next_day_uses_the_strictly_following_case_insensitive_weekday() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                next_day(DATE '2023-12-31', 'sun') AS next_sunday, \
                next_day(DATE '2023-12-31', 'mOnDaY') AS next_monday, \
                next_day(DATE '2024-02-28', 'THU') AS leap_day, \
                next_day(DATE '2024-02-29', 'fri') AS after_leap_day, \
                next_day(CAST(NULL AS DATE), 'MON') AS null_date, \
                next_day(DATE '2024-01-01', CAST(NULL AS STRING)) AS null_weekday",
        )
        .await
        .expect("next_day should plan")
        .collect()
        .await
        .expect("next_day should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 6);
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            assert_eq!(column.data_type(), &DataType::Date32);
            column
                .as_any()
                .downcast_ref::<Date32Array>()
                .expect("next_day should return DATE")
        })
        .collect::<Vec<_>>();
    let expected = [
        Some(date(2024, 1, 7)),
        Some(date(2024, 1, 1)),
        Some(date(2024, 2, 29)),
        Some(date(2024, 3, 1)),
        None,
        None,
    ];
    for (column, expected) in values.into_iter().zip(expected) {
        assert_eq!((!column.is_null(0)).then(|| column.value(0)), expected);
    }
}

#[tokio::test]
async fn trunc_date_handles_month_year_boundaries_and_nulls() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                trunc(DATE '2024-02-29', 'MONTH') AS leap_month, \
                trunc(DATE '2023-12-31', 'YEAR') AS year_start, \
                trunc(DATE '1969-12-31', 'yyyy') AS pre_epoch_year, \
                trunc(DATE '2024-02-29', 'mm') AS month_alias, \
                trunc(CAST(NULL AS DATE), 'MONTH') AS null_date, \
                trunc(DATE '2024-02-29', CAST(NULL AS STRING)) AS null_format",
        )
        .await
        .expect("trunc(date, fmt) should plan")
        .collect()
        .await
        .expect("trunc(date, fmt) should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 6);
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            assert_eq!(column.data_type(), &DataType::Date32);
            column
                .as_any()
                .downcast_ref::<Date32Array>()
                .expect("trunc(date, fmt) should return DATE")
        })
        .collect::<Vec<_>>();
    let expected = [
        Some(date(2024, 2, 1)),
        Some(date(2023, 1, 1)),
        Some(date(1969, 1, 1)),
        Some(date(2024, 2, 1)),
        None,
        None,
    ];
    for (column, expected) in values.into_iter().zip(expected) {
        assert_eq!((!column.is_null(0)).then(|| column.value(0)), expected);
    }
}
