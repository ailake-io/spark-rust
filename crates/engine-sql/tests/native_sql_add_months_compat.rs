use datafusion::arrow::array::{Array, Date32Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn add_months_clamps_month_end_and_returns_date() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                add_months(CAST('2016-08-31' AS DATE), CAST(1 AS INT)) AS september_end, \
                add_months(CAST('2020-01-31' AS DATE), CAST(1 AS INT)) AS leap_february_end, \
                add_months(CAST('2021-03-31' AS DATE), CAST(-1 AS INT)) AS february_end, \
                add_months(CAST(NULL AS DATE), CAST(2 AS INT)) AS null_date, \
                add_months(CAST('2022-01-31' AS DATE), 1) AS literal_month_count",
        )
        .await
        .expect("add_months should plan")
        .collect()
        .await
        .expect("add_months should execute");

    let batch = &batches[0];
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Date32);
    }
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Date32Array>()
                .expect("add_months should return DATE")
        })
        .collect::<Vec<_>>();

    let date = |year: i32, month: u32, day: u32| {
        chrono::NaiveDate::from_ymd_opt(year, month, day)
            .unwrap()
            .signed_duration_since(chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap())
            .num_days() as i32
    };
    assert_eq!(values[0].value(0), date(2016, 9, 30));
    assert_eq!(values[1].value(0), date(2020, 2, 29));
    assert_eq!(values[2].value(0), date(2021, 2, 28));
    assert!(values[3].is_null(0));
    assert_eq!(values[4].value(0), date(2022, 2, 28));
}
