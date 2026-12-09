use datafusion::arrow::array::{Array, Date32Array};
use engine_sql::NativeSession;

#[tokio::test]
async fn try_to_date_uses_spark_two_digit_year_base_and_nulls_invalid_input() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT try_to_date('69-01-02', 'yy-MM-dd') AS year_69, try_to_date('68-01-02', 'yy-MM-dd') AS year_68, try_to_date('not a date', 'yy-MM-dd') AS invalid_value, try_to_date(CAST(NULL AS STRING), 'yy-MM-dd') AS null_value")
        .await
        .expect("try_to_date should plan")
        .collect()
        .await
        .expect("invalid and NULL values should yield NULL");

    let batch = &batches[0];
    let dates = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Date32Array>()
                .expect("try_to_date returns DATE")
        })
        .collect::<Vec<_>>();
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid epoch date");
    for (column, year) in [(0, 2069), (1, 2068)] {
        let expected = chrono::NaiveDate::from_ymd_opt(year, 1, 2).expect("valid test date");
        assert_eq!(dates[column].value(0), (expected - epoch).num_days() as i32);
    }
    assert!(dates[2].is_null(0));
    assert!(dates[3].is_null(0));
}
