use datafusion::arrow::array::{Array, Date32Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn date_add_and_date_sub_accept_string_dates() {
    let batches = NativeSession::new()
        .sql(
            "SELECT date_add('2016-07-30', 1) AS added, \
                    dateadd('2016-07-30', 1) AS added_alias, \
                    date_sub('2016-07-30', 1) AS subtracted, \
                    last_day('2009-01-12') AS month_end",
        )
        .await
        .expect("Spark DATE arithmetic should accept STRING inputs")
        .collect()
        .await
        .expect("date_add/date_sub string coercions should execute");

    let batch = &batches[0];
    for field in batch.schema().fields() {
        assert_eq!(field.data_type(), &DataType::Date32);
    }
    let dates = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Date32Array>()
                .expect("date arithmetic should return DATE")
        })
        .collect::<Vec<_>>();
    assert_eq!(dates[0].value(0), 17013);
    assert_eq!(dates[1].value(0), 17013);
    assert_eq!(dates[2].value(0), 17011);
    assert_eq!(dates[3].value(0), 14275);
}
