use datafusion::arrow::array::{Array, Date32Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn date_from_unix_date_returns_date32_for_epoch_positive_negative_and_leap_days() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                date_from_unix_date(CAST(0 AS INT)) AS epoch, \
                date_from_unix_date(CAST(1 AS INT)) AS next_day, \
                date_from_unix_date(CAST(-1 AS INT)) AS previous_day, \
                date_from_unix_date(CAST(789 AS INT)) AS leap_day, \
                date_from_unix_date(CAST(1 AS BIGINT)) AS bigint_input, \
                date_from_unix_date(CAST(NULL AS INT)) AS missing",
        )
        .await
        .expect("date_from_unix_date should plan for integral inputs")
        .collect()
        .await
        .expect("date_from_unix_date should convert day offsets");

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
                .expect("Spark date output should use Arrow Date32")
        })
        .collect::<Vec<_>>();

    assert_eq!(values[0].value(0), 0, "1970-01-01 is the Unix epoch");
    assert_eq!(values[1].value(0), 1, "positive day offsets move forward");
    assert_eq!(values[2].value(0), -1, "negative day offsets move backward");
    assert_eq!(values[3].value(0), 789, "day 789 is leap day 1972-02-29");
    assert_eq!(
        values[4].value(0),
        1,
        "BIGINT input is accepted as integral"
    );
    assert!(values[5].is_null(0), "NULL input should produce NULL DATE");
}

#[tokio::test]
async fn date_from_unix_date_preserves_int32_date_boundaries() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                date_from_unix_date(CAST(-2147483648 AS INT)) AS min_day, \
                date_from_unix_date(CAST(2147483647 AS INT)) AS max_day",
        )
        .await
        .expect("full INT day range should plan")
        .collect()
        .await
        .expect("all valid INT day offsets fit Arrow Date32");

    let batch = &batches[0];
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Date32);
    }
    let min = batch
        .column(0)
        .as_any()
        .downcast_ref::<Date32Array>()
        .expect("minimum date should be DATE");
    let max = batch
        .column(1)
        .as_any()
        .downcast_ref::<Date32Array>()
        .expect("maximum date should be DATE");
    assert_eq!(min.value(0), i32::MIN);
    assert_eq!(max.value(0), i32::MAX);
}
