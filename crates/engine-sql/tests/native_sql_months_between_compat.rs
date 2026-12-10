use datafusion::arrow::array::{Array, Float64Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn months_between_matches_spark_rounding_sign_month_end_and_null_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                months_between('1997-02-28 10:30:00', '1996-10-30') AS rounded_default, \
                months_between('1997-02-28 10:30:00', '1996-10-30', false) AS unrounded, \
                months_between('1996-10-30', '1997-02-28 10:30:00') AS reversed, \
                months_between('2021-02-28 10:30:00', '2021-01-31 19:00:00') AS same_month_end, \
                months_between(CAST(NULL AS STRING), '1996-10-30') AS null_first, \
                months_between('1997-02-28', CAST(NULL AS STRING)) AS null_second",
        )
        .await
        .expect("months_between compatibility query should plan")
        .collect()
        .await
        .expect("months_between compatibility query should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 6);
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Float64);
    }
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("months_between returns DOUBLE")
        })
        .collect::<Vec<_>>();

    assert_eq!(values[0].value(0), 3.94959677);
    assert_eq!(values[1].value(0), 3.9495967741935485);
    assert_eq!(values[2].value(0), -3.94959677);
    assert_eq!(values[3].value(0), 1.0);
    assert!(values[4].is_null(0));
    assert!(values[5].is_null(0));
}
