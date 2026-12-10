use datafusion::arrow::array::BooleanArray;
use datafusion::arrow::array::{Array, Float64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use engine_sql::NativeSession;
use std::sync::Arc;

#[tokio::test]
async fn months_between_matches_spark_rounding_sign_month_end_and_null_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                months_between('1997-02-28 10:30:00', '1996-10-30') AS rounded_default, \
                months_between('1997-02-28 10:30:00', '1996-10-30', false) AS unrounded, \
                months_between('1996-10-30', '1997-02-28 10:30:00') AS reversed, \
                months_between('2021-02-28 10:30:00', '2021-01-31 19:00:00') AS same_month_end, \
                months_between('2024-01-02 00:00:00.5', '2024-01-01 00:00:00', false) AS subsecond_ignored, \
                months_between('2024-01-01 00:00:00', '2024-01-02 00:00:00.5', false) AS reversed_subsecond_ignored, \
                months_between(CAST(NULL AS STRING), '1996-10-30') AS null_first, \
                months_between('1997-02-28', CAST(NULL AS STRING)) AS null_second, \
                months_between('1997-02-28', '1996-10-30', CAST(NULL AS BOOLEAN)) AS null_round_off",
        )
        .await
        .expect("months_between compatibility query should plan")
        .collect()
        .await
        .expect("months_between compatibility query should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 9);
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
    assert_eq!(values[4].value(0), 1.0 / 31.0);
    assert_eq!(values[5].value(0), -1.0 / 31.0);
    assert!(values[6].is_null(0));
    assert!(values[7].is_null(0));
    assert!(values[8].is_null(0));
}

#[tokio::test]
async fn months_between_rejects_column_round_off_during_analysis() {
    let session = NativeSession::new();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "round_off",
        DataType::Boolean,
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(BooleanArray::from(vec![true, false]))],
    )
    .expect("roundOff input batch should be valid");
    session
        .register_batch("months_between_round_off_input", batch)
        .expect("register roundOff input");

    let result = session
        .sql("SELECT months_between('1997-02-28', '1996-10-30', round_off) FROM months_between_round_off_input")
        .await;
    let error = match result {
        Ok(_) => panic!("a per-row roundOff column must be rejected during analysis"),
        Err(error) => error,
    };
    assert!(
        error
            .to_string()
            .contains("roundOff must be a foldable boolean"),
        "unexpected analysis error: {error}"
    );
}

#[tokio::test]
async fn months_between_accepts_foldable_round_off_and_null_boolean_literals() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                months_between('1997-02-28', '1996-10-30', NOT false) AS not_false, \
                months_between('1997-02-28', '1996-10-30', true OR false) AS true_or_false, \
                months_between('1997-02-28', '1996-10-30', CAST(NULL AS BOOLEAN)) AS null_round_off",
        )
        .await
        .expect("constant roundOff expressions should plan")
        .collect()
        .await
        .expect("constant roundOff expressions should execute");

    let batch = &batches[0];
    let not_false = batch
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("months_between returns DOUBLE");
    let true_or_false = batch
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("months_between returns DOUBLE");
    let null_round_off = batch
        .column(2)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("months_between returns DOUBLE");
    assert_eq!(not_false.value(0), 3.93548387);
    assert_eq!(true_or_false.value(0), 3.93548387);
    assert!(null_round_off.is_null(0));
}
