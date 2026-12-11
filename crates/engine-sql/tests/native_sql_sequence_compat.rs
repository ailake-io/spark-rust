use datafusion::arrow::array::{
    Array, Date32Array, Int32Array, Int64Array, ListArray, TimestampNanosecondArray,
};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn integer_sequence_uses_inclusive_bounds_and_spark_default_direction() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                sequence(CAST(1 AS INT), CAST(5 AS INT)) AS ascending, \
                sequence(CAST(5 AS INT), CAST(1 AS INT)) AS descending, \
                sequence(CAST(4 AS INT), CAST(-4 AS INT), CAST(-2 AS INT)) AS negative_step, \
                sequence(CAST(1 AS INT), CAST(6 AS INT), CAST(2 AS INT)) AS non_aligned, \
                sequence(CAST(7 AS INT), CAST(7 AS INT), CAST(0 AS INT)) AS zero_singleton",
        )
        .await
        .expect("sequence should plan")
        .collect()
        .await
        .expect("sequence should execute");

    let batch = &batches[0];
    assert!(batch.columns().iter().all(|column| column.data_type()
        == &DataType::List(std::sync::Arc::new(
            datafusion::arrow::datatypes::Field::new_list_field(DataType::Int32, false)
        ))));

    let arrays = batch
        .columns()
        .iter()
        .map(|column| column.as_any().downcast_ref::<ListArray>().unwrap())
        .collect::<Vec<_>>();
    let expected: [&[i32]; 5] = [
        &[1, 2, 3, 4, 5],
        &[5, 4, 3, 2, 1],
        &[4, 2, 0, -2, -4],
        &[1, 3, 5],
        &[7],
    ];
    for (array, expected) in arrays.iter().zip(expected) {
        let values = array
            .values()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(array.value_length(0) as usize, expected.len());
        assert_eq!(&values.values()[..], expected);
    }
}

#[tokio::test]
async fn sequence_propagates_nulls_and_promotes_integer_types() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                sequence(CAST(NULL AS INT), CAST(3 AS INT)) AS null_start, \
                sequence(CAST(1 AS INT), CAST(NULL AS INT)) AS null_stop, \
                sequence(CAST(1 AS INT), CAST(3 AS INT), CAST(NULL AS INT)) AS null_step, \
                sequence(CAST(1 AS TINYINT), CAST(4 AS INT)) AS promoted, \
                sequence(CAST(-9223372036854775808 AS BIGINT), CAST(9223372036854775807 AS BIGINT), CAST(9223372036854775807 AS BIGINT)) AS wide_bounds",
        )
        .await
        .expect("sequence should plan")
        .collect()
        .await
        .expect("sequence should execute");

    let batch = &batches[0];
    let arrays = batch
        .columns()
        .iter()
        .map(|column| column.as_any().downcast_ref::<ListArray>().unwrap())
        .collect::<Vec<_>>();
    assert!(arrays[0].is_null(0));
    assert!(arrays[1].is_null(0));
    assert!(arrays[2].is_null(0));
    assert_eq!(
        arrays[3].data_type(),
        &DataType::List(std::sync::Arc::new(
            datafusion::arrow::datatypes::Field::new_list_field(DataType::Int32, false),
        ))
    );
    let promoted = arrays[3]
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(promoted.values(), &[1, 2, 3, 4]);
    let wide = arrays[4]
        .values()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(wide.values(), &[i64::MIN, -1, i64::MAX - 1]);
}

#[tokio::test]
async fn date_sequence_applies_month_steps_from_the_original_date() {
    let batches = NativeSession::new()
        .sql(
            "SELECT sequence(DATE '2024-01-31', DATE '2024-03-31', INTERVAL 1 MONTH) AS month_steps, \
                sequence(DATE '2024-03-03', DATE '2024-03-01') AS descending_days",
        )
        .await
        .expect("date sequence should plan")
        .collect()
        .await
        .expect("date sequence should execute");

    let batch = &batches[0];
    let month_steps = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let dates = month_steps
        .values()
        .as_any()
        .downcast_ref::<Date32Array>()
        .unwrap();
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
    let expected = [(2024, 1, 31), (2024, 2, 29), (2024, 3, 31)].map(|(y, m, d)| {
        chrono::NaiveDate::from_ymd_opt(y, m, d)
            .unwrap()
            .signed_duration_since(epoch)
            .num_days() as i32
    });
    assert_eq!(dates.values(), &expected);

    let descending = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let days = descending
        .values()
        .as_any()
        .downcast_ref::<Date32Array>()
        .unwrap();
    let expected_days = [(2024, 3, 3), (2024, 3, 2), (2024, 3, 1)].map(|(y, m, d)| {
        chrono::NaiveDate::from_ymd_opt(y, m, d)
            .unwrap()
            .signed_duration_since(epoch)
            .num_days() as i32
    });
    assert_eq!(days.values(), &expected_days);
}

#[tokio::test]
async fn timestamp_sequence_applies_day_time_intervals() {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.timestampNanosTypes.enabled", "true")
        .unwrap();
    let batches = session
        .sql("SELECT sequence(TIMESTAMP(9) '2024-01-01 12:30:00', TIMESTAMP(9) '2024-01-03 12:30:00', INTERVAL 1 DAY) AS days")
        .await
        .expect("timestamp sequence should plan")
        .collect()
        .await
        .expect("timestamp sequence should execute");

    let array = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let timestamps = array
        .values()
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .unwrap();
    assert_eq!(timestamps.len(), 3);
    assert_eq!(
        timestamps.value(1) - timestamps.value(0),
        86_400_000_000_000
    );
    assert_eq!(
        timestamps.value(2) - timestamps.value(1),
        86_400_000_000_000
    );
}

#[tokio::test]
async fn sequence_rejects_zero_steps_and_steps_that_point_away_from_stop() {
    for sql in [
        "SELECT sequence(CAST(1 AS INT), CAST(3 AS INT), CAST(0 AS INT))",
        "SELECT sequence(CAST(1 AS INT), CAST(3 AS INT), CAST(-1 AS INT))",
        "SELECT sequence(CAST(3 AS INT), CAST(1 AS INT), CAST(1 AS INT))",
    ] {
        let error = NativeSession::new()
            .sql(sql)
            .await
            .expect("sequence query should plan")
            .collect()
            .await
            .expect_err("invalid sequence boundaries should error");
        assert!(error.to_string().contains("Illegal sequence boundaries"));
    }
}
