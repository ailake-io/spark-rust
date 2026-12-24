use datafusion::arrow::array::{Array, Int32Array, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use engine_sql::NativeSession;
use std::sync::Arc;

fn assert_int_column(batch: &RecordBatch, index: usize, expected: &[Option<i32>]) {
    assert_eq!(batch.column(index).data_type(), &DataType::Int32);
    let values = batch
        .column(index)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("Spark calendar extraction should return INT");
    assert_eq!(values.len(), expected.len());
    for (row, value) in expected.iter().enumerate() {
        match value {
            Some(expected) => assert_eq!(values.value(row), *expected),
            None => assert!(values.is_null(row)),
        }
    }
}

#[tokio::test]
async fn calendar_extractors_match_spark_date_boundaries_and_nulls() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                year(d) AS year_value, \
                month(d) AS month_value, \
                day(d) AS day_value, \
                dayofmonth(d) AS dayofmonth_value, \
                dayofweek(d) AS dayofweek_value, \
                dayofyear(d) AS dayofyear_value, \
                quarter(d) AS quarter_value \
             FROM VALUES \
                (DATE '0001-01-01'), \
                (DATE '9999-12-31'), \
                (DATE '2024-02-29'), \
                (DATE '2000-12-31'), \
                (CAST(NULL AS DATE)) \
             AS t(d)",
        )
        .await
        .expect("calendar extraction query should plan")
        .collect()
        .await
        .expect("calendar extraction should execute");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 5);
    assert_int_column(
        batch,
        0,
        &[Some(1), Some(9999), Some(2024), Some(2000), None],
    );
    assert_int_column(batch, 1, &[Some(1), Some(12), Some(2), Some(12), None]);
    assert_int_column(batch, 2, &[Some(1), Some(31), Some(29), Some(31), None]);
    assert_int_column(batch, 3, &[Some(1), Some(31), Some(29), Some(31), None]);
    // Spark numbers weekdays Sunday=1 through Saturday=7.
    assert_int_column(batch, 4, &[Some(2), Some(6), Some(5), Some(1), None]);
    assert_int_column(batch, 5, &[Some(1), Some(365), Some(60), Some(366), None]);
    assert_int_column(batch, 6, &[Some(1), Some(4), Some(1), Some(4), None]);
}

#[tokio::test]
async fn calendar_extractors_use_session_timezone_for_ltz_values() {
    let timestamp_type = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let schema = Arc::new(Schema::new(vec![Field::new(
        "instant",
        timestamp_type,
        false,
    )]));
    // 2021-01-01 00:30:00 UTC is still 2020-12-31 in Los Angeles.
    let instants =
        TimestampMicrosecondArray::from(vec![Some(1_609_461_000_000_000)]).with_timezone("UTC");
    let batch = RecordBatch::try_new(schema, vec![Arc::new(instants)])
        .expect("timestamp input batch should be valid");

    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.session.timeZone", "America/Los_Angeles")
        .expect("set Spark session timezone");
    session
        .register_batch("calendar_timestamp_input", batch)
        .expect("register timestamp input");
    let batches = session
        .sql(
            "SELECT year(instant), month(instant), day(instant), \
                    dayofmonth(instant), dayofweek(instant), \
                    dayofyear(instant), quarter(instant) \
             FROM calendar_timestamp_input",
        )
        .await
        .expect("timezone calendar extraction should plan")
        .collect()
        .await
        .expect("timezone calendar extraction should execute");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];

    let batch = &batches[0];
    assert_int_column(batch, 0, &[Some(2020)]);
    assert_int_column(batch, 1, &[Some(12)]);
    assert_int_column(batch, 2, &[Some(31)]);
    assert_int_column(batch, 3, &[Some(31)]);
    assert_int_column(batch, 4, &[Some(5)]);
    assert_int_column(batch, 5, &[Some(366)]);
    assert_int_column(batch, 6, &[Some(4)]);
}

#[tokio::test]
async fn weekday_uses_monday_zero_and_dayname_returns_spark_abbreviations() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                weekday(DATE '2024-01-01') AS monday, \
                weekday(DATE '2024-01-07') AS sunday, \
                dayname(DATE '2024-01-01') AS monday_name, \
                dayname(DATE '2024-01-07') AS sunday_name, \
                weekday(CAST(NULL AS DATE)) AS null_weekday, \
                dayname(CAST(NULL AS DATE)) AS null_dayname",
        )
        .await
        .expect("weekday/dayname query should plan")
        .collect()
        .await
        .expect("weekday/dayname query should execute");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];
    let batch = &batches[0];
    assert_int_column(batch, 0, &[Some(0)]);
    assert_int_column(batch, 1, &[Some(6)]);
    let monday_name = batch
        .column(2)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .expect("dayname should return STRING");
    let sunday_name = batch
        .column(3)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .expect("dayname should return STRING");
    assert_eq!(monday_name.value(0), "Mon");
    assert_eq!(sunday_name.value(0), "Sun");
    assert_int_column(batch, 4, &[None]);
    assert!(batch.column(5).is_null(0));
}
