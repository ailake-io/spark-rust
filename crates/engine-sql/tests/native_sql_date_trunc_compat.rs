use datafusion::arrow::array::{Array, StringArray, TimestampMicrosecondArray};
use datafusion::arrow::array::{
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use engine_sql::{NativeSession, SparkSessionOptions};
use std::sync::Arc;

fn timestamp_input() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "instant",
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        true,
    )]));
    let instants = TimestampMicrosecondArray::from(vec![Some(1_425_547_925_123_456), None])
        .with_timezone("UTC");
    RecordBatch::try_new(schema, vec![Arc::new(instants)])
        .expect("timestamp input batch should be valid")
}

fn dynamic_unit_input() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("unit", DataType::Utf8, true),
        Field::new(
            "instant",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
    ]));
    let units = StringArray::from(vec![Some("YEAR"), Some("MONTH"), Some("FORTNIGHT"), None]);
    let instants =
        TimestampMicrosecondArray::from(vec![1_425_547_925_123_456; 4]).with_timezone("UTC");
    RecordBatch::try_new(schema, vec![Arc::new(units), Arc::new(instants)])
        .expect("dynamic date_trunc input batch should be valid")
}

fn sao_paulo_dst_gap_input() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "instant",
        DataType::Timestamp(TimeUnit::Second, Some("UTC".into())),
        false,
    )]));
    let instants = TimestampSecondArray::from(vec![1_541_343_600]).with_timezone("UTC");
    RecordBatch::try_new(schema, vec![Arc::new(instants)])
        .expect("DST-gap timestamp input batch should be valid")
}

fn ntz_precision_input() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new(
            "seconds",
            DataType::Timestamp(TimeUnit::Second, None),
            false,
        ),
        Field::new(
            "millis",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        Field::new(
            "nanos",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(TimestampSecondArray::from(vec![-1, 86_401])),
            Arc::new(TimestampMillisecondArray::from(vec![-1, 1_234])),
            Arc::new(TimestampNanosecondArray::from(vec![-1, 1_234_567_890])),
        ],
    )
    .expect("NTZ precision input batch should be valid")
}

fn los_angeles_dst_overlap_input() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "instant",
        DataType::Timestamp(TimeUnit::Second, Some("UTC".into())),
        false,
    )]));
    let instants = TimestampSecondArray::from(vec![1_636_277_400]).with_timezone("UTC");
    RecordBatch::try_new(schema, vec![Arc::new(instants)])
        .expect("DST-overlap timestamp input batch should be valid")
}

const UNITS: &[&str] = &[
    "YEAR",
    "YYYY",
    "YY",
    "QUARTER",
    "MONTH",
    "MM",
    "MON",
    "WEEK",
    "DAY",
    "DD",
    "HOUR",
    "MINUTE",
    "SECOND",
    "MILLISECOND",
    "MICROSECOND",
];

const EXPECTED_MICROS: &[i64] = &[
    1_420_038_000_000_000,
    1_420_038_000_000_000,
    1_420_038_000_000_000,
    1_420_038_000_000_000,
    1_425_135_600_000_000,
    1_425_135_600_000_000,
    1_425_135_600_000_000,
    1_425_222_000_000_000,
    1_425_481_200_000_000,
    1_425_481_200_000_000,
    1_425_546_000_000_000,
    1_425_547_920_000_000,
    1_425_547_925_000_000,
    1_425_547_925_123_000,
    1_425_547_925_123_456,
];

#[tokio::test]
async fn date_trunc_supports_spark_units_aliases_and_microsecond_precision() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("Asia/Tokyo".into()),
        ..SparkSessionOptions::default()
    });
    session
        .register_batch("date_trunc_input", timestamp_input())
        .expect("register timestamp input");
    let expressions = UNITS
        .iter()
        .enumerate()
        .map(|(index, unit)| format!("date_trunc('{unit}', instant) AS trunc_{index}"))
        .collect::<Vec<_>>()
        .join(", ");
    let batches = session
        .sql(&format!(
            "SELECT {expressions} FROM date_trunc_input ORDER BY instant NULLS LAST"
        ))
        .await
        .expect("Spark date_trunc unit query should plan")
        .collect()
        .await
        .expect("Spark date_trunc unit query should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), UNITS.len());
    let expected_type = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    for (index, expected) in EXPECTED_MICROS.iter().enumerate() {
        assert_eq!(batch.column(index).data_type(), &expected_type);
        let values = batch
            .column(index)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("date_trunc should preserve the input timestamp precision and timezone");
        assert_eq!(values.value(0), *expected, "unit {}", UNITS[index]);
        assert!(
            values.is_null(1),
            "unit {} should propagate NULL",
            UNITS[index]
        );
    }
}

#[tokio::test]
async fn date_trunc_advances_to_first_valid_local_time_for_dst_gap() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("America/Sao_Paulo".into()),
        ..SparkSessionOptions::default()
    });
    session
        .register_batch("date_trunc_dst_gap_input", sao_paulo_dst_gap_input())
        .expect("register timestamp input");
    let batches = session
        .sql("SELECT date_trunc('DAY', instant) AS truncated FROM date_trunc_dst_gap_input")
        .await
        .expect("date_trunc DST-gap query should plan")
        .collect()
        .await
        .expect("Spark date_trunc should resolve the nonexistent midnight");

    let values = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<TimestampSecondArray>()
        .expect("date_trunc should preserve second precision");
    assert_eq!(
        batches[0].column(0).data_type(),
        &DataType::Timestamp(TimeUnit::Second, Some("UTC".into()))
    );
    assert_eq!(values.value(0), 1_541_300_400); // 2018-11-04 01:00 America/Sao_Paulo = 03:00Z
}

#[tokio::test]
async fn date_trunc_keeps_ntz_wall_clock_and_floors_negative_epochs_at_each_precision() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("Asia/Tokyo".into()),
        ..SparkSessionOptions::default()
    });
    session
        .register_batch("date_trunc_ntz_input", ntz_precision_input())
        .expect("register NTZ timestamp input");
    let batches = session
        .sql("SELECT date_trunc('DAY', seconds) AS sec_day, date_trunc('SECOND', millis) AS ms_second, date_trunc('SECOND', nanos) AS ns_second, date_trunc('MILLISECOND', nanos) AS ns_milli FROM date_trunc_ntz_input ORDER BY seconds")
        .await
        .expect("NTZ date_trunc query should plan")
        .collect()
        .await
        .expect("NTZ date_trunc should use wall-clock values independent of session timezone");

    let batch = &batches[0];
    assert_eq!(
        batch.column(0).data_type(),
        &DataType::Timestamp(TimeUnit::Second, None)
    );
    assert_eq!(
        batch.column(1).data_type(),
        &DataType::Timestamp(TimeUnit::Millisecond, None)
    );
    assert_eq!(
        batch.column(2).data_type(),
        &DataType::Timestamp(TimeUnit::Nanosecond, None)
    );
    assert_eq!(
        batch.column(3).data_type(),
        &DataType::Timestamp(TimeUnit::Nanosecond, None)
    );
    let seconds = batch
        .column(0)
        .as_any()
        .downcast_ref::<TimestampSecondArray>()
        .unwrap();
    let millis = batch
        .column(1)
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
        .unwrap();
    let nanos = batch
        .column(2)
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .unwrap();
    let nanos_millis = batch
        .column(3)
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .unwrap();
    assert_eq!([seconds.value(0), seconds.value(1)], [-86_400, 86_400]);
    assert_eq!([millis.value(0), millis.value(1)], [-1_000, 1_000]);
    assert_eq!(
        [nanos.value(0), nanos.value(1)],
        [-1_000_000_000, 1_000_000_000]
    );
    assert_eq!(
        [nanos_millis.value(0), nanos_millis.value(1)],
        [-1_000_000, 1_234_000_000]
    );
}

#[tokio::test]
async fn date_trunc_uses_spark_earlier_offset_for_dst_overlap() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("America/Los_Angeles".into()),
        ..SparkSessionOptions::default()
    });
    session
        .register_batch(
            "date_trunc_dst_overlap_input",
            los_angeles_dst_overlap_input(),
        )
        .expect("register timestamp input");
    let batches = session
        .sql("SELECT date_trunc('HOUR', instant) AS truncated FROM date_trunc_dst_overlap_input")
        .await
        .expect("date_trunc DST-overlap query should plan")
        .collect()
        .await
        .expect("date_trunc should resolve the ambiguous local hour like Spark");
    let values = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<TimestampSecondArray>()
        .unwrap();
    assert_eq!(values.value(0), 1_636_272_000); // 01:00 PDT, Spark's earlier overlap offset.
}

#[tokio::test]
async fn date_trunc_propagates_null_unit() {
    let session = NativeSession::new();
    session
        .register_batch("date_trunc_null_unit_input", timestamp_input())
        .expect("register timestamp input");
    let batches = session
        .sql("SELECT date_trunc(CAST(NULL AS STRING), instant) AS truncated FROM date_trunc_null_unit_input")
        .await
        .expect("NULL date_trunc unit should plan")
        .collect()
        .await
        .expect("NULL date_trunc unit should propagate");

    let values = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("date_trunc should preserve the timestamp type");
    assert!(values.is_null(0));
    assert!(values.is_null(1));
}

#[tokio::test]
async fn date_trunc_returns_null_for_unsupported_unit() {
    let session = NativeSession::new();
    session
        .register_batch("date_trunc_invalid_unit_input", timestamp_input())
        .expect("register timestamp input");
    let batches = session
        .sql("SELECT date_trunc('FORTNIGHT', instant) AS truncated FROM date_trunc_invalid_unit_input")
        .await
        .expect("unsupported date_trunc unit should plan like Spark");
    let batches = batches
        .collect()
        .await
        .expect("unsupported date_trunc unit should return NULL");

    let batch = &batches[0];
    assert_eq!(
        batch.column(0).data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    );
    let values = batch
        .column(0)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("date_trunc should preserve the timestamp type");
    assert!(values.is_null(0));
    assert!(values.is_null(1));
}

#[tokio::test]
async fn date_trunc_evaluates_unit_expression_per_row() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("Asia/Tokyo".into()),
        ..SparkSessionOptions::default()
    });
    session
        .register_batch("date_trunc_dynamic_input", dynamic_unit_input())
        .expect("register dynamic unit input");
    let batches = session
        .sql("SELECT date_trunc(unit, instant) AS truncated FROM date_trunc_dynamic_input")
        .await
        .expect("dynamic date_trunc unit should plan")
        .collect()
        .await
        .expect("dynamic date_trunc unit should execute row by row");

    let batch = &batches[0];
    assert_eq!(
        batch.column(0).data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    );
    let values = batch
        .column(0)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("date_trunc should preserve timestamp precision and timezone");
    assert_eq!(values.value(0), 1_420_038_000_000_000); // YEAR
    assert_eq!(values.value(1), 1_425_135_600_000_000); // MONTH
    assert!(values.is_null(2), "unsupported dynamic units return NULL");
    assert!(values.is_null(3), "a NULL dynamic unit returns NULL");
}
