use datafusion::arrow::array::TimestampSecondArray;
use datafusion::arrow::array::{Array, TimestampMicrosecondArray};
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
