use datafusion::arrow::array::{
    Array, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};
use engine_sql::{NativeSession, SparkSessionOptions};
use std::sync::Arc;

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

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn attribute(name: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
            proto::expression::UnresolvedAttribute {
                unparsed_identifier: name.to_owned(),
                ..Default::default()
            },
        )),
    }
}

fn string_literal(value: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: None,
                literal_type: Some(proto::expression::literal::LiteralType::String(
                    value.to_owned(),
                )),
            },
        )),
    }
}

fn null_string_literal() -> proto::Expression {
    let string_type = proto::DataType {
        kind: Some(proto::data_type::Kind::String(proto::data_type::String {
            type_variation_reference: 0,
            collation: String::new(),
        })),
    };
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: Some(string_type.clone()),
                literal_type: Some(proto::expression::literal::LiteralType::Null(string_type)),
            },
        )),
    }
}

fn date_trunc(unit: &str, input: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "date_trunc".to_owned(),
                arguments: vec![string_literal(unit), attribute(input)],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

fn date_trunc_null_unit(input: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "date_trunc".to_owned(),
                arguments: vec![null_string_literal(), attribute(input)],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

fn alias(expression: proto::Expression, name: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Alias(Box::new(
            proto::expression::Alias {
                expr: Some(Box::new(expression)),
                name: vec![name.to_owned()],
                metadata: None,
            },
        ))),
    }
}

#[tokio::test]
async fn connect_date_trunc_supports_spark_units_aliases_and_microsecond_precision() {
    let session =
        ConnectSession::from_native_session(NativeSession::with_options(SparkSessionOptions {
            time_zone: Some("Asia/Tokyo".into()),
            ..SparkSessionOptions::default()
        }));
    session
        .register_batch("date_trunc_connect_input", timestamp_input())
        .expect("register timestamp input");
    let input = sql_relation("SELECT * FROM date_trunc_connect_input ORDER BY instant NULLS LAST");
    let expressions = UNITS
        .iter()
        .enumerate()
        .map(|(index, unit)| alias(date_trunc(unit, "instant"), &format!("trunc_{index}")))
        .collect();
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions,
                },
            ))),
        })),
    };
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve Spark date_trunc units natively");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), UNITS.len());
    let expected_type = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    for (index, expected) in EXPECTED_MICROS.iter().enumerate() {
        assert_eq!(batch.column(index).data_type(), &expected_type);
        let values = batch
            .column(index)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("date_trunc should preserve input timestamp precision and timezone");
        assert_eq!(values.value(0), *expected, "unit {}", UNITS[index]);
        assert!(
            values.is_null(1),
            "unit {} should propagate NULL",
            UNITS[index]
        );
    }
}

#[tokio::test]
async fn connect_date_trunc_advances_to_first_valid_local_time_for_dst_gap() {
    let session =
        ConnectSession::from_native_session(NativeSession::with_options(SparkSessionOptions {
            time_zone: Some("America/Sao_Paulo".into()),
            ..SparkSessionOptions::default()
        }));
    session
        .register_batch(
            "date_trunc_connect_dst_gap_input",
            sao_paulo_dst_gap_input(),
        )
        .expect("register timestamp input");
    let input = sql_relation("SELECT * FROM date_trunc_connect_dst_gap_input");
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![alias(date_trunc("DAY", "instant"), "truncated")],
                },
            ))),
        })),
    };
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve the nonexistent midnight like Spark");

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
async fn connect_date_trunc_keeps_ntz_wall_clock_and_floors_negative_epochs() {
    let session =
        ConnectSession::from_native_session(NativeSession::with_options(SparkSessionOptions {
            time_zone: Some("Asia/Tokyo".into()),
            ..SparkSessionOptions::default()
        }));
    session
        .register_batch("date_trunc_connect_ntz_input", ntz_precision_input())
        .expect("register NTZ timestamp input");
    let input = sql_relation("SELECT * FROM date_trunc_connect_ntz_input ORDER BY seconds");
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![
                        alias(date_trunc("DAY", "seconds"), "sec_day"),
                        alias(date_trunc("SECOND", "millis"), "ms_second"),
                        alias(date_trunc("SECOND", "nanos"), "ns_second"),
                        alias(date_trunc("MILLISECOND", "nanos"), "ns_milli"),
                    ],
                },
            ))),
        })),
    };
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect date_trunc should keep NTZ wall-clock values");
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
async fn connect_date_trunc_uses_spark_earlier_offset_for_dst_overlap() {
    let session =
        ConnectSession::from_native_session(NativeSession::with_options(SparkSessionOptions {
            time_zone: Some("America/Los_Angeles".into()),
            ..SparkSessionOptions::default()
        }));
    session
        .register_batch(
            "date_trunc_connect_dst_overlap_input",
            los_angeles_dst_overlap_input(),
        )
        .expect("register timestamp input");
    let input = sql_relation("SELECT * FROM date_trunc_connect_dst_overlap_input");
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![alias(date_trunc("HOUR", "instant"), "truncated")],
                },
            ))),
        })),
    };
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve the ambiguous hour like Spark");
    let values = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<TimestampSecondArray>()
        .unwrap();
    assert_eq!(values.value(0), 1_636_272_000); // 01:00 PDT, Spark's earlier overlap offset.
}

#[tokio::test]
async fn connect_date_trunc_propagates_null_unit() {
    let session = ConnectSession::from_native_session(NativeSession::new());
    session
        .register_batch("date_trunc_connect_null_unit_input", timestamp_input())
        .expect("register timestamp input");
    let input = sql_relation("SELECT * FROM date_trunc_connect_null_unit_input");
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![alias(date_trunc_null_unit("instant"), "truncated")],
                },
            ))),
        })),
    };
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect should propagate NULL date_trunc unit");

    let values = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("date_trunc should preserve timestamp precision");
    assert!(values.is_null(0));
    assert!(values.is_null(1));
}
