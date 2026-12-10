use datafusion::arrow::array::{Array, Decimal128Array, Int64Array, Time64MicrosecondArray};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use engine_connect::{ConnectSession, proto};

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

fn function(name: &str, column: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![attribute(column)],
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

fn project(input: proto::Relation, expressions: Vec<proto::Expression>) -> proto::Plan {
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions,
                },
            ))),
        })),
    }
}

#[tokio::test]
async fn connect_time_epoch_converters_cover_units_and_day_boundaries() {
    let input = sql_relation(
        "SELECT \
            CAST(52200500000 AS BIGINT) AS micros, \
            CAST(52200500 AS BIGINT) AS millis, \
            CAST('52200.5' AS DECIMAL(8, 1)) AS seconds, \
            CAST(86399999999 AS BIGINT) AS max_micros, \
            CAST(86399999 AS BIGINT) AS max_millis, \
            CAST('86399.999999' AS DECIMAL(11, 6)) AS max_seconds, \
            TIME '00:00:00' AS time_zero, \
            TIME '14:30:00.500000' AS time_fraction, \
            TIME '14:30:00.501999' AS time_submillisecond, \
            TIME '23:59:59.999999' AS time_day_end",
    );
    let calls = [
        ("time_from_micros", "micros"),
        ("time_from_millis", "millis"),
        ("time_from_seconds", "seconds"),
        ("time_from_micros", "max_micros"),
        ("time_from_millis", "max_millis"),
        ("time_from_seconds", "max_seconds"),
        ("time_to_micros", "time_zero"),
        ("time_to_millis", "time_zero"),
        ("time_to_seconds", "time_zero"),
        ("time_to_micros", "time_fraction"),
        ("time_to_millis", "time_submillisecond"),
        ("time_to_seconds", "time_fraction"),
        ("time_to_micros", "time_day_end"),
        ("time_to_millis", "time_day_end"),
        ("time_to_seconds", "time_day_end"),
    ];
    let expressions = calls
        .iter()
        .enumerate()
        .map(|(index, (name, column))| alias(function(name, column), &format!("converted_{index}")))
        .collect();
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(project(input, expressions)),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve native TIME epoch conversion functions");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 15);
    for index in 0..6 {
        assert_eq!(
            batch.column(index).data_type(),
            &DataType::Time64(TimeUnit::Microsecond)
        );
    }
    for index in [6, 7, 9, 10, 12, 13] {
        assert_eq!(batch.column(index).data_type(), &DataType::Int64);
    }
    for index in [8, 11, 14] {
        assert_eq!(
            batch.column(index).data_type(),
            &DataType::Decimal128(14, 6)
        );
    }

    let time_values = (0..6)
        .map(|index| {
            batch
                .column(index)
                .as_any()
                .downcast_ref::<Time64MicrosecondArray>()
                .expect("time_from_* returns microsecond TIME")
                .value(0)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        time_values,
        [
            52_200_500_000,
            52_200_500_000,
            52_200_500_000,
            86_399_999_999,
            86_399_999_000,
            86_399_999_999,
        ]
    );

    let integer_values = [6, 7, 9, 10, 12, 13]
        .iter()
        .map(|index| {
            batch
                .column(*index)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("time_to_micros/millis returns BIGINT")
                .value(0)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        integer_values,
        [0, 0, 52_200_500_000, 52_200_501, 86_399_999_999, 86_399_999]
    );
    let seconds_values = [8, 11, 14]
        .iter()
        .map(|index| {
            batch
                .column(*index)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("time_to_seconds returns DECIMAL(14, 6)")
                .value(0)
        })
        .collect::<Vec<_>>();
    assert_eq!(seconds_values, [0, 52_200_500_000, 86_399_999_999]);
}

#[tokio::test]
async fn connect_time_epoch_converters_propagate_nulls() {
    let input = sql_relation(
        "SELECT CAST(NULL AS BIGINT) AS null_micros, \
                CAST(NULL AS BIGINT) AS null_millis, \
                CAST(NULL AS DOUBLE) AS null_seconds, \
                CAST(NULL AS TIME) AS null_time",
    );
    let expressions = [
        ("time_from_micros", "null_micros"),
        ("time_from_millis", "null_millis"),
        ("time_from_seconds", "null_seconds"),
        ("time_to_micros", "null_time"),
        ("time_to_millis", "null_time"),
        ("time_to_seconds", "null_time"),
    ]
    .iter()
    .enumerate()
    .map(|(index, (name, column))| alias(function(name, column), &format!("null_{index}")))
    .collect();
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(project(input, expressions)),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve NULL TIME conversions");

    for column in batches[0].columns() {
        assert!(column.is_null(0));
    }
}

#[tokio::test]
async fn connect_time_from_converters_reject_negative_and_next_day_values() {
    for (name, sql_value) in [
        ("time_from_micros", "CAST(-1 AS BIGINT)"),
        ("time_from_micros", "CAST(86400000000 AS BIGINT)"),
        ("time_from_millis", "CAST(-1 AS BIGINT)"),
        ("time_from_millis", "CAST(86400000 AS BIGINT)"),
        ("time_from_seconds", "CAST(-0.000001 AS DOUBLE)"),
        ("time_from_seconds", "CAST(86400.0 AS DOUBLE)"),
    ] {
        let input = sql_relation(&format!("SELECT {sql_value} AS value"));
        let plan = project(input, vec![alias(function(name, "value"), "converted")]);
        let result = ConnectSession::new()
            .execute_plan_batches(&proto::ExecutePlanRequest {
                plan: Some(plan),
                ..Default::default()
            })
            .await;
        assert!(
            result.is_err(),
            "Connect {name} should reject out-of-range input {sql_value}"
        );
    }
}

#[tokio::test]
async fn connect_time_from_seconds_preserves_decimal_nanoseconds_before_time_precision() {
    let input = sql_relation(
        "SELECT \
            CAST('4.074081' AS DECIMAL(8, 6)) AS exact_microsecond, \
            CAST('1.000000001' AS DECIMAL(11, 9)) AS submicrosecond, \
            CAST('1.0000000000' AS DECIMAL(11, 10)) AS trailing_zero",
    );
    let expressions = ["exact_microsecond", "submicrosecond", "trailing_zero"]
        .iter()
        .map(|column| alias(function("time_from_seconds", column), column))
        .collect();
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(project(input, expressions)),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve decimal time_from_seconds");

    let batch = &batches[0];
    let micros = batch
        .columns()
        .iter()
        .map(|column| {
            assert_eq!(column.data_type(), &DataType::Time64(TimeUnit::Microsecond));
            column
                .as_any()
                .downcast_ref::<Time64MicrosecondArray>()
                .expect("time_from_seconds should return TIME(6)")
                .value(0)
        })
        .collect::<Vec<_>>();
    assert_eq!(micros, [4_074_081, 1_000_000, 1_000_000]);

    let input = sql_relation("SELECT CAST('0.0000000001' AS DECIMAL(11, 10)) AS subnanosecond");
    let plan = project(
        input,
        vec![alias(
            function("time_from_seconds", "subnanosecond"),
            "converted",
        )],
    );
    let result = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await;
    assert!(result.is_err(), "sub-nanosecond decimals must be rejected");
}
