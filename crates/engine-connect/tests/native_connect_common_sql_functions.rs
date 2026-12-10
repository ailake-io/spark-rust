use datafusion::arrow::array::{
    Array, Decimal128Array, Float64Array, Int32Array, Int64Array, StringArray,
};
use datafusion::arrow::datatypes::DataType;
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

fn integer(value: i32) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: None,
                literal_type: Some(proto::expression::literal::LiteralType::Integer(value)),
            },
        )),
    }
}

fn string(value: &str) -> proto::Expression {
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

fn function(name: &str, arguments: Vec<proto::Expression>) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments,
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

#[tokio::test]
async fn common_pyspark_sql_functions_resolve_through_connect_expressions() {
    let project = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(
            proto::Project {
                input: Some(Box::new(sql_relation(
                    "SELECT CAST(-3 AS INT) AS negative, CAST(NULL AS INT) AS missing, CAST(7 AS INT) AS fallback, CAST(2.26 AS DOUBLE) AS amount, CAST(7 AS BIGINT) AS whole, CAST(-3 AS DOUBLE) AS signed, CAST(0.5 AS DOUBLE) AS fraction, 'ÄBC' AS text_value",
                ))),
                expressions: vec![
                    function("abs", vec![attribute("negative")]),
                    function(
                        "coalesce",
                        vec![attribute("missing"), attribute("fallback")],
                    ),
                    function("round", vec![attribute("amount"), integer(1)]),
                    function("positive", vec![attribute("whole")]),
                    function("sign", vec![attribute("signed")]),
                    function("log1p", vec![attribute("fraction")]),
                    function("lcase", vec![attribute("text_value")]),
                    function("ucase", vec![attribute("text_value")]),
                    function("printf", vec![string("%04d"), attribute("fallback")]),
                ],
            },
        ))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(project)),
            }),
            ..Default::default()
        })
        .await
        .expect("common SQL functions should resolve through Connect");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Int32);
    assert_eq!(batch.column(1).data_type(), &DataType::Int32);
    assert_eq!(batch.column(2).data_type(), &DataType::Float64);
    assert_eq!(batch.column(3).data_type(), &DataType::Int64);
    assert_eq!(batch.column(4).data_type(), &DataType::Float64);
    assert_eq!(batch.column(5).data_type(), &DataType::Float64);
    for column in [6, 7, 8] {
        assert_eq!(batch.column(column).data_type(), &DataType::Utf8);
    }
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("abs should return INT")
            .value(0),
        3
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("coalesce should return INT")
            .value(0),
        7
    );
    assert_eq!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("round should return DOUBLE")
            .value(0),
        2.3
    );
    assert_eq!(
        batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("positive should preserve BIGINT")
            .value(0),
        7
    );
    assert_eq!(
        batch
            .column(4)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("sign should return DOUBLE")
            .value(0),
        -1.0
    );
    let log = batch
        .column(5)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("log1p should return DOUBLE")
        .value(0);
    assert!((log - 0.4054651081081644).abs() < 1e-15);
    let lower = batch
        .column(6)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("lcase should return STRING");
    let upper = batch
        .column(7)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("ucase should return STRING");
    let formatted = batch
        .column(8)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("printf should return STRING");
    assert_eq!(lower.value(0), "äbc");
    assert_eq!(upper.value(0), "ÄBC");
    assert_eq!(formatted.value(0), "0007");
}

#[tokio::test]
async fn bround_resolves_and_preserves_spark_types_through_connect() {
    let project = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(
            proto::Project {
                input: Some(Box::new(sql_relation(
                    "SELECT CAST(2.5 AS DOUBLE) AS floating, CAST(2.345 AS DECIMAL(5, 3)) AS decimal_value",
                ))),
                expressions: vec![
                    function("bround", vec![attribute("floating"), integer(0)]),
                    function("bround", vec![attribute("decimal_value"), integer(2)]),
                ],
            },
        ))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(project)),
            }),
            ..Default::default()
        })
        .await
        .expect("bround should resolve through Connect");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Float64);
    assert_eq!(batch.column(1).data_type(), &DataType::Decimal128(5, 2));
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("bround(DOUBLE) should return DOUBLE")
            .value(0),
        2.0
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("bround(DECIMAL) should preserve Spark decimal output")
            .value(0),
        234
    );
}

#[tokio::test]
async fn repeat_resolves_through_connect_and_propagates_nulls() {
    let project = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(
            proto::Project {
                input: Some(Box::new(sql_relation(
                    "SELECT text, count FROM VALUES \
                        ('é', CAST(2 AS INT)), \
                        ('x', CAST(-1 AS INT)), \
                        (CAST(NULL AS STRING), CAST(1 AS INT)), \
                        ('x', CAST(NULL AS INT)) \
                     AS input(text, count)",
                ))),
                expressions: vec![function(
                    "repeat",
                    vec![attribute("text"), attribute("count")],
                )],
            },
        ))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(project)),
            }),
            ..Default::default()
        })
        .await
        .expect("repeat should resolve through Connect");

    let output = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("repeat returns STRING");
    assert_eq!(output.value(0), "éé");
    assert_eq!(output.value(1), "");
    assert!(output.is_null(2));
    assert!(output.is_null(3));
}

#[tokio::test]
async fn lpad_and_rpad_resolve_through_connect() {
    let project = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(
            proto::Project {
                input: Some(Box::new(sql_relation(
                    "SELECT text FROM VALUES ('é'), ('abcd') AS input(text)",
                ))),
                expressions: vec![
                    function("lpad", vec![attribute("text"), integer(3), string("中")]),
                    function("rpad", vec![attribute("text"), integer(3), string("xy")]),
                ],
            },
        ))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(project)),
            }),
            ..Default::default()
        })
        .await
        .expect("lpad/rpad should resolve through Connect");

    let batch = &batches[0];
    let left = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let right = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(left.value(0), "中中é");
    assert_eq!(right.value(0), "éxy");
    assert_eq!(left.value(1), "abc");
    assert_eq!(right.value(1), "abc");
}

#[tokio::test]
async fn regexp_instr_resolves_through_connect_with_spark_positions() {
    let project = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(
            proto::Project {
                input: Some(Box::new(sql_relation(
                    "SELECT '😀ab' AS text, 'ab' AS pattern, '(a)(b)' AS capture_pattern, 'missing' AS absent_pattern",
                ))),
                expressions: vec![
                    function(
                        "regexp_instr",
                        vec![attribute("text"), attribute("pattern")],
                    ),
                    function(
                        "regexp_instr",
                        vec![attribute("text"), attribute("capture_pattern"), integer(1)],
                    ),
                    function(
                        "regexp_instr",
                        vec![attribute("text"), attribute("absent_pattern")],
                    ),
                ],
            },
        ))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(project)),
            }),
            ..Default::default()
        })
        .await
        .expect("regexp_instr should resolve through Connect");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            assert_eq!(column.data_type(), &DataType::Int32);
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("regexp_instr returns INT")
                .value(0)
        })
        .collect::<Vec<_>>();
    assert_eq!(values, [2, 2, 0]);
}
