use datafusion::arrow::array::{
    Array, BinaryArray, Date32Array, Decimal128Array, Int32Array, StringArray, StructArray,
    Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray,
};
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

fn project_plan(input: proto::Relation, expressions: Vec<proto::Expression>) -> proto::Plan {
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
async fn connect_executes_native_from_json_structs_nulls_and_corrupt_rows() {
    let relation = sql_relation(
        "SELECT from_json(doc, 'struct<id:int,name:string>') AS parsed \
         FROM VALUES ('{\"id\":5,\"name\":\"five\"}'), ('{'), (CAST(NULL AS STRING)) \
         AS input(doc)",
    );
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should execute native from_json");

    let batch = &batches[0];
    let parsed = batch
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json DDL should return STRUCT over Connect");
    let ids = parsed
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let names = parsed
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ids.value(0), 5);
    assert_eq!(names.value(0), "five");
    assert!(ids.is_null(1) && names.is_null(1));
    assert!(parsed.is_null(2));
}

#[tokio::test]
async fn connect_from_json_materializes_iso_date_fields() {
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(
                    "SELECT from_json('{\"created\":\"2024-02-29\"}', 'struct<created:date>') AS parsed",
                ))),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should materialize ISO JSON DATE fields natively");
    let parsed = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the declared STRUCT over Connect");
    let dates = parsed
        .column(0)
        .as_any()
        .downcast_ref::<Date32Array>()
        .expect("DATE fields should use Arrow Date32 over Connect");
    assert_eq!(dates.value(0), 19_782);
}

#[tokio::test]
async fn connect_from_json_applies_date_format_options() {
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(
                    "SELECT from_json('{\"created\":\"29/02/2024\"}', 'struct<created:date>', map('dateFormat', 'dd/MM/yyyy')) AS parsed",
                ))),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should apply Spark dateFormat JSON option");
    let parsed = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the declared STRUCT over Connect");
    let dates = parsed
        .column(0)
        .as_any()
        .downcast_ref::<Date32Array>()
        .expect("DATE fields should use Arrow Date32 over Connect");
    assert_eq!(dates.value(0), 19_782);
}

#[tokio::test]
async fn connect_from_json_applies_time_format_options() {
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(
                    "SELECT from_json('{\"clock\":\"12.34.56\"}', 'struct<clock:time>', map('timeFormat', 'HH.mm.ss')) AS parsed",
                ))),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should apply Spark timeFormat JSON option");
    let parsed = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the declared STRUCT over Connect");
    let clock = parsed
        .column(0)
        .as_any()
        .downcast_ref::<Time64MicrosecondArray>()
        .expect("TIME fields should use Arrow microseconds over Connect");
    assert_eq!(clock.value(0), 45_296_000_000);
}

#[tokio::test]
async fn connect_from_json_applies_timestamp_ntz_format_options() {
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(
                    "SELECT from_json('{\"created\":\"29/02/2024 12.34.56\"}', 'struct<created:timestamp_ntz>', map('timestampNTZFormat', 'dd/MM/yyyy HH.mm.ss')) AS parsed",
                ))),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should apply Spark timestampNTZFormat JSON option");
    let parsed = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the declared STRUCT over Connect");
    let timestamps = parsed
        .column(0)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("TIMESTAMP_NTZ should use Arrow microseconds over Connect");
    assert_eq!(timestamps.value(0), 1_709_210_096_000_000);
}

#[tokio::test]
async fn connect_from_json_materializes_binary_decimal_time_and_timestamp_ntz_fields() {
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(
                    "SELECT from_json('{\"amount\":12.345,\"created\":\"2024-02-29T12:34:56.123456789\",\"payload\":\"AQID\",\"clock6\":\"12:34:56.123456789\",\"clock9\":\"12:34:56.123456789\"}', 'struct<amount:decimal(8,2),created:timestamp_ntz,payload:binary,clock6:time,clock9:time(9)>') AS parsed",
                ))),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should materialize JSON BINARY, DECIMAL, TIME and TIMESTAMP_NTZ natively");
    let parsed = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the declared STRUCT over Connect");
    let amounts = parsed
        .column(0)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("DECIMAL fields should use Arrow Decimal128 over Connect");
    let timestamps = parsed
        .column(1)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("TIMESTAMP_NTZ fields should use Arrow microseconds over Connect");
    let payloads = parsed
        .column(2)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .expect("BINARY fields should use Arrow Binary over Connect");
    let clock6 = parsed
        .column(3)
        .as_any()
        .downcast_ref::<Time64MicrosecondArray>()
        .expect("default TIME should use microseconds over Connect");
    let clock9 = parsed
        .column(4)
        .as_any()
        .downcast_ref::<Time64NanosecondArray>()
        .expect("TIME(9) should use nanoseconds over Connect");
    assert_eq!(amounts.value(0), 1_235);
    assert_eq!(timestamps.value(0), 1_709_210_096_123_456);
    assert_eq!(payloads.value(0), &[1, 2, 3]);
    assert_eq!(clock6.value(0), 45_296_123_456);
    assert_eq!(clock9.value(0), 45_296_123_456_789);
}

#[tokio::test]
async fn connect_from_json_supports_spark_permissive_and_failfast_modes() {
    let session = ConnectSession::new();
    let permissive = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(
                    "SELECT from_json('{', 'struct<id:int>', map('mode', 'PERMISSIVE')) AS parsed",
                ))),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect PERMISSIVE mode should keep malformed rows");
    let parsed = permissive[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT schema");
    assert!(parsed.column(0).is_null(0));

    let failfast = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(
                    "SELECT from_json('{', 'struct<id:int>', map('mode', 'FAILFAST')) AS parsed",
                ))),
            }),
            ..Default::default()
        })
        .await;
    assert!(
        failfast.is_err(),
        "Connect FAILFAST mode must reject bad JSON"
    );

    let single_quotes = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(
                    "SELECT from_json('{''id'': ''Ada''}', 'struct<id:string>') AS parsed",
                ))),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect from_json should match Spark's default single-quote support");
    let parsed = single_quotes[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    let names = parsed
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("STRING schema field");
    assert_eq!(names.value(0), "Ada");

    let corrupt_record = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(
                    "SELECT from_json('{bad', 'struct<id:int,raw_json:string>', map('columnNameOfCorruptRecord', 'raw_json')) AS parsed",
                ))),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should retain the original malformed record in the configured field");
    let parsed = corrupt_record[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    let raw_json = parsed
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("corrupt record field should be STRING");
    assert_eq!(raw_json.value(0), "{bad");
}

#[tokio::test]
async fn connect_unresolved_function_from_json_accepts_option_maps() {
    let options = function(
        "map",
        vec![
            string_literal("mode"),
            string_literal("PERMISSIVE"),
            string_literal("columnNameOfCorruptRecord"),
            string_literal("raw"),
        ],
    );
    let from_json = function(
        "from_json",
        vec![
            string_literal("{\"id\":\"bad\",\"name\":\"kept\"}"),
            string_literal("struct<id:int,name:string,raw:string>"),
            options,
        ],
    );
    let numeric_leading_zeros = function(
        "from_json",
        vec![
            string_literal("{/*comment*/id:0007}"),
            string_literal("struct<id:int>"),
            function(
                "map",
                vec![
                    string_literal("allowNumericLeadingZeros"),
                    string_literal("true"),
                    string_literal("allowComments"),
                    string_literal("true"),
                    string_literal("allowUnquotedFieldNames"),
                    string_literal("true"),
                ],
            ),
        ],
    );
    let backslash_escaping = function(
        "from_json",
        vec![
            string_literal("{\"text\":\"a\\q\"}"),
            string_literal("struct<text:string>"),
            function(
                "map",
                vec![
                    string_literal("allowBackslashEscapingAnyCharacter"),
                    string_literal("true"),
                ],
            ),
        ],
    );
    let non_numeric_numbers = function(
        "from_json",
        vec![
            string_literal("{\"nan\":NaN,\"positive\":+Infinity,\"negative\":-INF}"),
            string_literal("struct<nan:double,positive:double,negative:double>"),
        ],
    );
    let unquoted_control_chars = function(
        "from_json",
        vec![
            string_literal("{\"text\":\"a\tb\"}"),
            string_literal("struct<text:string>"),
            function(
                "map",
                vec![
                    string_literal("allowUnquotedControlChars"),
                    string_literal("true"),
                ],
            ),
        ],
    );
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(project_plan(
                sql_relation("SELECT 1"),
                vec![
                    from_json,
                    numeric_leading_zeros,
                    backslash_escaping,
                    non_numeric_numbers,
                    unquoted_control_chars,
                ],
            )),
            ..Default::default()
        })
        .await
        .expect("Connect UnresolvedFunction should pass Spark from_json option maps");
    let parsed = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    let name = parsed
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("valid STRING fields should be preserved");
    let corrupt = parsed
        .column(2)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("configured corrupt-record field should be STRING");
    assert_eq!(name.value(0), "kept");
    assert_eq!(corrupt.value(0), "{\"id\":\"bad\",\"name\":\"kept\"}");

    let numeric = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested numeric STRUCT");
    let id = numeric
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT schema field");
    assert_eq!(id.value(0), 7);

    let escaped = batches[0]
        .column(2)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested escaped STRING STRUCT");
    let text = escaped
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("STRING schema field");
    assert_eq!(text.value(0), "aq");

    let special = batches[0]
        .column(3)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested nonnumeric STRUCT");
    let nan = special
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Float64Array>()
        .expect("DOUBLE schema field");
    let positive = special
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Float64Array>()
        .expect("DOUBLE schema field");
    let negative = special
        .column(2)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Float64Array>()
        .expect("DOUBLE schema field");
    assert!(nan.value(0).is_nan());
    assert_eq!(positive.value(0), f64::INFINITY);
    assert_eq!(negative.value(0), f64::NEG_INFINITY);

    let control = batches[0]
        .column(4)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested control-character STRUCT");
    let text = control
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("STRING schema field");
    assert_eq!(text.value(0), "a\tb");
}
