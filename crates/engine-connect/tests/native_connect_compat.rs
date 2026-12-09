use datafusion::arrow::array::{
    Array, Int32Array, Int64Array, NullArray, StringArray, TimestampNanosecondArray,
};
use engine_connect::{proto, ConnectSession};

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

fn alias(expression: proto::Expression, names: &[&str]) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Alias(Box::new(
            proto::expression::Alias {
                expr: Some(Box::new(expression)),
                name: names.iter().map(|name| (*name).to_owned()).collect(),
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

async fn execute(
    session: &ConnectSession,
    plan: proto::Plan,
) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect plan should execute")
}

#[tokio::test]
async fn connect_project_explode_and_posexplode_expand_arrays() {
    let session = ConnectSession::new();
    let explode_plan = project(
        sql_relation("SELECT array(10, 20) AS values"),
        vec![function("explode", vec![attribute("values")])],
    );
    let batches = execute(&session, explode_plan).await;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
    let values = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("explode value column");
    assert_eq!(values.values(), &[10, 20]);

    let posexplode_plan = project(
        sql_relation("SELECT array(10, 20) AS values"),
        vec![alias(
            function("posexplode", vec![attribute("values")]),
            &["position", "element"],
        )],
    );
    let batches = execute(&session, posexplode_plan).await;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
    let batch = &batches[0];
    let positions = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("posexplode position column");
    let values = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("posexplode value column");
    assert_eq!(positions.values(), &[0, 1]);
    assert_eq!(values.values(), &[10, 20]);
}

#[tokio::test]
async fn connect_assert_true_returns_null_and_fails_for_false_or_null() {
    let session = ConnectSession::new();
    let success_plan = project(
        sql_relation("SELECT true AS condition"),
        vec![function("assert_true", vec![attribute("condition")])],
    );
    let batches = execute(&session, success_plan).await;
    let result = batches[0].column(0);
    assert!(result.as_any().downcast_ref::<NullArray>().is_some());
    assert_eq!(result.len(), 1);

    for (query, custom_message) in [
        ("SELECT false AS condition", None),
        ("SELECT false AS condition", Some("custom false")),
        (
            "SELECT CAST(NULL AS BOOLEAN) AS condition",
            Some("custom null"),
        ),
    ] {
        let mut arguments = vec![attribute("condition")];
        if let Some(message) = custom_message {
            arguments.push(string_literal(message));
        }
        let plan = project(
            sql_relation(query),
            vec![function("assert_true", arguments)],
        );
        let error = session
            .execute_plan_batches(&proto::ExecutePlanRequest {
                plan: Some(plan),
                ..Default::default()
            })
            .await
            .expect_err("false or NULL assert_true conditions fail");
        let expected = custom_message.unwrap_or("assert_true condition is not true");
        assert!(error.to_string().contains(expected));
    }
}

#[tokio::test]
async fn connect_try_to_timestamp_parses_spark_compact_timezone_offset() {
    let plan = project(
        sql_relation("SELECT '2024-01-02 03:04:05 -0800' AS value"),
        vec![function(
            "try_to_timestamp",
            vec![attribute("value"), string_literal("yyyy-MM-dd HH:mm:ss xx")],
        )],
    );
    let batches = execute(&ConnectSession::new(), plan).await;
    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .expect("try_to_timestamp returns nanosecond timestamps");
    assert_eq!(result.value(0), 1_704_193_445_000_000_000);
}

#[tokio::test]
async fn connect_nvl_returns_first_non_null_value_and_null_when_both_are_null() {
    let session = ConnectSession::new();
    let plan = project(
        sql_relation(
            "SELECT CAST(NULL AS INT) AS first_value, CAST(7 AS INT) AS fallback UNION ALL SELECT CAST(5 AS INT) AS first_value, CAST(8 AS INT) AS fallback UNION ALL SELECT CAST(NULL AS INT) AS first_value, CAST(NULL AS INT) AS fallback",
        ),
        vec![function(
            "nvl",
            vec![attribute("first_value"), attribute("fallback")],
        )],
    );

    let batches = execute(&session, plan).await;
    let mut values = batches
        .iter()
        .flat_map(|batch| {
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("nvl returns the common INT type");
            (0..values.len())
                .map(|index| (!values.is_null(index)).then(|| values.value(index)))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(values.len(), 3);
    values.sort_unstable();
    assert_eq!(values, [None, Some(5), Some(7)]);
}

#[tokio::test]
async fn connect_nvl2_checks_selector_and_coerces_selected_branches() {
    let session = ConnectSession::new();
    let plan = project(
        sql_relation(
            "SELECT 7 AS selector_value, CAST(NULL AS INT) AS selector_null, CAST(20 AS INT) AS second_branch, CAST(30 AS INT) AS third_branch, CAST(NULL AS INT) AS null_branch, CAST(2 AS SMALLINT) AS small_branch, CAST(3.5 AS DOUBLE) AS double_branch",
        ),
        vec![
            function(
                "nvl2",
                vec![
                    attribute("selector_value"),
                    attribute("second_branch"),
                    attribute("third_branch"),
                ],
            ),
            function(
                "nvl2",
                vec![
                    attribute("selector_null"),
                    attribute("second_branch"),
                    attribute("third_branch"),
                ],
            ),
            function(
                "nvl2",
                vec![
                    attribute("selector_value"),
                    attribute("null_branch"),
                    attribute("third_branch"),
                ],
            ),
            function(
                "nvl2",
                vec![
                    attribute("selector_null"),
                    attribute("small_branch"),
                    attribute("double_branch"),
                ],
            ),
        ],
    );

    let batches = execute(&session, plan).await;
    let batch = &batches[0];
    let non_null_selector = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("same-type nvl2 result is INT");
    assert_eq!(non_null_selector.value(0), 20);

    let null_selector = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("same-type nvl2 result is INT");
    assert_eq!(null_selector.value(0), 30);

    let selected_null = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("same-type nvl2 result is INT");
    assert!(selected_null.is_null(0));

    let coerced = batch
        .column(3)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Float64Array>()
        .expect("mixed SMALLINT/DOUBLE branches coerce to DOUBLE");
    assert_eq!(coerced.value(0), 3.5);
}

#[tokio::test]
async fn connect_nullif_returns_null_for_equal_values_and_first_value_otherwise() {
    let plan = project(
        sql_relation(
            "SELECT CAST(5 AS INT) AS first_value, CAST(5 AS INT) AS equal_value, CAST(8 AS INT) AS different_value, CAST(NULL AS INT) AS null_value, CAST(1 AS INT) AS one",
        ),
        vec![
            function(
                "nullif",
                vec![attribute("first_value"), attribute("equal_value")],
            ),
            function(
                "nullif",
                vec![attribute("first_value"), attribute("different_value")],
            ),
            function("nullif", vec![attribute("null_value"), attribute("one")]),
            function("nullif", vec![attribute("one"), attribute("null_value")]),
        ],
    );

    let batches = execute(&ConnectSession::new(), plan).await;
    let batch = &batches[0];
    let equal = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("NULLIF preserves the INT type");
    assert!(equal.is_null(0));

    let different = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("NULLIF preserves the INT type");
    assert_eq!(different.value(0), 5);

    let null_first = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("NULLIF preserves the INT type");
    assert!(null_first.is_null(0));

    let null_second = batch
        .column(3)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("NULLIF preserves the INT type");
    assert_eq!(null_second.value(0), 1);
}

#[tokio::test]
async fn connect_nanvl_uses_fallback_for_nan_and_preserves_values_and_nulls() {
    let plan = project(
        sql_relation(
            "SELECT CAST('NaN' AS DOUBLE) AS nan_value, CAST(1.25 AS DOUBLE) AS numeric_value, CAST(NULL AS DOUBLE) AS null_value, CAST(2.5 AS DOUBLE) AS fallback",
        ),
        vec![
            function("nanvl", vec![attribute("nan_value"), attribute("fallback")]),
            function(
                "nanvl",
                vec![attribute("numeric_value"), attribute("fallback")],
            ),
            function(
                "nanvl",
                vec![attribute("null_value"), attribute("fallback")],
            ),
        ],
    );

    let batches = execute(&ConnectSession::new(), plan).await;
    let batch = &batches[0];
    let nan_input = batch
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Float64Array>()
        .expect("nanvl returns DOUBLE");
    assert_eq!(nan_input.value(0), 2.5);

    let numeric_input = batch
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Float64Array>()
        .expect("nanvl returns DOUBLE");
    assert_eq!(numeric_input.value(0), 1.25);

    let null_input = batch
        .column(2)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Float64Array>()
        .expect("nanvl returns DOUBLE");
    assert!(null_input.is_null(0));
}

#[tokio::test]
async fn connect_project_explode_and_posexplode_expand_maps() {
    let session = ConnectSession::new();
    let explode_plan = project(
        sql_relation("SELECT map(10, 'ten', 20, 'twenty') AS values"),
        vec![alias(
            function("explode", vec![attribute("values")]),
            &["map_key", "map_value"],
        )],
    );
    let batches = execute(&session, explode_plan).await;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
    let batch = &batches[0];
    let keys = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("explode map key column");
    let values = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("explode map value column");
    assert_eq!(keys.values(), &[10, 20]);
    assert_eq!(values.value(0), "ten");
    assert_eq!(values.value(1), "twenty");

    let posexplode_plan = project(
        sql_relation("SELECT map(10, 'ten', 20, 'twenty') AS values"),
        vec![alias(
            function("posexplode", vec![attribute("values")]),
            &["position", "map_key", "map_value"],
        )],
    );
    let batches = execute(&session, posexplode_plan).await;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
    let batch = &batches[0];
    let positions = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("posexplode map position column");
    let keys = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("posexplode map key column");
    let values = batch
        .column(2)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("posexplode map value column");
    assert_eq!(positions.values(), &[0, 1]);
    assert_eq!(keys.values(), &[10, 20]);
    assert_eq!(values.value(0), "ten");
    assert_eq!(values.value(1), "twenty");

    let outer_plan = project(
        sql_relation("SELECT CAST(NULL AS MAP<BIGINT, STRING>) AS values"),
        vec![function("explode_outer", vec![attribute("values")])],
    );
    let batches = execute(&session, outer_plan).await;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    assert_eq!(batches[0].schema().field(0).name(), "key");
    assert_eq!(batches[0].schema().field(1).name(), "value");
    assert!(batches[0].column(0).is_null(0));
    assert!(batches[0].column(1).is_null(0));

    let outer_position_plan = project(
        sql_relation("SELECT CAST(NULL AS MAP<BIGINT, STRING>) AS values"),
        vec![function("posexplode_outer", vec![attribute("values")])],
    );
    let batches = execute(&session, outer_position_plan).await;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    assert_eq!(batches[0].schema().field(0).name(), "pos");
    assert_eq!(batches[0].schema().field(1).name(), "key");
    assert_eq!(batches[0].schema().field(2).name(), "value");
    assert!(batches[0].column(0).is_null(0));
    assert!(batches[0].column(1).is_null(0));
    assert!(batches[0].column(2).is_null(0));
}

#[tokio::test]
async fn connect_project_to_json_expands_nested_struct_star() {
    let session = ConnectSession::new();
    let star = proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedStar(
            proto::expression::UnresolvedStar::default(),
        )),
    };
    let plan = project(
        sql_relation("SELECT 1 AS x, CAST(NULL AS INT) AS y"),
        vec![alias(
            function("to_json", vec![function("struct", vec![star])]),
            &["value"],
        )],
    );
    let batches = execute(&session, plan).await;
    let json = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("to_json output");
    assert_eq!(json.value(0), r#"{"x":1}"#);
}
