use datafusion::arrow::array::{Array, Int32Array};
use engine_connect::{ConnectSession, proto};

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

fn literal_long(value: i64) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                literal_type: Some(proto::expression::literal::LiteralType::Long(value)),
                data_type: None,
            },
        )),
    }
}

fn literal_int(value: i32) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                literal_type: Some(proto::expression::literal::LiteralType::Integer(value)),
                data_type: None,
            },
        )),
    }
}

fn literal_bool(value: bool) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                literal_type: Some(proto::expression::literal::LiteralType::Boolean(value)),
                data_type: None,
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

fn window_alias(
    name: &str,
    arguments: Vec<proto::Expression>,
    output_name: &str,
    frame: Option<proto::expression::window::WindowFrame>,
) -> proto::Expression {
    let window = proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Window(Box::new(
            proto::expression::Window {
                window_function: Some(Box::new(function(name, arguments))),
                partition_spec: vec![],
                order_spec: vec![proto::expression::SortOrder {
                    child: Some(Box::new(attribute("id"))),
                    direction: proto::expression::sort_order::SortDirection::Ascending as i32,
                    null_ordering: proto::expression::sort_order::NullOrdering::SortNullsUnspecified
                        as i32,
                }],
                frame_spec: frame.map(Box::new),
            },
        ))),
    };
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Alias(Box::new(
            proto::expression::Alias {
                expr: Some(Box::new(window)),
                name: vec![output_name.to_owned()],
                metadata: None,
            },
        ))),
    }
}

fn full_rows_frame() -> proto::expression::window::WindowFrame {
    use proto::expression::window::window_frame::{FrameBoundary, FrameType, frame_boundary};
    proto::expression::window::WindowFrame {
        frame_type: FrameType::Row as i32,
        lower: Some(Box::new(FrameBoundary {
            boundary: Some(frame_boundary::Boundary::Unbounded(true)),
        })),
        upper: Some(Box::new(FrameBoundary {
            boundary: Some(frame_boundary::Boundary::Unbounded(true)),
        })),
    }
}

fn edge_case_plan() -> proto::Plan {
    let input = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: "SELECT * FROM VALUES (1, CAST(10 AS INT)), (2, CAST(NULL AS INT)), (3, CAST(30 AS INT)), (4, CAST(40 AS INT)) AS t(id, v)".to_owned(),
            ..Default::default()
        })),
    };
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![
                        attribute("id"),
                        window_alias(
                            "lead",
                            vec![attribute("v"), literal_long(-1), literal_int(-99)],
                            "lead_negative",
                            None,
                        ),
                        window_alias(
                            "lag",
                            vec![attribute("v"), literal_long(0), literal_int(-99)],
                            "lag_zero",
                            None,
                        ),
                        window_alias(
                            "lead",
                            vec![
                                attribute("v"),
                                literal_long(1),
                                literal_int(-99),
                                literal_bool(true),
                            ],
                            "lead_ignore_nulls",
                            None,
                        ),
                        window_alias(
                            "lag",
                            vec![
                                attribute("v"),
                                literal_long(1),
                                literal_int(-99),
                                literal_bool(true),
                            ],
                            "lag_ignore_nulls",
                            None,
                        ),
                        window_alias(
                            "nth_value",
                            vec![attribute("v"), literal_long(2), literal_bool(false)],
                            "nth_respect_nulls",
                            Some(full_rows_frame()),
                        ),
                        window_alias(
                            "nth_value",
                            vec![attribute("v"), literal_long(2), literal_bool(true)],
                            "nth_ignore_nulls",
                            Some(full_rows_frame()),
                        ),
                    ],
                },
            ))),
        })),
    }
}

fn nth_invalid_offset_plan(offset: i64) -> proto::Plan {
    let mut plan = edge_case_plan();
    if let Some(proto::plan::OpType::Root(root)) = plan.op_type.as_mut() {
        if let Some(proto::relation::RelType::Project(project)) = root.rel_type.as_mut() {
            project.expressions = vec![window_alias(
                "nth_value",
                vec![attribute("v"), literal_long(offset), literal_bool(false)],
                "nth_zero",
                Some(full_rows_frame()),
            )];
        }
    }
    plan
}

#[tokio::test]
async fn connect_window_lead_lag_and_nth_value_use_proto_arguments_and_frames() {
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(proto::Relation {
                        common: None,
                        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                            query: "SELECT * FROM VALUES (1, CAST(10 AS INT)), (2, CAST(NULL AS INT)), (3, CAST(30 AS INT)), (4, CAST(40 AS INT)) AS t(id, v)".to_owned(),
                            ..Default::default()
                        })),
                    })),
                    expressions: vec![
                        attribute("id"),
                        window_alias(
                            "lead",
                            vec![attribute("v"), literal_long(2), literal_int(99)],
                            "lead_v",
                            None,
                        ),
                        window_alias("lag", vec![attribute("v")], "lag_v", None),
                        window_alias(
                            "nth_value",
                            vec![attribute("v"), literal_long(2), literal_bool(true)],
                            "nth_ignoring_nulls",
                            Some(full_rows_frame()),
                        ),
                    ],
                },
            ))),
        })),
    };

    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect should decode lead, lag, and nth_value window expressions");

    let mut rows = Vec::new();
    for batch in &batches {
        assert_eq!(batch.num_columns(), 4);
        assert_eq!(batch.schema().field(1).name(), "lead_v");
        assert_eq!(batch.schema().field(2).name(), "lag_v");
        assert_eq!(batch.schema().field(3).name(), "nth_ignoring_nulls");
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id should remain INT");
        let lead = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("lead should return INT");
        let lag = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("lag should return INT");
        let nth = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("nth_value should return INT");
        for row in 0..batch.num_rows() {
            rows.push((
                ids.value(row),
                (!lead.is_null(row)).then(|| lead.value(row)),
                (!lag.is_null(row)).then(|| lag.value(row)),
                (!nth.is_null(row)).then(|| nth.value(row)),
            ));
        }
    }
    rows.sort_unstable_by_key(|row| row.0);
    assert_eq!(
        rows,
        [
            (1, Some(30), None, Some(30)),
            (2, Some(40), Some(10), Some(30)),
            (3, Some(99), None, Some(30)),
            (4, Some(99), Some(30), Some(30)),
        ]
    );
}

#[tokio::test]
async fn connect_window_offset_edges_match_spark_null_and_ignore_null_behavior() {
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(edge_case_plan()),
            ..Default::default()
        })
        .await
        .expect("Connect should evaluate window offset boundaries");

    let mut rows = Vec::new();
    for batch in &batches {
        for column in 1..7 {
            assert_eq!(
                batch.column(column).data_type(),
                &datafusion::arrow::datatypes::DataType::Int32
            );
            assert!(batch.schema().field(column).is_nullable());
        }
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id should remain INT");
        let values = (1..7)
            .map(|column| {
                batch
                    .column(column)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("window result should remain INT")
            })
            .collect::<Vec<_>>();
        for row in 0..batch.num_rows() {
            rows.push((
                ids.value(row),
                values
                    .iter()
                    .map(|array| (!array.is_null(row)).then(|| array.value(row)))
                    .collect::<Vec<_>>(),
            ));
        }
    }
    rows.sort_unstable_by_key(|row| row.0);
    assert_eq!(
        rows,
        [
            (
                1,
                vec![Some(-99), Some(10), Some(30), Some(-99), None, Some(30)]
            ),
            (2, vec![Some(10), None, Some(30), Some(10), None, Some(30)]),
            (3, vec![None, Some(30), Some(40), Some(10), None, Some(30)]),
            (
                4,
                vec![Some(30), Some(40), Some(-99), Some(30), None, Some(30)]
            ),
        ]
    );
}

#[tokio::test]
async fn connect_window_nth_value_rejects_non_positive_offsets() {
    for offset in [0, -1] {
        let error = ConnectSession::new()
            .execute_plan_batches(&proto::ExecutePlanRequest {
                plan: Some(nth_invalid_offset_plan(offset)),
                ..Default::default()
            })
            .await
            .expect_err("Spark nth_value offsets are one-based and must be positive");
        assert!(
            error
                .to_string()
                .contains("nth_value offset must be greater than zero")
        );
    }
}
