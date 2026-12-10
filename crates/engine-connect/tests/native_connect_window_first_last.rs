use datafusion::arrow::array::{Array, Int32Array};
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

fn first_last_window(
    name: &str,
    output_name: &str,
    frame_type: proto::expression::window::window_frame::FrameType,
    lower_boundary: proto::expression::window::window_frame::frame_boundary::Boundary,
) -> proto::Expression {
    first_last_window_with_null_treatment(name, output_name, frame_type, lower_boundary, true)
}

fn first_last_window_with_null_treatment(
    name: &str,
    output_name: &str,
    frame_type: proto::expression::window::window_frame::FrameType,
    lower_boundary: proto::expression::window::window_frame::frame_boundary::Boundary,
    ignore_nulls: bool,
) -> proto::Expression {
    let function = function(name, vec![attribute("v"), literal_bool(ignore_nulls)]);
    let frame = proto::expression::window::WindowFrame {
        frame_type: frame_type as i32,
        lower: Some(Box::new(
            proto::expression::window::window_frame::FrameBoundary {
                boundary: Some(lower_boundary),
            },
        )),
        upper: Some(Box::new(
            proto::expression::window::window_frame::FrameBoundary {
                boundary: Some(
                    proto::expression::window::window_frame::frame_boundary::Boundary::CurrentRow(
                        true,
                    ),
                ),
            },
        )),
    };
    let window = proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Window(Box::new(
            proto::expression::Window {
                window_function: Some(Box::new(function)),
                partition_spec: vec![attribute("g")],
                order_spec: vec![proto::expression::SortOrder {
                    child: Some(Box::new(attribute("id"))),
                    direction: proto::expression::sort_order::SortDirection::Ascending as i32,
                    null_ordering: proto::expression::sort_order::NullOrdering::SortNullsUnspecified
                        as i32,
                }],
                frame_spec: Some(Box::new(frame)),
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

#[tokio::test]
async fn connect_window_first_last_value_support_ignore_nulls_and_rows_frame() {
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(sql_relation(
                        "SELECT * FROM VALUES ('a', 1, CAST(1 AS INT)), ('a', 2, CAST(NULL AS INT)), ('a', 3, CAST(3 AS INT)), ('b', 1, CAST(NULL AS INT)), ('b', 2, CAST(4 AS INT)) AS t(g, id, v)",
                    ))),
                    expressions: vec![
                        attribute("id"),
                    first_last_window(
                        "first_value",
                        "first_ignoring_nulls",
                        proto::expression::window::window_frame::FrameType::Row,
                        proto::expression::window::window_frame::frame_boundary::Boundary::Unbounded(
                            true,
                        ),
                    ),
                    first_last_window(
                        "last_value",
                        "last_ignoring_nulls",
                        proto::expression::window::window_frame::FrameType::Row,
                        proto::expression::window::window_frame::frame_boundary::Boundary::Unbounded(
                            true,
                        ),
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
        .expect("native Connect should plan protobuf window expressions");

    let mut rows = Vec::new();
    for batch in batches {
        assert_eq!(batch.num_columns(), 3);
        assert_eq!(batch.schema().field(1).name(), "first_ignoring_nulls");
        assert_eq!(batch.schema().field(2).name(), "last_ignoring_nulls");
        let first = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("first_value returns INT");
        let last = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("last_value returns INT");
        for row in 0..batch.num_rows() {
            rows.push((
                (!first.is_null(row)).then(|| first.value(row)),
                (!last.is_null(row)).then(|| last.value(row)),
            ));
        }
    }
    assert_eq!(
        rows,
        [
            (Some(1), Some(1)),
            (Some(1), Some(1)),
            (Some(1), Some(3)),
            (None, None),
            (Some(4), Some(4))
        ]
    );
}

#[tokio::test]
async fn connect_window_first_value_supports_numeric_range_offsets() {
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(sql_relation(
                        "SELECT * FROM VALUES ('a', 1, CAST(10 AS INT)), ('a', 3, CAST(NULL AS INT)), ('a', 3, CAST(30 AS INT)), ('a', 5, CAST(50 AS INT)) AS t(g, id, v)",
                    ))),
                    expressions: vec![
                        attribute("id"),
                        first_last_window(
                            "first_value",
                            "first_in_range",
                            proto::expression::window::window_frame::FrameType::Range,
                            proto::expression::window::window_frame::frame_boundary::Boundary::Value(
                                Box::new(literal_long(-1)),
                            ),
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
        .expect("native Connect should plan numeric RANGE frame offsets");

    let mut values = Vec::new();
    for batch in batches {
        let id = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("ORDER BY key is INT");
        let first = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("first_value returns INT");
        for row in 0..batch.num_rows() {
            values.push((
                id.value(row),
                (!first.is_null(row)).then(|| first.value(row)),
            ));
        }
    }
    values.sort_by_key(|(id, _)| *id);
    assert_eq!(
        values,
        [(1, Some(10)), (3, Some(30)), (3, Some(30)), (5, Some(50))]
    );
}

#[tokio::test]
async fn connect_window_first_last_bool_false_respects_nulls() {
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(sql_relation(
                        "SELECT * FROM VALUES ('a', 1, CAST(NULL AS INT)), ('a', 2, CAST(5 AS INT)), ('a', 3, CAST(NULL AS INT)) AS t(g, id, v)",
                    ))),
                    expressions: vec![
                        attribute("id"),
                        first_last_window_with_null_treatment(
                            "first_value",
                            "first_respecting_nulls",
                            proto::expression::window::window_frame::FrameType::Row,
                            proto::expression::window::window_frame::frame_boundary::Boundary::Unbounded(
                                true,
                            ),
                            false,
                        ),
                        first_last_window_with_null_treatment(
                            "last_value",
                            "last_respecting_nulls",
                            proto::expression::window::window_frame::FrameType::Row,
                            proto::expression::window::window_frame::frame_boundary::Boundary::Unbounded(
                                true,
                            ),
                            false,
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
        .expect("native Connect should respect NULLs for false ignoreNulls");

    let mut values = Vec::new();
    for batch in batches {
        let id = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id should remain INT");
        let first = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("first_value should preserve INT type");
        let last = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("last_value should preserve INT type");
        for row in 0..batch.num_rows() {
            values.push((
                id.value(row),
                (!first.is_null(row)).then(|| first.value(row)),
                (!last.is_null(row)).then(|| last.value(row)),
            ));
        }
    }
    values.sort_by_key(|(id, _, _)| *id);
    assert_eq!(
        values,
        [(1, None, None), (2, None, Some(5)), (3, None, None)]
    );
}
