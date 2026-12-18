use datafusion::arrow::array::{Array, Int64Array};
use engine_connect::{ConnectSession, proto};

fn range(start: i64, end: i64, plan_id: i64) -> proto::Relation {
    proto::Relation {
        common: Some(proto::RelationCommon {
            plan_id: Some(plan_id),
            ..Default::default()
        }),
        rel_type: Some(proto::relation::RelType::Range(proto::Range {
            start: Some(start),
            end,
            step: 1,
            num_partitions: Some(1),
        })),
    }
}

fn attribute(name: &str, plan_id: i64) -> proto::Expression {
    proto::Expression {
        expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
            proto::expression::UnresolvedAttribute {
                unparsed_identifier: name.to_owned(),
                plan_id: Some(plan_id),
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

fn correlated_filter(left_plan_id: i64, right_plan_id: i64, right_end: i64) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Filter(Box::new(proto::Filter {
            input: Some(Box::new(range(0, right_end, right_plan_id))),
            condition: Some(proto::Expression {
                expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
                    proto::expression::UnresolvedFunction {
                        function_name: "equalto".into(),
                        arguments: vec![
                            attribute("id", right_plan_id),
                            attribute("left_id", left_plan_id),
                        ],
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }),
        }))),
    }
}

fn rename_id(
    input: proto::Relation,
    input_plan_id: i64,
    output_plan_id: i64,
    name: &str,
) -> proto::Relation {
    proto::Relation {
        common: Some(proto::RelationCommon {
            plan_id: Some(output_plan_id),
            ..Default::default()
        }),
        rel_type: Some(proto::relation::RelType::Project(Box::new(
            proto::Project {
                input: Some(Box::new(input)),
                expressions: vec![proto::Expression {
                    expr_type: Some(proto::expression::ExprType::Alias(Box::new(
                        proto::expression::Alias {
                            expr: Some(Box::new(attribute("id", input_plan_id))),
                            name: vec![name.to_owned()],
                            metadata: None,
                        },
                    ))),
                    ..Default::default()
                }],
            },
        ))),
    }
}

fn lateral(left: proto::Relation, right: proto::Relation, join_type: i32) -> proto::Plan {
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::LateralJoin(Box::new(
                proto::LateralJoin {
                    left: Some(Box::new(left)),
                    right: Some(Box::new(right)),
                    join_type,
                    ..Default::default()
                },
            ))),
        })),
    }
}

#[tokio::test]
async fn correlated_lateral_join_binds_plan_id_and_supports_left_null_extension() {
    let session = ConnectSession::new();
    let left_plan_id = 1701;
    let inner = lateral(
        rename_id(range(0, 3, 1700), 1700, left_plan_id, "left_id"),
        rename_id(
            correlated_filter(left_plan_id, 1702, 5),
            1702,
            1703,
            "right_id",
        ),
        1,
    );
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(inner),
            ..Default::default()
        })
        .await
        .expect("correlated inner lateral join");
    let rows: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            let left = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let right = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            (0..batch.num_rows()).map(move |row| (left.value(row), right.value(row)))
        })
        .collect();
    assert_eq!(rows, [(0, 0), (1, 1), (2, 2)]);

    let left_outer = lateral(
        rename_id(range(0, 3, 1704), 1704, left_plan_id, "left_id"),
        rename_id(
            correlated_filter(left_plan_id, 1705, 0),
            1705,
            1706,
            "right_id",
        ),
        3,
    );
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(left_outer),
            ..Default::default()
        })
        .await
        .expect("correlated left lateral join");
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        3
    );
    for batch in &batches {
        let left = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let right = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            assert!((0..3).contains(&left.value(row)));
            assert!(right.is_null(row), "unmatched right columns should be NULL");
        }
    }
}

#[tokio::test]
async fn lateral_join_accepts_independent_non_leaf_right_plan() {
    let session = ConnectSession::new();
    let plan = lateral(
        rename_id(range(0, 2, 1710), 1710, 1711, "left_id"),
        rename_id(range(10, 12, 1712), 1712, 1713, "right_id"),
        1,
    );
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("independent non-leaf lateral join");
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        4
    );
}

#[tokio::test]
async fn correlated_lateral_join_preserves_duplicate_output_names() {
    let session = ConnectSession::new();
    for (join_type, right_end) in [(1, 5), (3, 0)] {
        let mut right = correlated_filter(1801, 1802, right_end);
        if let Some(proto::relation::RelType::Filter(filter)) = &mut right.rel_type {
            if let Some(proto::Expression {
                expr_type: Some(proto::expression::ExprType::UnresolvedFunction(function)),
                ..
            }) = &mut filter.condition
            {
                function.arguments[1] = attribute("id", 1801);
            }
        }
        let batches = session
            .execute_plan_batches(&proto::ExecutePlanRequest {
                plan: Some(lateral(range(0, 3, 1801), right, join_type)),
                ..Default::default()
            })
            .await
            .expect("duplicate named correlated output");
        let mut rows = Vec::new();
        for batch in batches {
            assert_eq!(
                batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .collect::<Vec<_>>(),
                ["id", "id"]
            );
            let left = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let right = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                rows.push((
                    left.value(row),
                    (!right.is_null(row)).then(|| right.value(row)),
                ));
            }
        }
        rows.sort();
        let expected = (0..3)
            .map(|id| (id, (join_type == 1).then_some(id)))
            .collect::<Vec<_>>();
        assert_eq!(rows, expected);
    }
}
