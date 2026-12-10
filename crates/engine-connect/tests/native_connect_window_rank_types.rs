use datafusion::arrow::array::{Float64Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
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

fn rank_window(function_name: &str, alias: &str) -> proto::Expression {
    let function = proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: function_name.to_owned(),
                arguments: if function_name == "ntile" {
                    vec![literal_long(3)]
                } else {
                    vec![]
                },
                ..Default::default()
            },
        )),
    };
    let window = proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Window(Box::new(
            proto::expression::Window {
                window_function: Some(Box::new(function)),
                partition_spec: vec![attribute("grp")],
                order_spec: {
                    let mut order = vec![proto::expression::SortOrder {
                        child: Some(Box::new(attribute("value"))),
                        direction: proto::expression::sort_order::SortDirection::Ascending as i32,
                        null_ordering: proto::expression::sort_order::NullOrdering::SortNullsFirst
                            as i32,
                    }];
                    if matches!(function_name, "row_number" | "ntile") {
                        order.push(proto::expression::SortOrder {
                            child: Some(Box::new(attribute("id"))),
                            direction: proto::expression::sort_order::SortDirection::Ascending
                                as i32,
                            null_ordering:
                                proto::expression::sort_order::NullOrdering::SortNullsFirst as i32,
                        });
                    }
                    order
                },
                ..Default::default()
            },
        ))),
    };
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Alias(Box::new(
            proto::expression::Alias {
                expr: Some(Box::new(window)),
                name: vec![alias.to_owned()],
                metadata: None,
            },
        ))),
    }
}

#[tokio::test]
async fn connect_protobuf_window_ranking_functions_return_spark_int() {
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(sql_relation(
                        "SELECT * FROM VALUES ('a', 1, CAST(NULL AS INT)), ('a', 2, 10), ('a', 3, 10), ('a', 4, 20), ('b', 5, 10) AS t(grp, id, value)",
                    ))),
                    expressions: vec![
                        attribute("id"),
                        rank_window("row_number", "rn"),
                        rank_window("rank", "r"),
                        rank_window("dense_rank", "dr"),
                        rank_window("percent_rank", "pr"),
                        rank_window("cume_dist", "cd"),
                        rank_window("ntile", "bucket"),
                    ],
                    ..Default::default()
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
        .expect("protobuf Window relation should execute native ranking functions");
    let batch = &batches[0];

    assert_eq!(batch.num_rows(), 5);
    for index in [1, 2, 3, 6] {
        assert_eq!(batch.column(index).data_type(), &DataType::Int32);
    }
    assert_eq!(batch.column(4).data_type(), &DataType::Float64);
    assert_eq!(batch.column(5).data_type(), &DataType::Float64);
    let row_numbers = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let ranks = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let dense_ranks = batch
        .column(3)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let percent_ranks = batch
        .column(4)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    let cumulative_distributions = batch
        .column(5)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    let buckets = batch
        .column(6)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();

    for (row, id) in ids.values().iter().enumerate() {
        let expected = match id {
            1 => (1, 1, 1, 0.0, 0.25, 1),
            2 | 3 => (
                if *id == 2 { 2 } else { 3 },
                2,
                2,
                1.0 / 3.0,
                0.75,
                if *id == 2 { 1 } else { 2 },
            ),
            4 => (4, 4, 3, 1.0, 1.0, 3),
            5 => (1, 1, 1, 0.0, 1.0, 1),
            other => panic!("unexpected row id {other}"),
        };
        assert_eq!(row_numbers.value(row), expected.0);
        assert_eq!(ranks.value(row), expected.1);
        assert_eq!(dense_ranks.value(row), expected.2);
        assert_eq!(percent_ranks.value(row), expected.3);
        assert_eq!(cumulative_distributions.value(row), expected.4);
        assert_eq!(buckets.value(row), expected.5);
    }
}
