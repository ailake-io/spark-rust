use datafusion::arrow::array::{Array, Float64Array, Int32Array, ListArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use engine_connect::{ConnectSession, proto};
use std::collections::HashMap;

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

fn double_literal(value: f64) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: None,
                literal_type: Some(proto::expression::literal::LiteralType::Double(value)),
            },
        )),
    }
}

fn int_literal(value: i32) -> proto::Expression {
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

fn grouped_aggregate_plan(input: proto::Relation) -> proto::Plan {
    let expressions = vec![
        alias(
            function(
                "percentile",
                vec![
                    attribute("value"),
                    double_literal(0.5),
                    attribute("frequency"),
                ],
            ),
            "exact_median",
        ),
        alias(
            function(
                "percentile",
                vec![
                    attribute("value"),
                    function("array", vec![double_literal(0.25), double_literal(0.75)]),
                    attribute("frequency"),
                ],
            ),
            "exact_quartiles",
        ),
        alias(
            function(
                "percentile",
                vec![
                    attribute("value"),
                    function("array", vec![double_literal(0.0), double_literal(1.0)]),
                    attribute("frequency"),
                ],
            ),
            "exact_bounds",
        ),
        alias(
            function(
                "approx_percentile",
                vec![attribute("value"), double_literal(0.5), int_literal(100)],
            ),
            "approx_median",
        ),
        alias(
            function(
                "approx_percentile",
                vec![attribute("value"), double_literal(0.5), int_literal(1)],
            ),
            "approx_median_min_accuracy",
        ),
        alias(
            function(
                "percentile_approx",
                vec![attribute("value"), double_literal(0.5), int_literal(100)],
            ),
            "percentile_approx_median",
        ),
        alias(
            function(
                "percentile_approx",
                vec![
                    attribute("value"),
                    function(
                        "array",
                        vec![
                            double_literal(0.0),
                            double_literal(0.5),
                            double_literal(1.0),
                        ],
                    ),
                    int_literal(100),
                ],
            ),
            "approx_quantiles",
        ),
    ];
    let aggregate = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                grouping_expressions: vec![attribute("group_id")],
                aggregate_expressions: expressions,
                ..Default::default()
            },
        ))),
    };
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(aggregate)),
    }
}

#[tokio::test]
async fn connect_aggregate_resolves_percentile_aliases_arrays_frequency_and_null_groups() {
    let input = sql_relation(
        "SELECT * FROM VALUES \
            ('a', 0, 2), ('a', 10, 1), ('a', 20, 1), ('a', 30, 1), ('a', 40, 1), \
            ('a', CAST(NULL AS INT), 2), ('b', 0, 1), ('b', 10, 3), \
            ('c', CAST(NULL AS INT), 1), ('d', 123, 0), \
            ('e', 456, CAST(NULL AS INT)) \
         AS t(group_id, value, frequency)",
    );
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(grouped_aggregate_plan(input)),
            ..Default::default()
        })
        .await
        .expect("Spark Connect aggregate should resolve percentile built-ins");

    let mut groups = HashMap::new();
    for batch in &batches {
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            [
                "group_id",
                "exact_median",
                "exact_quartiles",
                "exact_bounds",
                "approx_median",
                "approx_median_min_accuracy",
                "percentile_approx_median",
                "approx_quantiles"
            ]
        );
        assert_eq!(batch.column(1).data_type(), &DataType::Float64);
        assert!(
            matches!(batch.column(2).data_type(), DataType::List(field) if field.data_type() == &DataType::Float64)
        );
        assert!(
            matches!(batch.column(3).data_type(), DataType::List(field) if field.data_type() == &DataType::Float64)
        );
        assert_eq!(batch.column(4).data_type(), &DataType::Int32);
        assert_eq!(batch.column(5).data_type(), &DataType::Int32);
        assert_eq!(batch.column(6).data_type(), &DataType::Int32);
        assert!(
            matches!(batch.column(7).data_type(), DataType::List(field) if field.data_type() == &DataType::Int32)
        );

        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let exact = batch
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let exact_array = batch
            .column(2)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let exact_bounds_array = batch
            .column(3)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let approx = batch
            .column(4)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let approx_low = batch
            .column(5)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let alias = batch
            .column(6)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let approx_array = batch
            .column(7)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            let exact_quartiles = if exact_array.is_null(row) {
                None
            } else {
                let values = exact_array.value(row);
                let values = values.as_any().downcast_ref::<Float64Array>().unwrap();
                Some((values.value(0), values.value(1)))
            };
            let approx_quantiles = if approx_array.is_null(row) {
                None
            } else {
                let values = approx_array.value(row);
                let values = values.as_any().downcast_ref::<Int32Array>().unwrap();
                Some((values.value(0), values.value(1), values.value(2)))
            };
            let exact_bounds = if exact_bounds_array.is_null(row) {
                None
            } else {
                let values = exact_bounds_array.value(row);
                let values = values.as_any().downcast_ref::<Float64Array>().unwrap();
                Some((values.value(0), values.value(1)))
            };
            groups.insert(
                ids.value(row).to_owned(),
                (
                    (!exact.is_null(row)).then(|| exact.value(row)),
                    exact_quartiles,
                    exact_bounds,
                    (!approx.is_null(row)).then(|| approx.value(row)),
                    (!approx_low.is_null(row)).then(|| approx_low.value(row)),
                    (!alias.is_null(row)).then(|| alias.value(row)),
                    approx_quantiles,
                ),
            );
        }
    }

    assert_eq!(groups.len(), 5);
    assert_eq!(groups["a"].0, Some(15.0));
    assert_eq!(groups["a"].1, Some((2.5, 27.5)));
    assert_eq!(
        groups["a"].2,
        Some((0.0, 40.0)),
        "exact percentile supports both endpoints"
    );
    assert_eq!(groups["a"].3, Some(20));
    assert!((0..=40).contains(&groups["a"].4.unwrap()));
    assert_eq!(
        groups["a"].3, groups["a"].5,
        "approximate alias results should match"
    );
    assert_eq!(groups["a"].6, Some((0, 20, 40)));
    assert_eq!(groups["b"].0, Some(10.0));
    assert_eq!(groups["b"].1, Some((7.5, 10.0)));
    assert_eq!(groups["b"].2, Some((0.0, 10.0)));
    assert!((0..=10).contains(&groups["b"].4.unwrap()));
    assert_eq!(groups["b"].3, groups["b"].5);
    assert_eq!(groups["c"].0, None);
    assert_eq!(groups["c"].1, None);
    assert_eq!(groups["c"].2, None);
    assert_eq!(groups["c"].3, None);
    assert_eq!(groups["c"].4, None);
    assert_eq!(groups["c"].5, None);
    assert_eq!(groups["c"].6, None);
    assert_eq!(
        groups["d"].0, None,
        "zero frequency contributes no exact values"
    );
    assert_eq!(groups["d"].3, Some(123));
    assert_eq!(
        groups["e"].0, None,
        "NULL frequency contributes no exact values"
    );
    assert_eq!(groups["e"].3, Some(456));
}
