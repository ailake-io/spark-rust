use datafusion::arrow::array::{Array, Int32Array, MapArray};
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

fn lambda(names: &[&str], body: proto::Expression) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::LambdaFunction(Box::new(
            proto::expression::LambdaFunction {
                function: Some(Box::new(body)),
                arguments: names
                    .iter()
                    .map(|name| proto::expression::UnresolvedNamedLambdaVariable {
                        name_parts: vec![(*name).to_owned()],
                    })
                    .collect(),
            },
        ))),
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

fn map_filter(map_name: &str, predicate: proto::Expression) -> proto::Expression {
    function(
        "map_filter",
        vec![attribute(map_name), lambda(&["k", "v"], predicate)],
    )
}

fn map_i32_i32(array: &MapArray, row: usize) -> Option<Vec<(i32, Option<i32>)>> {
    if array.is_null(row) {
        return None;
    }
    let start = array.value_offsets()[row] as usize;
    let end = array.value_offsets()[row + 1] as usize;
    let keys = array
        .keys()
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("map key type should remain INT");
    let values = array
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("map value type should remain INT");
    Some(
        (start..end)
            .map(|index| {
                (
                    keys.value(index),
                    (!values.is_null(index)).then(|| values.value(index)),
                )
            })
            .collect(),
    )
}

#[tokio::test]
async fn connect_map_filter_matches_spark_null_and_empty_map_semantics() {
    let input = sql_relation(
        "SELECT \
            map(CAST(1 AS INT), CAST(10 AS INT), CAST(2 AS INT), CAST(20 AS INT), CAST(3 AS INT), CAST(30 AS INT)) AS populated, \
            map(CAST(1 AS INT), CAST(NULL AS INT), CAST(2 AS INT), CAST(2 AS INT)) AS null_value, \
            CAST(NULL AS MAP<INT, INT>) AS missing, \
            CAST(map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<INT>)) AS MAP<INT, INT>) AS empty",
    );
    let expressions = vec![
        alias(
            map_filter(
                "populated",
                function(">", vec![attribute("k"), int_literal(1)]),
            ),
            "selected_keys",
        ),
        alias(
            map_filter(
                "null_value",
                function(">", vec![attribute("v"), int_literal(1)]),
            ),
            "null_predicate",
        ),
        alias(
            map_filter("null_value", function("is_null", vec![attribute("v")])),
            "selected_null_value",
        ),
        alias(
            map_filter(
                "missing",
                function(">", vec![attribute("k"), int_literal(1)]),
            ),
            "null_map",
        ),
        alias(
            map_filter("empty", function(">", vec![attribute("k"), int_literal(1)])),
            "empty_map",
        ),
    ];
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
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve and execute map_filter natively");

    let batch = &batches[0];
    let maps = batch
        .columns()
        .iter()
        .map(|column| {
            assert!(matches!(column.data_type(), DataType::Map(_, _)));
            column
                .as_any()
                .downcast_ref::<MapArray>()
                .expect("map_filter should return MAP")
        })
        .collect::<Vec<_>>();

    let mut selected = map_i32_i32(maps[0], 0).expect("populated map should stay non-NULL");
    selected.sort_by_key(|(key, _)| *key);
    assert_eq!(selected, vec![(2, Some(20)), (3, Some(30))]);
    assert_eq!(map_i32_i32(maps[1], 0), Some(vec![(2, Some(2))]));
    assert_eq!(map_i32_i32(maps[2], 0), Some(vec![(1, None)]));
    assert_eq!(map_i32_i32(maps[3], 0), None);
    assert_eq!(map_i32_i32(maps[4], 0), Some(vec![]));
}
