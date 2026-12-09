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

fn transform_values(map_name: &str) -> proto::Expression {
    let body = function("+", vec![attribute("v"), int_literal(5)]);
    let lambda = proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::LambdaFunction(Box::new(
            proto::expression::LambdaFunction {
                function: Some(Box::new(body)),
                arguments: vec![
                    proto::expression::UnresolvedNamedLambdaVariable {
                        name_parts: vec!["k".to_owned()],
                    },
                    proto::expression::UnresolvedNamedLambdaVariable {
                        name_parts: vec!["v".to_owned()],
                    },
                ],
            },
        ))),
    };
    function("transform_values", vec![attribute(map_name), lambda])
}

fn sorted_map_entries(array: &MapArray, row: usize) -> Option<Vec<(i32, Option<i32>)>> {
    if array.is_null(row) {
        return None;
    }
    let start = array.value_offsets()[row] as usize;
    let end = array.value_offsets()[row + 1] as usize;
    let keys = array
        .keys()
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("map keys should preserve INT");
    let values = array
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("transformed values should preserve INT");
    let mut entries = (start..end)
        .map(|index| {
            (
                keys.value(index),
                (!values.is_null(index)).then(|| values.value(index)),
            )
        })
        .collect::<Vec<_>>();
    entries.sort_by_key(|(key, _)| *key);
    Some(entries)
}

#[tokio::test]
async fn connect_transform_values_preserves_keys_and_handles_null_and_empty_maps() {
    let input = sql_relation(
        "SELECT map(2, CAST(NULL AS INT), 1, 10) AS populated, \
                CAST(map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<INT>)) AS MAP<INT, INT>) AS empty_map, \
                CAST(NULL AS MAP<INT, INT>) AS null_map",
    );
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![
                        transform_values("populated"),
                        transform_values("empty_map"),
                        transform_values("null_map"),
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
        .expect("Connect should resolve transform_values with a native Rust lambda");

    let batch = &batches[0];
    for column in batch.columns() {
        assert!(matches!(column.data_type(), DataType::Map(_, _)));
    }
    let maps = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<MapArray>()
                .expect("transform_values should preserve MAP output type")
        })
        .collect::<Vec<_>>();

    assert_eq!(
        sorted_map_entries(maps[0], 0),
        Some(vec![(1, Some(15)), (2, None)]),
        "keys should be preserved and NULL values remain NULL under arithmetic"
    );
    assert_eq!(sorted_map_entries(maps[1], 0), Some(vec![]));
    assert_eq!(sorted_map_entries(maps[2], 0), None);
}
