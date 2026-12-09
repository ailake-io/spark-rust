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

fn map_zip_with(left: &str, right: &str) -> proto::Expression {
    let body = function("+", vec![attribute("left_value"), attribute("right_value")]);
    let lambda = proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::LambdaFunction(Box::new(
            proto::expression::LambdaFunction {
                function: Some(Box::new(body)),
                arguments: vec!["key", "left_value", "right_value"]
                    .into_iter()
                    .map(|name| proto::expression::UnresolvedNamedLambdaVariable {
                        name_parts: vec![name.to_owned()],
                    })
                    .collect(),
            },
        ))),
    };
    function(
        "map_zip_with",
        vec![attribute(left), attribute(right), lambda],
    )
}

fn entries(array: &MapArray, row: usize) -> Option<Vec<(i32, Option<i32>)>> {
    if array.is_null(row) {
        return None;
    }
    let keys = array
        .keys()
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("map_zip_with should preserve INT map keys");
    let values = array
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("map_zip_with should preserve INT map values");
    let start = array.value_offsets()[row] as usize;
    let end = array.value_offsets()[row + 1] as usize;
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
async fn connect_map_zip_with_unions_keys_and_passes_missing_values_as_null() {
    let input = sql_relation(
        "SELECT map(1, 10, 2, 20, 4, CAST(NULL AS INT)) AS left_map, \
                map(2, 2, 3, 3, 4, 4) AS right_map, \
                CAST(NULL AS MAP<INT, INT>) AS null_map, \
                map_from_arrays(CAST(array() AS ARRAY<INT>), CAST(array() AS ARRAY<INT>)) AS empty_map",
    );
    let expressions = vec![
        map_zip_with("left_map", "right_map"),
        map_zip_with("null_map", "right_map"),
        map_zip_with("empty_map", "right_map"),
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
        .expect("Connect should resolve map_zip_with with a three-argument lambda");

    let batch = &batches[0];
    assert!(
        batch
            .columns()
            .iter()
            .all(|column| matches!(column.data_type(), DataType::Map(_, _)))
    );
    let maps = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<MapArray>()
                .expect("map_zip_with should return MAP")
        })
        .collect::<Vec<_>>();

    let mut populated = entries(maps[0], 0).expect("non-NULL maps should return a map");
    populated.sort_by_key(|(key, _)| *key);
    assert_eq!(
        populated,
        vec![(1, None), (2, Some(22)), (3, None), (4, None)]
    );

    assert_eq!(entries(maps[1], 0), None, "a NULL input map returns NULL");

    let mut from_empty = entries(maps[2], 0).expect("empty map zipped with a map returns a map");
    from_empty.sort_by_key(|(key, _)| *key);
    assert_eq!(from_empty, vec![(2, None), (3, None), (4, None)]);
}
