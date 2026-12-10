use datafusion::arrow::array::{Array, Int32Array, ListArray};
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

fn lambda(body: proto::Expression, arguments: &[&str]) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::LambdaFunction(Box::new(
            proto::expression::LambdaFunction {
                function: Some(Box::new(body)),
                arguments: arguments
                    .iter()
                    .map(|name| proto::expression::UnresolvedNamedLambdaVariable {
                        name_parts: vec![(*name).to_owned()],
                    })
                    .collect(),
            },
        ))),
    }
}

fn cast_to_int(expression: proto::Expression) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Cast(Box::new(
            proto::expression::Cast {
                expr: Some(Box::new(expression)),
                cast_to_type: Some(proto::expression::cast::CastToType::Type(proto::DataType {
                    kind: Some(proto::data_type::Kind::Integer(proto::data_type::Integer {
                        type_variation_reference: 0,
                    })),
                })),
                eval_mode: 0,
            },
        ))),
    }
}

fn root_project(input: proto::Relation, expressions: Vec<proto::Expression>) -> proto::Plan {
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

fn array_values(array: &ListArray, row: usize) -> Vec<Option<i32>> {
    let array_values = array.value(row);
    let values = array_values
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("array_sort should preserve INT elements");
    (0..values.len())
        .map(|index| (!values.is_null(index)).then(|| values.value(index)))
        .collect()
}

#[tokio::test]
async fn connect_array_sort_default_orders_values_and_places_nulls_last() {
    let input = sql_relation(
        "SELECT \
            array(CAST(3 AS INT), CAST(NULL AS INT), CAST(1 AS INT), CAST(2 AS INT)) AS unsorted, \
            CAST(array() AS ARRAY<INT>) AS empty, \
            CAST(NULL AS ARRAY<INT>) AS missing",
    );
    let expressions = vec![
        alias(
            function("array_sort", vec![attribute("unsorted")]),
            "sorted",
        ),
        alias(
            function("array_sort", vec![attribute("empty")]),
            "sorted_empty",
        ),
        alias(
            function("array_sort", vec![attribute("missing")]),
            "sorted_null",
        ),
    ];
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(root_project(input, expressions)),
            ..Default::default()
        })
        .await
        .expect("Connect should run array_sort's default ordering");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 3);
    for column in batch.columns() {
        assert!(matches!(column.data_type(), DataType::List(_)));
    }
    let arrays = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("array_sort should return ARRAY")
        })
        .collect::<Vec<_>>();
    assert_eq!(
        array_values(arrays[0], 0),
        vec![Some(1), Some(2), Some(3), None]
    );
    assert!(array_values(arrays[1], 0).is_empty());
    assert!(arrays[2].is_null(0));
}

#[tokio::test]
async fn connect_array_sort_accepts_descending_two_argument_comparator() {
    let input =
        sql_relation("SELECT array(CAST(1 AS INT), CAST(3 AS INT), CAST(2 AS INT)) AS values");
    let descending = lambda(
        cast_to_int(function(
            "-",
            vec![attribute("right_value"), attribute("left_value")],
        )),
        &["left_value", "right_value"],
    );
    let expression = alias(
        function("array_sort", vec![attribute("values"), descending]),
        "descending_values",
    );
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(root_project(input, vec![expression])),
            ..Default::default()
        })
        .await
        .expect("Connect should serialize and execute a two-argument comparator lambda");

    let arrays = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_sort should return ARRAY");
    assert_eq!(array_values(arrays, 0), vec![Some(3), Some(2), Some(1)]);
}

#[tokio::test]
async fn connect_array_sort_rejects_comparator_that_does_not_return_int() {
    let input = sql_relation("SELECT array(1, 2) AS values");
    let invalid_comparator = lambda(
        function(">", vec![attribute("left_value"), attribute("right_value")]),
        &["left_value", "right_value"],
    );
    let expression = function("array_sort", vec![attribute("values"), invalid_comparator]);
    let result = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(root_project(input, vec![expression])),
            ..Default::default()
        })
        .await;

    let error = result.expect_err("boolean array_sort comparator should be rejected");
    assert!(
        error.to_string().contains("comparator must return INT"),
        "{error}"
    );
}

#[tokio::test]
async fn connect_array_sort_comparator_controls_null_element_order() {
    let input = sql_relation(
        "SELECT array_sort(array(CAST(3 AS INT), CAST(NULL AS INT), CAST(1 AS INT)), \
            (left, right) -> CASE WHEN left IS NULL AND right IS NULL THEN CAST(0 AS INT) \
            WHEN left IS NULL THEN CAST(-1 AS INT) WHEN right IS NULL THEN CAST(1 AS INT) \
            WHEN left < right THEN CAST(-1 AS INT) WHEN left > right THEN CAST(1 AS INT) \
            ELSE CAST(0 AS INT) END) AS sorted",
    );
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(input)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect SQL should apply a custom NULL element comparator");

    let values = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_sort should return ARRAY")
        .value(0);
    let values = values
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("array_sort should preserve INT elements");
    assert!(values.is_null(0));
    assert_eq!(values.value(1), 1);
    assert_eq!(values.value(2), 3);
}
