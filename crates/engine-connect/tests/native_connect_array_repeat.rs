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

fn array_repeat(element: &str, count: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "array_repeat".to_owned(),
                arguments: vec![attribute(element), attribute(count)],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

#[tokio::test]
async fn connect_array_repeat_matches_spark_counts_and_null_semantics() {
    let input = sql_relation(
        "SELECT CAST(7 AS INT) AS seven, CAST(3 AS BIGINT) AS positive_count, \
            CAST(0 AS INT) AS zero_count, CAST(-2 AS INT) AS negative_count, \
            CAST(NULL AS INT) AS null_element, CAST(NULL AS INT) AS null_count",
    );
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![
                        array_repeat("seven", "positive_count"),
                        array_repeat("seven", "zero_count"),
                        array_repeat("seven", "negative_count"),
                        array_repeat("null_element", "zero_count"),
                        array_repeat("null_element", "positive_count"),
                        array_repeat("seven", "null_count"),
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
        .expect("Connect should execute array_repeat");
    let batch = &batches[0];
    let arrays = batch
        .columns()
        .iter()
        .map(|column| {
            assert!(matches!(column.data_type(), DataType::List(_)));
            column
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("array_repeat returns ARRAY")
        })
        .collect::<Vec<_>>();

    let repeated = arrays[0];
    assert_eq!(repeated.value_length(0), 3);
    let values = repeated
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(values.values(), &[7, 7, 7]);
    assert_eq!(arrays[1].value_length(0), 0);
    assert_eq!(arrays[2].value_length(0), 0);
    assert_eq!(arrays[3].value_length(0), 0);
    assert_eq!(arrays[4].value_length(0), 3);
    let null_elements = arrays[4]
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert!((0..3).all(|index| null_elements.is_null(index)));
    assert!(arrays[5].is_null(0));
}
