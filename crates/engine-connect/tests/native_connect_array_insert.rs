use datafusion::arrow::array::{Array, Int32Array, ListArray};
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

fn array_insert(array: &str, position: &str, value: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "array_insert".to_owned(),
                arguments: vec![attribute(array), attribute(position), attribute(value)],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

fn values(array: &ListArray, row: usize) -> Vec<Option<i32>> {
    let child = array.value(row);
    let values = child
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("array_insert returns INT elements");
    (0..values.len())
        .map(|index| (!values.is_null(index)).then(|| values.value(index)))
        .collect()
}

#[tokio::test]
async fn connect_array_insert_matches_spark_positive_and_negative_positions() {
    let input = sql_relation(
        "SELECT \
            array(CAST(1 AS INT), CAST(2 AS INT), CAST(3 AS INT), CAST(4 AS INT)) AS source, \
            CAST(2 AS INT) AS middle, CAST(7 AS INT) AS positive_padding, \
            CAST(-1 AS INT) AS after_last, CAST(-4 AS INT) AS negative_position, \
            CAST(-5 AS INT) AS negative_boundary, CAST(-6 AS INT) AS negative_padding, \
            CAST(9 AS INT) AS item",
    );
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![
                        array_insert("source", "middle", "item"),
                        array_insert("source", "positive_padding", "item"),
                        array_insert("source", "after_last", "item"),
                        array_insert("source", "negative_position", "item"),
                        array_insert("source", "negative_boundary", "item"),
                        array_insert("source", "negative_padding", "item"),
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
        .expect("Connect should execute array_insert");

    let batch = &batches[0];
    let arrays = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("array_insert returns ARRAY")
        })
        .collect::<Vec<_>>();
    assert_eq!(
        values(arrays[0], 0),
        [Some(1), Some(9), Some(2), Some(3), Some(4)]
    );
    assert_eq!(
        values(arrays[1], 0),
        [Some(1), Some(2), Some(3), Some(4), None, None, Some(9)]
    );
    assert_eq!(
        values(arrays[2], 0),
        [Some(1), Some(2), Some(3), Some(4), Some(9)]
    );
    assert_eq!(
        values(arrays[3], 0),
        [Some(1), Some(9), Some(2), Some(3), Some(4)]
    );
    assert_eq!(
        values(arrays[4], 0),
        [Some(9), Some(1), Some(2), Some(3), Some(4)]
    );
    assert_eq!(
        values(arrays[5], 0),
        // Spark 4.3: the item first, then the padding.
        [Some(9), None, Some(1), Some(2), Some(3), Some(4)]
    );
}
