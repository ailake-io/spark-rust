use datafusion::arrow::array::{Array, Int32Array, ListArray};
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

#[tokio::test]
async fn connect_array_append_and_prepend_preserve_order_and_nulls() {
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(sql_relation(
                        "SELECT array(CAST(1 AS INT), CAST(NULL AS INT)) AS values, CAST(3 AS INT) AS appended, CAST(0 AS INT) AS prepended, CAST(4 AS BIGINT) AS wide_appended, CAST(0 AS BIGINT) AS wide_prepended",
                    ))),
                    expressions: vec![
                        function(
                            "array_append",
                            vec![attribute("values"), attribute("appended")],
                        ),
                        function(
                            "array_prepend",
                            vec![attribute("values"), attribute("prepended")],
                        ),
                        function(
                            "array_append",
                            vec![
                                attribute("values"),
                                attribute("wide_appended"),
                            ],
                        ),
                        function(
                            "array_prepend",
                            vec![
                                attribute("values"),
                                attribute("wide_prepended"),
                            ],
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
        .expect("Connect should resolve array_append and array_prepend");

    let batch = &batches[0];
    let appended = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_append returns ARRAY")
        .value(0);
    let appended = appended
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT array");
    assert_eq!(appended.len(), 3);
    assert!(appended.is_null(1));
    assert_eq!(appended.value(2), 3);
    let prepended = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array_prepend returns ARRAY")
        .value(0);
    let prepended = prepended
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT array");
    assert_eq!(prepended.len(), 3);
    assert_eq!(prepended.value(0), 0);
    assert!(prepended.is_null(2));

    for (index, expected) in [(2, &[1_i64, 0, 4][..]), (3, &[0_i64, 1, 0][..])] {
        let array = batch
            .column(index)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let values = array.value(0);
        let values = values
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .unwrap();
        assert_eq!(values.values(), expected);
        assert_eq!(values.is_null(if index == 2 { 1 } else { 2 }), true);
    }
}
