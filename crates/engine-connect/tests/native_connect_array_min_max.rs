use datafusion::arrow::array::{Array, Float64Array, Int32Array, StringArray};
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

fn function(name: &str, input: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![attribute(input)],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

#[tokio::test]
async fn connect_array_min_max_match_spark_null_ordering_and_nan() {
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(sql_relation(
                        "SELECT \
                            array(CAST(3 AS INT), CAST(NULL AS INT), CAST(-1 AS INT)) AS integers, \
                            CAST(array() AS ARRAY<INT>) AS empty, \
                            CAST(NULL AS ARRAY<INT>) AS missing, \
                            array(CAST('NaN' AS DOUBLE), CAST(1.0 AS DOUBLE)) AS doubles, \
                            array('z', 'a', 'm') AS words",
                    ))),
                    expressions: vec![
                        function("array_min", "integers"),
                        function("array_max", "integers"),
                        function("array_min", "empty"),
                        function("array_max", "missing"),
                        function("array_min", "doubles"),
                        function("array_max", "doubles"),
                        function("array_min", "words"),
                        function("array_max", "words"),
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
        .expect("Connect should execute array_min/array_max natively");

    let batch = &batches[0];
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("INT result")
            .value(0),
        -1
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("INT result")
            .value(0),
        3
    );
    assert!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("INT result")
            .is_null(0)
    );
    assert!(
        batch
            .column(3)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("INT result")
            .is_null(0)
    );
    assert_eq!(
        batch
            .column(4)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("DOUBLE result")
            .value(0),
        1.0
    );
    assert!(
        batch
            .column(5)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("DOUBLE result")
            .value(0)
            .is_nan()
    );
    assert_eq!(
        batch
            .column(6)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("STRING result")
            .value(0),
        "a"
    );
    assert_eq!(
        batch
            .column(7)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("STRING result")
            .value(0),
        "z"
    );
}
