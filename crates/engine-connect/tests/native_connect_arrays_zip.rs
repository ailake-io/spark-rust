use datafusion::arrow::array::{Array, Int32Array, ListArray, StringArray, StructArray};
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

fn arrays_zip(left: &str, right: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "arrays_zip".to_owned(),
                arguments: vec![attribute(left), attribute(right)],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

#[tokio::test]
async fn connect_arrays_zip_pads_short_arrays_and_propagates_null_arrays() {
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(sql_relation(
                        "SELECT \
                            array(CAST(10 AS INT), CAST(NULL AS INT), CAST(30 AS INT)) AS left_values, \
                            array('a') AS right_values, \
                            CAST(NULL AS ARRAY<STRING>) AS missing",
                    ))),
                    expressions: vec![
                        arrays_zip("left_values", "right_values"),
                        arrays_zip("left_values", "missing"),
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
        .expect("Connect should execute arrays_zip");

    let batch = &batches[0];
    let zipped = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("arrays_zip returns ARRAY")
        .value(0);
    let zipped = zipped
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("arrays_zip elements are STRUCTs");
    assert_eq!(zipped.len(), 3);
    // Spark preserves named input columns in the output struct fields.
    assert_eq!(zipped.column_names(), vec!["left_values", "right_values"]);

    let integers = zipped
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("first array field is INT");
    let strings = zipped
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("second array field is STRING");
    assert_eq!(integers.value(0), 10);
    assert_eq!(strings.value(0), "a");
    assert!(integers.is_null(1));
    assert!(strings.is_null(1));
    assert_eq!(integers.value(2), 30);
    assert!(strings.is_null(2));

    let null_input = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("arrays_zip returns ARRAY");
    assert!(null_input.is_null(0));
}
