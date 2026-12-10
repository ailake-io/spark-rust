use datafusion::arrow::array::{Array, Int64Array};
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

fn array_position(array: &str, value: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "array_position".to_owned(),
                arguments: vec![attribute(array), attribute(value)],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

#[tokio::test]
async fn connect_array_position_matches_spark_positions_nulls_and_nan() {
    let input = sql_relation(
        "SELECT \
            array(CAST(312 AS INT), CAST(773 AS INT), CAST(708 AS INT), CAST(708 AS INT)) AS duplicates, \
            array(CAST(1 AS INT), CAST(NULL AS INT), CAST(3 AS INT)) AS with_null, \
            CAST(708 AS INT) AS found, CAST(2 AS INT) AS missing_value, \
            CAST(3 AS INT) AS after_null, CAST(NULL AS INT) AS null_value, \
            array(CAST(1.0 AS DOUBLE), CAST('NaN' AS DOUBLE)) AS floating, \
            CAST('NaN' AS DOUBLE) AS nan_value, \
            CAST(NULL AS ARRAY<INT>) AS null_array, \
            CAST(array() AS ARRAY<INT>) AS empty_array, \
            array(CAST(NULL AS INT)) AS all_null_array, \
            array( \
                named_struct('id', CAST(1 AS INT), 'label', 'first'), \
                named_struct('id', CAST(2 AS INT), 'label', CAST(NULL AS STRING)) \
            ) AS struct_array, \
            named_struct('id', CAST(2 AS INT), 'label', CAST(NULL AS STRING)) AS struct_needle",
    );
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![
                        array_position("duplicates", "found"),
                        array_position("with_null", "after_null"),
                        array_position("with_null", "missing_value"),
                        array_position("with_null", "null_value"),
                        array_position("floating", "nan_value"),
                        array_position("null_array", "found"),
                        array_position("empty_array", "found"),
                        array_position("all_null_array", "missing_value"),
                        array_position("struct_array", "struct_needle"),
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
        .expect("Connect should execute array_position");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("array_position returns LONG")
        })
        .collect::<Vec<_>>();

    assert_eq!(values[0].value(0), 3);
    assert_eq!(values[1].value(0), 3);
    assert_eq!(values[2].value(0), 0);
    assert!(values[3].is_null(0));
    assert_eq!(values[4].value(0), 2);
    assert!(values[5].is_null(0));
    assert_eq!(values[6].value(0), 0);
    assert_eq!(values[7].value(0), 0);
    assert_eq!(values[8].value(0), 2);
}
