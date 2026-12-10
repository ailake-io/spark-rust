use datafusion::arrow::array::{Array, Float64Array, Int32Array, StringViewArray};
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

fn function(arguments: Vec<proto::Expression>) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "ifnull".to_owned(),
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

#[tokio::test]
async fn connect_ifnull_uses_first_non_null_value_and_common_type() {
    let input = sql_relation(
        "SELECT \
            CAST(NULL AS INT) AS null_int, \
            5 AS int_value, \
            CAST(NULL AS DOUBLE) AS null_double, \
            CAST(NULL AS STRING) AS null_string, \
            'fallback' AS fallback, \
            CAST(2.5 AS DOUBLE) AS double_value",
    );
    let expressions = vec![
        alias(
            function(vec![attribute("null_int"), attribute("int_value")]),
            "null_then_int",
        ),
        alias(
            function(vec![attribute("int_value"), attribute("null_int")]),
            "int_then_null",
        ),
        alias(
            function(vec![attribute("null_int"), attribute("null_double")]),
            "both_null_mixed_numeric",
        ),
        alias(
            function(vec![attribute("int_value"), attribute("double_value")]),
            "mixed_numeric",
        ),
        alias(
            function(vec![attribute("null_string"), attribute("fallback")]),
            "string_fallback",
        ),
    ];
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(root_project(input, expressions)),
            ..Default::default()
        })
        .await
        .expect("Connect should evaluate native ifnull");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 5);
    assert_eq!(batch.column(0).data_type(), &DataType::Int32);
    assert_eq!(batch.column(1).data_type(), &DataType::Int32);
    assert_eq!(batch.column(2).data_type(), &DataType::Float64);
    assert_eq!(batch.column(3).data_type(), &DataType::Float64);
    assert_eq!(batch.column(4).data_type(), &DataType::Utf8View);
    assert!(batch.schema().field(2).is_nullable());

    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0),
        5
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0),
        5
    );
    assert!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .is_null(0)
    );
    assert_eq!(
        batch
            .column(3)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0),
        5.0
    );
    assert_eq!(
        batch
            .column(4)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .value(0),
        "fallback"
    );
}
