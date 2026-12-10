use datafusion::arrow::array::{Array, Float64Array, Int32Array, ListArray, StringArray};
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

fn double_literal(value: f64) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: None,
                literal_type: Some(proto::expression::literal::LiteralType::Double(value)),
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

fn array_percentiles() -> proto::Expression {
    function(
        "array",
        vec![
            double_literal(0.0),
            double_literal(0.5),
            double_literal(1.0),
        ],
    )
}

fn aggregate_plan(
    input: proto::Relation,
    function_name: &str,
    accuracy: Option<i32>,
) -> proto::Plan {
    let mut arguments = vec![attribute("value"), array_percentiles()];
    if let Some(accuracy) = accuracy {
        arguments.push(int_literal(accuracy));
    }
    let aggregate = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                grouping_expressions: vec![attribute("group_id")],
                aggregate_expressions: vec![alias(function(function_name, arguments), "quantiles")],
                ..Default::default()
            },
        ))),
    };
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(aggregate)),
    }
}

async fn execute(
    function_name: &str,
    accuracy: Option<i32>,
) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(aggregate_plan(
                sql_relation(
                    "SELECT * FROM VALUES ('a', 1), ('a', 2), ('a', 3) AS t(group_id, value)",
                ),
                function_name,
                accuracy,
            )),
            ..Default::default()
        })
        .await
        .expect("single percentile aggregate should execute")
}

#[tokio::test]
async fn connect_exact_percentile_array_preserves_double_output_type() {
    let batches = execute("percentile", None).await;
    let batch = &batches[0];
    let quantiles = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("percentile(array) returns an array");
    assert!(matches!(
        quantiles.data_type(),
        DataType::List(field) if field.data_type() == &DataType::Float64
    ));
    let values = quantiles
        .values()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(values.values(), &[1.0, 2.0, 3.0]);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "a"
    );
}

#[tokio::test]
async fn connect_approx_percentile_array_preserves_input_output_type() {
    let batches = execute("approx_percentile", Some(100)).await;
    let batch = &batches[0];
    let quantiles = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("approx_percentile(array) returns an array");
    assert!(matches!(
        quantiles.data_type(),
        DataType::List(field) if field.data_type() == &DataType::Int32
    ));
    let values = quantiles
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(values.values(), &[1, 2, 3]);
}
