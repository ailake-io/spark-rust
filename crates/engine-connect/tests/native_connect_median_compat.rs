use datafusion::arrow::array::{Array, Decimal128Array, Float64Array};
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

fn function(name: &str, column: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![attribute(column)],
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

fn median_plan(input: proto::Relation) -> proto::Plan {
    let aggregate = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                aggregate_expressions: vec![
                    alias(function("median", "int_value"), "int_median"),
                    alias(function("median", "decimal_value"), "decimal_median"),
                    alias(function("median", "null_value"), "null_median"),
                ],
                ..Default::default()
            },
        ))),
    };
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(aggregate)),
    }
}

#[tokio::test]
async fn connect_median_matches_numeric_interpolation_and_null_behavior() {
    let input = sql_relation(
        "SELECT CAST(0 AS INT) AS int_value, CAST('1.20' AS DECIMAL(5, 2)) AS decimal_value, CAST(NULL AS INT) AS null_value \
         UNION ALL SELECT CAST(10 AS INT), CAST('2.30' AS DECIMAL(5, 2)), CAST(NULL AS INT)",
    );
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(median_plan(input)),
            ..Default::default()
        })
        .await
        .expect("Connect Aggregate should execute native median");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Float64);
    let median = batch
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("median(INT) returns DOUBLE");
    assert_eq!(median.value(0), 5.0);

    assert_eq!(batch.column(1).data_type(), &DataType::Decimal128(5, 2));
    let decimal = batch
        .column(1)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("median(DECIMAL) preserves its decimal type");
    assert_eq!(decimal.value(0), 175);

    let null = batch
        .column(2)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("median(INT) returns DOUBLE");
    assert!(null.is_null(0));
}
