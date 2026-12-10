use datafusion::arrow::array::{Array, Decimal128Array, Int64Array};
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

fn sum_plan(input: proto::Relation) -> proto::Plan {
    let aggregate = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                aggregate_expressions: vec![
                    alias(function("sum", "int_value"), "int_total"),
                    alias(function("sum", "decimal_value"), "decimal_total"),
                    alias(function("sum", "null_value"), "null_total"),
                ],
                ..Default::default()
            },
        ))),
    };
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(aggregate)),
    }
}

async fn execute(input: proto::Relation) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(sum_plan(input)),
            ..Default::default()
        })
        .await
        .expect("Connect Aggregate should execute native sum")
}

#[tokio::test]
async fn connect_sum_widens_int_and_decimal_results_and_ignores_null_inputs() {
    let input = sql_relation(
        "SELECT CAST(2 AS INT) AS int_value, \
                CAST('1.20' AS DECIMAL(5, 2)) AS decimal_value, \
                CAST(NULL AS INT) AS null_value \
         UNION ALL SELECT CAST(NULL AS INT), \
                CAST('2.30' AS DECIMAL(5, 2)), CAST(NULL AS INT) \
         UNION ALL SELECT CAST(3 AS INT), \
                CAST(NULL AS DECIMAL(5, 2)), CAST(NULL AS INT)",
    );
    let batches = execute(input).await;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );

    let batch = &batches[0];
    assert_eq!(
        batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["int_total", "decimal_total", "null_total"]
    );
    assert_eq!(batch.column(0).data_type(), &DataType::Int64);
    assert_eq!(batch.column(1).data_type(), &DataType::Decimal128(15, 2));
    assert_eq!(batch.column(2).data_type(), &DataType::Int64);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Spark SUM(INT) returns BIGINT")
            .value(0),
        5
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("Spark SUM(DECIMAL(5,2)) widens precision by ten")
            .value(0),
        350
    );
    assert!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("SUM(INT) returns BIGINT")
            .is_null(0)
    );
}

#[tokio::test]
async fn connect_sum_returns_null_for_empty_global_input() {
    let input = sql_relation(
        "SELECT CAST(NULL AS INT) AS int_value, \
                CAST(NULL AS DECIMAL(5, 2)) AS decimal_value, \
                CAST(NULL AS INT) AS null_value WHERE FALSE",
    );
    let batches = execute(input).await;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Int64);
    assert_eq!(batch.column(1).data_type(), &DataType::Decimal128(15, 2));
    assert_eq!(batch.column(2).data_type(), &DataType::Int64);
    assert!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .is_null(0)
    );
    assert!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap()
            .is_null(0)
    );
    assert!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .is_null(0)
    );
}
