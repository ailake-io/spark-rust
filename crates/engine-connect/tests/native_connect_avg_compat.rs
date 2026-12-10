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

fn global_aggregate_plan(
    input: proto::Relation,
    aggregate_expressions: Vec<proto::Expression>,
) -> proto::Plan {
    let aggregate = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                aggregate_expressions,
                ..Default::default()
            },
        ))),
    };
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(aggregate)),
    }
}

async fn execute_avg(input: proto::Relation) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    let expressions = [
        ("avg_int", "int_value"),
        ("avg_decimal", "decimal_value"),
        ("avg_null", "null_value"),
    ]
    .into_iter()
    .map(|(name, column)| alias(function("avg", vec![attribute(column)]), name))
    .collect();
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(global_aggregate_plan(input, expressions)),
            ..Default::default()
        })
        .await
        .expect("avg should execute as a native global Connect aggregate")
}

#[tokio::test]
async fn avg_preserves_spark_int_decimal_and_null_semantics() {
    let input = sql_relation(
        "SELECT * FROM VALUES \
            (CAST(2 AS INT), CAST(1.20 AS DECIMAL(5, 2)), CAST(NULL AS INT)), \
            (CAST(NULL AS INT), CAST(2.30 AS DECIMAL(5, 2)), CAST(NULL AS INT)), \
            (CAST(4 AS INT), CAST(NULL AS DECIMAL(5, 2)), CAST(NULL AS INT)) \
            AS t(int_value, decimal_value, null_value)",
    );
    let batches = execute_avg(input).await;

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    let batch = &batches[0];
    assert_eq!(batch.schema().field(0).name(), "avg_int");
    assert_eq!(batch.schema().field(0).data_type(), &DataType::Float64);
    assert_eq!(batch.schema().field(1).name(), "avg_decimal");
    assert_eq!(
        batch.schema().field(1).data_type(),
        &DataType::Decimal128(9, 6)
    );
    assert_eq!(batch.schema().field(2).name(), "avg_null");
    assert_eq!(batch.schema().field(2).data_type(), &DataType::Float64);

    let avg_int = batch
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("avg(INT) returns DOUBLE");
    assert_eq!(avg_int.value(0), 3.0);

    let avg_decimal = batch
        .column(1)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("avg(DECIMAL(5, 2)) returns DECIMAL(9, 6)");
    assert_eq!(avg_decimal.value(0), 1_750_000);

    let avg_null = batch
        .column(2)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("avg(INT) over all-NULL inputs returns DOUBLE");
    assert!(avg_null.is_null(0));
}

#[tokio::test]
async fn avg_returns_typed_nulls_for_empty_global_aggregation() {
    let input = sql_relation(
        "SELECT CAST(NULL AS INT) AS int_value, \
            CAST(NULL AS DECIMAL(5, 2)) AS decimal_value, \
            CAST(NULL AS INT) AS null_value WHERE FALSE",
    );
    let batches = execute_avg(input).await;

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    let batch = &batches[0];
    assert_eq!(batch.schema().field(0).data_type(), &DataType::Float64);
    assert_eq!(
        batch.schema().field(1).data_type(),
        &DataType::Decimal128(9, 6)
    );
    assert_eq!(batch.schema().field(2).data_type(), &DataType::Float64);

    let avg_int = batch
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("avg(INT) returns DOUBLE");
    let avg_decimal = batch
        .column(1)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("avg(DECIMAL(5, 2)) returns DECIMAL(9, 6)");
    let avg_null = batch
        .column(2)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("avg(INT) returns DOUBLE");
    assert!(avg_int.is_null(0));
    assert!(avg_decimal.is_null(0));
    assert!(avg_null.is_null(0));
}

#[tokio::test]
async fn try_avg_preserves_spark_result_types_through_connect() {
    let input = sql_relation(
        "SELECT CAST(2 AS INT) AS int_value, CAST(1.20 AS DECIMAL(5, 2)) AS decimal_value \
         UNION ALL SELECT CAST(4 AS INT), CAST(2.30 AS DECIMAL(5, 2))",
    );
    let expressions = vec![
        alias(function("try_avg", vec![attribute("int_value")]), "avg_int"),
        alias(
            function("try_avg", vec![attribute("decimal_value")]),
            "avg_decimal",
        ),
    ];
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(global_aggregate_plan(input, expressions)),
            ..Default::default()
        })
        .await
        .expect("try_avg should execute as a native Connect aggregate");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Float64);
    assert_eq!(batch.column(1).data_type(), &DataType::Decimal128(9, 6));
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0),
        3.0
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap()
            .value(0),
        1_750_000
    );
}

#[tokio::test]
async fn grouped_avg_skips_nulls_and_preserves_decimal_output_type() {
    let input = sql_relation(
        "SELECT CAST(1 AS INT) AS grp, CAST(2 AS INT) AS int_value, CAST(1.20 AS DECIMAL(5, 2)) AS decimal_value \
         UNION ALL SELECT CAST(1 AS INT), CAST(4 AS INT), CAST(2.30 AS DECIMAL(5, 2)) \
         UNION ALL SELECT CAST(1 AS INT), CAST(NULL AS INT), CAST(NULL AS DECIMAL(5, 2)) \
         UNION ALL SELECT CAST(2 AS INT), CAST(NULL AS INT), CAST(NULL AS DECIMAL(5, 2)) \
         UNION ALL SELECT CAST(2 AS INT), CAST(6 AS INT), CAST(NULL AS DECIMAL(5, 2)) \
         UNION ALL SELECT CAST(3 AS INT), CAST(NULL AS INT), CAST(NULL AS DECIMAL(5, 2))",
    );
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                grouping_expressions: vec![attribute("grp")],
                aggregate_expressions: vec![
                    alias(function("avg", vec![attribute("int_value")]), "avg_int"),
                    alias(
                        function("avg", vec![attribute("decimal_value")]),
                        "avg_decimal",
                    ),
                ],
                ..Default::default()
            },
        ))),
    };
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(relation)),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("avg should execute over grouped Connect input");

    let mut groups = std::collections::HashMap::new();
    for batch in &batches {
        assert_eq!(batch.schema().field(0).data_type(), &DataType::Int32);
        assert_eq!(batch.schema().field(1).data_type(), &DataType::Float64);
        assert_eq!(
            batch.schema().field(2).data_type(),
            &DataType::Decimal128(9, 6)
        );
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int32Array>()
            .expect("group key should be INT");
        let int_averages = batch
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("avg(INT) returns DOUBLE");
        let decimal_averages = batch
            .column(2)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("avg(DECIMAL(5, 2)) returns DECIMAL(9, 6)");
        for row in 0..batch.num_rows() {
            groups.insert(
                keys.value(row),
                (
                    (!int_averages.is_null(row)).then(|| int_averages.value(row)),
                    (!decimal_averages.is_null(row)).then(|| decimal_averages.value(row)),
                ),
            );
        }
    }
    assert_eq!(groups.get(&1), Some(&(Some(3.0), Some(1_750_000))));
    assert_eq!(groups.get(&2), Some(&(Some(6.0), None)));
    assert_eq!(groups.get(&3), Some(&(None, None)));
}
