use datafusion::arrow::array::{Array, Float64Array, Int64Array};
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

async fn execute_aggregate(
    input: proto::Relation,
) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    let expressions = vec![
        alias(function("count", vec![]), "row_count"),
        alias(
            function("count", vec![attribute("value")]),
            "non_null_count",
        ),
        alias(function("sum", vec![attribute("value")]), "total"),
        alias(function("avg", vec![attribute("value")]), "mean_value"),
    ];
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(global_aggregate_plan(input, expressions)),
            ..Default::default()
        })
        .await
        .expect("DataFrame.agg should execute global native aggregates")
}

#[tokio::test]
async fn dataframe_agg_runs_multiple_global_aggregates_with_aliases_and_nulls() {
    let input = sql_relation(
        "SELECT * FROM VALUES \
            (CAST(2 AS INT)), (CAST(NULL AS INT)), (CAST(3 AS INT)) AS t(value)",
    );
    let batches = execute_aggregate(input).await;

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
        ["row_count", "non_null_count", "total", "mean_value"]
    );
    assert_eq!(batch.column(0).data_type(), &DataType::Int64);
    assert_eq!(batch.column(1).data_type(), &DataType::Int64);
    assert_eq!(batch.column(2).data_type(), &DataType::Int64);
    assert_eq!(batch.column(3).data_type(), &DataType::Float64);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count(*) returns BIGINT")
            .value(0),
        3
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count(value) returns BIGINT")
            .value(0),
        2
    );
    assert_eq!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum(INT) returns BIGINT")
            .value(0),
        5
    );
    assert_eq!(
        batch
            .column(3)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("avg(INT) returns DOUBLE")
            .value(0),
        2.5
    );
}

#[tokio::test]
async fn dataframe_agg_returns_zero_counts_and_null_math_for_empty_input() {
    let input = sql_relation("SELECT CAST(NULL AS INT) AS value WHERE FALSE");
    let batches = execute_aggregate(input).await;

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    let batch = &batches[0];
    let row_count = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count(*) returns BIGINT");
    let non_null_count = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count(value) returns BIGINT");
    let total = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("sum(INT) returns BIGINT");
    let mean = batch
        .column(3)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("avg(INT) returns DOUBLE");

    assert_eq!(row_count.value(0), 0);
    assert_eq!(non_null_count.value(0), 0);
    assert!(total.is_null(0));
    assert!(mean.is_null(0));
}
