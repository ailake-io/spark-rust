use datafusion::arrow::array::{Array, Float64Array, Int32Array, Int64Array};
use datafusion::arrow::datatypes::DataType;
use engine_connect::{ConnectSession, proto};
use std::collections::HashMap;

#[derive(Debug, PartialEq)]
struct GroupAggregateResult {
    count: i64,
    sum: Option<i64>,
    avg: Option<f64>,
    min: Option<i32>,
    max: Option<i32>,
    stats: [Option<f64>; 8],
}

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

fn aggregate_function(name: &str, column: &str) -> proto::Expression {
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

fn pair_aggregate_function(name: &str, left: &str, right: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![attribute(left), attribute(right)],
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

fn grouped_aggregate_plan(
    input: proto::Relation,
    groups: Vec<&str>,
    aggregate_expressions: Vec<proto::Expression>,
) -> proto::Plan {
    let aggregate = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                grouping_expressions: groups.into_iter().map(attribute).collect(),
                aggregate_expressions,
                ..Default::default()
            },
        ))),
    };
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(aggregate)),
    }
}

#[tokio::test]
async fn grouped_agg_supports_multiple_nullable_keys_and_builtin_aggregates() {
    let input = sql_relation(
        "SELECT CAST(1 AS INT) AS region, CAST(10 AS INT) AS team, CAST(2 AS INT) AS value, CAST(4 AS INT) AS dependent \
         UNION ALL SELECT CAST(1 AS INT), CAST(10 AS INT), CAST(3 AS INT), CAST(6 AS INT) \
         UNION ALL SELECT CAST(1 AS INT), CAST(10 AS INT), CAST(NULL AS INT), CAST(NULL AS INT) \
         UNION ALL SELECT CAST(1 AS INT), CAST(11 AS INT), CAST(4 AS INT), CAST(8 AS INT) \
         UNION ALL SELECT CAST(NULL AS INT), CAST(10 AS INT), CAST(8 AS INT), CAST(16 AS INT) \
         UNION ALL SELECT CAST(NULL AS INT), CAST(10 AS INT), CAST(NULL AS INT), CAST(NULL AS INT) \
         UNION ALL SELECT CAST(NULL AS INT), CAST(NULL AS INT), CAST(NULL AS INT), CAST(NULL AS INT)",
    );
    let plan = grouped_aggregate_plan(
        input,
        vec!["region", "team"],
        vec![
            alias(aggregate_function("count", "value"), "value_count"),
            alias(aggregate_function("sum", "value"), "value_sum"),
            alias(aggregate_function("avg", "value"), "value_avg"),
            alias(aggregate_function("min", "value"), "value_min"),
            alias(aggregate_function("max", "value"), "value_max"),
            alias(aggregate_function("stddev", "value"), "sample_stddev"),
            alias(
                aggregate_function("stddev_pop", "value"),
                "population_stddev",
            ),
            alias(
                aggregate_function("stddev_samp", "value"),
                "sample_stddev_alias",
            ),
            alias(aggregate_function("var_samp", "value"), "sample_variance"),
            alias(
                aggregate_function("var_pop", "value"),
                "population_variance",
            ),
            alias(
                pair_aggregate_function("corr", "value", "dependent"),
                "correlation",
            ),
            alias(
                pair_aggregate_function("covar_samp", "value", "dependent"),
                "sample_covariance",
            ),
            alias(
                pair_aggregate_function("covar_pop", "value", "dependent"),
                "population_covariance",
            ),
        ],
    );
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("GroupedData.agg should execute built-in aggregates");

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        4
    );
    let mut groups = HashMap::new();
    for batch in &batches {
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            [
                "region",
                "team",
                "value_count",
                "value_sum",
                "value_avg",
                "value_min",
                "value_max",
                "sample_stddev",
                "population_stddev",
                "sample_stddev_alias",
                "sample_variance",
                "population_variance",
                "correlation",
                "sample_covariance",
                "population_covariance"
            ]
        );
        assert_eq!(batch.column(0).data_type(), &DataType::Int32);
        assert_eq!(batch.column(1).data_type(), &DataType::Int32);
        assert_eq!(batch.column(2).data_type(), &DataType::Int64);
        assert_eq!(batch.column(3).data_type(), &DataType::Int64);
        assert_eq!(batch.column(4).data_type(), &DataType::Float64);
        assert_eq!(batch.column(5).data_type(), &DataType::Int32);
        assert_eq!(batch.column(6).data_type(), &DataType::Int32);
        assert_eq!(batch.column(7).data_type(), &DataType::Float64);
        assert_eq!(batch.column(8).data_type(), &DataType::Float64);
        assert_eq!(batch.column(9).data_type(), &DataType::Float64);
        assert_eq!(batch.column(10).data_type(), &DataType::Float64);
        assert_eq!(batch.column(11).data_type(), &DataType::Float64);
        assert_eq!(batch.column(12).data_type(), &DataType::Float64);
        assert_eq!(batch.column(13).data_type(), &DataType::Float64);
        assert_eq!(batch.column(14).data_type(), &DataType::Float64);

        let region = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("first group key should be INT");
        let team = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("second group key should be INT");
        let count = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count should return BIGINT");
        let sum = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum(INT) should return BIGINT");
        let avg = batch
            .column(4)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("avg(INT) should return DOUBLE");
        let min = batch
            .column(5)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("min(INT) should preserve INT");
        let max = batch
            .column(6)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("max(INT) should preserve INT");
        let sample_stddev = batch
            .column(7)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("stddev(INT) should return DOUBLE");
        let population_stddev = batch
            .column(8)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("stddev_pop(INT) should return DOUBLE");
        let sample_stddev_alias = batch
            .column(9)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("stddev_samp(INT) should return DOUBLE");
        let sample_variance = batch
            .column(10)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("var_samp(INT) should return DOUBLE");
        let population_variance = batch
            .column(11)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("var_pop(INT) should return DOUBLE");
        let correlation = batch
            .column(12)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("corr(INT, INT) should return DOUBLE");
        let sample_covariance = batch
            .column(13)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("covar_samp should return DOUBLE");
        let population_covariance = batch
            .column(14)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("covar_pop should return DOUBLE");

        for row in 0..batch.num_rows() {
            groups.insert(
                (
                    (!region.is_null(row)).then(|| region.value(row)),
                    (!team.is_null(row)).then(|| team.value(row)),
                ),
                GroupAggregateResult {
                    count: count.value(row),
                    sum: (!sum.is_null(row)).then(|| sum.value(row)),
                    avg: (!avg.is_null(row)).then(|| avg.value(row)),
                    min: (!min.is_null(row)).then(|| min.value(row)),
                    max: (!max.is_null(row)).then(|| max.value(row)),
                    stats: [
                        (!sample_stddev.is_null(row)).then(|| sample_stddev.value(row)),
                        (!population_stddev.is_null(row)).then(|| population_stddev.value(row)),
                        (!sample_stddev_alias.is_null(row)).then(|| sample_stddev_alias.value(row)),
                        (!sample_variance.is_null(row)).then(|| sample_variance.value(row)),
                        (!population_variance.is_null(row)).then(|| population_variance.value(row)),
                        (!correlation.is_null(row)).then(|| correlation.value(row)),
                        (!sample_covariance.is_null(row)).then(|| sample_covariance.value(row)),
                        (!population_covariance.is_null(row))
                            .then(|| population_covariance.value(row)),
                    ],
                },
            );
        }
    }

    assert_eq!(
        groups.get(&(Some(1), Some(10))),
        Some(&GroupAggregateResult {
            count: 2,
            sum: Some(5),
            avg: Some(2.5),
            min: Some(2),
            max: Some(3),
            stats: [
                Some(0.7071067811865476),
                Some(0.5),
                Some(0.7071067811865476),
                Some(0.5),
                Some(0.25),
                Some(1.0),
                Some(1.0),
                Some(0.5),
            ],
        })
    );
    assert_eq!(
        groups.get(&(Some(1), Some(11))),
        Some(&GroupAggregateResult {
            count: 1,
            sum: Some(4),
            avg: Some(4.0),
            min: Some(4),
            max: Some(4),
            stats: [
                None,
                Some(0.0),
                None,
                None,
                Some(0.0),
                None,
                None,
                Some(0.0)
            ],
        })
    );
    assert_eq!(
        groups.get(&(None, Some(10))),
        Some(&GroupAggregateResult {
            count: 1,
            sum: Some(8),
            avg: Some(8.0),
            min: Some(8),
            max: Some(8),
            stats: [
                None,
                Some(0.0),
                None,
                None,
                Some(0.0),
                None,
                None,
                Some(0.0)
            ],
        })
    );
    assert_eq!(
        groups.get(&(None, None)),
        Some(&GroupAggregateResult {
            count: 0,
            sum: None,
            avg: None,
            min: None,
            max: None,
            stats: [None; 8],
        })
    );
}

#[tokio::test]
async fn connect_variance_and_std_aliases_match_sample_aggregates() {
    let input = sql_relation(
        "SELECT CAST(1 AS INT) AS value \
         UNION ALL SELECT CAST(3 AS INT) \
         UNION ALL SELECT CAST(NULL AS INT)",
    );
    let plan = grouped_aggregate_plan(
        input,
        vec![],
        vec![
            alias(aggregate_function("variance", "value"), "variance"),
            alias(aggregate_function("std", "value"), "std"),
        ],
    );
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("variance should resolve through Connect");

    let variance = &batches[0].column(0);
    let std = &batches[0].column(1);
    assert_eq!(variance.data_type(), &DataType::Float64);
    assert_eq!(std.data_type(), &DataType::Float64);
    assert_eq!(
        variance
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("variance returns DOUBLE")
            .value(0),
        2.0
    );
    assert_eq!(
        std.as_any()
            .downcast_ref::<Float64Array>()
            .expect("std returns DOUBLE")
            .value(0),
        2.0_f64.sqrt()
    );
}

#[tokio::test]
async fn grouped_agg_on_empty_input_keeps_schema_and_returns_no_groups() {
    let input = sql_relation(
        "SELECT CAST(NULL AS INT) AS region, CAST(NULL AS INT) AS team, \
         CAST(NULL AS INT) AS value WHERE FALSE",
    );
    let plan = grouped_aggregate_plan(
        input,
        vec!["region", "team"],
        vec![alias(aggregate_function("sum", "value"), "value_sum")],
    );
    let session = ConnectSession::new();
    let schema = session
        .analyze_plan_schema(&plan)
        .await
        .expect("empty GroupedData.agg should retain output schema");
    assert_eq!(
        schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["region", "team", "value_sum"]
    );
    assert_eq!(schema.field(0).data_type(), &DataType::Int32);
    assert_eq!(schema.field(1).data_type(), &DataType::Int32);
    assert_eq!(schema.field(2).data_type(), &DataType::Int64);

    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("empty GroupedData.agg should execute");
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        0
    );
}
