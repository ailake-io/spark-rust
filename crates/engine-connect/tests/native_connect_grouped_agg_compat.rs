use datafusion::arrow::array::{Array, Float64Array, Int32Array, Int64Array};
use datafusion::arrow::datatypes::DataType;
use engine_connect::{ConnectSession, proto};
use std::collections::HashMap;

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
        "SELECT CAST(1 AS INT) AS region, CAST(10 AS INT) AS team, CAST(2 AS INT) AS value \
         UNION ALL SELECT CAST(1 AS INT), CAST(10 AS INT), CAST(3 AS INT) \
         UNION ALL SELECT CAST(1 AS INT), CAST(10 AS INT), CAST(NULL AS INT) \
         UNION ALL SELECT CAST(1 AS INT), CAST(11 AS INT), CAST(4 AS INT) \
         UNION ALL SELECT CAST(NULL AS INT), CAST(10 AS INT), CAST(8 AS INT) \
         UNION ALL SELECT CAST(NULL AS INT), CAST(10 AS INT), CAST(NULL AS INT) \
         UNION ALL SELECT CAST(NULL AS INT), CAST(NULL AS INT), CAST(NULL AS INT)",
    );
    let plan = grouped_aggregate_plan(
        input,
        vec!["region", "team"],
        vec![
            alias(aggregate_function("count", "value"), "value_count"),
            alias(aggregate_function("sum", "value"), "value_sum"),
            alias(aggregate_function("avg", "value"), "value_avg"),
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
            ["region", "team", "value_count", "value_sum", "value_avg"]
        );
        assert_eq!(batch.column(0).data_type(), &DataType::Int32);
        assert_eq!(batch.column(1).data_type(), &DataType::Int32);
        assert_eq!(batch.column(2).data_type(), &DataType::Int64);
        assert_eq!(batch.column(3).data_type(), &DataType::Int64);
        assert_eq!(batch.column(4).data_type(), &DataType::Float64);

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

        for row in 0..batch.num_rows() {
            groups.insert(
                (
                    (!region.is_null(row)).then(|| region.value(row)),
                    (!team.is_null(row)).then(|| team.value(row)),
                ),
                (
                    count.value(row),
                    (!sum.is_null(row)).then(|| sum.value(row)),
                    (!avg.is_null(row)).then(|| avg.value(row)),
                ),
            );
        }
    }

    assert_eq!(
        groups.get(&(Some(1), Some(10))),
        Some(&(2, Some(5), Some(2.5)))
    );
    assert_eq!(
        groups.get(&(Some(1), Some(11))),
        Some(&(1, Some(4), Some(4.0)))
    );
    assert_eq!(
        groups.get(&(None, Some(10))),
        Some(&(1, Some(8), Some(8.0)))
    );
    assert_eq!(groups.get(&(None, None)), Some(&(0, None, None)));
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
