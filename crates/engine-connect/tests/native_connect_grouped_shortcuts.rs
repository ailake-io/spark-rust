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

fn aggregate_function(name: &str, argument: proto::Expression) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![argument],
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
    aggregate_expressions: Vec<proto::Expression>,
) -> proto::Plan {
    let aggregate = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                grouping_expressions: vec![attribute("key")],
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
async fn grouped_count_shortcut_counts_rows_and_keeps_spark_output_name() {
    let input = sql_relation(
        "SELECT CAST(1 AS INT) AS key, CAST(NULL AS INT) AS value \
         UNION ALL SELECT CAST(1 AS INT), CAST(4 AS INT) \
         UNION ALL SELECT CAST(NULL AS INT), CAST(NULL AS INT)",
    );
    // PySpark Connect implements GroupedData.count() as count(lit(1)).alias("count").
    let plan = grouped_aggregate_plan(
        input,
        vec![alias(aggregate_function("count", int_literal(1)), "count")],
    );
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("GroupedData.count shortcut should execute");

    let mut counts = HashMap::new();
    for batch in &batches {
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["key", "count"]
        );
        assert_eq!(batch.column(0).data_type(), &DataType::Int32);
        assert_eq!(batch.column(1).data_type(), &DataType::Int64);
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("group key should be INT");
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count should return BIGINT");
        for row in 0..batch.num_rows() {
            counts.insert(
                (!keys.is_null(row)).then(|| keys.value(row)),
                values.value(row),
            );
        }
    }
    assert_eq!(counts.get(&Some(1)), Some(&2));
    assert_eq!(counts.get(&None), Some(&1));
}

#[tokio::test]
async fn grouped_numeric_shortcuts_keep_function_names_types_and_null_semantics() {
    let input = sql_relation(
        "SELECT CAST(1 AS INT) AS key, CAST(2 AS INT) AS whole, \
         CAST(1.5 AS DOUBLE) AS fraction UNION ALL \
         SELECT CAST(1 AS INT), CAST(NULL AS INT), CAST(2.5 AS DOUBLE) UNION ALL \
         SELECT CAST(2 AS INT), CAST(NULL AS INT), CAST(NULL AS DOUBLE) UNION ALL \
         SELECT CAST(NULL AS INT), CAST(3 AS INT), CAST(4.0 AS DOUBLE)",
    );
    // Mirrors Connect's GroupedData.sum("whole"), avg("fraction"),
    // min("whole"), and max("fraction") aggregate expressions.
    let plan = grouped_aggregate_plan(
        input,
        vec![
            aggregate_function("sum", attribute("whole")),
            aggregate_function("avg", attribute("fraction")),
            aggregate_function("min", attribute("whole")),
            aggregate_function("max", attribute("fraction")),
        ],
    );
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("GroupedData numeric shortcuts should execute");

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
                "key",
                "sum(whole)",
                "avg(fraction)",
                "min(whole)",
                "max(fraction)"
            ]
        );
        assert_eq!(batch.column(1).data_type(), &DataType::Int64);
        assert_eq!(batch.column(2).data_type(), &DataType::Float64);
        assert_eq!(batch.column(3).data_type(), &DataType::Int32);
        assert_eq!(batch.column(4).data_type(), &DataType::Float64);
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("group key should be INT");
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum(INT) should return BIGINT");
        let avgs = batch
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("avg(DOUBLE) should return DOUBLE");
        let mins = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("min(INT) should preserve INT");
        let maxes = batch
            .column(4)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("max(DOUBLE) should preserve DOUBLE");
        for row in 0..batch.num_rows() {
            groups.insert(
                (!keys.is_null(row)).then(|| keys.value(row)),
                (
                    (!sums.is_null(row)).then(|| sums.value(row)),
                    (!avgs.is_null(row)).then(|| avgs.value(row)),
                    (!mins.is_null(row)).then(|| mins.value(row)),
                    (!maxes.is_null(row)).then(|| maxes.value(row)),
                ),
            );
        }
    }

    assert_eq!(
        groups.get(&Some(1)),
        Some(&(Some(2), Some(2.0), Some(2), Some(2.5)))
    );
    assert_eq!(groups.get(&Some(2)), Some(&(None, None, None, None)));
    assert_eq!(
        groups.get(&None),
        Some(&(Some(3), Some(4.0), Some(3), Some(4.0)))
    );
}

#[tokio::test]
async fn grouped_numeric_shortcuts_keep_empty_grouped_schema() {
    let input = sql_relation(
        "SELECT CAST(NULL AS INT) AS key, CAST(NULL AS INT) AS whole, \
         CAST(NULL AS DOUBLE) AS fraction WHERE FALSE",
    );
    let plan = grouped_aggregate_plan(
        input,
        vec![
            aggregate_function("sum", attribute("whole")),
            aggregate_function("avg", attribute("fraction")),
        ],
    );
    let session = ConnectSession::new();
    let schema = session
        .analyze_plan_schema(&plan)
        .await
        .expect("numeric shortcut schema should be available for empty input");
    assert_eq!(
        schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["key", "sum(whole)", "avg(fraction)"]
    );
    assert_eq!(schema.field(1).data_type(), &DataType::Int64);
    assert_eq!(schema.field(2).data_type(), &DataType::Float64);

    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("numeric shortcuts should execute on empty input");
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        0
    );
}
