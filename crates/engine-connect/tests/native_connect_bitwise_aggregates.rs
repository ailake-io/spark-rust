use std::collections::HashMap;

use datafusion::arrow::array::{Array, Int32Array, StringViewArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use engine_connect::{proto, ConnectSession};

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

fn aggregate(input: proto::Relation, grouped: bool) -> proto::Plan {
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                grouping_expressions: grouped.then(|| attribute("grp")).into_iter().collect(),
                aggregate_expressions: ["bit_and", "bit_or", "bit_xor"]
                    .into_iter()
                    .zip(["and_value", "or_value", "xor_value"])
                    .map(|(function, name)| alias(aggregate_function(function, "value"), name))
                    .collect(),
                ..Default::default()
            },
        ))),
    };
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(relation)),
    }
}

async fn execute(plan: proto::Plan) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect should execute bitwise aggregates")
}

#[tokio::test]
async fn connect_bitwise_aggregates_preserve_signed_types_and_null_semantics() {
    for (type_name, expected_type, expected_values) in [
        ("TINYINT", DataType::Int8, [1, 7, 6]),
        ("SMALLINT", DataType::Int16, [1, 7, 6]),
        ("INT", DataType::Int32, [1, 7, 6]),
        ("BIGINT", DataType::Int64, [1, 7, 6]),
    ] {
        let input = sql_relation(&format!(
            "SELECT CAST('mixed' AS STRING) AS grp, CAST(3 AS {type_name}) AS value \
             UNION ALL SELECT CAST('mixed' AS STRING), CAST(5 AS {type_name}) \
             UNION ALL SELECT CAST('mixed' AS STRING), CAST(NULL AS {type_name}) \
             UNION ALL SELECT CAST('nulls' AS STRING), CAST(NULL AS {type_name})"
        ));
        let batches = execute(aggregate(input, true)).await;
        let mut groups = HashMap::new();
        for batch in &batches {
            let names = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap_or_else(|| panic!("group name should be STRING: {:?}", batch.schema()));
            for column in &batch.columns()[1..] {
                assert_eq!(column.data_type(), &expected_type);
            }
            for row in 0..batch.num_rows() {
                groups.insert(
                    names.value(row).to_owned(),
                    (1..=3)
                        .map(|index| {
                            ScalarValue::try_from_array(batch.column(index).as_ref(), row)
                                .expect("bitwise output should be readable")
                        })
                        .collect::<Vec<_>>(),
                );
            }
        }
        let expected = expected_values
            .into_iter()
            .map(|value| match expected_type {
                DataType::Int8 => ScalarValue::Int8(Some(value as i8)),
                DataType::Int16 => ScalarValue::Int16(Some(value as i16)),
                DataType::Int32 => ScalarValue::Int32(Some(value)),
                DataType::Int64 => ScalarValue::Int64(Some(i64::from(value))),
                _ => unreachable!(),
            })
            .collect::<Vec<_>>();
        let expected_nulls = (0..3)
            .map(|_| match expected_type {
                DataType::Int8 => ScalarValue::Int8(None),
                DataType::Int16 => ScalarValue::Int16(None),
                DataType::Int32 => ScalarValue::Int32(None),
                DataType::Int64 => ScalarValue::Int64(None),
                _ => unreachable!(),
            })
            .collect::<Vec<_>>();
        assert_eq!(groups.get("mixed"), Some(&expected));
        assert_eq!(groups.get("nulls"), Some(&expected_nulls));
    }
}

#[tokio::test]
async fn connect_bitwise_aggregates_return_null_for_empty_global_input() {
    let input = sql_relation("SELECT CAST(NULL AS INT) AS value WHERE FALSE");
    let batches = execute(aggregate(input, false)).await;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    for column in &batches[0].columns()[..3] {
        assert_eq!(column.data_type(), &DataType::Int32);
        let values = column
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("INT bitwise output should remain INT");
        assert!(values.is_null(0));
    }
}
