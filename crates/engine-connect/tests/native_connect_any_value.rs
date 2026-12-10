use std::collections::BTreeMap;

use datafusion::arrow::array::{Array, Int32Array, StringArray, StringViewArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::record_batch::RecordBatch;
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

fn boolean_literal(value: bool) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: None,
                literal_type: Some(proto::expression::literal::LiteralType::Boolean(value)),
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

fn aggregate(
    input: proto::Relation,
    grouping_expressions: Vec<proto::Expression>,
    aggregate_expressions: Vec<proto::Expression>,
) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                grouping_expressions,
                aggregate_expressions,
                ..Default::default()
            },
        ))),
    }
}

async fn execute(relation: proto::Relation) -> Result<Vec<RecordBatch>, String> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .map_err(|error| error.to_string())
}

fn string_value(array: &dyn Array, row: usize) -> Option<String> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(row)).then(|| values.value(row).to_owned())
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(row)).then(|| values.value(row).to_owned())
    } else {
        panic!("expected STRING, got {}", array.data_type());
    }
}

#[tokio::test]
async fn connect_any_value_honors_ignore_null_option_and_preserves_type() {
    let input = sql_relation(
        "SELECT * FROM VALUES \
            (1, CAST(NULL AS INT), CAST(NULL AS STRING)), \
            (2, 42, 'kept'), \
            (3, 7, CAST(NULL AS STRING)), \
            (3, 8, 'kept') AS t(grp, int_value, text_value)",
    );
    let relation = aggregate(
        input,
        vec![attribute("grp")],
        vec![
            alias(
                function("any_value", vec![attribute("int_value")]),
                "default_int",
            ),
            alias(
                function(
                    "any_value",
                    vec![attribute("text_value"), boolean_literal(false)],
                ),
                "keep_nulls",
            ),
            alias(
                function(
                    "any_value",
                    vec![attribute("text_value"), boolean_literal(true)],
                ),
                "ignore_nulls",
            ),
        ],
    );
    let batches = execute(relation)
        .await
        .expect("Connect should resolve any_value as an aggregate");

    let mut rows = BTreeMap::new();
    for batch in &batches {
        assert_eq!(batch.num_columns(), 4);
        assert_eq!(batch.column(0).data_type(), &DataType::Int32);
        assert_eq!(batch.column(1).data_type(), &DataType::Int32);
        assert_eq!(batch.column(2).data_type(), &DataType::Utf8View);
        assert_eq!(batch.column(3).data_type(), &DataType::Utf8View);
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("group should be INT32");
        let integers = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("any_value(INT) should preserve INT32");
        for row in 0..batch.num_rows() {
            rows.insert(
                groups.value(row),
                (
                    (!integers.is_null(row)).then(|| integers.value(row)),
                    string_value(batch.column(2).as_ref(), row),
                    string_value(batch.column(3).as_ref(), row),
                ),
            );
        }
    }

    assert_eq!(rows.len(), 3);
    assert_eq!(rows.get(&1), Some(&(None, None, None)));
    assert_eq!(
        rows.get(&2),
        Some(&(Some(42), Some("kept".into()), Some("kept".into())))
    );
    let (default_int, keep_nulls, ignore_nulls) = rows.get(&3).expect("group 3 should exist");
    assert!(matches!(default_int, Some(7 | 8)));
    assert!(matches!(keep_nulls.as_deref(), None | Some("kept")));
    assert_eq!(ignore_nulls.as_deref(), Some("kept"));
}

#[tokio::test]
async fn connect_any_value_rejects_non_constant_ignore_null_option() {
    let input = sql_relation(
        "SELECT * FROM VALUES (1, 'a', true), (1, 'b', false) AS t(grp, value, ignore)",
    );
    let relation = aggregate(
        input,
        vec![attribute("grp")],
        vec![alias(
            function("any_value", vec![attribute("value"), attribute("ignore")]),
            "result",
        )],
    );
    let error = execute(relation)
        .await
        .expect_err("non-constant isIgnoreNull should be rejected");
    assert!(
        error.contains("BOOLEAN constant"),
        "unexpected Connect error: {error}"
    );
}
