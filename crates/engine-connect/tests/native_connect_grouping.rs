use std::collections::BTreeSet;

use datafusion::arrow::array::{Array, Int8Array, Int32Array, Int64Array};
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

async fn execute(relation: proto::Relation) -> Vec<RecordBatch> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect Aggregate should execute grouping functions")
}

fn grouping_rows(batches: &[RecordBatch]) -> BTreeSet<(Option<i32>, Option<i32>, i32, i32, i64)> {
    let mut rows = BTreeSet::new();
    for batch in batches {
        assert_eq!(batch.num_columns(), 5);
        // Spark grouping() returns TINYINT; grouping_id() returns BIGINT.
        assert_eq!(
            batch.column(2).data_type(),
            &datafusion::arrow::datatypes::DataType::Int8
        );
        assert_eq!(
            batch.column(3).data_type(),
            &datafusion::arrow::datatypes::DataType::Int8
        );
        assert_eq!(
            batch.column(4).data_type(),
            &datafusion::arrow::datatypes::DataType::Int64
        );
        let a = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let b = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let grouping_a = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int8Array>()
            .unwrap();
        let grouping_b = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int8Array>()
            .unwrap();
        let grouping_id = batch
            .column(4)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        rows.extend((0..batch.num_rows()).map(|row| {
            (
                (!a.is_null(row)).then(|| a.value(row)),
                (!b.is_null(row)).then(|| b.value(row)),
                i32::from(grouping_a.value(row)),
                i32::from(grouping_b.value(row)),
                grouping_id.value(row),
            )
        }));
    }
    rows
}

#[tokio::test]
async fn connect_grouping_unresolved_functions_match_cube_and_grouping_id() {
    let input = sql_relation("SELECT * FROM VALUES (1, 10), (1, 20), (2, 10) AS t(a, b)");
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Cube as i32,
                grouping_expressions: vec![attribute("a"), attribute("b")],
                aggregate_expressions: vec![
                    alias(function("grouping", vec![attribute("a")]), "ga"),
                    alias(function("grouping", vec![attribute("b")]), "gb"),
                    alias(function("grouping_id", vec![]), "gid"),
                ],
                ..Default::default()
            },
        ))),
    };
    let batches = execute(relation).await;
    let expected = [
        (Some(1), Some(10), 0, 0, 0),
        (Some(1), Some(20), 0, 0, 0),
        (Some(2), Some(10), 0, 0, 0),
        (Some(1), None, 0, 1, 1),
        (Some(2), None, 0, 1, 1),
        (None, Some(10), 1, 0, 2),
        (None, Some(20), 1, 0, 2),
        (None, None, 1, 1, 3),
    ]
    .into_iter()
    .collect::<BTreeSet<_>>();
    assert_eq!(grouping_rows(&batches), expected);
}
