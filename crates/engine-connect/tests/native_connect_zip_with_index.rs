//! `DataFrame.zipWithIndex` envia `select(*, distributed_sequence_id() AS index)`.

use engine_connect::{ConnectSession, proto};

fn sql(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn zip_with_index(input: proto::Relation, name: &str) -> proto::Relation {
    use proto::expression::ExprType;
    let star = proto::Expression {
        expr_type: Some(ExprType::UnresolvedStar(Default::default())),
        ..Default::default()
    };
    let sequence = proto::Expression {
        expr_type: Some(ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "distributed_sequence_id".into(),
                ..Default::default()
            },
        )),
        ..Default::default()
    };
    let alias = proto::Expression {
        expr_type: Some(ExprType::Alias(Box::new(proto::expression::Alias {
            expr: Some(Box::new(sequence)),
            name: vec![name.into()],
            metadata: None,
        }))),
        ..Default::default()
    };
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(
            proto::Project {
                input: Some(Box::new(input)),
                expressions: vec![star, alias],
            },
        ))),
    }
}

#[tokio::test]
async fn zip_with_index_appends_zero_based_bigint() {
    let session = ConnectSession::new();
    let relation = zip_with_index(
        sql("SELECT * FROM VALUES ('a', 1), ('b', 2), ('c', 3) AS t(letter, number)"),
        "row_id",
    );
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    let schema = batches[0].schema();
    let field = schema.field_with_name("row_id").unwrap();
    assert_eq!(
        field.data_type(),
        &datafusion::arrow::datatypes::DataType::Int64
    );
    assert!(!field.is_nullable());
    let table = datafusion::arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string();
    assert_eq!(
        table
            .lines()
            .filter(|l| l.starts_with('|'))
            .map(|l| l.split_whitespace().collect::<Vec<_>>().join(" "))
            .collect::<Vec<_>>(),
        [
            "| letter | number | row_id |",
            "| a | 1 | 0 |",
            "| b | 2 | 1 |",
            "| c | 3 | 2 |",
        ]
    );
}
