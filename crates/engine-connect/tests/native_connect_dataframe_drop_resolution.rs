use datafusion::arrow::array::Int32Array;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{proto, ConnectSession};
use std::sync::Arc;

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn drop_plan(query: &str, names: &[&str]) -> proto::ExecutePlanRequest {
    proto::ExecutePlanRequest {
        plan: Some(proto::Plan {
            op_type: Some(proto::plan::OpType::Root(proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::Drop(Box::new(proto::Drop {
                    input: Some(Box::new(sql_relation(query))),
                    column_names: names.iter().map(|name| (*name).to_owned()).collect(),
                    ..Default::default()
                }))),
            })),
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn drop_string_names_use_spark_resolver_and_remove_all_matches() {
    let session = ConnectSession::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("Name", DataType::Int32, false),
        Field::new("name", DataType::Int32, false),
        Field::new("retained", DataType::Int32, false),
    ]));
    let input = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![2])),
            Arc::new(Int32Array::from(vec![3])),
        ],
    )
    .expect("duplicate case-variant input schema");
    session
        .register_batch("drop_input", input)
        .expect("register input with duplicate resolver names");
    let batches = session
        .execute_plan_batches(&drop_plan("SELECT * FROM drop_input", &["NAME"]))
        .await
        .expect("case-insensitive string drop should match every equivalent name");

    assert_eq!(
        batches[0]
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["retained"]
    );

    session
        .sql_session()
        .set_spark_config("spark.sql.caseSensitive", "true")
        .expect("case-sensitive mode should be configurable");
    let batches = session
        .execute_plan_batches(&drop_plan("SELECT * FROM drop_input", &["NAME"]))
        .await
        .expect("unmatched case-sensitive string drop should be a no-op");
    assert_eq!(
        batches[0]
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["Name", "name", "retained"]
    );
}
