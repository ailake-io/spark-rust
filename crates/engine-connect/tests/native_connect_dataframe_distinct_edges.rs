use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::ipc::reader::StreamReader;
use engine_connect::{ConnectSession, proto};
use std::io::Cursor;

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn distinct_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Deduplicate(Box::new(
            proto::Deduplicate {
                input: Some(Box::new(sql_relation(query))),
                column_names: Vec::new(),
                all_columns_as_keys: Some(true),
                within_watermark: Some(false),
            },
        ))),
    }
}

#[tokio::test]
async fn dataframe_distinct_preserves_schema_for_empty_input() {
    let relation = distinct_relation(
        "SELECT CAST(NULL AS INT) AS first_value, CAST(NULL AS STRING) AS second_value WHERE FALSE",
    );
    let session = ConnectSession::new();
    let request = proto::ExecutePlanRequest {
        plan: Some(proto::Plan {
            op_type: Some(proto::plan::OpType::Root(relation)),
        }),
        ..Default::default()
    };
    let batches = session
        .execute_plan_batches(&request)
        .await
        .expect("DataFrame.distinct should preserve an empty input's schema");

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        0
    );
    let ipc = session
        .execute_plan_arrow_stream(&request)
        .await
        .expect("empty distinct query should still expose an Arrow schema");
    let reader = StreamReader::try_new(Cursor::new(ipc), None).expect("valid Arrow stream");
    assert_eq!(
        reader
            .schema()
            .fields()
            .iter()
            .map(|field| (field.name().as_str(), field.data_type().clone()))
            .collect::<Vec<_>>(),
        [
            ("first_value", DataType::Int32),
            ("second_value", DataType::Utf8View),
        ]
    );
}
