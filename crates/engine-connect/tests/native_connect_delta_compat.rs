//! Connect `delta` data-source reads against the shared Delta fixture.

use std::collections::BTreeSet;

use datafusion::arrow::array::{Array, Int64Array, StringArray};
use engine_connect::{ConnectSession, proto};

#[tokio::test]
async fn connect_reads_delta_data_source() {
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../engine-sql/tests/fixtures/delta_table_4_3_0"
    );
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Read(proto::Read {
            read_type: Some(proto::read::ReadType::DataSource(proto::read::DataSource {
                format: Some("delta".to_string()),
                paths: vec![fixture.to_string()],
                ..Default::default()
            })),
            ..Default::default()
        })),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should read delta data source");
    let mut rows = BTreeSet::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let parts = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.insert((
                ids.value(row),
                names.value(row).to_owned(),
                parts.value(row).to_owned(),
            ));
        }
    }
    assert_eq!(
        rows,
        BTreeSet::from([
            (3, "C".to_owned(), "y".to_owned()),
            (4, "d".to_owned(), "y".to_owned()),
            (5, "e".to_owned(), "x".to_owned()),
        ])
    );
}
