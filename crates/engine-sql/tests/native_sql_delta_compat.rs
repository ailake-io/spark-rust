//! Delta Lake reads: log replay (JSON + checkpoint), tombstones and
//! partition columns restored from the log. Fixture generated with
//! delta-rs (protocol-compliant Delta table: overwrite + append + delete
//! + update, then a checkpoint and a post-checkpoint delete).

use std::collections::BTreeSet;

use datafusion::arrow::array::{Array, Int64Array, StringArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn read_delta_replays_log_checkpoint_and_tombstones() {
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/delta_table_4_3_0"
    );
    let batches = NativeSession::new()
        .read_delta(fixture)
        .await
        .expect("delta read should plan")
        .collect()
        .await
        .expect("delta read should execute");
    let mut rows = BTreeSet::new();
    for batch in &batches {
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["id", "name", "part"]
        );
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
