//! Iceberg reads: metadata/snapshot resolution, manifest walk, partition
//! values from manifests, delete filtering. Fixture generated with
//! pyiceberg (spec-compliant writer): append then delete id=2.

use std::collections::BTreeSet;

use datafusion::arrow::array::{Array, Int64Array, StringArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn read_iceberg_replays_snapshots_and_deletes() {
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/iceberg_wh/db/t"
    );
    let batches = NativeSession::new()
        .read_iceberg(fixture)
        .await
        .expect("iceberg read should plan")
        .collect()
        .await
        .expect("iceberg read should execute");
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
            (1, "a".to_owned(), "x".to_owned()),
            (3, "c".to_owned(), "y".to_owned()),
        ])
    );
}
