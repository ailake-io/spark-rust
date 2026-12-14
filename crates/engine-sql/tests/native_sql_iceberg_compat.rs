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

#[tokio::test]
async fn write_iceberg_create_append_and_read_back() {
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    let dir = std::env::temp_dir().join(format!("spark_rust_iceberg_write_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("part", DataType::Utf8, true),
    ]));
    let batch = |ids: Vec<i64>, names: Vec<&str>, parts: Vec<&str>| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names)),
                Arc::new(StringArray::from(parts)),
            ],
        )
        .unwrap()
    };
    let session = NativeSession::new();
    session
        .write_iceberg_batches(
            dir.to_str().unwrap(),
            &[batch(vec![1, 2], vec!["a", "b"], vec!["x", "x"])],
            &["part".to_string()],
            &[],
            false,
        )
        .await
        .unwrap();
    session
        .write_iceberg_batches(
            dir.to_str().unwrap(),
            &[batch(vec![3], vec!["c"], vec!["y"])],
            &["part".to_string()],
            &[],
            false,
        )
        .await
        .unwrap();

    let batches = session
        .read_iceberg(dir.to_str().unwrap())
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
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
            (1, "a".to_owned(), "x".to_owned()),
            (2, "b".to_owned(), "x".to_owned()),
            (3, "c".to_owned(), "y".to_owned()),
        ])
    );
    // Keep the written table for cross-tool verification by the caller.
    std::fs::write(dir.join("KEEP_MARKER"), b"keep").unwrap();
}
