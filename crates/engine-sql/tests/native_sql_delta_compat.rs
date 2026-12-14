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

#[tokio::test]
async fn write_delta_append_overwrite_and_read_back() {
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    let dir = std::env::temp_dir().join(format!("spark_rust_delta_write_{}", std::process::id()));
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
        .write_delta_batches(
            dir.to_str().unwrap(),
            &[batch(vec![1, 2], vec!["a", "b"], vec!["x", "x"])],
            &["part".to_string()],
            &[],
            false,
        )
        .await
        .unwrap();
    session
        .write_delta_batches(
            dir.to_str().unwrap(),
            &[batch(vec![3], vec!["c"], vec!["y"])],
            &["part".to_string()],
            &[],
            false,
        )
        .await
        .unwrap();

    let read_rows = |batches: &[RecordBatch]| {
        let mut rows = std::collections::BTreeSet::new();
        for batch in batches {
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
        rows
    };
    let batches = session
        .read_delta(dir.to_str().unwrap())
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        read_rows(&batches),
        std::collections::BTreeSet::from([
            (1, "a".to_owned(), "x".to_owned()),
            (2, "b".to_owned(), "x".to_owned()),
            (3, "c".to_owned(), "y".to_owned()),
        ])
    );

    // Overwrite replaces the active files via tombstones.
    session
        .write_delta_batches(
            dir.to_str().unwrap(),
            &[batch(vec![9], vec!["z"], vec!["x"])],
            &["part".to_string()],
            &[],
            true,
        )
        .await
        .unwrap();
    let batches = session
        .read_delta(dir.to_str().unwrap())
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        read_rows(&batches),
        std::collections::BTreeSet::from([(9, "z".to_owned(), "x".to_owned())])
    );
    let _ = std::fs::remove_dir_all(&dir);
}
