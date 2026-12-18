use datafusion::arrow::{
    array::Int64Array,
    datatypes::{DataType, Field, Schema},
    ipc::writer::FileWriter,
    record_batch::RecordBatch,
};
use engine_sql::NativeSession;
use futures::TryStreamExt;
use std::sync::Arc;

#[tokio::test]
async fn checkpoint_scan_preserves_empty_partitions_and_row_order() {
    let root = std::env::temp_dir().join(format!(
        "spark-arrow-partitions-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&root).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let expected = vec![vec![9, 2], vec![], vec![7, 1, 4]];
    let mut paths = Vec::new();
    for (index, values) in expected.iter().enumerate() {
        let path = root.join(format!("part-{index}.arrow"));
        let file = std::fs::File::create(&path).unwrap();
        let mut writer = FileWriter::try_new(file, &schema).unwrap();
        if !values.is_empty() {
            writer
                .write(
                    &RecordBatch::try_new(
                        schema.clone(),
                        vec![Arc::new(Int64Array::from(values.clone()))],
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        writer.finish().unwrap();
        paths.push(path);
    }
    let session = NativeSession::new();
    let query = session
        .read_arrow_partitions(schema.clone(), &paths)
        .unwrap();
    eprintln!("{}", query.explain_string(true).await.unwrap());
    for _ in 0..2 {
        let streams = query.execute_stream_partitioned().await.unwrap();
        assert_eq!(streams.len(), expected.len());
        for (stream, expected) in streams.into_iter().zip(&expected) {
            let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
            let values = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .values()
                        .to_vec()
                })
                .collect::<Vec<_>>();
            assert_eq!(&values, expected);
        }
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[derive(Debug)]
struct DeleteOnDrop(std::path::PathBuf);
impl Drop for DeleteOnDrop {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}

#[tokio::test]
async fn backing_files_live_until_open_scan_is_finished() {
    let root = std::env::temp_dir().join(format!(
        "spark-arrow-owner-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&root).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let path = root.join("data.arrow");
    let mut writer = FileWriter::try_new(std::fs::File::create(&path).unwrap(), &schema).unwrap();
    writer
        .write(
            &RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![42]))])
                .unwrap(),
        )
        .unwrap();
    writer.finish().unwrap();
    drop(writer);
    let owner = Arc::new(DeleteOnDrop(root.clone()));
    let query = NativeSession::new()
        .read_arrow_partitions_with_owner(schema, &[path], Some(owner.clone()))
        .unwrap();
    let mut streams = query.execute_stream_partitioned().await.unwrap();
    drop(query);
    drop(owner);
    assert!(
        root.exists(),
        "an open scan must retain its backing files after cache eviction"
    );
    let batches: Vec<RecordBatch> = streams.remove(0).try_collect().await.unwrap();
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    drop(streams);
    assert!(!root.exists(), "last reader must release temporary files");
}
