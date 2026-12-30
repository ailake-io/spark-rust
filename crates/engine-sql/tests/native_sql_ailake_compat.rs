//! AI-Lake file compatibility: tabular reads via the embedded readers,
//! our writes load and search through the upstream `ailake-file` reader.

use datafusion::arrow::array::{Array, Int64Array, StringArray};
use engine_sql::NativeSession;

fn fixture_path() -> String {
    format!(
        "{}/tests/fixtures/ailake_probe.parquet",
        env!("CARGO_MANIFEST_DIR")
    )
}

#[tokio::test]
async fn read_ailake_file_tabular_data() {
    let batches = NativeSession::new()
        .read_ailake(&fixture_path())
        .await
        .expect("ailake read should plan")
        .collect()
        .await
        .expect("ailake read should execute");
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let texts = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row), texts.value(row).to_owned()));
        }
    }
    rows.sort();
    assert_eq!(
        rows,
        [
            (1, "alpha".to_owned()),
            (2, "beta".to_owned()),
            (3, "gamma".to_owned()),
        ]
    );
}

#[tokio::test]
async fn write_ailake_round_trips_through_upstream_reader() {
    let dir = std::env::temp_dir().join(format!("spark_rust_ailake_write_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("model.parquet");
    NativeSession::new()
        .sql(
            "SELECT 1 AS id, 'alpha' AS chunk_text, array(1.0F, 0.0F, 0.0F, 0.0F) AS embedding \
             UNION ALL SELECT 2, 'beta', array(0.0F, 1.0F, 0.0F, 0.0F) \
             UNION ALL SELECT 3, 'gamma', array(0.0F, 0.0F, 1.0F, 0.0F)",
        )
        .await
        .expect("source query should plan")
        .write_ailake(path.to_str().unwrap(), "embedding", "euclidean")
        .await
        .expect("ailake write should execute");

    let bytes = std::fs::read(&path).unwrap();
    let reader = ailake_file::AilakeFileReader::new(bytes::Bytes::from(bytes), "embedding", 4);
    let (batch, embeddings) = reader.read_parquet().unwrap();
    assert_eq!(batch.num_rows(), 3);
    assert_eq!(embeddings.len(), 3);
    assert_eq!(embeddings[0], [1.0, 0.0, 0.0, 0.0]);

    let index = reader.load_index().unwrap();
    let results = index.search(&[1.0, 0.0, 0.0, 0.0], 1, 50);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0.as_u64(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ailake_vector_search_finds_nearest_row() {
    let fixture_string = fixture_path();
    let fixture = std::path::Path::new(&fixture_string);
    let results = engine_sql::ailake_vector_search(fixture, &[0.0, 1.0, 0.0, 0.0], 1, 50).unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0, 1);
}

#[tokio::test]
async fn ailake_sql_tvf_and_directory_multifile_knn_work() {
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_ailake_dir_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let dir_str = dir.to_string_lossy().into_owned();
    let session = NativeSession::new();

    // Shard 1 written with f32 precision, cosine metric, custom HNSW M/ef_construction.
    let opts1 = engine_sql::AilakeWriteOptions {
        embedding_column: Some("vec".to_owned()),
        metric: "cosine".to_owned(),
        precision: Some("f32".to_owned()),
        pre_normalize: true,
        hnsw_m: Some(8),
        hnsw_ef_construction: Some(64),
        overwrite: true,
        ..Default::default()
    };
    session
        .sql(
            "SELECT 1L AS id, 'doc-a' AS label, array(1.0F, 0.0F, 0.0F, 0.0F) AS vec \
             UNION ALL SELECT 2L, 'doc-b', array(0.0F, 1.0F, 0.0F, 0.0F)",
        )
        .await
        .unwrap()
        .write_ailake_with_options(&dir_str, &opts1)
        .await
        .unwrap();

    // Shard 2 appended into the same directory (`overwrite: false`).
    let opts2 = engine_sql::AilakeWriteOptions {
        overwrite: false,
        ..opts1
    };
    session
        .sql(
            "SELECT 3L AS id, 'doc-c' AS label, array(0.0F, 0.0F, 1.0F, 0.0F) AS vec \
             UNION ALL SELECT 4L, 'doc-d', array(0.0F, 0.0F, 0.0F, 1.0F)",
        )
        .await
        .unwrap()
        .write_ailake_with_options(&dir_str, &opts2)
        .await
        .unwrap();

    // 1. Multi-file tabular read with `include_embeddings: true` returns all 4 rows + `vec`.
    let read_opts = engine_sql::AilakeReadOptions {
        include_embeddings: true,
        ..Default::default()
    };
    let batches = session
        .read_ailake_with_options(&dir_str, &read_opts)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 4);
    assert!(batches[0].schema().index_of("vec").is_ok());

    // 2. SQL TVF `ailake_search` with `array(...)` finds nearest doc in shard 2!
    let sql = format!(
        "SELECT id, label, _distance FROM ailake_search('{dir_str}', array(0.0F, 0.0F, 0.99F, 0.01F), 2, 50)"
    );
    let knn_batches = session.sql(&sql).await.unwrap().collect().await.unwrap();
    assert_eq!(knn_batches[0].num_rows(), 2);
    let top_id = knn_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    let top_label = knn_batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .value(0);
    assert_eq!((top_id, top_label), (3, "doc-c"));

    // 3. SQL TVF with JSON string query vector finds nearest doc in shard 1!
    let sql2 = format!(
        "SELECT id, label FROM ailake_search('{dir_str}', '[0.0, 1.0, 0.0, 0.0]', 1)"
    );
    let knn2 = session.sql(&sql2).await.unwrap().collect().await.unwrap();
    assert_eq!(knn2[0].num_rows(), 1);
    assert_eq!(
        knn2[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ailake_object_store_s3_write_read_and_knn_search() {
    use std::sync::Arc;
    let session = NativeSession::new();
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    session
        .session_state()
        .runtime_env()
        .register_object_store(&url::Url::parse("s3://ailake-bucket").unwrap(), store);

    let target = "s3://ailake-bucket/vectors_i8";
    let opts = engine_sql::AilakeWriteOptions {
        embedding_column: None, // auto-detects `embedding`
        metric: "l2".to_owned(),
        precision: Some("i8".to_owned()),
        overwrite: true,
        ..Default::default()
    };
    session
        .sql(
            "SELECT 10L AS id, 'east' AS tag, array(1.0F, 0.0F, 0.0F, 0.0F) AS embedding \
             UNION ALL SELECT 20L, 'north', array(0.0F, 1.0F, 0.0F, 0.0F) \
             UNION ALL SELECT 30L, 'up', array(0.0F, 0.0F, 1.0F, 0.0F)",
        )
        .await
        .unwrap()
        .write_ailake_with_options(target, &opts)
        .await
        .unwrap();

    // Read back from s3:// via SQL TVF `ailake_search`!
    let sql = format!(
        "SELECT id, tag FROM ailake_search('{target}', array(0.0F, 0.0F, 1.0F, 0.0F), 1, 50)"
    );
    let batches = session.sql(&sql).await.unwrap().collect().await.unwrap();
    assert_eq!(batches[0].num_rows(), 1);
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        30
    );
    assert_eq!(
        batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "up"
    );

    // Also test read_ailake_with_options kNN pushdown on s3:// (`i8` tabular kNN).
    let knn_opts = engine_sql::AilakeReadOptions {
        query_vector: Some(vec![1.0, 0.0, 0.0, 0.0]),
        k: Some(1),
        ef: Some(50),
        include_embeddings: false,
        ..Default::default()
    };
    let res = session
        .read_ailake_with_options(target, &knn_opts)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(res[0].num_rows(), 1);
    assert_eq!(
        res[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        10
    );
    assert!(res[0].schema().index_of("_distance").is_ok());
}
