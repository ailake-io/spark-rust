//! Schema detection/inference across supported file formats: CSV/JSON
//! inference, embedded Parquet schema, Delta log schema, Iceberg metadata
//! schema, and AiLake tabular footer schema.

use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

fn fields(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> Vec<(String, DataType)> {
    batches[0]
        .schema()
        .fields()
        .iter()
        .map(|f| (f.name().clone(), f.data_type().clone()))
        .collect()
}

fn norm(got: &[(String, DataType)]) -> Vec<(String, DataType)> {
    got.iter()
        .map(|(name, ty)| {
            let ty = match ty {
                DataType::Utf8View | DataType::LargeUtf8 => DataType::Utf8,
                other => other.clone(),
            };
            (name.clone(), ty)
        })
        .collect()
}

#[tokio::test]
async fn schema_detection_all_formats() {
    let dir = std::env::temp_dir().join(format!("spark_rust_schema_detect_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let session = NativeSession::new();

    // --- CSV with inference (DataFrame-style read) ---
    let csv_path = dir.join("data.csv");
    std::fs::write(
        &csv_path,
        "id,name,price,active\n1,alice,9.5,true\n2,bob,3.25,false\n",
    )
    .unwrap();
    let batches = session
        .read_csv_with_settings(
            csv_path.to_str().unwrap(),
            None,
            true,
            b',',
            b'"',
            None,
            None,
            None,
            false,
            true,
            None,
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        norm(&fields(&batches)),
        vec![
            ("id".to_string(), DataType::Int64),
            ("name".to_string(), DataType::Utf8),
            ("price".to_string(), DataType::Float64),
            ("active".to_string(), DataType::Boolean),
        ],
        "csv inferred schema"
    );

    // --- JSON NDJSON with numeric widening (int + float -> double) ---
    let json_path = dir.join("data.json");
    std::fs::write(
        &json_path,
        "{\"id\":1,\"name\":\"a\",\"score\":1.5}\n{\"id\":2,\"name\":\"b\",\"score\":2}\n",
    )
    .unwrap();
    let batches = session
        .read_json_with_settings(json_path.to_str().unwrap(), None, false, true)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        norm(&fields(&batches)),
        vec![
            ("id".to_string(), DataType::Int64),
            ("name".to_string(), DataType::Utf8),
            ("score".to_string(), DataType::Float64),
        ],
        "json inferred schema"
    );

    // --- Parquet fixture (embedded schema) ---
    let parquet_path = format!(
        "{}/tests/fixtures/ailake_probe.parquet",
        env!("CARGO_MANIFEST_DIR")
    );
    let batches = session
        .read_parquet(&parquet_path)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let got = fields(&batches);
    assert_eq!(got[0], ("id".to_string(), DataType::Int64));
    assert_eq!(norm(&got)[1].1, DataType::Utf8);
    assert_eq!(got[2].0, "embedding");

    // --- Delta fixture (schema from _delta_log) ---
    let delta_path = format!(
        "{}/tests/fixtures/delta_table_4_3_0",
        env!("CARGO_MANIFEST_DIR")
    );
    let batches = session
        .read_delta(&delta_path)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        norm(&fields(&batches)),
        vec![
            ("id".to_string(), DataType::Int64),
            ("name".to_string(), DataType::Utf8),
            ("part".to_string(), DataType::Utf8),
        ],
        "delta schema"
    );

    // --- Iceberg fixture (schema from metadata.json) ---
    let iceberg_path = format!(
        "{}/tests/fixtures/iceberg_wh/db/t",
        env!("CARGO_MANIFEST_DIR")
    );
    let batches = session
        .read_iceberg(&iceberg_path)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        norm(&fields(&batches)),
        vec![
            ("id".to_string(), DataType::Int64),
            ("name".to_string(), DataType::Utf8),
            ("part".to_string(), DataType::Utf8),
        ],
        "iceberg schema"
    );

    // --- AiLake fixture (schema from file footer) ---
    let batches = session
        .read_ailake(&parquet_path)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let got = fields(&batches);
    // AiLake tabular reads split embeddings out of the batch (vector
    // search API handles them separately), leaving tabular columns.
    assert_eq!(
        norm(&got),
        vec![
            ("id".to_string(), DataType::Int64),
            ("chunk_text".to_string(), DataType::Utf8),
        ]
    );

    // --- SQL file-table syntax reaches the same readers ---
    for (label, sql, expect_first) in [
        (
            "parquet",
            format!("SELECT * FROM parquet.`{parquet_path}` LIMIT 1"),
            "id",
        ),
        (
            "delta",
            format!("SELECT * FROM delta.`{delta_path}` LIMIT 1"),
            "id",
        ),
        (
            "iceberg",
            format!("SELECT * FROM iceberg.`{iceberg_path}` LIMIT 1"),
            "id",
        ),
    ] {
        let batches = session.sql(&sql).await.unwrap().collect().await.unwrap();
        assert_eq!(fields(&batches)[0].0, expect_first, "{label} file-table");
    }
    let _ = std::fs::remove_dir_all(&dir);
}
