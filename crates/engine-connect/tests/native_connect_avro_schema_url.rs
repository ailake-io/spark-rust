use engine_connect::{ConnectSession, proto};
use engine_sql::{NativeSession, avro_writer::AvroWriteOptions};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::thread;

#[tokio::test]
async fn avro_schema_url_reads_http_schema_and_applies_reader_defaults() {
    let base = std::env::temp_dir().join(format!(
        "spark-rust-avro-schema-url-{}",
        uuid::Uuid::new_v4()
    ));
    let data_path = base.join("data");
    let source = NativeSession::new()
        .sql("SELECT CAST(7 AS INT) AS id")
        .await
        .expect("source query");
    source
        .write_avro(
            &data_path.to_string_lossy(),
            &[],
            AvroWriteOptions {
                codec: "uncompressed".into(),
                ..AvroWriteOptions::default()
            },
        )
        .await
        .expect("write Avro fixture");

    let schema = r#"{"type":"record","name":"r","fields":[{"name":"id","type":"long"},{"name":"city","type":"string","default":"unknown"}]}"#;
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind schema server");
    let address = listener.local_addr().expect("schema server address");
    let body = schema.as_bytes().to_vec();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept schema request");
        let mut request = [0; 2048];
        let _ = stream.read(&mut request);
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .expect("write response headers");
        stream.write_all(&body).expect("write schema response");
    });

    let read = proto::Relation {
        rel_type: Some(proto::relation::RelType::Read(proto::Read {
            read_type: Some(proto::read::ReadType::DataSource(proto::read::DataSource {
                format: Some("avro".into()),
                options: [
                    (
                        "avroSchemaUrl".into(),
                        format!("http://{address}/reader.avsc"),
                    ),
                    ("ignoreExtension".into(), "false".into()),
                ]
                .into_iter()
                .collect(),
                paths: vec![data_path.to_string_lossy().into_owned()],
                ..proto::read::DataSource::default()
            })),
            ..proto::Read::default()
        })),
        ..proto::Relation::default()
    };
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(read)),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..proto::ExecutePlanRequest::default()
        })
        .await
        .expect("read Avro with HTTP schema URL");
    server.join().expect("join schema server");

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    let batch = &batches[0];
    let id = batch
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("reader schema widens id to BIGINT");
    let city = batch
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .expect("reader schema adds city");
    assert_eq!(id.value(0), 7);
    assert_eq!(city.value(0), "unknown");

    std::fs::remove_dir_all(base).expect("remove Avro fixture");
}

#[tokio::test]
async fn avro_schema_url_reads_remote_object_store_data() {
    let base = std::env::temp_dir().join(format!(
        "spark-rust-avro-schema-url-remote-{}",
        uuid::Uuid::new_v4()
    ));
    let local_path = base.join("local-data");
    let source = NativeSession::new()
        .sql("SELECT CAST(7 AS INT) AS id")
        .await
        .expect("source query");
    source
        .write_avro(
            &local_path.to_string_lossy(),
            &[],
            AvroWriteOptions {
                codec: "uncompressed".into(),
                ..AvroWriteOptions::default()
            },
        )
        .await
        .expect("write local Avro fixture");
    let part = std::fs::read_dir(&local_path)
        .expect("list local Avro fixture")
        .filter_map(Result::ok)
        .find(|entry| entry.file_name().to_string_lossy().starts_with("part-"))
        .expect("part file");
    let bytes = std::fs::read(part.path()).expect("read local Avro fixture");

    let sql = NativeSession::new();
    let store = Arc::new(object_store::memory::InMemory::new());
    sql.register_object_store("s3://bucket", store.clone())
        .expect("register in-memory S3 store");
    object_store::ObjectStoreExt::put(
        store.as_ref(),
        &object_store::path::Path::from("input/day=2026/part-00000.avro"),
        bytes.into(),
    )
    .await
    .expect("upload remote Avro fixture");

    let schema = r#"{"type":"record","name":"r","fields":[{"name":"id","type":"long"},{"name":"city","type":"string","default":"unknown"}]}"#;
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind schema server");
    let address = listener.local_addr().expect("schema server address");
    let body = schema.as_bytes().to_vec();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept schema request");
        let mut request = [0; 2048];
        let _ = stream.read(&mut request);
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .expect("write response headers");
        stream.write_all(&body).expect("write schema response");
    });

    let read = proto::Relation {
        rel_type: Some(proto::relation::RelType::Read(proto::Read {
            read_type: Some(proto::read::ReadType::DataSource(proto::read::DataSource {
                format: Some("avro".into()),
                options: [
                    (
                        "avroSchemaUrl".into(),
                        format!("http://{address}/reader.avsc"),
                    ),
                    ("basePath".into(), "s3://bucket/input".into()),
                    ("ignoreExtension".into(), "false".into()),
                ]
                .into_iter()
                .collect(),
                paths: vec!["s3://bucket/input/day=2026".into()],
                ..proto::read::DataSource::default()
            })),
            ..proto::Read::default()
        })),
        ..proto::Relation::default()
    };
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(read)),
    };
    let batches = ConnectSession::from_native_session(sql.clone())
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..proto::ExecutePlanRequest::default()
        })
        .await
        .expect("read remote Avro with HTTP schema URL");
    server.join().expect("join schema server");

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    let id = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("reader schema widens id to BIGINT");
    let city = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .expect("reader schema adds city");
    assert_eq!(id.value(0), 7);
    assert_eq!(city.value(0), "unknown");
    let day = batches[0]
        .column(2)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int32Array>()
        .expect("partition value is inferred as INTEGER");
    assert_eq!(day.value(0), 2026);

    let inferred_read = proto::Relation {
        rel_type: Some(proto::relation::RelType::Read(proto::Read {
            read_type: Some(proto::read::ReadType::DataSource(proto::read::DataSource {
                format: Some("avro".into()),
                options: [
                    ("basePath".into(), "s3://bucket/input".into()),
                    ("ignoreExtension".into(), "false".into()),
                ]
                .into_iter()
                .collect(),
                paths: vec!["s3://bucket/input/day=2026".into()],
                ..proto::read::DataSource::default()
            })),
            ..proto::Read::default()
        })),
        ..proto::Relation::default()
    };
    let inferred = ConnectSession::from_native_session(sql)
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(inferred_read)),
            }),
            ..proto::ExecutePlanRequest::default()
        })
        .await
        .expect("infer schema and read remote Avro without reader schema");
    assert_eq!(
        inferred.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    let id = inferred[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int32Array>()
        .expect("inferred writer schema preserves INT");
    let day = inferred[0]
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int32Array>()
        .expect("partition value is inferred as INTEGER");
    assert_eq!(id.value(0), 7);
    assert_eq!(day.value(0), 2026);

    std::fs::remove_dir_all(base).expect("remove Avro fixture");
}
