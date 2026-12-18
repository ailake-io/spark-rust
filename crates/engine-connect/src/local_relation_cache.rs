//! Session-owned Arrow artifacts for cached local relations.
use super::*;
use prost::Message;
use sha2::{Digest, Sha256};

#[derive(Default)]
pub(crate) struct LocalRelationCache(RwLock<HashMap<String, Arc<[u8]>>>);

pub(crate) fn validate_hash(hash: &str) -> Result<(), ConnectError> {
    if hash.len() != 64
        || !hash
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    {
        return Err(ConnectError::UnsupportedPlan(
            "cached local relation requires a lowercase SHA-256 hash".into(),
        ));
    }
    Ok(())
}

impl LocalRelationCache {
    pub(crate) fn insert(&self, hash: &str, bytes: Vec<u8>) -> Result<(), ConnectError> {
        validate_hash(hash)?;
        if Sha256::digest(&bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
            != hash
        {
            return Err(ConnectError::UnsupportedPlan(
                "cached local relation artifact SHA-256 mismatch".into(),
            ));
        }
        self.0
            .write()
            .map_err(|_| {
                ConnectError::UnsupportedPlan("local relation cache lock is poisoned".into())
            })?
            .insert(hash.to_owned(), bytes.into());
        Ok(())
    }

    pub(crate) fn contains(&self, hash: &str) -> bool {
        self.0.read().is_ok_and(|cache| cache.contains_key(hash))
    }

    fn get(&self, hash: &str) -> Result<Arc<[u8]>, ConnectError> {
        validate_hash(hash)?;
        self.0
            .read()
            .map_err(|_| {
                ConnectError::UnsupportedPlan("local relation cache lock is poisoned".into())
            })?
            .get(hash)
            .cloned()
            .ok_or_else(|| {
                ConnectError::UnsupportedPlan(format!(
                    "local relation artifact {hash} was not found in this session"
                ))
            })
    }
}

impl ConnectSession {
    pub(crate) async fn plan_cached_local_relation(
        &self,
        cached: &proto::CachedLocalRelation,
    ) -> Result<NativeQuery, ConnectError> {
        let bytes = self.local_relation_artifacts.get(&cached.hash)?;
        let local = proto::LocalRelation::decode(bytes.as_ref()).map_err(|error| {
            ConnectError::UnsupportedPlan(format!("invalid cached LocalRelation protobuf: {error}"))
        })?;
        self.plan_relation(&proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::LocalRelation(local)),
        })
        .await
    }

    pub(crate) fn plan_chunked_local_relation(
        &self,
        cached: &proto::ChunkedCachedLocalRelation,
    ) -> Result<NativeQuery, ConnectError> {
        let declared = cached
            .schema_hash
            .as_deref()
            .map(|hash| {
                let bytes = self.local_relation_artifacts.get(hash)?;
                String::from_utf8(bytes.to_vec()).map_err(|error| {
                    ConnectError::UnsupportedPlan(format!(
                        "cached local schema is not UTF-8: {error}"
                    ))
                })
            })
            .transpose()?;
        let mut schema: Option<SchemaRef> = None;
        let mut partitions = Vec::with_capacity(cached.data_hashes.len());
        for hash in &cached.data_hashes {
            let bytes = self.local_relation_artifacts.get(hash)?;
            let reader = StreamReader::try_new(std::io::Cursor::new(bytes), None)?;
            let next_schema = local_relation_metadata_schema(reader.schema(), declared.as_deref())?;
            if schema.as_ref().is_some_and(|schema| schema != &next_schema) {
                return Err(ConnectError::UnsupportedPlan(
                    "cached local relation chunks have different Arrow schemas".into(),
                ));
            }
            let batches = reader
                .map(|batch| {
                    let batch = batch?;
                    RecordBatch::try_new(next_schema.clone(), batch.columns().to_vec())
                })
                .collect::<Result<Vec<_>, _>>()?;
            schema = Some(next_schema);
            partitions.push(batches);
        }
        let schema = match schema {
            Some(schema) => schema,
            None => parse_spark_schema(declared.as_deref().ok_or_else(|| {
                ConnectError::UnsupportedPlan(
                    "empty cached local relation requires a schema".into(),
                )
            })?)?,
        };
        if partitions.is_empty() {
            partitions.push(vec![RecordBatch::new_empty(schema.clone())]);
        }
        self.sql
            .read_batches(schema, partitions)
            .map_err(ConnectError::Sql)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int32Array;

    fn hash(bytes: &[u8]) -> String {
        Sha256::digest(bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    }
    fn store(session: &ConnectSession, bytes: Vec<u8>) -> String {
        let hash = hash(&bytes);
        session
            .local_relation_artifacts
            .insert(&hash, bytes)
            .unwrap();
        hash
    }
    fn arrow(values: Vec<Option<i32>>) -> Vec<u8> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "x",
            ArrowDataType::Int32,
            true,
        )]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(values))]).unwrap();
        let mut bytes = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut bytes, &schema).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        bytes
    }
    fn relation(cached: proto::ChunkedCachedLocalRelation) -> proto::Relation {
        proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::ChunkedCachedLocalRelation(cached)),
        }
    }

    #[tokio::test]
    async fn cached_local_chunks_preserve_metadata_duplicates_and_partitioning() {
        let session = ConnectSession::new();
        let bytes = arrow(vec![Some(1), None]);
        let a = store(&session, bytes.clone());
        let b = store(&session, arrow(vec![Some(3)]));
        let declared = r#"{"type":"struct","fields":[{"name":"x","type":"integer","nullable":true,"metadata":{"tag":"preserved"}}]}"#;
        let schema_hash = store(&session, declared.as_bytes().to_vec());
        let cached = relation(proto::ChunkedCachedLocalRelation {
            data_hashes: vec![a.clone(), b, a],
            schema_hash: Some(schema_hash),
        });
        let query = session.plan_relation(&cached).await.unwrap();
        let metadata = arrow_metadata_to_connect(query.arrow_schema().field(0).metadata()).unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&metadata).unwrap(),
            serde_json::json!({"tag":"preserved"})
        );
        let partitions = query.collect_partitioned().await.unwrap();
        assert_eq!(partitions.len(), 3);
        let mut actual = Vec::new();
        for batch in partitions.into_iter().flatten() {
            actual.extend(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .iter(),
            );
        }
        assert_eq!(actual, [Some(1), None, Some(3), Some(1), None]);
        let proto_hash = store(
            &session,
            proto::LocalRelation {
                data: Some(bytes),
                schema: Some(declared.into()),
            }
            .encode_to_vec(),
        );
        let legacy = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::CachedLocalRelation(
                proto::CachedLocalRelation { hash: proto_hash },
            )),
        };
        assert_eq!(
            session
                .plan_relation(&legacy)
                .await
                .unwrap()
                .collect()
                .await
                .unwrap()
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            2
        );
        let other = ConnectSession::new();
        assert!(other.plan_relation(&cached).await.is_err());
        assert!(session.clone().plan_relation(&cached).await.is_ok());
    }

    #[test]
    fn cached_local_artifacts_reject_corruption_missing_hashes_and_bad_schemas() {
        let session = ConnectSession::new();
        assert!(
            session
                .local_relation_artifacts
                .insert(&"0".repeat(64), vec![1])
                .is_err()
        );
        assert!(session.local_relation_artifacts.get("../escape").is_err());
        assert!(
            session
                .local_relation_artifacts
                .get(&"0".repeat(64))
                .is_err()
        );
        let invalid_schema = store(&session, vec![0xff]);
        assert!(
            session
                .plan_chunked_local_relation(&proto::ChunkedCachedLocalRelation {
                    data_hashes: vec![],
                    schema_hash: Some(invalid_schema)
                })
                .is_err()
        );
        let invalid_arrow = store(&session, vec![1, 2, 3]);
        assert!(
            session
                .plan_chunked_local_relation(&proto::ChunkedCachedLocalRelation {
                    data_hashes: vec![invalid_arrow],
                    schema_hash: None
                })
                .is_err()
        );
        let schema_hash = store(&session, b"x INT".to_vec());
        let empty = session
            .plan_chunked_local_relation(&proto::ChunkedCachedLocalRelation {
                data_hashes: vec![],
                schema_hash: Some(schema_hash),
            })
            .unwrap();
        assert_eq!(empty.arrow_schema().field(0).name(), "x");
        assert!(
            session
                .plan_chunked_local_relation(&proto::ChunkedCachedLocalRelation {
                    data_hashes: vec![],
                    schema_hash: None
                })
                .is_err()
        );
    }
}
