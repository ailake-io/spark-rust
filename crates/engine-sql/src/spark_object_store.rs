//! Cloud object storage for Spark paths, without Hadoop.
//!
//! `s3://`, `s3a://`, `s3n://`, `gs://`, `abfs[s]://` and `az://` paths get an
//! `object_store` client the first time a bucket/container is used.
//! Credentials and endpoints come from the standard environment variables
//! (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`,
//! `AWS_ENDPOINT` + `AWS_ALLOW_HTTP=true` for MinIO, `GOOGLE_*`, `AZURE_*`),
//! so the driver, the scheduler and every executor resolve the same paths.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use datafusion::error::{DataFusionError, Result};
use datafusion::execution::object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use object_store::ObjectStore;
use url::Url;

#[derive(Debug, Default)]
pub struct SparkObjectStoreRegistry {
    inner: DefaultObjectStoreRegistry,
    /// Cloud stores by `scheme://[container@]host`. DataFusion's registry key
    /// drops the userinfo, which for `abfs[s]://container@account` would let
    /// two containers of one account share a client.
    cloud: Mutex<HashMap<String, Arc<dyn ObjectStore>>>,
}

fn is_cloud_scheme(scheme: &str) -> bool {
    matches!(
        scheme,
        "s3" | "s3a" | "s3n" | "gs" | "abfs" | "abfss" | "az" | "azure" | "oci"
    )
}

/// The bucket or container a URL addresses, as `SPARK_RUST_ALLOWED_BUCKETS`
/// names it: `bucket` for S3/GCS, `container@account-host` for Azure URLs
/// that carry a container (`abfss://container@account.dfs.core.windows.net`).
fn bucket_name(url: &Url) -> String {
    let host = url.host_str().unwrap_or_default();
    if url.username().is_empty() {
        host.to_string()
    } else {
        format!("{}@{host}", url.username())
    }
}

fn check_allowed(url: &Url) -> Result<()> {
    // SPARK_RUST_ALLOWED_BUCKETS (comma-separated `scheme://bucket` or
    // `bucket`) limits which buckets the node's credentials may be used for.
    let Ok(allowed) = std::env::var("SPARK_RUST_ALLOWED_BUCKETS") else {
        return Ok(());
    };
    let bucket = bucket_name(url);
    let full = format!("{}://{bucket}", url.scheme());
    if allowed
        .split(',')
        .map(str::trim)
        .any(|a| a == bucket || a == full)
    {
        Ok(())
    } else {
        Err(DataFusionError::Plan(format!(
            "access to {full} is not allowed (SPARK_RUST_ALLOWED_BUCKETS)"
        )))
    }
}

impl ObjectStoreRegistry for SparkObjectStoreRegistry {
    fn register_store(
        &self,
        url: &Url,
        store: Arc<dyn ObjectStore>,
    ) -> Option<Arc<dyn ObjectStore>> {
        self.inner.register_store(url, store)
    }

    fn deregister_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        self.inner.deregister_store(url)
    }

    fn get_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        if !is_cloud_scheme(url.scheme()) {
            // Registered stores (file://, test stores); anything else gets
            // cloud_store's clear "no object store for scheme" error.
            return self.inner.get_store(url).or_else(|_| cloud_store(url));
        }
        // Checked on every lookup, not only when the client is created.
        check_allowed(url)?;
        if let Ok(store) = self.inner.get_store(url) {
            return Ok(store);
        }
        let key = format!("{}://{}", url.scheme(), bucket_name(url));
        let mut cloud = self.cloud.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(store) = cloud.get(&key) {
            return Ok(Arc::clone(store));
        }
        let store = cloud_store(url)?;
        cloud.insert(key, Arc::clone(&store));
        Ok(store)
    }
}

fn cloud_store(url: &Url) -> Result<Arc<dyn ObjectStore>> {
    let bucket = url.host_str().unwrap_or_default();
    let error = |e: object_store::Error| DataFusionError::External(Box::new(e));
    Ok(match url.scheme() {
        "s3" | "s3a" | "s3n" => Arc::new(
            object_store::aws::AmazonS3Builder::from_env()
                .with_bucket_name(bucket)
                .build()
                .map_err(error)?,
        ),
        "gs" => Arc::new(
            object_store::gcp::GoogleCloudStorageBuilder::from_env()
                .with_bucket_name(bucket)
                .build()
                .map_err(error)?,
        ),
        "abfs" | "abfss" | "az" | "azure" => Arc::new(
            object_store::azure::MicrosoftAzureBuilder::from_env()
                .with_url(url.as_str())
                .build()
                .map_err(error)?,
        ),
        "oci" => Arc::new(oci_store(url)?.build().map_err(error)?),
        scheme => {
            return Err(DataFusionError::Configuration(format!(
                "no object store for scheme '{scheme}' in {url}"
            )));
        }
    })
}

/// `oci://bucket@namespace/path` (the Oracle HDFS connector's form) through
/// OCI Object Storage's S3-compatible API: endpoint
/// `https://<namespace>.compat.objectstorage.<region>.oraclecloud.com`
/// (`OCI_S3_ENDPOINT` overrides it), region `OCI_REGION` (or `AWS_REGION`),
/// and a Customer Secret Key as `OCI_ACCESS_KEY_ID`/`OCI_SECRET_ACCESS_KEY`
/// (or the `AWS_*` variables).
fn oci_store(url: &Url) -> Result<object_store::aws::AmazonS3Builder> {
    let bucket = url.username();
    let namespace = url.host_str().unwrap_or_default();
    if bucket.is_empty() || namespace.is_empty() {
        return Err(DataFusionError::Configuration(format!(
            "OCI paths look like oci://bucket@namespace/path, got {url}"
        )));
    }
    let var = |names: &[&str]| {
        names
            .iter()
            .find_map(|n| std::env::var(n).ok().filter(|v| !v.is_empty()))
    };
    let region = var(&["OCI_REGION", "AWS_REGION"]).ok_or_else(|| {
        DataFusionError::Configuration(
            "oci:// paths need OCI_REGION (for example us-ashburn-1)".into(),
        )
    })?;
    let endpoint = var(&["OCI_S3_ENDPOINT"]).unwrap_or_else(|| {
        format!("https://{namespace}.compat.objectstorage.{region}.oraclecloud.com")
    });
    let mut builder = object_store::aws::AmazonS3Builder::new()
        .with_bucket_name(bucket)
        .with_region(region)
        .with_endpoint(&endpoint)
        .with_virtual_hosted_style_request(false)
        .with_allow_http(endpoint.starts_with("http://"));
    if let (Some(key), Some(secret)) = (
        var(&["OCI_ACCESS_KEY_ID", "AWS_ACCESS_KEY_ID"]),
        var(&["OCI_SECRET_ACCESS_KEY", "AWS_SECRET_ACCESS_KEY"]),
    ) {
        builder = builder
            .with_access_key_id(key)
            .with_secret_access_key(secret);
    }
    Ok(builder)
}

/// Runtime with cloud storage support; `temp_dir` holds spill files.
pub fn spark_runtime_env(temp_dir: Option<&str>) -> Result<Arc<RuntimeEnv>> {
    let mut builder = RuntimeEnvBuilder::new()
        .with_object_store_registry(Arc::new(SparkObjectStoreRegistry::default()));
    if let Some(dir) = temp_dir {
        builder = builder.with_temp_file_path(dir);
    }
    builder.build_arc()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn azure_bucket_includes_container() {
        let a = Url::parse("abfss://alpha@acct.dfs.core.windows.net/x").unwrap();
        let b = Url::parse("abfss://beta@acct.dfs.core.windows.net/x").unwrap();
        assert_eq!(bucket_name(&a), "alpha@acct.dfs.core.windows.net");
        assert_ne!(bucket_name(&a), bucket_name(&b));
        assert_eq!(bucket_name(&Url::parse("s3://lake/t").unwrap()), "lake");
        assert_eq!(
            bucket_name(&Url::parse("oci://lake@ns/t").unwrap()),
            "lake@ns"
        );
    }

    #[test]
    fn take_lines_splits_like_spark_across_chunks() {
        let (mut buf, mut scanned, mut out) = (Vec::new(), 0, Vec::new());
        for chunk in [&b"a\r"[..], b"\nb\rc", b"\n\nlong", b"er"] {
            buf.extend_from_slice(chunk);
            take_lines(&mut buf, &mut scanned, false, &mut out, 100);
        }
        take_lines(&mut buf, &mut scanned, true, &mut out, 100);
        let lines: Vec<&[u8]> = out.iter().map(Vec::as_slice).collect();
        assert_eq!(lines, [&b"a"[..], b"b", b"c", b"", b"longer"]);
        assert!(buf.is_empty());

        // The byte budget closes a batch before the line limit.
        let line = vec![b'x'; TEXT_BATCH_BYTES / 2];
        let mut buf = [
            line.as_slice(),
            b"\n",
            line.as_slice(),
            b"\n",
            line.as_slice(),
            b"\n",
        ]
        .concat();
        let (mut scanned, mut out) = (0, Vec::new());
        take_lines(&mut buf, &mut scanned, true, &mut out, 100);
        assert_eq!(out.len(), 2);
        assert_eq!(buf.len(), line.len() + 1);
    }

    #[tokio::test]
    async fn text_lines_stream_in_batches() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        let context = datafusion::prelude::SessionContext::new();
        let store = std::sync::Arc::new(object_store::memory::InMemory::new());
        context.register_object_store(&Url::parse("s3://bucket").unwrap(), store.clone());
        let body = (0..20_000)
            .map(|i| format!("l{i}"))
            .collect::<Vec<_>>()
            .join("\r\n");
        object_store::ObjectStoreExt::put(
            store.as_ref(),
            &object_store::path::Path::from("t.txt"),
            body.into_bytes().into(),
        )
        .await
        .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Utf8,
            false,
        )]));
        let lines =
            TextLines::new(&context.runtime_env(), "s3://bucket/t.txt", schema.clone()).unwrap();
        let table =
            datafusion::catalog::streaming::StreamingTable::try_new(schema, vec![Arc::new(lines)])
                .unwrap();
        let batches = context
            .read_table(Arc::new(table))
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert!(batches.len() >= 3);
        let values: Vec<String> = batches
            .iter()
            .flat_map(|b| {
                let column = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::StringArray>()
                    .unwrap();
                column
                    .iter()
                    .map(|v| v.unwrap().to_string())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(values.len(), 20_000);
        assert_eq!(
            (values[0].as_str(), values[19_999].as_str()),
            ("l0", "l19999")
        );
    }

    #[tokio::test]
    async fn get_bytes_refuses_objects_over_the_limit() {
        let context = datafusion::prelude::SessionContext::new();
        let store = std::sync::Arc::new(object_store::memory::InMemory::new());
        context.register_object_store(&Url::parse("s3://bucket").unwrap(), store.clone());
        object_store::ObjectStoreExt::put(
            store.as_ref(),
            &object_store::path::Path::from("f.txt"),
            vec![b'x'; 10].into(),
        )
        .await
        .unwrap();
        let runtime = context.runtime_env();
        assert_eq!(
            get_bytes(&runtime, "s3://bucket/f.txt", 10)
                .await
                .unwrap()
                .len(),
            10
        );
        let error = get_bytes(&runtime, "s3://bucket/f.txt", 9)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("over the 9 bytes limit"),
            "{error}"
        );
    }
}

/// Lines per batch of a streamed text object.
const TEXT_BATCH_LINES: usize = 8192;

/// Longest line a streamed text object may hold (memory stays bounded by it).
pub(crate) const MAX_TEXT_LINE_BYTES: usize = 256 * 1024 * 1024;

/// A batch closes once its lines hold this many bytes, so a batch stays far
/// below the 2 GiB offset limit of a StringArray (at most budget + one line).
const TEXT_BATCH_BYTES: usize = 64 * 1024 * 1024;

/// Spark `text` rows (`value STRING`) of one object, read as a byte stream
/// and split on `\n`, `\r` and `\r\n` as lines arrive, so the object never
/// sits whole in memory.
#[derive(Debug)]
pub(crate) struct TextLines {
    store: Arc<dyn ObjectStore>,
    key: object_store::path::Path,
    path: String,
    schema: datafusion::arrow::datatypes::SchemaRef,
}

impl TextLines {
    pub(crate) fn new(
        runtime: &RuntimeEnv,
        path: &str,
        schema: datafusion::arrow::datatypes::SchemaRef,
    ) -> Result<Self> {
        let (store, key) = resolve(runtime, path)?;
        Ok(Self {
            store,
            key,
            path: path.to_string(),
            schema,
        })
    }
}

/// Splits complete lines off the front of `buf` into `out` (at most `max`
/// lines, stopping once `out` holds TEXT_BATCH_BYTES).
/// `scanned` is how far `buf` is known to hold no line break. A trailing
/// `\r` waits for the next chunk (it may start `\r\n`) unless `eof`.
fn take_lines(
    buf: &mut Vec<u8>,
    scanned: &mut usize,
    eof: bool,
    out: &mut Vec<Vec<u8>>,
    max: usize,
) {
    let (mut start, mut i) = (0, *scanned);
    let mut bytes: usize = out.iter().map(Vec::len).sum();
    let full = |out: &Vec<Vec<u8>>, bytes: usize| out.len() >= max || bytes >= TEXT_BATCH_BYTES;
    while i < buf.len() && !full(out, bytes) {
        match buf[i] {
            b'\n' => {
                bytes += i - start;
                out.push(buf[start..i].to_vec());
                i += 1;
                start = i;
            }
            b'\r' if i + 1 == buf.len() && !eof => break,
            b'\r' => {
                bytes += i - start;
                out.push(buf[start..i].to_vec());
                i += if buf.get(i + 1) == Some(&b'\n') { 2 } else { 1 };
                start = i;
            }
            _ => i += 1,
        }
    }
    if eof && !full(out, bytes) && i >= buf.len() && start < buf.len() {
        out.push(buf[start..].to_vec());
        start = buf.len();
        i = start;
    }
    buf.drain(..start);
    *scanned = i - start;
}

impl datafusion::physical_plan::streaming::PartitionStream for TextLines {
    fn schema(&self) -> &datafusion::arrow::datatypes::SchemaRef {
        &self.schema
    }

    fn execute(
        &self,
        _ctx: Arc<datafusion::execution::TaskContext>,
    ) -> datafusion::execution::SendableRecordBatchStream {
        use datafusion::arrow::array::StringArray;
        use datafusion::arrow::record_batch::RecordBatch;
        use futures::{StreamExt, TryStreamExt};

        struct State {
            chunks: Option<futures::stream::BoxStream<'static, object_store::Result<bytes::Bytes>>>,
            buf: Vec<u8>,
            scanned: usize,
            eof: bool,
        }
        let (store, key, path, schema) = (
            self.store.clone(),
            self.key.clone(),
            self.path.clone(),
            self.schema.clone(),
        );
        let state = State {
            chunks: None,
            buf: Vec::new(),
            scanned: 0,
            eof: false,
        };
        let batches = futures::stream::try_unfold(state, move |mut state| {
            let (store, key, path, schema) =
                (store.clone(), key.clone(), path.clone(), schema.clone());
            async move {
                if state.chunks.is_none() {
                    let result = object_store::ObjectStoreExt::get(store.as_ref(), &key)
                        .await
                        .map_err(store_error)?;
                    state.chunks = Some(result.into_stream());
                }
                let mut lines = Vec::new();
                loop {
                    take_lines(
                        &mut state.buf,
                        &mut state.scanned,
                        state.eof,
                        &mut lines,
                        TEXT_BATCH_LINES,
                    );
                    let batch_bytes: usize = lines.iter().map(Vec::len).sum();
                    if lines.len() == TEXT_BATCH_LINES
                        || batch_bytes >= TEXT_BATCH_BYTES
                        || state.eof
                    {
                        break;
                    }
                    match state
                        .chunks
                        .as_mut()
                        .expect("stream opened above")
                        .next()
                        .await
                    {
                        Some(chunk) => {
                            state.buf.extend_from_slice(&chunk.map_err(store_error)?);
                            if state.buf.len() > MAX_TEXT_LINE_BYTES && !lines.is_empty() {
                                break;
                            }
                            if state.buf.len() > MAX_TEXT_LINE_BYTES + TEXT_BATCH_LINES {
                                return Err(DataFusionError::Execution(format!(
                                    "text path {path:?} has a line over {MAX_TEXT_LINE_BYTES} bytes"
                                )));
                            }
                        }
                        None => state.eof = true,
                    }
                }
                if lines.is_empty() {
                    return Ok(None);
                }
                let values = lines
                    .into_iter()
                    .map(|line| {
                        String::from_utf8(line).map_err(|error| {
                            DataFusionError::Execution(format!(
                                "text path {path:?} is not valid UTF-8: {error}"
                            ))
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let batch =
                    RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(values))])?;
                Ok(Some((batch, state)))
            }
        })
        .map_err(|error: DataFusionError| error);
        Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                self.schema.clone(),
                batches.boxed(),
            ),
        )
    }
}

/// Whether `path` is an object storage URL (`s3://`, `gs://`, `abfss://`, ...).
pub fn is_object_store_path(path: &str) -> bool {
    Url::parse(path).is_ok_and(|url| is_cloud_scheme(url.scheme()))
}

/// Store and key prefix for an object storage path.
pub(crate) fn resolve(
    runtime: &RuntimeEnv,
    path: &str,
) -> Result<(Arc<dyn ObjectStore>, object_store::path::Path)> {
    let url = Url::parse(path)
        .map_err(|e| DataFusionError::Plan(format!("invalid object storage path {path}: {e}")))?;
    let store_url = datafusion::execution::object_store::ObjectStoreUrl::parse(
        &url[..url::Position::BeforePath],
    )?;
    let store = runtime.object_store(&store_url)?;
    let key = object_store::path::Path::from_url_path(url.path())
        .map_err(|e| DataFusionError::Plan(format!("invalid object storage path {path}: {e}")))?;
    Ok((store, key))
}

fn store_error(error: object_store::Error) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

/// Whether any object exists at `path` or below it.
pub(crate) async fn exists(runtime: &RuntimeEnv, path: &str) -> Result<bool> {
    let (store, key) = resolve(runtime, path)?;
    let listing = store
        .list_with_delimiter(Some(&key))
        .await
        .map_err(store_error)?;
    if !listing.objects.is_empty() || !listing.common_prefixes.is_empty() {
        return Ok(true);
    }
    match object_store::ObjectStoreExt::head(store.as_ref(), &key).await {
        Ok(_) => Ok(true),
        Err(object_store::Error::NotFound { .. }) => Ok(false),
        Err(error) => Err(store_error(error)),
    }
}

/// Delete the object at `path` and every object below it.
pub(crate) async fn delete_all(runtime: &RuntimeEnv, path: &str) -> Result<()> {
    use futures::TryStreamExt;
    let (store, key) = resolve(runtime, path)?;
    let mut locations: Vec<object_store::path::Path> = store
        .list(Some(&key))
        .map_ok(|meta| meta.location)
        .try_collect()
        .await
        .map_err(store_error)?;
    locations.push(key);
    for location in locations {
        match object_store::ObjectStoreExt::delete(store.as_ref(), &location).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(store_error(error)),
        }
    }
    Ok(())
}

/// Moves every object below `staged` to the same relative key below `root`.
/// With `extension`, files get Spark's names: `part-NNNNN-<job>-c000<ext>`
/// (`<job>.c000` inside partition directories).
pub(crate) async fn promote(
    runtime: &RuntimeEnv,
    staged: &str,
    root: &str,
    extension: Option<&str>,
    codec: Option<crate::hadoop_codec::Codec>,
) -> Result<()> {
    use futures::TryStreamExt;
    let (store, staged_key) = resolve(runtime, staged.trim_end_matches('/'))?;
    let (_, root_key) = resolve(runtime, root.trim_end_matches('/'))?;
    let prefix = format!("{staged_key}/");
    let mut objects: Vec<object_store::ObjectMeta> = store
        .list(Some(&staged_key))
        .try_collect()
        .await
        .map_err(store_error)?;
    objects.sort_by(|a, b| a.location.cmp(&b.location));
    let job = crate::spark_delta::new_uuid();
    for (index, meta) in objects.into_iter().enumerate() {
        let Some(relative) = meta.location.as_ref().strip_prefix(&prefix) else {
            continue;
        };
        let relative = match extension {
            Some(extension) => match relative.rsplit_once('/') {
                Some((dir, _)) => format!("{dir}/part-{index:05}-{job}.c000{extension}"),
                None => format!("part-{index:05}-{job}-c000{extension}"),
            },
            None => relative.to_owned(),
        };
        let target = object_store::path::Path::from(format!("{root_key}/{relative}"));
        if let Some(codec) = codec {
            let data = object_store::ObjectStoreExt::get(store.as_ref(), &meta.location)
                .await
                .map_err(store_error)?
                .bytes()
                .await
                .map_err(store_error)?;
            let packed = codec
                .compress(&data)
                .map_err(|error| DataFusionError::Execution(error.to_string()))?;
            object_store::ObjectStoreExt::put(store.as_ref(), &target, packed.into())
                .await
                .map_err(store_error)?;
            object_store::ObjectStoreExt::delete(store.as_ref(), &meta.location)
                .await
                .map_err(store_error)?;
            continue;
        }
        object_store::ObjectStoreExt::rename(store.as_ref(), &meta.location, &target)
            .await
            .map_err(store_error)?;
    }
    Ok(())
}

pub(crate) async fn put(runtime: &RuntimeEnv, path: &str, bytes: Vec<u8>) -> Result<()> {
    let (store, key) = resolve(runtime, path)?;
    object_store::ObjectStoreExt::put(store.as_ref(), &key, bytes.into())
        .await
        .map_err(store_error)?;
    Ok(())
}

/// Conditional put (`If-None-Match: *` / `PutMode::Create`). Returns `Ok(true)`
/// if the object was created, `Ok(false)` if an object already existed at `path`.
pub(crate) async fn put_if_not_exists(
    runtime: &RuntimeEnv,
    path: &str,
    bytes: Vec<u8>,
) -> Result<bool> {
    let (store, key) = resolve(runtime, path)?;
    let opts = object_store::PutOptions::from(object_store::PutMode::Create);
    match store.put_opts(&key, bytes.into(), opts).await {
        Ok(_) => Ok(true),
        Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
        Err(error) => Err(store_error(error)),
    }
}

/// Conditional update (`If-Match` / `PutMode::Update`). Returns `Ok(true)` if
/// the object matched `version` and was updated, `Ok(false)` if another writer
/// modified or deleted it concurrently.
pub(crate) async fn put_if_match(
    runtime: &RuntimeEnv,
    path: &str,
    bytes: Vec<u8>,
    version: object_store::UpdateVersion,
) -> Result<bool> {
    let (store, key) = resolve(runtime, path)?;
    let opts = object_store::PutOptions::from(object_store::PutMode::Update(version));
    match store.put_opts(&key, bytes.into(), opts).await {
        Ok(_) => Ok(true),
        Err(object_store::Error::Precondition { .. } | object_store::Error::NotFound { .. }) => {
            Ok(false)
        }
        Err(error) => Err(store_error(error)),
    }
}

/// Read one object together with its version metadata for conditional updates.
pub(crate) async fn get_bytes_with_version(
    runtime: &RuntimeEnv,
    path: &str,
    max_bytes: u64,
) -> Result<(bytes::Bytes, object_store::UpdateVersion)> {
    let (store, key) = resolve(runtime, path)?;
    let result = object_store::ObjectStoreExt::get(store.as_ref(), &key)
        .await
        .map_err(store_error)?;
    let version = object_store::UpdateVersion {
        e_tag: result.meta.e_tag.clone(),
        version: result.meta.version.clone(),
    };
    let too_big = || {
        DataFusionError::Execution(format!(
            "object {path:?} is over the {max_bytes} bytes limit for in-memory reads"
        ))
    };
    if result.meta.size > max_bytes {
        return Err(too_big());
    }
    let mut stream = result.into_stream();
    let mut buffer = Vec::new();
    while let Some(chunk) = futures::StreamExt::next(&mut stream).await {
        let chunk = chunk.map_err(store_error)?;
        if (buffer.len() + chunk.len()) as u64 > max_bytes {
            return Err(too_big());
        }
        buffer.extend_from_slice(&chunk);
    }
    Ok((buffer.into(), version))
}

/// Move one staged object `<staged_root>/<rel>` to `<target_root>/<rel>`.
pub(crate) async fn rename_relative(
    runtime: &RuntimeEnv,
    staged_root: &str,
    target_root: &str,
    rel: &str,
) -> Result<()> {
    let src = format!("{}/{}", staged_root.trim_end_matches('/'), rel);
    let dst = format!("{}/{}", target_root.trim_end_matches('/'), rel);
    let (store, src_key) = resolve(runtime, &src)?;
    let (_, dst_key) = resolve(runtime, &dst)?;
    object_store::ObjectStoreExt::rename(store.as_ref(), &src_key, &dst_key)
        .await
        .map_err(store_error)
}

/// Move one staged object `<staged_root>/<rel>` to `<target_root>/<rel>` only
/// if the destination does not already exist (`Ok(false)` on `AlreadyExists`),
/// preventing a fenced writer from overwriting a peer's published file.
pub(crate) async fn rename_relative_if_not_exists(
    runtime: &RuntimeEnv,
    staged_root: &str,
    target_root: &str,
    rel: &str,
) -> Result<bool> {
    let src = format!("{}/{}", staged_root.trim_end_matches('/'), rel);
    let dst = format!("{}/{}", target_root.trim_end_matches('/'), rel);
    let (store, src_key) = resolve(runtime, &src)?;
    let (_, dst_key) = resolve(runtime, &dst)?;
    match object_store::ObjectStoreExt::rename_if_not_exists(store.as_ref(), &src_key, &dst_key)
        .await
    {
        Ok(()) => Ok(true),
        Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
        Err(
            object_store::Error::NotImplemented { .. }
            | object_store::Error::NotSupported { .. },
        ) => {
            // Fallback for object stores without native conditional copy (e.g. S3/MinIO):
            // read staged payload and publish atomically via `PutMode::Create` (`If-None-Match: *`).
            let bytes = get_bytes(runtime, &src, u64::MAX).await?;
            let created = put_if_not_exists(runtime, &dst, bytes.to_vec()).await?;
            if created {
                let _ = delete_one(runtime, &src).await;
            }
            Ok(created)
        }
        Err(error) => Err(store_error(error)),
    }
}

/// Identity metadata for an object-store entry used to fence stale cleanup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RemoteObjectIdentity {
    pub e_tag: Option<String>,
    pub version: Option<String>,
    pub size: u64,
    pub last_modified_ms: i64,
}

impl RemoteObjectIdentity {
    /// Whether this store provided a strong version token (`e_tag` or `version`)
    /// sufficient to distinguish two independent writes to the same path.
    pub(crate) fn has_version_token(&self) -> bool {
        self.e_tag.is_some() || self.version.is_some()
    }
}

/// Fetch object identity (`e_tag`, `version`, `size`, `last_modified_ms`) via HEAD,
/// or `Ok(None)` if missing.
pub(crate) async fn head_identity(
    runtime: &RuntimeEnv,
    path: &str,
) -> Result<Option<RemoteObjectIdentity>> {
    let (store, key) = resolve(runtime, path)?;
    match object_store::ObjectStoreExt::head(store.as_ref(), &key).await {
        Ok(meta) => Ok(Some(RemoteObjectIdentity {
            e_tag: meta.e_tag,
            version: meta.version,
            size: meta.size,
            last_modified_ms: meta.last_modified.timestamp_millis(),
        })),
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(error) => Err(store_error(error)),
    }
}

/// Delete a single object ONLY if its current identity still matches `expected`.
/// Returns `Ok(true)` if the object was deleted, `Ok(false)` if missing or replaced.
pub(crate) async fn delete_one_if_identity_matches(
    runtime: &RuntimeEnv,
    path: &str,
    expected: &RemoteObjectIdentity,
) -> Result<bool> {
    if !expected.has_version_token() {
        return Ok(false);
    }
    let Some(current) = head_identity(runtime, path).await? else {
        return Ok(false);
    };
    if &current != expected {
        return Ok(false);
    }
    delete_one(runtime, path).await?;
    Ok(true)
}

/// Open a streaming multipart upload for `path`.
pub(crate) async fn open_multipart(
    runtime: &RuntimeEnv,
    path: &str,
) -> Result<Box<dyn object_store::MultipartUpload>> {
    let (store, key) = resolve(runtime, path)?;
    object_store::ObjectStoreExt::put_multipart(store.as_ref(), &key)
        .await
        .map_err(store_error)
}

/// Delete a single object, ignoring `NotFound`.
pub(crate) async fn delete_one(runtime: &RuntimeEnv, path: &str) -> Result<()> {
    let (store, key) = resolve(runtime, path)?;
    match object_store::ObjectStoreExt::delete(store.as_ref(), &key).await {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(error) => Err(store_error(error)),
    }
}

/// List all object paths relative to `prefix_path`, sorted lexicographically.
pub(crate) async fn list_relative(runtime: &RuntimeEnv, prefix_path: &str) -> Result<Vec<String>> {
    use futures::TryStreamExt;
    let (store, key) = resolve(runtime, prefix_path.trim_end_matches('/'))?;
    let prefix = format!("{key}/");
    let mut rels: Vec<String> = store
        .list(Some(&key))
        .try_collect::<Vec<_>>()
        .await
        .map_err(store_error)?
        .into_iter()
        .filter_map(|meta| meta.location.as_ref().strip_prefix(&prefix).map(str::to_owned))
        .collect();
    rels.sort();
    Ok(rels)
}

/// Whether `path` names a single object (not a directory). Anything below
/// the path makes it a directory: with a hierarchical namespace (ADLS Gen2,
/// `abfss://`) directories are entries of their own and answer HEAD too.
pub(crate) async fn is_object(runtime: &RuntimeEnv, path: &str) -> Result<bool> {
    let (store, key) = resolve(runtime, path)?;
    let below = store
        .list_with_delimiter(Some(&key))
        .await
        .map_err(store_error)?;
    if !below.objects.is_empty() || !below.common_prefixes.is_empty() {
        return Ok(false);
    }
    match object_store::ObjectStoreExt::head(store.as_ref(), &key).await {
        Ok(_) => Ok(true),
        Err(object_store::Error::NotFound { .. }) => Ok(false),
        Err(error) => Err(store_error(error)),
    }
}

/// Contents of one object.
/// Whole object in memory; refuses objects larger than `max_bytes` before
/// downloading the body.
pub(crate) async fn get_bytes(
    runtime: &RuntimeEnv,
    path: &str,
    max_bytes: u64,
) -> Result<bytes::Bytes> {
    let (store, key) = resolve(runtime, path)?;
    let result = object_store::ObjectStoreExt::get(store.as_ref(), &key)
        .await
        .map_err(store_error)?;
    let too_big = || {
        DataFusionError::Execution(format!(
            "object {path:?} is over the {max_bytes} bytes limit for in-memory reads"
        ))
    };
    // Reported size first (no download), then the bytes actually received.
    if result.meta.size > max_bytes {
        return Err(too_big());
    }
    let mut stream = result.into_stream();
    let mut buffer = Vec::new();
    while let Some(chunk) = futures::StreamExt::next(&mut stream).await {
        let chunk = chunk.map_err(store_error)?;
        if (buffer.len() + chunk.len()) as u64 > max_bytes {
            return Err(too_big());
        }
        buffer.extend_from_slice(&chunk);
    }
    Ok(buffer.into())
}

/// Names of the "directories" directly below an object storage prefix.
pub(crate) async fn child_prefixes(runtime: &RuntimeEnv, path: &str) -> Result<Vec<String>> {
    let (store, key) = resolve(runtime, path.trim_end_matches('/'))?;
    let listing = store
        .list_with_delimiter(Some(&key))
        .await
        .map_err(store_error)?;
    Ok(listing
        .common_prefixes
        .iter()
        .filter_map(|prefix| prefix.filename().map(str::to_owned))
        .collect())
}

/// Every visible object below an object storage path (or the path itself
/// when it names one object), as full URLs. Names starting with `_` or `.`
/// at any level below the path are skipped, as Spark does.
pub(crate) async fn list_files(runtime: &RuntimeEnv, path: &str) -> Result<Vec<String>> {
    Ok(list_file_metas(runtime, path).await?.into_iter().map(|(file, _, _)| file).collect())
}

/// [`list_files`] with each object's size and last-modified time (µs).
pub(crate) async fn list_file_metas(runtime: &RuntimeEnv, path: &str) -> Result<Vec<(String, u64, i64)>> {
    use futures::TryStreamExt;
    let meta = |meta: &object_store::ObjectMeta| (meta.size as u64, meta.last_modified.timestamp_micros());
    if is_object(runtime, path).await? {
        let (store, key) = resolve(runtime, path)?;
        let object = object_store::ObjectStoreExt::head(store.as_ref(), &key)
            .await
            .map_err(store_error)?;
        let (size, modified) = meta(&object);
        return Ok(vec![(path.to_string(), size, modified)]);
    }
    let (store, key) = resolve(runtime, path.trim_end_matches('/'))?;
    let url = Url::parse(path)
        .map_err(|e| DataFusionError::Plan(format!("invalid object storage path {path}: {e}")))?;
    let root = &url[..url::Position::BeforePath];
    let prefix = format!("{key}/");
    let objects: Vec<object_store::ObjectMeta> = store
        .list(Some(&key))
        .try_collect()
        .await
        .map_err(store_error)?;
    let mut files: Vec<(String, u64, i64)> = objects
        .into_iter()
        .filter(|meta| {
            let relative = meta
                .location
                .as_ref()
                .strip_prefix(&prefix)
                .unwrap_or(meta.location.as_ref());
            !relative
                .split('/')
                .any(|part| part.starts_with('_') || part.starts_with('.'))
        })
        .map(|object| {
            let (size, modified) = meta(&object);
            (format!("{root}/{}", object.location), size, modified)
        })
        .collect();
    files.sort();
    Ok(files)
}
