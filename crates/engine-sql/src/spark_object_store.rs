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
    if allowed.split(',').map(str::trim).any(|a| a == bucket || a == full) {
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
            )))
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
    let var = |names: &[&str]| names.iter().find_map(|n| std::env::var(n).ok().filter(|v| !v.is_empty()));
    let region = var(&["OCI_REGION", "AWS_REGION"]).ok_or_else(|| {
        DataFusionError::Configuration("oci:// paths need OCI_REGION (for example us-ashburn-1)".into())
    })?;
    let endpoint = var(&["OCI_S3_ENDPOINT"])
        .unwrap_or_else(|| format!("https://{namespace}.compat.objectstorage.{region}.oraclecloud.com"));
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
        builder = builder.with_access_key_id(key).with_secret_access_key(secret);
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
        assert_eq!(bucket_name(&Url::parse("oci://lake@ns/t").unwrap()), "lake@ns");
    }

    #[tokio::test]
    async fn get_bytes_refuses_objects_over_the_limit() {
        let context = datafusion::prelude::SessionContext::new();
        let store = std::sync::Arc::new(object_store::memory::InMemory::new());
        context.register_object_store(&Url::parse("s3://bucket").unwrap(), store.clone());
        object_store::ObjectStoreExt::put(store.as_ref(), &object_store::path::Path::from("f.txt"), vec![b'x'; 10].into())
            .await
            .unwrap();
        let runtime = context.runtime_env();
        assert_eq!(get_bytes(&runtime, "s3://bucket/f.txt", 10).await.unwrap().len(), 10);
        let error = get_bytes(&runtime, "s3://bucket/f.txt", 9).await.unwrap_err();
        assert!(error.to_string().contains("over the 9 bytes limit"), "{error}");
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

pub(crate) async fn put(runtime: &RuntimeEnv, path: &str, bytes: Vec<u8>) -> Result<()> {
    let (store, key) = resolve(runtime, path)?;
    object_store::ObjectStoreExt::put(store.as_ref(), &key, bytes.into())
        .await
        .map_err(store_error)?;
    Ok(())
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
pub(crate) async fn get_bytes(runtime: &RuntimeEnv, path: &str, max_bytes: u64) -> Result<bytes::Bytes> {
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

/// Per-file cap for formats read whole into memory (text, ORC).
pub(crate) const MAX_IN_MEMORY_FILE_BYTES: u64 = 1024 * 1024 * 1024;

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
    use futures::TryStreamExt;
    if is_object(runtime, path).await? {
        return Ok(vec![path.to_string()]);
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
    let mut files: Vec<String> = objects
        .into_iter()
        .filter(|meta| {
            let relative = meta.location.as_ref().strip_prefix(&prefix).unwrap_or(meta.location.as_ref());
            !relative.split('/').any(|part| part.starts_with('_') || part.starts_with('.'))
        })
        .map(|meta| format!("{root}/{}", meta.location))
        .collect();
    files.sort();
    Ok(files)
}
