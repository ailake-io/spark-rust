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
        "s3" | "s3a" | "s3n" | "gs" | "abfs" | "abfss" | "az" | "azure"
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
            return self.inner.get_store(url);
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
        scheme => {
            return Err(DataFusionError::Configuration(format!(
                "no object store for scheme '{scheme}' in {url}"
            )))
        }
    })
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
    }
}
