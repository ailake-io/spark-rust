//! Cloud object storage for Spark paths, without Hadoop.
//!
//! `s3://`, `s3a://`, `s3n://`, `gs://`, `abfs[s]://` and `az://` paths get an
//! `object_store` client the first time a bucket/container is used.
//! Credentials and endpoints come from the standard environment variables
//! (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`,
//! `AWS_ENDPOINT` + `AWS_ALLOW_HTTP=true` for MinIO, `GOOGLE_*`, `AZURE_*`),
//! so the driver, the scheduler and every executor resolve the same paths.

use std::sync::Arc;

use datafusion::error::{DataFusionError, Result};
use datafusion::execution::object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use object_store::ObjectStore;
use url::Url;

#[derive(Debug, Default)]
pub struct SparkObjectStoreRegistry {
    inner: DefaultObjectStoreRegistry,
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
        if let Ok(store) = self.inner.get_store(url) {
            return Ok(store);
        }
        let store = cloud_store(url)?;
        self.inner.register_store(url, Arc::clone(&store));
        Ok(store)
    }
}

fn cloud_store(url: &Url) -> Result<Arc<dyn ObjectStore>> {
    let bucket = url.host_str().unwrap_or_default();
    // SPARK_RUST_ALLOWED_BUCKETS (comma-separated `scheme://bucket` or
    // `bucket`) limits which buckets the node's credentials may be used for.
    if let Ok(allowed) = std::env::var("SPARK_RUST_ALLOWED_BUCKETS") {
        let full = format!("{}://{bucket}", url.scheme());
        if !allowed.split(',').map(str::trim).any(|a| a == bucket || a == full) {
            return Err(DataFusionError::Plan(format!(
                "access to {full} is not allowed (SPARK_RUST_ALLOWED_BUCKETS)"
            )));
        }
    }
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
