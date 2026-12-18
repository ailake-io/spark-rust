//! Local Arrow checkpoint scans with one stable physical partition per file.

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{
    ArrowSource, FileGroup, FileScanConfig, FileScanConfigBuilder,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::{ExecutionPlan, streaming::PartitionStream};
use futures::StreamExt;
use std::path::PathBuf;
use std::sync::Arc;

pub(crate) type FileOwner = Arc<dyn std::fmt::Debug + Send + Sync>;

#[derive(Debug)]
struct FilePartition {
    schema: SchemaRef,
    config: FileScanConfig,
    owner: Option<FileOwner>,
}

impl PartitionStream for FilePartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, context: Arc<TaskContext>) -> SendableRecordBatchStream {
        // DataSourceExec keeps per-execution work queues; construct a fresh
        // scan for every action so repeated checkpoint reads do not exhaust it.
        let stream = DataSourceExec::from_data_source(self.config.clone())
            .execute(0, context)
            .unwrap_or_else(|error| {
                Box::pin(
                    datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                        self.schema.clone(),
                        futures::stream::once(async move { Err(error) }),
                    ),
                )
            });
        let owner = self.owner.clone();
        Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                self.schema.clone(),
                stream.map(move |batch| {
                    let _keep_alive = &owner;
                    batch
                }),
            ),
        )
    }
}

pub(crate) fn table(
    schema: SchemaRef,
    paths: &[PathBuf],
    owner: Option<FileOwner>,
) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
    let partitions = paths
        .iter()
        .map(|path| {
            let path = std::fs::canonicalize(path)?;
            let size = std::fs::metadata(&path)?.len();
            let location = object_store::path::Path::from_filesystem_path(path)
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            let config = FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::new(ArrowSource::new_file_source(schema.clone())),
            )
            .with_file_group(FileGroup::new(vec![PartitionedFile::new(
                location.to_string(),
                size,
            )]))
            .build();
            Ok(Arc::new(FilePartition {
                schema: schema.clone(),
                config,
                owner: owner.clone(),
            }) as Arc<dyn PartitionStream>)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(
        datafusion::catalog::streaming::StreamingTable::try_new(schema, partitions)?,
    ))
}
