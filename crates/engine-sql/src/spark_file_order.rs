//! Spark reads the files of a scan largest first (`FilePartition` packing
//! sorts splits by length, descending), so unordered results list the rows
//! of bigger files first. DataFusion keeps listing (path) order. This rule
//! reorders the files inside each scan group the Spark way, ties by path,
//! without changing how files are grouped into partitions.

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Result, config::ConfigOptions};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;

#[derive(Debug, Default)]
pub struct SparkFileOrderRule;

impl PhysicalOptimizerRule for SparkFileOrderRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let Some(source) = plan.downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(plan));
            };
            let Some(config) = source.data_source().downcast_ref::<FileScanConfig>() else {
                return Ok(Transformed::no(plan));
            };
            // Sorted scans and split files must keep their order.
            let keep = !config.output_ordering.is_empty()
                || config.file_groups.iter().all(|group| group.len() < 2)
                || config
                    .file_groups
                    .iter()
                    .flat_map(FileGroup::iter)
                    .any(|file| file.range.is_some());
            if keep {
                return Ok(Transformed::no(plan));
            }
            let groups = config
                .file_groups
                .iter()
                .map(|group| {
                    let mut files = group.files().to_vec();
                    files.sort_by(|a, b| {
                        b.object_meta
                            .size
                            .cmp(&a.object_meta.size)
                            .then_with(|| a.object_meta.location.cmp(&b.object_meta.location))
                    });
                    let sorted = FileGroup::new(files);
                    match group.file_statistics(None) {
                        Some(statistics) => sorted.with_statistics(Arc::new(statistics.clone())),
                        None => sorted,
                    }
                })
                .collect::<Vec<_>>();
            let config = FileScanConfigBuilder::from(config.clone())
                .with_file_groups(groups)
                .build();
            Ok(Transformed::yes(
                DataSourceExec::from_data_source(config) as Arc<dyn ExecutionPlan>
            ))
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &str {
        "spark_file_order"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
