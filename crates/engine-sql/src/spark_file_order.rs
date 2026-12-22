//! Spark reads the files of a scan largest first (`FilePartition` packing
//! sorts splits by length, descending), so unordered results list the rows
//! of bigger files first, ties in Hadoop's listing order (readdir for local
//! files). DataFusion keeps path order. This rule sorts the scan's files the
//! Spark way across all groups, then refills the groups in order, keeping
//! each group's size, so collected rows follow Spark's partition order.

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
                || config.file_groups.iter().map(FileGroup::len).sum::<usize>() < 2
                || config
                    .file_groups
                    .iter()
                    .flat_map(FileGroup::iter)
                    .any(|file| file.range.is_some());
            if keep {
                return Ok(Transformed::no(plan));
            }
            let mut files = config
                .file_groups
                .iter()
                .flat_map(|group| group.files().to_vec())
                .collect::<Vec<_>>();
            // Spark's sort is stable over Hadoop's listing, which for local
            // files is the directory's readdir order: equal sizes follow it
            // (then the path).
            let listing = readdir_positions(&files);
            files.sort_by(|a, b| {
                b.object_meta
                    .size
                    .cmp(&a.object_meta.size)
                    .then_with(|| {
                        listing
                            .get(a.object_meta.location.as_ref())
                            .cmp(&listing.get(b.object_meta.location.as_ref()))
                    })
                    .then_with(|| a.object_meta.location.cmp(&b.object_meta.location))
            });
            let mut files = files.into_iter();
            // Group statistics no longer describe the refilled groups.
            let groups = config
                .file_groups
                .iter()
                .map(|group| FileGroup::new(files.by_ref().take(group.len()).collect()))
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

/// Position of each local file in its directory's `readdir` listing (what
/// `java.io.File.list` returns), keyed by object-store location.
fn readdir_positions(
    files: &[datafusion::datasource::listing::PartitionedFile],
) -> std::collections::HashMap<String, usize> {
    let mut positions = std::collections::HashMap::new();
    let mut seen = std::collections::HashSet::new();
    for file in files {
        let location = file.object_meta.location.as_ref();
        let local = std::path::Path::new("/").join(location);
        let Some(parent) = local.parent() else { continue };
        if !seen.insert(parent.to_path_buf()) {
            continue;
        }
        let Ok(entries) = std::fs::read_dir(parent) else { continue };
        for (index, entry) in entries.flatten().enumerate() {
            let path = entry.path();
            if let Some(relative) = path.to_str().and_then(|p| p.strip_prefix('/')) {
                positions.insert(relative.to_owned(), index);
            }
        }
    }
    positions
}
