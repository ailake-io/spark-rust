//! Spark reads the files of a scan largest first (`FilePartition` packing
//! sorts splits by length, descending), so unordered results list the rows
//! of bigger files first, ties in Hadoop's listing order (readdir for local
//! files). DataFusion keeps path order and splits by its own sizes. This
//! rule rebuilds the scan's partitions as Spark's `FilePartition` does, so
//! partitions, their files and collected row order follow Spark.

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Result, config::ConfigOptions};
use datafusion::datasource::listing::{FileRange, PartitionedFile};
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
        config_options: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let Some(source) = plan.downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(plan));
            };
            let Some(config) = source.data_source().downcast_ref::<FileScanConfig>() else {
                return Ok(Transformed::no(plan));
            };
            // Sorted scans keep their order.
            let original_groups = config.file_groups.len();
            if !config.output_ordering.is_empty()
                || config.file_groups.iter().map(FileGroup::len).sum::<usize>() < 2
                    && config
                        .file_groups
                        .iter()
                        .flat_map(FileGroup::iter)
                        .all(|file| file.range.is_none())
            {
                return Ok(Transformed::no(plan));
            }
            // Whole files (DataFusion's byte ranges merged back), in listing order.
            let splittable = config
                .file_groups
                .iter()
                .flat_map(FileGroup::iter)
                .any(|file| file.range.is_some());
            let mut files: Vec<PartitionedFile> = Vec::new();
            for file in config.file_groups.iter().flat_map(FileGroup::iter) {
                if !files.iter().any(|f| f.object_meta.location == file.object_meta.location) {
                    let mut whole = file.clone();
                    whole.range = None;
                    files.push(whole);
                }
            }
            let listing = readdir_positions(&files);
            files.sort_by(|a, b| {
                listing
                    .get(a.object_meta.location.as_ref())
                    .cmp(&listing.get(b.object_meta.location.as_ref()))
                    .then_with(|| a.object_meta.location.cmp(&b.object_meta.location))
            });
            // FilePartition.maxSplitBytes with Spark's defaults
            // (maxPartitionBytes 128 MiB, openCostInBytes 4 MiB, minimum
            // partitions = cores).
            const MAX_PARTITION_BYTES: u64 = 128 << 20;
            const OPEN_COST: u64 = 4 << 20;
            let cores = config_options.execution.target_partitions.max(1) as u64;
            let total: u64 = files.iter().map(|f| f.object_meta.size + OPEN_COST).sum();
            let max_split = MAX_PARTITION_BYTES.min(OPEN_COST.max(total / cores));
            let mut splits: Vec<PartitionedFile> = Vec::new();
            for file in files {
                let size = file.object_meta.size;
                if splittable && size > max_split {
                    let mut start = 0;
                    while start < size {
                        let end = (start + max_split).min(size);
                        let mut split = file.clone();
                        split.range = Some(FileRange {
                            start: start as i64,
                            end: end as i64,
                        });
                        splits.push(split);
                        start = end;
                    }
                } else {
                    splits.push(file);
                }
            }
            let length = |f: &PartitionedFile| {
                f.range
                    .as_ref()
                    .map_or(f.object_meta.size, |r| (r.end - r.start) as u64)
            };
            // Stable: equal lengths keep listing (readdir) order.
            splits.sort_by(|a, b| length(b).cmp(&length(a)));
            // FilePartition.getFilePartitions: next-fit packing.
            let mut groups: Vec<Vec<PartitionedFile>> = Vec::new();
            let mut current: Vec<PartitionedFile> = Vec::new();
            let mut current_size = 0;
            for split in splits {
                let size = length(&split);
                if !current.is_empty() && current_size + size > max_split {
                    groups.push(std::mem::take(&mut current));
                    current_size = 0;
                }
                current_size += size + OPEN_COST;
                current.push(split);
            }
            if !current.is_empty() {
                groups.push(current);
            }
            // A single-partition scan may feed operators that need one partition.
            if original_groups == 1 {
                groups = vec![groups.concat()];
            }
            let groups = groups.into_iter().map(FileGroup::new).collect::<Vec<_>>();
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
