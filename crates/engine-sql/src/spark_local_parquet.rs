//! Direct `pread`-based local Parquet reader with bounded footer metadata
//! caching.
//!
//! DataFusion's default `ParquetFileReaderFactory` delegates local reads to
//! `object_store::local::LocalFileSystem::get_ranges`, which dispatches every
//! row-group read through `tokio::task::spawn_blocking` and re-opens/closes
//! the file descriptor on every range request. For page-cached local files
//! across 4+ partitions, those thread handoffs and repeated `open`/`close`
//! syscalls drop CPU utilization and add kernel overhead.
//!
//! [`SparkLocalParquetIoRule`] attaches [`LocalParquetReaderFactory`] to local
//! `file://` [`ParquetSource`] scans: each partition opens its file once,
//! coalesces nearby column-chunk ranges into direct `pread(2)` calls (no
//! `spawn_blocking` hop), and caches parsed `ParquetMetaData` keyed by
//! `(path, size, mtime_nanos, page_index_policy)` so overwritten files always
//! invalidate automatically.

use std::collections::HashMap;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};

use bytes::Bytes;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{
    FileScanConfig, FileScanConfigBuilder, ParquetFileReaderFactory, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::errors::{ParquetError, Result as ParquetResult};
use datafusion::parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::ExecutionPlan;
use futures::future::BoxFuture;
use futures::FutureExt;

const META_CACHE_MAX_ENTRIES: usize = 512;
const COALESCE_MAX_GAP: u64 = 64 * 1024;
const COALESCE_MAX_SPAN: u64 = 8 * 1024 * 1024;

type MetaCacheKey = (PathBuf, u64, i64, u8);
type MetaCache = Mutex<HashMap<MetaCacheKey, Arc<ParquetMetaData>>>;

#[derive(Debug, Default)]
pub(crate) struct SparkLocalParquetIoRule;

impl PhysicalOptimizerRule for SparkLocalParquetIoRule {
    fn name(&self) -> &str {
        "spark_local_parquet_io"
    }

    fn schema_check(&self) -> bool {
        true
    }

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
            if config.object_store_url.as_str() != "file://" {
                return Ok(Transformed::no(plan));
            }
            let Some(pq_source) = config.file_source.downcast_ref::<ParquetSource>() else {
                return Ok(Transformed::no(plan));
            };
            if pq_source.parquet_file_reader_factory().is_some() {
                return Ok(Transformed::no(plan));
            }
            let updated_source = pq_source
                .clone()
                .with_parquet_file_reader_factory(LocalParquetReaderFactory::global());
            let updated_config = FileScanConfigBuilder::from(config.clone())
                .with_source(Arc::new(updated_source))
                .build();
            Ok(Transformed::yes(
                DataSourceExec::from_data_source(updated_config) as Arc<dyn ExecutionPlan>,
            ))
        })
        .map(|transformed| transformed.data)
    }
}

#[derive(Debug)]
struct LocalParquetReaderFactory {
    cache: Arc<MetaCache>,
}

impl LocalParquetReaderFactory {
    fn global() -> Arc<dyn ParquetFileReaderFactory> {
        static FACTORY: OnceLock<Arc<dyn ParquetFileReaderFactory>> = OnceLock::new();
        Arc::clone(FACTORY.get_or_init(|| {
            Arc::new(Self {
                cache: Arc::new(Mutex::new(HashMap::new())),
            })
        }))
    }
}

fn local_path_for(location: &object_store::path::Path) -> PathBuf {
    let mut path = PathBuf::from("/");
    for part in location.parts() {
        path.push(part.as_ref());
    }
    path
}

fn policy_tag(policy: PageIndexPolicy) -> u8 {
    match policy {
        PageIndexPolicy::Skip => 0,
        PageIndexPolicy::Optional => 1,
        PageIndexPolicy::Required => 2,
    }
}

impl ParquetFileReaderFactory for LocalParquetReaderFactory {
    fn create_reader(
        &self,
        _partition_index: usize,
        partitioned_file: PartitionedFile,
        _metadata_size_hint: Option<usize>,
        _metrics: &ExecutionPlanMetricsSet,
    ) -> Result<Box<dyn AsyncFileReader + Send>> {
        let path = local_path_for(&partitioned_file.object_meta.location);
        let file = std::fs::File::open(&path).map_err(|err| {
            DataFusionError::External(Box::new(std::io::Error::new(
                err.kind(),
                format!("failed to open local parquet {}: {err}", path.display()),
            )))
        })?;
        let file_size = partitioned_file.object_meta.size;
        let mtime_nanos = partitioned_file
            .object_meta
            .last_modified
            .timestamp_nanos_opt()
            .unwrap_or_else(|| partitioned_file.object_meta.last_modified.timestamp_micros() * 1000);
        Ok(Box::new(LocalDirectParquetReader {
            file,
            path,
            file_size,
            mtime_nanos,
            cache: Arc::clone(&self.cache),
        }))
    }
}

struct LocalDirectParquetReader {
    file: std::fs::File,
    path: PathBuf,
    file_size: u64,
    mtime_nanos: i64,
    cache: Arc<MetaCache>,
}

fn read_exact_at_file(file: &std::fs::File, offset: u64, len: usize) -> ParquetResult<Bytes> {
    if len == 0 {
        return Ok(Bytes::new());
    }
    let mut buf = vec![0u8; len];
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_exact_at(&mut buf, offset)
            .map_err(|e| ParquetError::External(Box::new(e)))?;
    }
    #[cfg(not(unix))]
    {
        use std::io::{Read, Seek, SeekFrom};
        let mut f = file
            .try_clone()
            .map_err(|e| ParquetError::External(Box::new(e)))?;
        f.seek(SeekFrom::Start(offset))
            .map_err(|e| ParquetError::External(Box::new(e)))?;
        f.read_exact(&mut buf)
            .map_err(|e| ParquetError::External(Box::new(e)))?;
    }
    Ok(Bytes::from(buf))
}

impl AsyncFileReader for LocalDirectParquetReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        let len = range.end.saturating_sub(range.start) as usize;
        let res = read_exact_at_file(&self.file, range.start, len);
        futures::future::ready(res).boxed()
    }

    fn get_byte_ranges(&mut self, ranges: Vec<Range<u64>>) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>>
    where
        Self: Send,
    {
        let res = (|| -> ParquetResult<Vec<Bytes>> {
            if ranges.is_empty() {
                return Ok(Vec::new());
            }
            if ranges.len() == 1 {
                let r = &ranges[0];
                let len = r.end.saturating_sub(r.start) as usize;
                return Ok(vec![read_exact_at_file(&self.file, r.start, len)?]);
            }

            let mut indexed: Vec<(usize, Range<u64>)> =
                ranges.into_iter().enumerate().collect();
            indexed.sort_unstable_by_key(|(_, r)| (r.start, r.end));

            let mut out = vec![Bytes::new(); indexed.len()];
            let mut i = 0;
            while i < indexed.len() {
                let span_start = indexed[i].1.start;
                let mut span_end = indexed[i].1.end;
                let mut j = i + 1;
                while j < indexed.len() {
                    let next = &indexed[j].1;
                    let gap = next.start.saturating_sub(span_end);
                    let new_end = span_end.max(next.end);
                    if gap <= COALESCE_MAX_GAP && new_end.saturating_sub(span_start) <= COALESCE_MAX_SPAN {
                        span_end = new_end;
                        j += 1;
                    } else {
                        break;
                    }
                }
                let span_len = span_end.saturating_sub(span_start) as usize;
                let data = read_exact_at_file(&self.file, span_start, span_len)?;
                for (orig_idx, r) in &indexed[i..j] {
                    let rel_start = r.start.saturating_sub(span_start) as usize;
                    let rel_end = r.end.saturating_sub(span_start) as usize;
                    out[*orig_idx] = data.slice(rel_start..rel_end);
                }
                i = j;
            }
            Ok(out)
        })();
        futures::future::ready(res).boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        let col_policy = options.map_or(PageIndexPolicy::Skip, |o| o.column_index_policy());
        let off_policy = options.map_or(PageIndexPolicy::Skip, |o| o.offset_index_policy());
        let policy_bits = (policy_tag(col_policy) << 2) | policy_tag(off_policy);
        let key: MetaCacheKey = (
            self.path.clone(),
            self.file_size,
            self.mtime_nanos,
            policy_bits,
        );
        if let Ok(guard) = self.cache.lock() {
            if let Some(cached) = guard.get(&key) {
                return futures::future::ready(Ok(Arc::clone(cached))).boxed();
            }
        }
        let parsed = ParquetMetaDataReader::new()
            .with_column_index_policy(col_policy)
            .with_offset_index_policy(off_policy)
            .parse_and_finish(&self.file)
            .map(Arc::new);
        if let Ok(meta) = &parsed {
            if let Ok(mut guard) = self.cache.lock() {
                if guard.len() >= META_CACHE_MAX_ENTRIES {
                    guard.clear();
                }
                guard.insert(key, Arc::clone(meta));
            }
        }
        futures::future::ready(parsed).boxed()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Float64Array, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;

    use crate::NativeSession;

    #[tokio::test]
    async fn local_parquet_direct_io_reads_and_invalidates_on_overwrite() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("sample.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Float64, false),
        ]));

        let write_file = |ids: Vec<i64>, vals: Vec<f64>| {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(Float64Array::from(vals)),
                ],
            )
            .expect("batch");
            let file = std::fs::File::create(&path).expect("create");
            let mut writer =
                datafusion::parquet::arrow::ArrowWriter::try_new(file, Arc::clone(&schema), None)
                    .expect("writer");
            writer.write(&batch).expect("write");
            writer.close().expect("close");
        };

        write_file(vec![0, 1, 2, 3], vec![1.0, 2.0, 3.0, 4.0]);
        let session = NativeSession::new();
        let path_str = path.to_string_lossy().to_string();

        let batches = session
            .sql(&format!(
                "SELECT sum(val) FROM parquet.`{path_str}` WHERE id % 2 = 0"
            ))
            .await
            .expect("sql")
            .collect()
            .await
            .expect("collect");
        let s = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("f64")
            .value(0);
        assert_eq!(s, 4.0);

        // Overwrite with different size so metadata cache invalidates automatically.
        write_file(vec![0, 1, 2, 3, 4, 5], vec![10.0, 20.0, 30.0, 40.0, 50.0, 60.0]);
        let batches2 = session
            .sql(&format!(
                "SELECT sum(val) FROM parquet.`{path_str}` WHERE id % 2 = 0"
            ))
            .await
            .expect("sql2")
            .collect()
            .await
            .expect("collect2");
        let s2 = batches2[0]
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("f64")
            .value(0);
        assert_eq!(s2, 90.0);
    }
}
