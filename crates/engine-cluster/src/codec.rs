//! Logical plan codec for Spark sessions on the cluster.
//!
//! File tables (Parquet, CSV, ...) travel as their scan description, as in
//! Ballista. Any other table the driver session knows (`range`, local
//! DataFrames, temp views over in-memory data, ...) has no serialized form,
//! so the driver reads it and ships its rows as Arrow IPC; the scheduler
//! turns them back into an in-memory table.

use std::io::Cursor;
use std::sync::Arc;

use ballista_core::serde::BallistaLogicalExtensionCodec;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::catalog::TableProvider;
use datafusion::common::TableReference;
use datafusion::datasource::MemTable;
use datafusion::datasource::file_format::FileFormatFactory;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Extension, LogicalPlan, ScalarUDF};
use datafusion::prelude::SessionContext;
use datafusion_proto::logical_plan::LogicalExtensionCodec;

const MAGIC: &[u8] = b"SPARK-RUST-ROWS1";
/// `range` travels as its parameters and is generated where it runs.
const RANGE_MAGIC: &[u8] = b"SPARK-RUST-RANGE1";
const PARTITION_ID_MAGIC: &[u8] = b"SPARK-RUST-PARTITION-ID1";

/// Optional partition ids after a node's own bytes: nothing (all
/// partitions), or a 1 byte then each id as a little-endian u64.
fn encode_partition_ids(ids: Option<&[usize]>, buf: &mut Vec<u8>) {
    if let Some(ids) = ids {
        buf.push(1);
        for id in ids {
            buf.extend_from_slice(&(*id as u64).to_le_bytes());
        }
    }
}

fn decode_partition_ids(bytes: &[u8]) -> Result<Option<Vec<usize>>> {
    let Some((flag, ids)) = bytes.split_first() else {
        return Ok(None);
    };
    if *flag != 1 || ids.len() % 8 != 0 {
        return Err(DataFusionError::Internal("bad partition ids encoding".into()));
    }
    ids.chunks(8)
        .map(|chunk| {
            let value = u64::from_le_bytes(chunk.try_into().expect("8 bytes"));
            usize::try_from(value)
                .map_err(|_| DataFusionError::Internal("bad partition id".into()))
        })
        .collect::<Result<Vec<_>>>()
        .map(Some)
}
use engine_sql::spark_partition_id::PartitionIdExec;
use engine_sql::spark_range::{SparkRange, SparkRangeExec, SparkRangeTable};

/// Serializes scalar UDFs that are not in every node's function registry
/// (Java/Scala UDFs through the JVM bridge, ...), so plans using them can
/// run on executors. Registered once per process (driver, scheduler and
/// workers) with [`register_udf_codec`].
pub trait UdfCodec: Send + Sync {
    /// Payload for `udf`, or `None` when this codec does not handle it.
    fn encode(&self, udf: &ScalarUDF) -> Option<Vec<u8>>;
    /// The UDF named `name` back from `encode`'s payload, if it is ours.
    fn decode(&self, name: &str, payload: &[u8]) -> Option<Result<Arc<ScalarUDF>>>;
}

static UDF_CODECS: std::sync::RwLock<Vec<Arc<dyn UdfCodec>>> = std::sync::RwLock::new(Vec::new());

pub fn register_udf_codec(codec: Arc<dyn UdfCodec>) {
    UDF_CODECS.write().expect("udf codecs lock").push(codec);
}

/// Serializes custom physical [`datafusion::physical_plan::ExecutionPlan`] nodes
/// (such as distributed Python `MapPartitions` executors) across Ballista
/// scheduler and worker processes.
pub trait PhysicalNodeCodec: Send + Sync {
    /// Encode `node` into bytes, or return `None` if this codec does not handle it.
    fn encode(
        &self,
        node: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    ) -> Option<Result<Vec<u8>>>;

    /// Decode `payload` back into an `ExecutionPlan` over `inputs`, or return
    /// `None` if `payload` does not belong to this codec.
    fn decode(
        &self,
        payload: &[u8],
        inputs: &[Arc<dyn datafusion::physical_plan::ExecutionPlan>],
    ) -> Option<Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>>>;
}

/// Serializes custom logical [`Extension`] nodes across Ballista driver and
/// scheduler processes.
pub trait LogicalNodeCodec: Send + Sync {
    fn encode(&self, node: &Extension) -> Option<Result<Vec<u8>>>;
    fn decode(&self, payload: &[u8], inputs: &[LogicalPlan]) -> Option<Result<Extension>>;
}

static PHYSICAL_NODE_CODECS: std::sync::RwLock<Vec<Arc<dyn PhysicalNodeCodec>>> =
    std::sync::RwLock::new(Vec::new());
static LOGICAL_NODE_CODECS: std::sync::RwLock<Vec<Arc<dyn LogicalNodeCodec>>> =
    std::sync::RwLock::new(Vec::new());

pub fn register_physical_node_codec(codec: Arc<dyn PhysicalNodeCodec>) {
    PHYSICAL_NODE_CODECS
        .write()
        .expect("physical node codecs lock")
        .push(codec);
}

pub fn register_logical_node_codec(codec: Arc<dyn LogicalNodeCodec>) {
    LOGICAL_NODE_CODECS
        .write()
        .expect("logical node codecs lock")
        .push(codec);
}

fn encode_udf(udf: &ScalarUDF, buf: &mut Vec<u8>) -> Result<()> {
    for codec in UDF_CODECS.read().expect("udf codecs lock").iter() {
        if let Some(payload) = codec.encode(udf) {
            buf.extend_from_slice(&payload);
            return Ok(());
        }
    }
    // Built-in or registry functions travel by name.
    Ok(())
}

fn decode_udf(name: &str, buf: &[u8]) -> Result<Arc<ScalarUDF>> {
    for codec in UDF_CODECS.read().expect("udf codecs lock").iter() {
        if let Some(udf) = codec.decode(name, buf) {
            return udf;
        }
    }
    if let Some(udf) = engine_sql::internal_scalar_udf(name) {
        return Ok(udf);
    }
    Err(DataFusionError::NotImplemented(format!(
        "function '{name}' cannot be decoded on this node (is its plugin configured?)"
    )))
}

/// Physical plan codec: Ballista's, plus pluggable UDFs.
#[derive(Debug, Default)]
pub struct SparkPhysicalCodec {
    inner: ballista_core::serde::BallistaPhysicalExtensionCodec,
}

impl datafusion_proto::physical_plan::PhysicalExtensionCodec for SparkPhysicalCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn datafusion::physical_plan::ExecutionPlan>],
        ctx: &TaskContext,
        converter: &dyn datafusion_proto::physical_plan::PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        if let Some(rest) = buf.strip_prefix(RANGE_MAGIC) {
            let (with_id, range) = rest
                .split_first()
                .ok_or_else(|| DataFusionError::Internal("truncated range plan".into()))?;
            const RANGE_BYTES: usize = 32;
            let (range, ids) = range.split_at(range.len().min(RANGE_BYTES));
            return Ok(Arc::new(SparkRangeExec::with_partition_ids(
                SparkRange::decode(range)?,
                *with_id != 0,
                decode_partition_ids(ids)?,
            )));
        }
        if let Some(rest) = buf.strip_prefix(PARTITION_ID_MAGIC) {
            let input = inputs.first().cloned().ok_or_else(|| {
                DataFusionError::Internal("SparkPartitionIdExec plan has no input".into())
            })?;
            return Ok(Arc::new(PartitionIdExec::with_partition_ids(
                input,
                decode_partition_ids(rest)?,
            )));
        }
        for codec in PHYSICAL_NODE_CODECS
            .read()
            .expect("physical node codecs lock")
            .iter()
        {
            if let Some(decoded) = codec.decode(buf, inputs) {
                return decoded;
            }
        }
        self.inner.try_decode(buf, inputs, ctx, converter)
    }

    fn try_encode(
        &self,
        node: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        buf: &mut Vec<u8>,
        converter: &dyn datafusion_proto::physical_plan::PhysicalProtoConverterExtension,
    ) -> Result<()> {
        if let Some(range) = node.downcast_ref::<SparkRangeExec>() {
            buf.extend_from_slice(RANGE_MAGIC);
            buf.push(u8::from(range.with_id));
            buf.extend_from_slice(&range.range.encode());
            encode_partition_ids(range.partition_ids.as_deref(), buf);
            return Ok(());
        }
        if let Some(partition_id) = node.downcast_ref::<PartitionIdExec>() {
            buf.extend_from_slice(PARTITION_ID_MAGIC);
            encode_partition_ids(partition_id.partition_ids(), buf);
            return Ok(());
        }
        for codec in PHYSICAL_NODE_CODECS
            .read()
            .expect("physical node codecs lock")
            .iter()
        {
            if let Some(encoded) = codec.encode(&node) {
                buf.extend_from_slice(&encoded?);
                return Ok(());
            }
        }
        self.inner.try_encode(node, buf, converter)
    }

    fn try_decode_udf(&self, name: &str, buf: &[u8]) -> Result<Arc<ScalarUDF>> {
        decode_udf(name, buf)
    }

    fn try_encode_udf(&self, node: &ScalarUDF, buf: &mut Vec<u8>) -> Result<()> {
        encode_udf(node, buf)
    }
}

#[derive(Debug, Default)]
pub struct SparkLogicalCodec {
    inner: BallistaLogicalExtensionCodec,
}

impl LogicalExtensionCodec for SparkLogicalCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[LogicalPlan],
        ctx: &TaskContext,
    ) -> Result<Extension> {
        if buf == PARTITION_ID_MAGIC {
            let input = inputs.first().cloned().ok_or_else(|| {
                DataFusionError::Internal("SparkPartitionId plan has no input".into())
            })?;
            return engine_sql::spark_partition_id::logical_extension(input);
        }
        for codec in LOGICAL_NODE_CODECS
            .read()
            .expect("logical node codecs lock")
            .iter()
        {
            if let Some(decoded) = codec.decode(buf, inputs) {
                return decoded;
            }
        }
        self.inner.try_decode(buf, inputs, ctx)
    }

    fn try_encode(&self, node: &Extension, buf: &mut Vec<u8>) -> Result<()> {
        if engine_sql::spark_partition_id::is_logical_extension(node) {
            buf.extend_from_slice(PARTITION_ID_MAGIC);
            return Ok(());
        }
        for codec in LOGICAL_NODE_CODECS
            .read()
            .expect("logical node codecs lock")
            .iter()
        {
            if let Some(encoded) = codec.encode(node) {
                buf.extend_from_slice(&encoded?);
                return Ok(());
            }
        }
        self.inner.try_encode(node, buf)
    }

    fn try_decode_table_provider(
        &self,
        buf: &[u8],
        table_ref: &TableReference,
        schema: SchemaRef,
        ctx: &TaskContext,
    ) -> Result<Arc<dyn TableProvider>> {
        if let Some(range) = buf.strip_prefix(RANGE_MAGIC) {
            return Ok(Arc::new(SparkRangeTable(SparkRange::decode(range)?)));
        }
        let Some(ipc) = buf.strip_prefix(MAGIC) else {
            return self
                .inner
                .try_decode_table_provider(buf, table_ref, schema, ctx);
        };
        let reader = StreamReader::try_new(Cursor::new(ipc), None)?;
        let batches = reader.collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(Arc::new(MemTable::try_new(schema, vec![batches])?))
    }

    fn try_encode_table_provider(
        &self,
        table_ref: &TableReference,
        node: Arc<dyn TableProvider>,
        buf: &mut Vec<u8>,
    ) -> Result<()> {
        if let Some(range) = node.downcast_ref::<SparkRangeTable>() {
            buf.extend_from_slice(RANGE_MAGIC);
            buf.extend_from_slice(&range.0.encode());
            return Ok(());
        }
        if self
            .inner
            .try_encode_table_provider(table_ref, Arc::clone(&node), buf)
            .is_ok()
        {
            return Ok(());
        }
        // ponytail: whole table goes through the driver; fine for driver-side
        // data (range, createDataFrame, cached views). Big sources should be
        // files/object storage, which serialize as scans above.
        buf.clear();
        buf.extend_from_slice(MAGIC);
        let schema = node.schema();
        let batches = read_all(node)?;
        let mut writer = StreamWriter::try_new(&mut *buf, &schema)?;
        for batch in &batches {
            writer.write(batch)?;
        }
        writer.finish()?;
        Ok(())
    }

    fn try_decode_file_format(
        &self,
        buf: &[u8],
        ctx: &TaskContext,
    ) -> Result<Arc<dyn FileFormatFactory>> {
        self.inner.try_decode_file_format(buf, ctx)
    }

    fn try_decode_udf(&self, name: &str, buf: &[u8]) -> Result<Arc<ScalarUDF>> {
        decode_udf(name, buf)
    }

    fn try_encode_udf(&self, node: &ScalarUDF, buf: &mut Vec<u8>) -> Result<()> {
        encode_udf(node, buf)
    }

    fn try_encode_file_format(
        &self,
        buf: &mut Vec<u8>,
        node: Arc<dyn FileFormatFactory>,
    ) -> Result<()> {
        self.inner.try_encode_file_format(buf, node)
    }
}

/// Scan a table to completion from synchronous code (plan encoding).
fn read_all(table: Arc<dyn TableProvider>) -> Result<Vec<datafusion::arrow::array::RecordBatch>> {
    std::thread::scope(|scope| {
        scope
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?
                    .block_on(async move {
                        let ctx = SessionContext::new();
                        ctx.read_table(table)?.collect().await
                    })
            })
            .join()
            .map_err(|_| DataFusionError::Execution("table read thread panicked".into()))?
    })
}

#[cfg(test)]
mod range_codec_tests {
    use super::*;
    use datafusion_proto::physical_plan::AsExecutionPlan;
    use datafusion_proto::protobuf::PhysicalPlanNode;

    #[test]
    fn range_plan_roundtrips() {
        let codec = SparkPhysicalCodec::default();
        let plan: Arc<dyn datafusion::physical_plan::ExecutionPlan> = Arc::new(
            SparkRangeExec::new(SparkRange::new(0, 10, 1, 2).unwrap(), true),
        );
        let proto = PhysicalPlanNode::try_from_physical_plan(plan, &codec).unwrap();
        let ctx = SessionContext::new();
        let decoded = proto
            .try_into_physical_plan(&ctx.task_ctx(), &codec)
            .unwrap();
        assert!(decoded.downcast_ref::<SparkRangeExec>().is_some());
    }

    #[test]
    fn restricted_range_keeps_its_partition_ids() {
        let codec = SparkPhysicalCodec::default();
        let range = SparkRange::new(0, 10, 1, 4).unwrap();
        let plan: Arc<dyn datafusion::physical_plan::ExecutionPlan> = Arc::new(
            SparkRangeExec::with_partition_ids(range, true, Some(vec![2, 3])),
        );
        let proto = PhysicalPlanNode::try_from_physical_plan(plan, &codec).unwrap();
        let ctx = SessionContext::new();
        let decoded = proto
            .try_into_physical_plan(&ctx.task_ctx(), &codec)
            .unwrap();
        assert_eq!(decoded.properties().partitioning.partition_count(), 2);
        let range = decoded.downcast_ref::<SparkRangeExec>().unwrap();
        assert_eq!(range.partition_ids, Some(vec![2, 3]));
    }
}
