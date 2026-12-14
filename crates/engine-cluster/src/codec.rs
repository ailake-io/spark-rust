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
use datafusion::datasource::file_format::FileFormatFactory;
use datafusion::datasource::MemTable;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Extension, LogicalPlan};
use datafusion::prelude::SessionContext;
use datafusion_proto::logical_plan::LogicalExtensionCodec;

const MAGIC: &[u8] = b"SPARK-RUST-ROWS1";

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
        self.inner.try_decode(buf, inputs, ctx)
    }

    fn try_encode(&self, node: &Extension, buf: &mut Vec<u8>) -> Result<()> {
        self.inner.try_encode(node, buf)
    }

    fn try_decode_table_provider(
        &self,
        buf: &[u8],
        table_ref: &TableReference,
        schema: SchemaRef,
        ctx: &TaskContext,
    ) -> Result<Arc<dyn TableProvider>> {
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
