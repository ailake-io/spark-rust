//! Spark's `range` as a lazy, partitioned source: rows are generated batch by
//! batch while scanning, never materialized up front, and a plan carries only
//! `(start, end, step, partitions)` so cluster nodes can rebuild it.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{Int64Array, RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};

const BATCH_ROWS: u64 = 8192;

/// `range(start, end, step)` split into `partitions` contiguous slices.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SparkRange {
    pub start: i64,
    pub end: i64,
    pub step: i64,
    pub partitions: usize,
}

/// Spark's `defaultParallelism` under `local[*]`: the number of cores, or
/// `SPARK_RUST_DEFAULT_PARALLELISM` (as `local[N]`).
pub fn default_parallelism() -> usize {
    std::env::var("SPARK_RUST_DEFAULT_PARALLELISM")
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|&n: &usize| n > 0)
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, |n| n.get()))
}

/// Upper bound on `range` partitions: each one becomes a task.
pub const MAX_RANGE_PARTITIONS: usize = 65_536;

impl SparkRange {
    pub fn new(start: i64, end: i64, step: i64, partitions: usize) -> Result<Self> {
        if step == 0 {
            return Err(DataFusionError::Plan("range step cannot be zero".into()));
        }
        if partitions == 0 || partitions > MAX_RANGE_PARTITIONS {
            return Err(DataFusionError::Plan(format!(
                "range partition count must be between 1 and {MAX_RANGE_PARTITIONS}, got {partitions}"
            )));
        }
        Ok(Self {
            start,
            end,
            step,
            partitions,
        })
    }

    pub(crate) fn count(&self) -> u64 {
        let (distance, stride) = if self.step > 0 && self.start < self.end {
            (
                i128::from(self.end) - i128::from(self.start),
                i128::from(self.step),
            )
        } else if self.step < 0 && self.start > self.end {
            (
                i128::from(self.start) - i128::from(self.end),
                -i128::from(self.step),
            )
        } else {
            return 0;
        };
        ((distance + stride - 1) / stride) as u64
    }

    /// Row indexes `[first, after_last)` of `partition`.
    fn slice(&self, partition: usize) -> (u64, u64) {
        let count = u128::from(self.count());
        let partitions = self.partitions as u128;
        let at = |p: u128| (count * p / partitions) as u64;
        (at(partition as u128), at(partition as u128 + 1))
    }

    pub fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
    }

    /// The 16-byte-per-field wire form used by the cluster codec.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(32);
        out.extend_from_slice(&self.start.to_le_bytes());
        out.extend_from_slice(&self.end.to_le_bytes());
        out.extend_from_slice(&self.step.to_le_bytes());
        out.extend_from_slice(&(self.partitions as u64).to_le_bytes());
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let field = |i: usize| -> Result<[u8; 8]> {
            bytes
                .get(i * 8..i * 8 + 8)
                .and_then(|b| b.try_into().ok())
                .ok_or_else(|| DataFusionError::Internal("truncated range encoding".into()))
        };
        let partitions = usize::try_from(u64::from_le_bytes(field(3)?))
            .map_err(|_| DataFusionError::Internal("bad range partitions".into()))?;
        Self::new(
            i64::from_le_bytes(field(0)?),
            i64::from_le_bytes(field(1)?),
            i64::from_le_bytes(field(2)?),
            partitions,
        )
    }
}

/// Table form of [`SparkRange`] (column `id BIGINT NOT NULL`).
#[derive(Debug)]
pub struct SparkRangeTable(pub SparkRange);

#[async_trait]
impl TableProvider for SparkRangeTable {
    fn schema(&self) -> SchemaRef {
        SparkRange::schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let with_id = projection.is_none_or(|columns| !columns.is_empty());
        Ok(Arc::new(SparkRangeExec::new(self.0, with_id)))
    }
}

/// Generates the range's rows; `with_id = false` yields row counts only
/// (for `count(*)` and other projections that read no column).
#[derive(Debug, Clone)]
pub struct SparkRangeExec {
    pub range: SparkRange,
    pub with_id: bool,
    /// The range partitions this node's partitions stand for, when a cluster
    /// task runs only some of them (`None`: all, in order).
    pub partition_ids: Option<Vec<usize>>,
    properties: Arc<PlanProperties>,
}

impl SparkRangeExec {
    pub fn new(range: SparkRange, with_id: bool) -> Self {
        Self::with_partition_ids(range, with_id, None)
    }

    /// Only the range partitions `partition_ids`, as this node's partitions.
    pub fn with_partition_ids(
        range: SparkRange,
        with_id: bool,
        partition_ids: Option<Vec<usize>>,
    ) -> Self {
        let partitions = partition_ids.as_ref().map_or(range.partitions, Vec::len);
        let schema = if with_id {
            SparkRange::schema()
        } else {
            Arc::new(Schema::empty())
        };
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            range,
            with_id,
            partition_ids,
            properties,
        }
    }
}

impl DisplayAs for SparkRangeExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let r = self.range;
        write!(
            f,
            "SparkRangeExec: start={}, end={}, step={}, partitions={}",
            r.start, r.end, r.step, r.partitions
        )
    }
}

impl ExecutionPlan for SparkRangeExec {
    fn name(&self) -> &str {
        "SparkRangeExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(DataFusionError::Internal(
                "SparkRangeExec has no children".into(),
            ))
        }
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let range = self.range;
        let schema = self.properties.eq_properties.schema().clone();
        let partition = match &self.partition_ids {
            Some(ids) => *ids.get(partition).ok_or_else(|| {
                DataFusionError::Internal(format!("SparkRangeExec has no partition {partition}"))
            })?,
            None => partition,
        };
        let (first, after_last) = range.slice(partition);
        let with_id = self.with_id;
        let batch_schema = schema.clone();
        let batches = (first..after_last)
            .step_by(BATCH_ROWS as usize)
            .map(move |index| {
                let end = (index + BATCH_ROWS).min(after_last);
                if !with_id {
                    return RecordBatch::try_new_with_options(
                        batch_schema.clone(),
                        vec![],
                        &RecordBatchOptions::new().with_row_count(Some((end - index) as usize)),
                    )
                    .map_err(Into::into);
                }
                let values = (index..end)
                    .map(|row| {
                        let value =
                            i128::from(range.start) + i128::from(range.step) * i128::from(row);
                        i64::try_from(value).map_err(|_| {
                            DataFusionError::Execution("range value overflows BIGINT".into())
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                RecordBatch::try_new(
                    batch_schema.clone(),
                    vec![Arc::new(Int64Array::from(values))],
                )
                .map_err(Into::into)
            });
        // Cooperative: an always-ready stream would never yield, so a
        // cancelled task (interrupt) could not stop before the range ends.
        Ok(Box::pin(datafusion::physical_plan::coop::cooperative(
            RecordBatchStreamAdapter::new(schema, futures::stream::iter(batches)),
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slices_cover_the_range_once() {
        let range = SparkRange::new(10, -3, -4, 3).unwrap();
        assert_eq!(range.count(), 4); // 10, 6, 2, -2
        let rows: u64 = (0..3).map(|p| range.slice(p)).map(|(a, b)| b - a).sum();
        assert_eq!(rows, 4);
        assert_eq!(SparkRange::decode(&range.encode()).unwrap(), range);
        assert_eq!(
            SparkRange::new(0, i64::MAX, 1, 2).unwrap().count(),
            i64::MAX as u64
        );
        assert!(SparkRange::new(0, 10, 1, MAX_RANGE_PARTITIONS + 1).is_err());
        assert!(SparkRange::new(0, 10, 1, 0).is_err());
    }
}

/// SQL `range(end)`, `range(start, end[, step[, numPartitions]])`.
#[derive(Debug)]
pub struct SparkRangeFunction;

fn constant_i64(expr: &Expr) -> Result<i64> {
    use datafusion::common::ScalarValue;
    let value = match expr {
        Expr::Literal(value, _) => value.clone(),
        Expr::Negative(inner) => ScalarValue::Int64(Some(
            constant_i64(inner)?
                .checked_neg()
                .ok_or_else(|| DataFusionError::Plan("range argument overflow".into()))?,
        )),
        Expr::Cast(cast) => ScalarValue::Int64(Some(constant_i64(&cast.expr)?)),
        other => {
            return Err(DataFusionError::Plan(format!(
                "range arguments must be constant integers, got {other}"
            )));
        }
    };
    match value.cast_to(&DataType::Int64)? {
        ScalarValue::Int64(Some(value)) => Ok(value),
        _ => Err(DataFusionError::Plan(
            "range arguments cannot be NULL".into(),
        )),
    }
}

impl datafusion::catalog::TableFunctionImpl for SparkRangeFunction {
    fn call_with_args(
        &self,
        args: datafusion::catalog::TableFunctionArgs,
    ) -> Result<Arc<dyn TableProvider>> {
        let values = args
            .exprs()
            .iter()
            .map(constant_i64)
            .collect::<Result<Vec<_>>>()?;
        let default = default_parallelism() as i64;
        let (start, end, step, partitions) = match values.as_slice() {
            [end] => (0, *end, 1, default),
            [start, end] => (*start, *end, 1, default),
            [start, end, step] => (*start, *end, *step, default),
            [start, end, step, partitions] => (*start, *end, *step, *partitions),
            _ => {
                return Err(DataFusionError::Plan(
                    "range expects 1 to 4 arguments".into(),
                ));
            }
        };
        if step == 0 {
            return Err(DataFusionError::Plan(
                "[FAILED_FUNCTION_CALL] Failed preparing of the function `range` for call. Please, double check function's arguments. SQLSTATE: 38000".into(),
            ));
        }
        let partitions = usize::try_from(partitions)
            .map_err(|_| DataFusionError::Plan("range partition count must be positive".into()))?;
        Ok(Arc::new(SparkRangeTable(SparkRange::new(
            start, end, step, partitions,
        )?)))
    }
}
