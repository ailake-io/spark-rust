//! `spark_partition_id()`: the index of the partition that evaluates it.
//!
//! An analyzer rule replaces each call with a column added right below the
//! node that uses it by [`Node`], whose physical plan appends the partition
//! index (and each row's position in its partition) to every batch. Output
//! names stay as Spark prints them. Seeded `rand`/`randn` read both columns:
//! Spark seeds them per partition (`seed + partitionIndex`).

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{Int32Array, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, DFSchemaRef, DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::logical_plan::{Extension, LogicalPlan};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr, Projection, UserDefinedLogicalNodeCore, col};
use datafusion::optimizer::AnalyzerRule;
use datafusion::optimizer::utils::NamePreserver;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use futures::StreamExt;

const COLUMN: &str = "__spark_partition_id";
const ROW_COLUMN: &str = "__spark_partition_row";

/// Helper column names free in a schema: the plain names, or with the first
/// `_N` suffix neither name uses (user columns may take the plain names).
/// Deterministic in the input names, so logical and physical plans (and
/// plan codecs) derive the same pair.
fn helper_names(has: impl Fn(&str) -> bool) -> [String; 2] {
    (0..)
        .map(|n: usize| {
            let suffix = if n == 0 {
                String::new()
            } else {
                format!("_{n}")
            };
            [format!("{COLUMN}{suffix}"), format!("{ROW_COLUMN}{suffix}")]
        })
        .find(|names| names.iter().all(|name| !has(name)))
        .expect("unbounded suffixes")
}

fn is_call(expr: &Expr) -> bool {
    matches!(expr, Expr::ScalarFunction(call)
        if call.func.name().eq_ignore_ascii_case("spark_partition_id") && call.args.is_empty())
}

/// `rand(seed)`/`randn(seed)` (one argument), evaluated per partition.
fn is_seeded_rand(expr: &Expr) -> bool {
    matches!(expr, Expr::ScalarFunction(call)
        if matches!(call.func.name(), "rand" | "random" | "randn") && call.args.len() == 1)
}

#[derive(Debug, Default)]
pub(crate) struct SparkPartitionIdRule;

impl AnalyzerRule for SparkPartitionIdRule {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(rewrite)
            .map(|transformed| transformed.data)
    }

    fn name(&self) -> &str {
        "spark_partition_id"
    }
}

fn rewrite(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let uses = plan.expressions().iter().any(|expr| {
        expr.exists(|e| Ok(is_call(e) || is_seeded_rand(e)))
            .unwrap_or(false)
    });
    if !uses || plan.inputs().len() != 1 || matches!(plan, LogicalPlan::Extension(_)) {
        return Ok(Transformed::no(plan));
    }
    let input = plan.inputs()[0].clone();
    // A node right below already carries the columns for this partitioning.
    let input = match &input {
        LogicalPlan::Extension(extension) if is_logical_extension(extension) => input,
        _ => Node::into_plan(input)?,
    };
    // The node appends its two helper columns last.
    let fields = input.schema().fields();
    let [id_column, row_column] =
        [&fields[fields.len() - 2], &fields[fields.len() - 1]].map(|f| f.name().clone());
    let names = NamePreserver::new(&plan);
    let expressions = plan
        .expressions()
        .into_iter()
        .map(|expr| {
            let saved = names.save(&expr);
            let replaced = expr
                .transform_up(|e| {
                    Ok(if is_call(&e) {
                        Transformed::yes(col(&id_column))
                    } else if is_seeded_rand(&e) {
                        let Expr::ScalarFunction(mut call) = e else {
                            unreachable!()
                        };
                        call.func = crate::spark_rand::partitioned_udf(call.func.name());
                        call.args.push(col(&id_column));
                        call.args.push(col(&row_column));
                        Transformed::yes(Expr::ScalarFunction(call))
                    } else {
                        Transformed::no(e)
                    })
                })?
                .data;
            // Output names stay: parents refer to them. Spark's
            // `SPARK_PARTITION_ID()` comes from the naming passes.
            Ok(saved.restore(replaced))
        })
        .collect::<Result<Vec<_>>>()?;
    let original = Arc::clone(plan.schema());
    let rewritten = plan.with_new_exprs(expressions, vec![input])?;
    // Filters and the like pass their input through: drop the helper column.
    if rewritten
        .schema()
        .has_column_with_unqualified_name(&id_column)
        && !original.has_column_with_unqualified_name(&id_column)
    {
        let columns = original.columns().into_iter().map(Expr::Column).collect();
        return Ok(Transformed::yes(LogicalPlan::Projection(
            Projection::try_new(columns, Arc::new(rewritten))?,
        )));
    }
    Ok(Transformed::yes(rewritten))
}

/// Logical node: its input plus the `__spark_partition_id` column.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Node {
    input: LogicalPlan,
    schema: DFSchemaRef,
}

/// The logical node over `input` (for plan codecs).
pub fn logical_extension(input: LogicalPlan) -> Result<Extension> {
    match Node::into_plan(input)? {
        LogicalPlan::Extension(extension) => Ok(extension),
        _ => Err(DataFusionError::Internal("SparkPartitionId node".into())),
    }
}

/// Whether `extension` is the `SparkPartitionId` node.
pub fn is_logical_extension(extension: &Extension) -> bool {
    extension.node.as_any().downcast_ref::<Node>().is_some()
}

impl PartialOrd for Node {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        self.input.partial_cmp(&other.input)
    }
}

impl Node {
    fn into_plan(input: LogicalPlan) -> Result<LogicalPlan> {
        let [id, row] = helper_names(|name| input.schema().has_column_with_unqualified_name(name));
        let extra = DFSchema::from_unqualified_fields(
            vec![
                Field::new(id, DataType::Int32, false),
                Field::new(row, DataType::Int64, false),
            ]
            .into(),
            std::collections::HashMap::<String, String>::new(),
        )?;
        let mut schema = input.schema().as_ref().clone();
        schema.merge(&extra);
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(Self {
                input,
                schema: Arc::new(schema),
            }),
        }))
    }
}

impl UserDefinedLogicalNodeCore for Node {
    fn name(&self) -> &str {
        "SparkPartitionId"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SparkPartitionId")
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if inputs.len() != 1 {
            return Err(DataFusionError::Plan(
                "SparkPartitionId requires exactly one input".into(),
            ));
        }
        match Node::into_plan(inputs.remove(0))? {
            LogicalPlan::Extension(extension) => extension
                .node
                .as_any()
                .downcast_ref::<Node>()
                .cloned()
                .ok_or_else(|| DataFusionError::Internal("SparkPartitionId node".into())),
            _ => Err(DataFusionError::Internal("SparkPartitionId node".into())),
        }
    }
}

pub(crate) struct Planner;

#[async_trait]
impl ExtensionPlanner for Planner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn datafusion::logical_expr::UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        _session: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if node.as_any().downcast_ref::<Node>().is_none() {
            return Ok(None);
        }
        let [input] = physical_inputs else {
            return Err(DataFusionError::Plan(
                "SparkPartitionId requires exactly one physical input".into(),
            ));
        };
        Ok(Some(Arc::new(PartitionIdExec::new(Arc::clone(input)))))
    }
}

/// Appends the partition index as an `Int32` column.
#[derive(Debug)]
pub struct PartitionIdExec {
    input: Arc<dyn ExecutionPlan>,
    /// The global partition each of this node's partitions stands for, when
    /// a cluster task runs only some of them (`None`: the partition index).
    partition_ids: Option<Vec<usize>>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl PartitionIdExec {
    pub fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        Self::with_partition_ids(input, None)
    }

    pub fn partition_ids(&self) -> Option<&[usize]> {
        self.partition_ids.as_deref()
    }

    pub fn with_partition_ids(
        input: Arc<dyn ExecutionPlan>,
        partition_ids: Option<Vec<usize>>,
    ) -> Self {
        let mut fields = input.schema().fields().to_vec();
        let [id, row] = helper_names(|name| fields.iter().any(|f| f.name() == name));
        fields.push(Arc::new(Field::new(id, DataType::Int32, false)));
        fields.push(Arc::new(Field::new(row, DataType::Int64, false)));
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            input.schema().metadata().clone(),
        ));
        let input_properties = input.properties();
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            input_properties.partitioning.clone(),
            input_properties.emission_type,
            input_properties.boundedness,
        ));
        Self {
            input,
            partition_ids,
            schema,
            properties,
        }
    }
}

impl DisplayAs for PartitionIdExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SparkPartitionIdExec")
    }
}

impl ExecutionPlan for PartitionIdExec {
    fn name(&self) -> &str {
        "SparkPartitionIdExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    // The ids are the input's partitions: no round-robin repartition below.
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match (children.pop(), children.is_empty()) {
            (Some(input), true) => Ok(Arc::new(Self::with_partition_ids(
                input,
                self.partition_ids.clone(),
            ))),
            _ => Err(DataFusionError::Internal(
                "SparkPartitionIdExec takes one child".into(),
            )),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = Arc::clone(&self.schema);
        let batch_schema = Arc::clone(&schema);
        let global = match &self.partition_ids {
            Some(ids) => *ids.get(partition).ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "SparkPartitionIdExec has no partition {partition}"
                ))
            })?,
            None => partition,
        };
        let index = i32::try_from(global)
            .map_err(|_| DataFusionError::Execution("partition index overflows INT".into()))?;
        let mut next_row = 0_i64;
        let stream = self.input.execute(partition, context)?.map(move |batch| {
            let batch = batch?;
            let rows = batch.num_rows() as i64;
            let mut columns = batch.columns().to_vec();
            columns.push(Arc::new(Int32Array::from(vec![index; batch.num_rows()])));
            columns.push(Arc::new(Int64Array::from_iter_values(
                next_row..next_row + rows,
            )));
            next_row += rows;
            Ok(RecordBatch::try_new(Arc::clone(&batch_schema), columns)?)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
