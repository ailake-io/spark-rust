//! Private JSON controls, published only when an action consumes a partition.
use crate::{ConnectError, NativeQuery};
use datafusion::arrow::{datatypes::SchemaRef, record_batch::RecordBatch};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::{stream::RecordBatchStreamAdapter, streaming::PartitionStream};
use std::future::Future;
use std::sync::{Arc, Mutex};

pub(crate) const MAX_CONTROL_BYTES: usize = 64 * 1024 * 1024;
pub(crate) const METRIC_NAME: &str = "__spark_rust_rdd_accumulators_v1__";

#[derive(Default, Debug)]
struct State {
    values: Vec<String>,
    bytes: usize,
}
#[derive(Default, Debug)]
pub(crate) struct Updates {
    state: Mutex<State>,
    enabled: bool,
}

tokio::task_local! { static ACTIVE: Arc<Updates>; }

pub(super) fn current() -> Arc<Updates> {
    ACTIVE.try_with(Arc::clone).unwrap_or_default()
}

pub(super) async fn capture<T>(
    future: impl Future<Output = Result<T, tonic::Status>>,
) -> Result<(T, Vec<String>), tonic::Status> {
    ACTIVE
        .scope(
            Arc::new(Updates {
                state: Mutex::default(),
                enabled: true,
            }),
            async {
                let result = future.await?;
                let updates = ACTIVE.with(|active| {
                    let mut state = active.state.lock().map_err(|_| {
                        tonic::Status::internal("accumulator control lock poisoned")
                    })?;
                    Ok::<_, tonic::Status>(std::mem::take(&mut state.values))
                })?;
                Ok((result, updates))
            },
        )
        .await
}

impl Updates {
    pub(crate) fn record(&self, values: Vec<String>) -> Result<(), ConnectError> {
        if !self.enabled {
            return Ok(());
        }
        let mut active = self
            .state
            .lock()
            .map_err(|_| ConnectError::UnsupportedPlan("RDD accumulator lock poisoned".into()))?;
        for value in values {
            let bytes = active.bytes.checked_add(value.len()).ok_or_else(|| {
                ConnectError::UnsupportedPlan("RDD accumulator control size overflow".into())
            })?;
            if bytes > MAX_CONTROL_BYTES {
                return Err(ConnectError::UnsupportedPlan(
                    "RDD accumulator controls exceed 64 MiB per execution".into(),
                ));
            }
            let parsed: serde_json::Value = serde_json::from_str(&value).map_err(|error| {
                ConnectError::UnsupportedPlan(format!("invalid RDD accumulator JSON: {error}"))
            })?;
            if !parsed.get("$acc").is_some_and(serde_json::Value::is_array)
                || parsed
                    .get("$acc_event")
                    .is_some_and(|value| !value.is_null() && !value.is_string())
            {
                return Err(ConnectError::UnsupportedPlan(
                    "invalid RDD accumulator control envelope".into(),
                ));
            }
            active.bytes = bytes;
            active.values.push(value);
        }
        Ok(())
    }
}

#[allow(dead_code)]
struct ControlPartition {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    start_updates: Vec<String>,
    updates: Vec<String>,
}
impl std::fmt::Debug for ControlPartition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RddAccumulatorPartition")
            .field("batches", &self.batches.len())
            .finish()
    }
}
impl PartitionStream for ControlPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
    fn execute(&self, context: Arc<TaskContext>) -> SendableRecordBatchStream {
        let collector = context
            .session_config()
            .get_extension::<Updates>()
            .unwrap_or_default();
        let state = (
            self.batches.clone().into_iter(),
            Some(self.start_updates.clone()),
            Some(self.updates.clone()),
            collector,
        );
        let stream = futures::stream::unfold(
            state,
            |(mut batches, mut start, mut updates, collector)| async move {
                if let Some(values) = start.take() {
                    if let Err(error) = collector.record(values) {
                        return Some((
                            Err(datafusion::common::DataFusionError::Execution(
                                error.to_string(),
                            )),
                            (batches, start, updates, collector),
                        ));
                    }
                }
                if let Some(batch) = batches.next() {
                    return Some((Ok(batch), (batches, start, updates, collector)));
                }
                if let Some(values) = updates.take() {
                    if let Err(error) = collector.record(values) {
                        return Some((
                            Err(datafusion::common::DataFusionError::Execution(
                                error.to_string(),
                            )),
                            (batches, start, updates, collector),
                        ));
                    }
                }
                None
            },
        );
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream))
    }
}

#[allow(dead_code)]
pub(super) fn query(
    session: &crate::ConnectSession,
    schema: SchemaRef,
    partitions: Vec<Vec<RecordBatch>>,
    updates: Vec<Vec<String>>,
) -> Result<NativeQuery, ConnectError> {
    let parts = partitions
        .into_iter()
        .zip(updates)
        .map(|(batches, updates)| {
            let mut start_updates = Vec::new();
            let mut end_updates = Vec::new();
            for value in updates {
                let parsed: serde_json::Value = serde_json::from_str(&value).map_err(|error| {
                    ConnectError::UnsupportedPlan(format!(
                        "invalid RDD accumulator envelope: {error}"
                    ))
                })?;
                match parsed
                    .get("$acc_when")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("end")
                {
                    "start" => start_updates.push(value),
                    "end" => end_updates.push(value),
                    _ => {
                        return Err(ConnectError::UnsupportedPlan(
                            "invalid RDD accumulator publication phase".into(),
                        ));
                    }
                }
            }
            Ok(Arc::new(ControlPartition {
                schema: schema.clone(),
                batches,
                start_updates,
                updates: end_updates,
            }) as Arc<dyn PartitionStream>)
        })
        .collect::<Result<Vec<_>, ConnectError>>()?;
    let provider = ControlTable(datafusion::catalog::streaming::StreamingTable::try_new(
        schema, parts,
    )?);
    session
        .sql
        .read_table_provider(Arc::new(provider))
        .map_err(ConnectError::Sql)
}

#[derive(Debug)]
struct ControlTable(datafusion::catalog::streaming::StreamingTable);
#[tonic::async_trait]
impl datafusion::catalog::TableProvider for ControlTable {
    fn schema(&self) -> SchemaRef {
        datafusion::catalog::TableProvider::schema(&self.0)
    }
    fn table_type(&self) -> datafusion::logical_expr::TableType {
        datafusion::logical_expr::TableType::View
    }
    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&[usize]>,
        filters: &[datafusion::logical_expr::Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        datafusion::catalog::TableProvider::scan(&self.0, state, projection, filters, limit).await
    }
}
#[derive(Debug)]
struct LocalControlPlanner;
#[tonic::async_trait]
impl datafusion::execution::context::QueryPlanner for LocalControlPlanner {
    async fn create_physical_plan(
        &self,
        plan: &datafusion::logical_expr::LogicalPlan,
        session: &dyn datafusion::catalog::Session,
    ) -> datafusion::common::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        use datafusion::physical_planner::PhysicalPlanner;
        datafusion::physical_planner::DefaultPhysicalPlanner::default()
            .create_physical_plan(plan, session)
            .await
    }
}
fn contains_control(
    plan: &datafusion::logical_expr::LogicalPlan,
) -> datafusion::common::Result<bool> {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    let mut found = false;
    plan.apply(|node| {
        if let datafusion::logical_expr::LogicalPlan::TableScan(scan) = node {
            if let Ok(provider) = datafusion::datasource::source_as_provider(&scan.source) {
                found = provider.downcast_ref::<ControlTable>().is_some()
                    || provider
                        .get_logical_plan()
                        .map(|plan| contains_control(&plan))
                        .transpose()?
                        .unwrap_or(false);
            }
        }
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(found)
}
pub(super) fn bind(query: NativeQuery) -> Result<NativeQuery, ConnectError> {
    let query = if contains_control(query.logical_plan())? {
        query.with_query_planner(Arc::new(LocalControlPlanner))
    } else {
        query
    };
    Ok(query.with_execution_extension(current()))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn event(name: &str) -> String {
        serde_json::json!({"$acc": [[name,1]],"$acc_event":name}).to_string()
    }
    #[tokio::test]
    async fn ordinary_observation_preserves_metric_aliases() {
        use crate::proto;
        let session = crate::ConnectSession::new();
        let literal = proto::Expression {
            expr_type: Some(proto::expression::ExprType::Literal(
                proto::expression::Literal {
                    literal_type: Some(proto::expression::literal::LiteralType::Integer(1)),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let count = proto::Expression {
            expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
                proto::expression::UnresolvedFunction {
                    function_name: "count".into(),
                    arguments: vec![literal],
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let alias = proto::Expression {
            expr_type: Some(proto::expression::ExprType::Alias(Box::new(
                proto::expression::Alias {
                    expr: Some(Box::new(count)),
                    name: vec!["rows".into()],
                    ..Default::default()
                },
            ))),
            ..Default::default()
        };
        let input = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT 1 AS x UNION ALL SELECT 2 AS x".into(),
                ..Default::default()
            })),
        };
        let relation = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::CollectMetrics(Box::new(
                proto::CollectMetrics {
                    input: Some(Box::new(input)),
                    name: "user_metrics".into(),
                    metrics: vec![alias],
                },
            ))),
        };
        let plan = proto::Plan {
            op_type: Some(proto::plan::OpType::Root(relation)),
        };
        let (_, rows, observed) = session
            .execute_plan_arrow_response_with_metrics(&plan)
            .await
            .unwrap();
        assert_eq!(rows, 2);
        assert_eq!(observed[0].keys, ["rows"]);
    }

    #[tokio::test]
    async fn partition_controls_publish_only_on_complete_consumption() {
        use datafusion::arrow::{
            array::Int32Array,
            datatypes::{DataType, Field, Schema},
        };
        let session = crate::ConnectSession::new();
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let source = query(
            &session,
            schema,
            vec![vec![batch]],
            vec![vec![event("rows")]],
        )
        .unwrap();
        // A provider constructed/analyzed outside an action must bind to the
        // current action, not retain the earlier disabled collector.
        bind(source.clone()).unwrap().collect().await.unwrap();
        for (limit, expected) in [(0, false), (1, false), (3, false), (4, true)] {
            let (_, events) = capture(async {
                bind(source.limit(0, Some(limit)).unwrap())
                    .unwrap()
                    .collect()
                    .await
                    .map_err(|error| tonic::Status::internal(error.to_string()))?;
                Ok(())
            })
            .await
            .unwrap();
            assert_eq!(!events.is_empty(), expected, "limit={limit}");
        }
        let (_, events) = capture(async {
            bind(source)
                .unwrap()
                .collect()
                .await
                .map_err(|error| tonic::Status::internal(error.to_string()))?;
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(events, vec![event("rows")]);
    }

    #[tokio::test]
    async fn execution_controls_are_isolated_and_failure_discards_them() {
        current().record(vec![event("analysis")]).unwrap();
        let (a, b) = tokio::join!(
            capture(async {
                current().record(vec![event("a")]).unwrap();
                tokio::task::yield_now().await;
                Ok(())
            }),
            capture(async {
                current().record(vec![event("b")]).unwrap();
                Ok(())
            })
        );
        assert_eq!(a.unwrap().1, vec![event("a")]);
        assert_eq!(b.unwrap().1, vec![event("b")]);
        let failure: Result<((), Vec<String>), _> = capture(async {
            current().record(vec![event("failed")]).unwrap();
            Err(tonic::Status::invalid_argument("fail"))
        })
        .await;
        assert!(failure.is_err());
        assert!(capture(async { Ok(()) }).await.unwrap().1.is_empty());
    }
    #[tokio::test]
    async fn malformed_control_is_rejected_within_execution() {
        capture(async {
            assert!(current().record(vec!["not JSON".into()]).is_err());
            assert!(current().record(vec!["{}".into()]).is_err());
            assert!(
                current()
                    .record(vec![r#"{"$acc":[],"$acc_event":[]}"#.into()])
                    .is_err()
            );
            Ok(())
        })
        .await
        .unwrap();
    }
}
