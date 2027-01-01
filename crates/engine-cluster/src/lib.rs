//! Distributed execution for the Spark engine.
//!
//! A cluster has one scheduler ("master") and any number of executors
//! ("workers"); shuffles move between executors over Arrow Flight. Every
//! node plans and runs with the same Spark functions, analyzer rules and
//! settings as a local [`NativeSession`], so a query returns the same rows
//! locally and on the cluster.

use std::net::SocketAddr;
use std::sync::Arc;

use ballista_core::extension::{SessionConfigExt, SessionStateExt};
use ballista_core::registry::BallistaFunctionRegistry;
use ballista_executor::executor_process::{ExecutorProcessConfig, start_executor_process};
use ballista_scheduler::cluster::BallistaCluster;
use ballista_scheduler::config::SchedulerConfig;
use ballista_scheduler::scheduler_process::{create_scheduler, start_grpc_service};
use ballista_scheduler::scheduler_server::SchedulerServer;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::prelude::SessionConfig;
use datafusion_proto::protobuf::{LogicalPlanNode, PhysicalPlanNode};
use engine_sql::NativeSession;

/// Hook for downstream crates to slice custom `ExecutionPlan` nodes across
/// Ballista tasks while preserving global partition IDs.
pub trait PartitionSlicer: Send + Sync {
    fn restrict_to_partitions(
        &self,
        plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        children: &[Arc<dyn datafusion::physical_plan::ExecutionPlan>],
        partitions: &[usize],
    ) -> Option<Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>>>;
}

static PARTITION_SLICERS: std::sync::RwLock<Vec<Arc<dyn PartitionSlicer>>> =
    std::sync::RwLock::new(Vec::new());

pub fn register_partition_slicer(slicer: Arc<dyn PartitionSlicer>) {
    PARTITION_SLICERS
        .write()
        .expect("partition slicers lock")
        .push(slicer);
}

/// Lets the scheduler give a task only some partitions of Spark's own leaf
/// and partition-id nodes, keeping their global partition numbers.
#[derive(Debug)]
struct SparkPartitionSlicer;

impl ballista_core::execution_plans::plan_algebra::PartitionSliceableResolver
    for SparkPartitionSlicer
{
    fn restrict_to_partitions(
        &self,
        plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        children: Vec<Arc<dyn datafusion::physical_plan::ExecutionPlan>>,
        partitions: &[usize],
    ) -> Option<Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>>> {
        use engine_sql::spark_partition_id::PartitionIdExec;
        use engine_sql::spark_range::SparkRangeExec;
        for slicer in PARTITION_SLICERS
            .read()
            .expect("partition slicers lock")
            .iter()
        {
            if let Some(res) = slicer.restrict_to_partitions(plan, &children, partitions) {
                return Some(res);
            }
        }
        if let Some(range) = plan.downcast_ref::<SparkRangeExec>() {
            return Some(Ok(Arc::new(SparkRangeExec::with_partition_ids(
                range.range,
                range.with_id,
                Some(partitions.to_vec()),
            ))));
        }
        if plan.downcast_ref::<PartitionIdExec>().is_some() {
            let input = children.into_iter().next()?;
            return Some(Ok(Arc::new(PartitionIdExec::with_partition_ids(
                input,
                Some(partitions.to_vec()),
            ))));
        }
        None
    }
}

mod codec;
pub use codec::{
    LogicalNodeCodec, PhysicalNodeCodec, SparkLogicalCodec, SparkPhysicalCodec, UdfCodec,
    register_logical_node_codec, register_physical_node_codec, register_udf_codec,
};

/// Completes on Ctrl+C or SIGTERM.
pub use ballista_core::utils::shutdown_signal;

/// Name every cluster certificate must carry (subject alternative name),
/// whatever host the node runs on; override with
/// `SPARK_RUST_CLUSTER_TLS_DOMAIN`.
pub const DEFAULT_CLUSTER_TLS_DOMAIN: &str = "spark-rust-cluster";

/// Turn on mutual TLS for the scheduler/executor ports when
/// `SPARK_RUST_CLUSTER_TLS_CERT`, `SPARK_RUST_CLUSTER_TLS_KEY` and
/// `SPARK_RUST_CLUSTER_TLS_CA` (PEM files) are set: servers then accept only
/// clients presenting a certificate signed by that CA, and clients verify
/// servers the same way. Returns whether TLS is on. All nodes, including
/// Connect servers using the cluster, need the same CA.
pub fn init_cluster_tls() -> Result<bool> {
    use tonic::transport::{Certificate, ClientTlsConfig, Identity, ServerTlsConfig};
    if ballista_core::utils::cluster_tls_enabled() {
        return Ok(true);
    }
    let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
    let (cert, key, ca) = match (
        var("SPARK_RUST_CLUSTER_TLS_CERT"),
        var("SPARK_RUST_CLUSTER_TLS_KEY"),
        var("SPARK_RUST_CLUSTER_TLS_CA"),
    ) {
        (None, None, None) => return Ok(false),
        (Some(cert), Some(key), Some(ca)) => (cert, key, ca),
        _ => {
            return Err(DataFusionError::Configuration(
                "cluster TLS needs SPARK_RUST_CLUSTER_TLS_CERT, SPARK_RUST_CLUSTER_TLS_KEY and SPARK_RUST_CLUSTER_TLS_CA together".into(),
            ))
        }
    };
    let read = |path: &str| {
        std::fs::read(path)
            .map_err(|e| DataFusionError::Configuration(format!("cannot read {path}: {e}")))
    };
    let (cert_pem, key_pem, ca_pem) = (read(&cert)?, read(&key)?, read(&ca)?);
    // Both rustls providers are compiled in; pick one for the process (an
    // error means another component already installed one, which is fine).
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let identity = Identity::from_pem(&cert_pem, &key_pem);
    let ca = Certificate::from_pem(&ca_pem);
    let domain =
        var("SPARK_RUST_CLUSTER_TLS_DOMAIN").unwrap_or_else(|| DEFAULT_CLUSTER_TLS_DOMAIN.into());
    ballista_core::utils::set_cluster_tls(ballista_core::utils::ClusterTls {
        server: ServerTlsConfig::new()
            .identity(identity.clone())
            .client_ca_root(ca.clone()),
        client: ClientTlsConfig::new()
            .identity(identity)
            .ca_certificate(ca)
            .domain_name(domain),
        cert_pem,
        key_pem,
        ca_pem,
    });
    Ok(true)
}

/// Default scheduler port (Spark standalone master uses 7077).
pub const DEFAULT_MASTER_PORT: u16 = 7077;

/// Spark planning state for a cluster node, with `config` from the client
/// session (time zone, ANSI mode, ...).
fn spark_state(config: Option<SessionConfig>) -> SessionState {
    let state = NativeSession::new().session_state();
    let rules = ballista_core::optimizer::with_ballista_optimizer_rules(state.optimizers());
    let physical_rules: Vec<_> = state
        .physical_optimizers()
        .iter()
        .filter(|rule| {
            !matches!(
                rule.name(),
                "spark_fused_partial_agg" | "spark_local_parquet_io"
            )
        })
        .cloned()
        .collect();
    let config = config.unwrap_or_else(|| state.config().clone().upgrade_for_ballista());
    let mut rebuilt = SessionStateBuilder::new_from_existing(state.clone())
        .with_config(config)
        .with_optimizer_rules(rules)
        .with_physical_optimizer_rules(physical_rules)
        .build();
    restore_functions(&state, &mut rebuilt);
    rebuilt
}

/// Rebuilding a `SessionState` re-adds DataFusion's default functions over
/// the Spark ones; put back exactly the functions `from` resolved.
fn restore_functions(from: &SessionState, to: &mut SessionState) {
    use datafusion::execution::FunctionRegistry;
    // Alias keys first, so each function's own name wins on conflicts.
    for primary in [false, true] {
        for (key, f) in from.scalar_functions() {
            if (key == f.name()) == primary {
                let _ = to.register_udf(Arc::clone(f));
            }
        }
        for (key, f) in from.aggregate_functions() {
            if (key == f.name()) == primary {
                let _ = to.register_udaf(Arc::clone(f));
            }
        }
        for (key, f) in from.window_functions() {
            if (key == f.name()) == primary {
                let _ = to.register_udwf(Arc::clone(f));
            }
        }
    }
}

/// `sr://host[:port]`, `spark://host[:port]` or `host[:port]` → scheduler URL.
pub fn scheduler_url(master: &str) -> Result<String> {
    let rest = master
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or(master)
        .trim_end_matches('/');
    if rest.is_empty() {
        return Err(DataFusionError::Configuration(format!(
            "invalid master URL '{master}'"
        )));
    }
    Ok(if rest.contains(':') {
        format!("http://{rest}")
    } else {
        format!("http://{rest}:{DEFAULT_MASTER_PORT}")
    })
}

/// The masters in `master`: `sr://m1:7077,m2:7077` (standby masters for
/// high availability) gives `sr://m1:7077` and `sr://m2:7077`.
pub fn master_list(master: &str) -> Vec<String> {
    let (scheme, rest) = master.split_once("://").unwrap_or(("sr", master));
    rest.split(',')
        .map(str::trim)
        .filter(|m| !m.is_empty())
        .map(|m| format!("{scheme}://{m}"))
        .collect()
}

/// The first master in the list whose scheduler port accepts connections.
/// Standby masters do not listen until they become leader, so this is the
/// active one. With a single master it is returned as is.
pub fn active_master(master: &str) -> Result<String> {
    let masters = master_list(master);
    if masters.len() <= 1 {
        return Ok(master.to_string());
    }
    for candidate in &masters {
        let url = scheduler_url(candidate)?;
        let addr = url.trim_start_matches("http://");
        let reachable = std::net::ToSocketAddrs::to_socket_addrs(addr)
            .ok()
            .and_then(|mut addrs| addrs.next())
            .is_some_and(|a| {
                std::net::TcpStream::connect_timeout(&a, std::time::Duration::from_secs(1)).is_ok()
            });
        if reachable {
            return Ok(candidate.clone());
        }
    }
    Err(DataFusionError::Execution(format!(
        "no master in '{master}' is reachable"
    )))
}

/// Master lists by the scheduler URL of each of their masters, so a query
/// whose scheduler went away can find the new leader.
static MASTER_LISTS: std::sync::RwLock<Vec<(String, String)>> = std::sync::RwLock::new(Vec::new());

/// With standby masters, queries that fail because their master went away
/// are resubmitted on the new leader (see `failover_stream` in Ballista).
fn register_failover(master: &str) -> Result<()> {
    if master_list(master).len() <= 1 {
        return Ok(());
    }
    let mut lists = MASTER_LISTS.write().expect("master lists lock");
    for candidate in master_list(master) {
        let url = scheduler_url(&candidate)?;
        if !lists.iter().any(|(known, _)| known == &url) {
            lists.push((url, master.to_string()));
        }
    }
    drop(lists);
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        ballista_core::execution_plans::set_scheduler_resolver(Box::new(|failed| {
            let list = MASTER_LISTS
                .read()
                .expect("master lists lock")
                .iter()
                .find(|(url, _)| url == failed)
                .map(|(_, list)| list.clone())?;
            active_master(&list)
                .ok()
                .and_then(|m| scheduler_url(&m).ok())
        }));
    });
    Ok(())
}

/// Make `session` run its queries on the cluster whose scheduler is `master`.
pub fn attach(session: &mut NativeSession, master: &str) -> Result<()> {
    init_cluster_tls()?;
    register_failover(master)?;
    let master = &active_master(master)?;
    let local = session.session_state();
    let config = local
        .config()
        .clone()
        .with_ballista_logical_extension_codec(Arc::new(codec::SparkLogicalCodec::default()));
    let mut with_codec = SessionStateBuilder::new_from_existing(local.clone())
        .with_config(config)
        .build();
    restore_functions(&local, &mut with_codec);
    let mut state = with_codec.upgrade_for_ballista(scheduler_url(master)?)?;
    restore_functions(&local, &mut state);
    session.set_session_state(state);
    Ok(())
}

/// Run a scheduler on `addr` until Ctrl+C/SIGTERM.
pub async fn run_master(addr: SocketAddr) -> Result<()> {
    run_master_until(addr, ballista_core::utils::shutdown_signal, |_| {}).await
}

/// Run a scheduler on `addr` until `shutdown` completes; `on_start` gets a
/// live view of the cluster (for the web UI) once the scheduler is up.
/// On shutdown the scheduler drains: running queries finish, new ones are
/// refused.
pub async fn run_master_until<F: std::future::Future>(
    addr: SocketAddr,
    shutdown: impl FnMut() -> F,
    on_start: impl FnOnce(ClusterView),
) -> Result<()> {
    init_cluster_tls()?;
    let mut config = SchedulerConfig::default()
        .with_hostname(advertised_host(addr))
        .with_port(addr.port())
        .with_override_session_builder(Arc::new(|config| Ok(spark_state(Some(config)))))
        .with_override_config_producer(Arc::new(|| spark_state(None).config().clone()));
    config.override_logical_codec = Some(Arc::new(codec::SparkLogicalCodec::default()));
    config.override_physical_codec = Some(Arc::new(codec::SparkPhysicalCodec::default()));
    config = config.with_partition_sliceable_resolver(Arc::new(SparkPartitionSlicer));
    if let Some(timeout) = std::env::var("SPARK_RUST_EXECUTOR_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&v| v > 0)
    {
        config.executor_timeout_seconds = timeout;
        config.no_executors_grace_period_seconds = timeout;
        if config.expire_dead_executor_interval_seconds >= timeout {
            config.expire_dead_executor_interval_seconds = (timeout / 3).max(1);
        }
    }
    if let Some(interval) = std::env::var("SPARK_RUST_EXPIRE_DEAD_EXECUTOR_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&v| v > 0 && v < config.executor_timeout_seconds)
    {
        config.expire_dead_executor_interval_seconds = interval;
    }
    config.validate().map_err(external)?;
    let grace = std::time::Duration::from_secs(config.graceful_shutdown_timeout_seconds);
    let cluster = BallistaCluster::new_from_config(&config)
        .await
        .map_err(external)?;
    let scheduler =
        create_scheduler::<LogicalPlanNode, PhysicalPlanNode>(cluster, Arc::new(config))
            .await
            .map_err(external)?;
    on_start(ClusterView {
        scheduler: scheduler.clone(),
        started_at: std::time::SystemTime::now(),
        address: addr,
    });
    ballista_core::utils::serve_until_shutdown(
        start_grpc_service(addr, scheduler.clone()),
        shutdown,
        || {
            scheduler.start_draining();
            ballista_core::utils::wait_until_idle(|| scheduler.active_job_number())
        },
        || scheduler.trigger_shutdown(),
        grace,
    )
    .await
    .map_err(external)
}

/// Host workers use to call the scheduler back: SPARK_RUST_MASTER_ADVERTISE_HOST,
/// else the bind address, else (bound to 0.0.0.0/::) this machine's hostname.
fn advertised_host(addr: SocketAddr) -> String {
    if let Ok(host) = std::env::var("SPARK_RUST_MASTER_ADVERTISE_HOST") {
        if !host.is_empty() {
            return host;
        }
    }
    if !addr.ip().is_unspecified() {
        return addr.ip().to_string();
    }
    std::env::var("HOSTNAME")
        .ok()
        .or_else(|| std::fs::read_to_string("/etc/hostname").ok())
        .map(|h| h.trim().to_string())
        .filter(|h| !h.is_empty())
        .unwrap_or_else(|| "127.0.0.1".into())
}

/// Read-only view of a running scheduler.
#[derive(Clone)]
pub struct ClusterView {
    scheduler: SchedulerServer<LogicalPlanNode, PhysicalPlanNode>,
    pub started_at: std::time::SystemTime,
    pub address: SocketAddr,
}

#[derive(Clone, Debug, PartialEq)]
pub struct WorkerInfo {
    pub id: String,
    pub host: String,
    pub port: u16,
    pub cores: u32,
    /// Unix seconds of the last heartbeat.
    pub last_heartbeat: Option<u64>,
    /// `ALIVE` (heartbeat in the last minute) or `LOST`.
    pub status: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct QueryInfo {
    pub id: String,
    pub name: String,
    /// `QUEUED`, `RUNNING`, `FAILED`, `SUCCESSFUL`.
    pub status: String,
    pub stages: usize,
    pub completed_stages: usize,
    /// Unix milliseconds.
    pub start_time: u64,
    pub end_time: u64,
    /// Ballista session (one per Spark Connect session); empty if unknown.
    pub session: String,
}

/// One stage of a distributed query, for the web UI.
#[derive(Clone, Debug, PartialEq)]
pub struct StageInfo {
    pub id: usize,
    /// `UnResolved`, `Resolved`, `Running`, `Successful` or `Failed`.
    pub state: String,
    pub partitions: usize,
    pub tasks_done: usize,
    pub tasks_running: usize,
    pub tasks_failed: usize,
    /// Rows the stage produced so far (root operator), when reported.
    pub output_rows: Option<usize>,
    /// Physical plan of the stage, one operator per line.
    pub plan: String,
    pub error: Option<String>,
}

impl ClusterView {
    /// Stages of query `job_id`; `None` when the scheduler does not know it.
    pub async fn query_stages(&self, job_id: &str) -> Result<Option<Vec<StageInfo>>> {
        use ballista_core::serde::protobuf::task_status::Status;
        use ballista_scheduler::state::execution_stage::ExecutionStage;
        use datafusion::physical_plan::displayable;

        let Some(graph) = self
            .scheduler
            .state
            .task_manager
            .get_job_execution_graph(&job_id.to_string().into())
            .await
            .map_err(external)?
        else {
            return Ok(None);
        };
        let mut stages: Vec<StageInfo> = graph
            .as_ref()
            .stages()
            .iter()
            .map(|(id, stage)| {
                let (partitions, metrics, error) = match stage {
                    ExecutionStage::UnResolved(_) => (0, None, None),
                    ExecutionStage::Resolved(s) => (s.partitions, None, None),
                    ExecutionStage::Running(s) => (s.partitions, s.stage_metrics.as_deref(), None),
                    ExecutionStage::Successful(s) => {
                        (s.partitions, Some(s.stage_metrics.as_slice()), None)
                    }
                    ExecutionStage::Failed(s) => (
                        s.partitions,
                        s.stage_metrics.as_deref(),
                        Some(s.error_message.clone()),
                    ),
                };
                let tasks = stage.task_infos().unwrap_or_default();
                let count =
                    |f: fn(&Status) -> bool| tasks.iter().filter(|t| f(&t.task_status)).count();
                StageInfo {
                    id: *id,
                    state: stage.variant_name().to_string(),
                    partitions,
                    // One task may run several partitions, so a finished
                    // stage has done all of them whatever its task count.
                    tasks_done: if matches!(stage, ExecutionStage::Successful(_)) {
                        partitions
                    } else {
                        count(|s| matches!(s, Status::Successful(_))).min(partitions)
                    },
                    tasks_running: count(|s| matches!(s, Status::Running(_))),
                    tasks_failed: count(|s| matches!(s, Status::Failed(_))),
                    output_rows: metrics
                        .and_then(|m| m.first())
                        .and_then(|m| m.output_rows()),
                    plan: displayable(stage.plan()).indent(false).to_string(),
                    error,
                }
            })
            .collect();
        stages.sort_by_key(|s| s.id);
        Ok(Some(stages))
    }

    /// Ask the scheduler to cancel query `job_id`.
    pub async fn cancel_query(&self, job_id: &str) -> Result<()> {
        self.scheduler
            .cancel_job(job_id.to_string().into())
            .await
            .map_err(external)
    }

    pub async fn workers(&self) -> Result<Vec<WorkerInfo>> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or_default();
        let states = self
            .scheduler
            .state
            .executor_manager
            .get_executors_state()
            .await
            .map_err(external)?;
        Ok(states
            .into_iter()
            .map(|(meta, heartbeat, _)| {
                let last = heartbeat.map(|d| d.as_secs());
                WorkerInfo {
                    id: meta.id,
                    host: meta.host,
                    port: meta.port,
                    cores: meta.specification.vcores,
                    last_heartbeat: last,
                    status: if last.is_some_and(|t| now.saturating_sub(t) < 60) {
                        "ALIVE"
                    } else {
                        "LOST"
                    }
                    .into(),
                }
            })
            .collect())
    }

    pub async fn queries(&self) -> Result<Vec<QueryInfo>> {
        use ballista_core::serde::protobuf::job_status::Status;
        let jobs = self
            .scheduler
            .state
            .task_manager
            .get_all_jobs()
            .await
            .map_err(external)?;
        let mut out: Vec<QueryInfo> = jobs
            .into_iter()
            .map(|job| QueryInfo {
                session: job.session_id.clone(),
                id: job.job_id.to_string(),
                name: job.job_name,
                status: match job.status.status {
                    Some(Status::Queued(_)) => "QUEUED",
                    Some(Status::Running(_)) => "RUNNING",
                    Some(Status::Failed(_)) => "FAILED",
                    Some(Status::Successful(_)) => "SUCCESSFUL",
                    None => "UNKNOWN",
                }
                .into(),
                stages: job.num_stages,
                completed_stages: job.completed_stages,
                start_time: job.start_time,
                end_time: job.end_time,
            })
            .collect();
        out.sort_by(|a, b| b.start_time.cmp(&a.start_time));
        Ok(out)
    }

    pub fn running_queries(&self) -> usize {
        self.scheduler.active_job_number()
    }
}

/// Executor (worker) options.
#[derive(Clone, Debug)]
pub struct WorkerOptions {
    pub master: String,
    pub bind_host: String,
    /// Host other nodes use to reach this worker.
    pub external_host: Option<String>,
    /// Arrow Flight (shuffle) port; the task gRPC port is `port + 1`.
    pub port: u16,
    pub cores: usize,
    /// Directory for shuffle files.
    pub work_dir: Option<String>,
}

impl Default for WorkerOptions {
    fn default() -> Self {
        Self {
            master: format!("localhost:{DEFAULT_MASTER_PORT}"),
            // No authentication between nodes yet: loopback unless asked.
            bind_host: "127.0.0.1".into(),
            external_host: None,
            port: 50051,
            cores: std::thread::available_parallelism().map_or(1, |n| n.get()),
            work_dir: None,
        }
    }
}

/// Run an executor registered with `options.master` until shutdown.
pub async fn run_worker(options: WorkerOptions) -> Result<()> {
    init_cluster_tls()?;
    let url = scheduler_url(&active_master(&options.master)?)?;
    // With standby masters, leave when the active one goes away so the
    // process supervisor restarts this worker against the new leader.
    if master_list(&options.master).len() > 1 {
        let addr = url.trim_start_matches("http://").to_string();
        tokio::spawn(async move {
            let mut failures = 0;
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                let ok = tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    tokio::net::TcpStream::connect(&addr),
                )
                .await
                .is_ok_and(|r| r.is_ok());
                failures = if ok { 0 } else { failures + 1 };
                if failures >= 3 {
                    eprintln!(
                        "master {addr} unreachable; exiting so the worker restarts against the new leader"
                    );
                    std::process::exit(75);
                }
            }
        });
    }
    let (host, port) = url
        .trim_start_matches("http://")
        .rsplit_once(':')
        .expect("scheduler_url always has a port");
    let state = spark_state(None);
    let mut config = ExecutorProcessConfig {
        bind_host: options.bind_host,
        external_host: options.external_host,
        port: options.port,
        grpc_port: options.port + 1,
        scheduler_host: host.to_string(),
        scheduler_port: port.parse().map_err(|_| {
            DataFusionError::Configuration(format!("invalid master port in '{}'", options.master))
        })?,
        vcores: options.cores,
        // Spill files under the work dir; s3://, gs://, abfss:// readable.
        override_runtime_producer: Some({
            let spill = options.work_dir.clone();
            Arc::new(move |_: &SessionConfig| engine_sql::spark_runtime_env(spill.as_deref()))
        }),
        work_dir: options.work_dir,
        override_function_registry: Some(Arc::new(BallistaFunctionRegistry::from(&state))),
        override_config_producer: Some(Arc::new(|| spark_state(None).config().clone())),
        override_logical_codec: Some(Arc::new(codec::SparkLogicalCodec::default())),
        override_physical_codec: Some(Arc::new(codec::SparkPhysicalCodec::default())),
        ..Default::default()
    };
    if let Some(hb) = std::env::var("SPARK_RUST_EXECUTOR_HEARTBEAT_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&v| v > 0)
    {
        config.executor_heartbeat_interval_seconds = hb;
    }
    start_executor_process(Arc::new(config))
        .await
        .map_err(external)
}

fn external(error: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

#[cfg(test)]
mod tests {
    use super::scheduler_url;

    #[test]
    fn master_urls() {
        assert_eq!(scheduler_url("sr://h").unwrap(), "http://h:7077");
        assert_eq!(scheduler_url("spark://h:9/").unwrap(), "http://h:9");
        assert_eq!(scheduler_url("h:1").unwrap(), "http://h:1");
        assert!(scheduler_url("sr://").is_err());
        assert_eq!(
            super::master_list("sr://a:1, b:2"),
            ["sr://a:1", "sr://b:2"]
        );
        assert_eq!(super::master_list("a"), ["sr://a"]);
    }
}

#[cfg(test)]
mod failover_test {
    use std::sync::Arc;

    use ballista_core::execution_plans::{
        WRITE_FAILOVER, clear_cached_leaders, failover_stream, failover_write_stream,
        resolve_cached_leader, set_scheduler_resolver,
    };
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::error::{DataFusionError, Result};
    use futures::StreamExt;
    use futures::stream::BoxStream;

    fn large_int_batch(value: i64, rows: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![value; rows]))])
            .expect("large test batch")
    }

    fn attempt(url: String) -> BoxStream<'static, Result<RecordBatch>> {
        if url == "new" {
            futures::stream::once(async { Ok(RecordBatch::new_empty(Arc::new(Schema::empty()))) })
                .boxed()
        } else {
            futures::stream::once(async { Err(DataFusionError::Execution("gone".into())) }).boxed()
        }
    }

    #[tokio::test]
    async fn failover_stream_resubmits_reads_on_a_new_leader() {
        set_scheduler_resolver(Box::new(|failed| {
            Some(if failed == "old" {
                "new".into()
            } else {
                failed.into()
            })
        }));
        let out: Vec<_> = failover_stream("old".into(), true, attempt).collect().await;
        assert!(out.len() == 1 && out[0].is_ok());
        // Writes are not resubmitted.
        let out: Vec<_> = failover_stream("old".into(), false, attempt)
            .collect()
            .await;
        assert!(out.len() == 1 && out[0].is_err());
        // Same leader: a real error, returned as is.
        let out: Vec<_> = failover_stream("other".into(), true, attempt)
            .collect()
            .await;
        assert!(out.len() == 1 && out[0].is_err());

        // Small batches remain private until the query attempt succeeds. If
        // the scheduler fails, discard that prefix and return only the new
        // leader's complete result, avoiding duplicate rows at the caller.
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed_attempts = Arc::clone(&attempts);
        let partial_attempt = move |url: String| {
            observed_attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if url == "old" {
                futures::stream::iter(vec![
                    Ok(RecordBatch::new_empty(Arc::new(Schema::empty()))),
                    Err(DataFusionError::Execution("gone after one batch".into())),
                ])
                .boxed()
            } else {
                futures::stream::once(async {
                    Ok(RecordBatch::new_empty(Arc::new(Schema::empty())))
                })
                .boxed()
            }
        };
        let out: Vec<_> = failover_stream("old".into(), true, partial_attempt)
            .collect()
            .await;
        assert_eq!(out.len(), 1);
        assert!(out[0].is_ok());
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 2);

        // A batch larger than 8 MiB spills and remains private. Discard the
        // failed attempt's rows and return only the new leader's result.
        let large_attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed_large_attempts = Arc::clone(&large_attempts);
        let large_rows = (8 * 1024 * 1024) / std::mem::size_of::<i64>() + 1;
        let large_attempt = move |url: String| {
            observed_large_attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if url == "old" {
                futures::stream::iter(vec![
                    Ok(large_int_batch(3, large_rows)),
                    Err(DataFusionError::Execution(
                        "gone beyond buffer limit".into(),
                    )),
                ])
                .boxed()
            } else {
                futures::stream::once(async { Ok(large_int_batch(7, 3)) }).boxed()
            }
        };
        let out: Vec<_> = failover_stream("old".into(), true, large_attempt)
            .collect()
            .await;
        assert_eq!(out.len(), 1);
        let successful = out[0].as_ref().unwrap();
        assert_eq!(successful.num_rows(), 3);
        let values = successful
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.values(), &[7, 7, 7]);
        assert_eq!(large_attempts.load(std::sync::atomic::Ordering::SeqCst), 2);
 
        // A write that could not connect is resubmitted on the new leader; one
        // that failed after reaching its scheduler is left to the caller.
        let refused = |url: String| -> BoxStream<'static, Result<RecordBatch>> {
            if url == "new" {
                futures::stream::once(async {
                    Ok(RecordBatch::new_empty(Arc::new(Schema::empty())))
                })
                .boxed()
            } else {
                futures::stream::once(async {
                    Err(DataFusionError::Execution("ConnectError(refused)".into()))
                })
                .boxed()
            }
        };
        let out: Vec<_> = failover_write_stream("old".into(), refused).collect().await;
        assert!(out.len() == 1 && out[0].is_ok());
        clear_cached_leaders();
        let out: Vec<_> = failover_write_stream("old".into(), attempt).collect().await;
        assert!(out[0].as_ref().unwrap_err().to_string().contains(WRITE_FAILOVER));
        // After WRITE_FAILOVER, the cached leader immediately redirects retries to "new"
        // so the staged retry never wastes an attempt on the dead leader.
        assert_eq!(resolve_cached_leader("old"), "new");
        let retry_url = resolve_cached_leader("old");
        let retry_out: Vec<_> = failover_write_stream(retry_url, attempt).collect().await;
        assert!(retry_out.len() == 1 && retry_out[0].is_ok());
        clear_cached_leaders();
        let out: Vec<_> = failover_write_stream("other".into(), attempt).collect().await;
        assert!(!out[0].as_ref().unwrap_err().to_string().contains(WRITE_FAILOVER));
    }
}
