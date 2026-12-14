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
use ballista_executor::executor_process::{start_executor_process, ExecutorProcessConfig};
use ballista_scheduler::cluster::BallistaCluster;
use ballista_scheduler::config::SchedulerConfig;
use ballista_scheduler::scheduler_process::start_server_with_shutdown;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::prelude::SessionConfig;
use engine_sql::NativeSession;

mod codec;

/// Default scheduler port (Spark standalone master uses 7077).
pub const DEFAULT_MASTER_PORT: u16 = 7077;

/// Spark planning state for a cluster node, with `config` from the client
/// session (time zone, ANSI mode, ...).
fn spark_state(config: Option<SessionConfig>) -> SessionState {
    let state = NativeSession::new().session_state();
    let rules = ballista_core::optimizer::with_ballista_optimizer_rules(state.optimizers());
    let config = config.unwrap_or_else(|| state.config().clone().upgrade_for_ballista());
    let mut rebuilt = SessionStateBuilder::new_from_existing(state.clone())
        .with_config(config)
        .with_optimizer_rules(rules)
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

/// Make `session` run its queries on the cluster whose scheduler is `master`.
pub fn attach(session: &mut NativeSession, master: &str) -> Result<()> {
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
    run_master_until(addr, ballista_core::utils::shutdown_signal).await
}

/// Run a scheduler on `addr` until `shutdown` completes.
pub async fn run_master_until<F: std::future::Future>(
    addr: SocketAddr,
    shutdown: impl FnMut() -> F,
) -> Result<()> {
    let mut config = SchedulerConfig::default()
        .with_hostname(addr.ip().to_string())
        .with_port(addr.port())
        .with_override_session_builder(Arc::new(|config| Ok(spark_state(Some(config)))))
        .with_override_config_producer(Arc::new(|| spark_state(None).config().clone()));
    config.override_logical_codec = Some(Arc::new(codec::SparkLogicalCodec::default()));
    let cluster = BallistaCluster::new_from_config(&config).await.map_err(external)?;
    start_server_with_shutdown(cluster, addr, Arc::new(config), shutdown)
        .await
        .map_err(external)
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
    let url = scheduler_url(&options.master)?;
    let (host, port) = url
        .trim_start_matches("http://")
        .rsplit_once(':')
        .expect("scheduler_url always has a port");
    let state = spark_state(None);
    let config = ExecutorProcessConfig {
        bind_host: options.bind_host,
        external_host: options.external_host,
        port: options.port,
        grpc_port: options.port + 1,
        scheduler_host: host.to_string(),
        scheduler_port: port.parse().map_err(|_| {
            DataFusionError::Configuration(format!("invalid master port in '{}'", options.master))
        })?,
        vcores: options.cores,
        work_dir: options.work_dir,
        override_function_registry: Some(Arc::new(BallistaFunctionRegistry::from(&state))),
        override_config_producer: Some(Arc::new(|| spark_state(None).config().clone())),
        override_logical_codec: Some(Arc::new(codec::SparkLogicalCodec::default())),
        ..Default::default()
    };
    start_executor_process(Arc::new(config)).await.map_err(external)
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
    }
}
