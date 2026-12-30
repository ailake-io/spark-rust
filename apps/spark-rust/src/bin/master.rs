//! Cluster master, like Spark's `start-master.sh`: the scheduler plus the
//! web UI and platform services (Unity Catalog, jobs, pipelines, ingestion).
//!
//! `master [--host 127.0.0.1] [--port 7077] [--ui-port 8080]
//! [--data-dir DIR] [--token SECRET]`; each also comes from
//! SPARK_RUST_MASTER_HOST / _PORT, SPARK_RUST_UI_PORT, SPARK_RUST_HOME,
//! SPARK_RUST_TOKEN. Jobs and pipelines run on this cluster.
//!
//! The scheduler port has no authentication yet: binding beyond loopback
//! (`--host 0.0.0.0`) is only safe on a trusted private network. With a
//! token the web UI and REST APIs require `Authorization: Bearer <token>`.

use std::sync::{Arc, OnceLock};

use engine_cluster::{ClusterView, DEFAULT_MASTER_PORT};
use engine_platform::ingest::Ingestions;
use engine_platform::jobs::{Jobs, SessionTaskExecutor};
use engine_platform::pipelines::{Pipelines, SessionFactory};
use engine_platform::server::{ClusterInfo, Platform};
use engine_platform::uc::UnityCatalog;
use engine_platform::uc_catalog::{UcBackend, register_unity_catalog};
use engine_sql::NativeSession;
use serde_json::{Value, json};

/// Scheduler view, master URL and the cluster token (for worker logs).
struct Cluster(Arc<OnceLock<ClusterView>>, String, Option<String>);

#[async_trait::async_trait]
impl ClusterInfo for Cluster {
    async fn workers(&self) -> Value {
        let Some(view) = self.0.get() else {
            return json!([]);
        };
        let workers = view.workers().await.unwrap_or_default();
        Value::Array(
            workers
                .into_iter()
                .map(|w| json!({"id": w.id, "host": w.host, "port": w.port, "cores": w.cores, "last_heartbeat": w.last_heartbeat, "status": w.status}))
                .collect(),
        )
    }

    async fn queries(&self) -> Value {
        let Some(view) = self.0.get() else {
            return json!([]);
        };
        let queries = view.queries().await.unwrap_or_default();
        Value::Array(
            queries
                .into_iter()
                .take(500)
                .map(|q| json!({"id": q.id, "name": q.name, "status": q.status, "stages": q.stages, "completed_stages": q.completed_stages, "start_time": q.start_time, "end_time": if q.end_time == 0 { Value::Null } else { json!(q.end_time) }, "session": q.session}))
                .collect(),
        )
    }

    async fn query(&self, id: &str) -> Option<Value> {
        let view = self.0.get()?;
        let stages = view.query_stages(id).await.ok()??;
        let info = view
            .queries()
            .await
            .unwrap_or_default()
            .into_iter()
            .find(|q| q.id == id);
        Some(json!({
            "id": id,
            "name": info.as_ref().map(|q| q.name.clone()),
            "status": info.as_ref().map(|q| q.status.clone()),
            "start_time": info.as_ref().map(|q| q.start_time),
            "end_time": info.as_ref().and_then(|q| (q.end_time != 0).then_some(q.end_time)),
            "stages": stages.into_iter().map(|s| json!({
                "id": s.id, "state": s.state, "partitions": s.partitions,
                "tasks_done": s.tasks_done, "tasks_running": s.tasks_running, "tasks_failed": s.tasks_failed,
                "output_rows": s.output_rows, "plan": s.plan, "error": s.error,
            })).collect::<Vec<_>>(),
        }))
    }

    async fn worker_logs(&self, id: &str) -> Option<Result<String, String>> {
        let view = self.0.get()?;
        let worker = view
            .workers()
            .await
            .ok()?
            .into_iter()
            .find(|w| w.id == id)?;
        // Workers serve their logs on their port + 2 (see worker --log-port).
        let port = worker.port.saturating_add(2);
        let tls = match engine_platform::worker_logs::ClusterTls::from_env() {
            Ok(tls) => tls,
            Err(error) => return Some(Err(error)),
        };
        Some(
            engine_platform::worker_logs::fetch(
                &worker.host,
                port,
                self.2.as_deref(),
                tls.as_ref(),
            )
            .await,
        )
    }

    async fn cancel_query(&self, id: &str) -> Result<(), String> {
        let view = self.0.get().ok_or("cluster not started")?;
        view.cancel_query(id).await.map_err(|e| e.to_string())
    }

    fn summary(&self) -> Value {
        let Some(view) = self.0.get() else {
            return json!({"master_url": self.1});
        };
        let started = view
            .started_at
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or_default();
        json!({
            "master_url": self.1,
            "started_at": started,
            "running_queries": view.running_queries(),
            "version": env!("CARGO_PKG_VERSION"),
        })
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Deeply nested Spark plans recurse past tokio's default 2 MiB stacks.
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(16 * 1024 * 1024)
        .build()?
        .block_on(run())
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    // RUST_LOG=info|debug for cluster diagnostics; warnings by default.
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("warn")).init();
    // Java/Scala UDFs in distributed plans.
    engine_connect::register_jvm_cluster_codec();
    let args: Vec<String> = std::env::args().skip(1).collect();
    if !check_args(
        &args,
        "usage: master [--host 127.0.0.1] [--port 7077] [--ui-port 8080] [--data-dir spark-rust-data] [--token SECRET]\n\
         Each option also comes from SPARK_RUST_MASTER_HOST, SPARK_RUST_MASTER_PORT,\n\
         SPARK_RUST_UI_PORT, SPARK_RUST_HOME and SPARK_RUST_TOKEN.",
        &["--host", "--port", "--ui-port", "--data-dir", "--token"],
        0,
    ) {
        return Ok(());
    }
    let flag = |name: &str, env: &str| {
        args.iter()
            .position(|a| a == name)
            .and_then(|i| args.get(i + 1).cloned())
            .or_else(|| std::env::var(env).ok())
    };
    let host = flag("--host", "SPARK_RUST_MASTER_HOST").unwrap_or_else(|| "127.0.0.1".into());
    let port = flag("--port", "SPARK_RUST_MASTER_PORT")
        .map(|p| p.parse())
        .transpose()?
        .unwrap_or(DEFAULT_MASTER_PORT);
    let ui_port: u16 = flag("--ui-port", "SPARK_RUST_UI_PORT")
        .map(|p| p.parse())
        .transpose()?
        .unwrap_or(8080);
    let data_dir = std::path::PathBuf::from(
        flag("--data-dir", "SPARK_RUST_HOME").unwrap_or_else(|| "spark-rust-data".into()),
    );
    let token = flag("--token", "SPARK_RUST_TOKEN").filter(|t| !t.is_empty());
    let addr: std::net::SocketAddr = format!("{host}:{port}").parse()?;
    let master_url = format!(
        "sr://{}:{port}",
        if host == "0.0.0.0" {
            "127.0.0.1"
        } else {
            &host
        }
    );

    // High availability: masters sharing a data dir (NFS, ReadWriteMany
    // volume) elect a leader with an exclusive lock; standbys wait here,
    // without listening, and take over when the leader exits.
    std::fs::create_dir_all(&data_dir)?;
    let leader_lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(data_dir.join("leader.lock"))?;
    let mut announced = false;
    while let Err(error) = leader_lock.try_lock() {
        match error {
            std::fs::TryLockError::WouldBlock => {
                if !announced {
                    println!(
                        "spark-rust master standby: another master holds {}",
                        data_dir.join("leader.lock").display()
                    );
                    announced = true;
                }
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            }
            std::fs::TryLockError::Error(error) => return Err(error.into()),
        }
    }
    if announced {
        println!("spark-rust master: became leader");
    }

    let uc = UnityCatalog::open(data_dir.join("unity-catalog"))?;
    let sessions: SessionFactory = {
        let (uc, master) = (uc.clone(), master_url.clone());
        Arc::new(move || {
            let mut session = NativeSession::new();
            if let Err(error) = engine_cluster::attach(&mut session, &master) {
                eprintln!("running locally: cannot attach to {master}: {error}");
            }
            let _ = register_unity_catalog(&session, UcBackend::Local(uc.clone()), None);
            session
        })
    };
    let pipelines = Pipelines::open(
        data_dir.join("pipelines"),
        sessions.clone(),
        Some(UcBackend::Local(uc.clone())),
    )?;
    let ingestions = Ingestions::open(
        data_dir.join("ingestion"),
        sessions.clone(),
        Some(UcBackend::Local(uc.clone())),
    )?;
    let executor = SessionTaskExecutor {
        sessions,
        pipelines: Some(pipelines.clone()),
        python: std::env::var("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|_| "python3".into()),
        spark_remote: std::env::var("SPARK_REMOTE").ok(),
    };
    let jobs = Jobs::open(data_dir.join("jobs"), Arc::new(executor))?;

    let view = Arc::new(OnceLock::new());
    let platform = Platform {
        cluster: Some(Arc::new(Cluster(
            Arc::clone(&view),
            master_url,
            token.clone(),
        ))),
        uc: Some(uc),
        jobs: Some(jobs.clone()),
        pipelines: Some(pipelines),
        ingestions: Some(ingestions.clone()),
        token,
    };
    let (stop, stopped) = tokio::sync::watch::channel(false);
    tokio::spawn(jobs.run_scheduler(stopped.clone()));
    tokio::spawn(ingestions.run_scheduler(stopped.clone()));
    let ui_addr: std::net::SocketAddr = format!("{host}:{ui_port}").parse()?;
    let mut ui_stopped = stopped.clone();
    tokio::spawn(async move {
        let shutdown = async move {
            let _ = ui_stopped.changed().await;
        };
        if let Err(error) = engine_platform::server::serve(platform, ui_addr, shutdown).await {
            eprintln!("web UI failed on {ui_addr}: {error}");
        }
    });

    println!("spark-rust master listening on {addr}, web UI on http://{ui_addr}");
    engine_cluster::run_master_until(addr, engine_cluster::shutdown_signal, move |v| {
        let _ = view.set(v);
    })
    .await?;
    let _ = stop.send(true);
    Ok(())
}

/// `--help` prints `usage` and returns false; `--version` prints the binary
/// version and returns false; an unknown flag, a flag without a value or an
/// extra positional argument exits with status 2.
fn check_args(args: &[String], usage: &str, flags: &[&str], positionals: usize) -> bool {
    if args.iter().any(|a| a == "-h" || a == "--help") {
        println!("{usage}");
        return false;
    }
    if args.iter().any(|a| a == "-V" || a == "--version") {
        println!("spark-rust-master {}", env!("CARGO_PKG_VERSION"));
        return false;
    }
    let mut seen = 0;
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        let error = if flags.contains(&arg.as_str()) {
            i += 1;
            args.get(i)
                .is_none()
                .then(|| format!("{arg} needs a value"))
        } else if arg.starts_with('-') {
            Some(format!("unknown option {arg}"))
        } else {
            seen += 1;
            (seen > positionals).then(|| format!("unexpected argument {arg}"))
        };
        if let Some(error) = error {
            eprintln!("{error}\n\n{usage}");
            std::process::exit(2);
        }
        i += 1;
    }
    true
}
