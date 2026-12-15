//! Cluster executor, like Spark's `start-worker.sh <master>`.
//!
//! `worker <master> [--port 50051] [--cores N] [--host <advertised host>]
//! [--bind 127.0.0.1] [--work-dir DIR] [--log-port <port + 2>]`; the master also comes from
//! SPARK_RUST_MASTER (a comma-separated list for standby masters). Set the
//! SPARK_RUST_CLUSTER_TLS_* variables before binding beyond loopback.

use engine_cluster::{run_worker, WorkerOptions};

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
    // Recent lines are also kept for the master's web UI.
    engine_platform::worker_logs::install_logger("warn");
    // Java/Scala UDFs in distributed plans.
    engine_connect::register_jvm_cluster_codec();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let flag = |name: &str| {
        args.iter()
            .position(|a| a == name)
            .and_then(|i| args.get(i + 1).cloned())
    };
    let mut options = WorkerOptions::default();
    if let Some(master) = args
        .first()
        .filter(|a| !a.starts_with("--"))
        .cloned()
        .or_else(|| std::env::var("SPARK_RUST_MASTER").ok())
    {
        options.master = master;
    }
    if let Some(port) = flag("--port") {
        options.port = port.parse()?;
    }
    if let Some(cores) = flag("--cores") {
        options.cores = cores.parse()?;
    }
    if let Some(bind) = flag("--bind") {
        options.bind_host = bind;
    }
    options.external_host = flag("--host").or_else(|| std::env::var("SPARK_RUST_WORKER_HOST").ok());
    options.work_dir = flag("--work-dir");
    // Recent logs for the master UI, on --log-port (default: port + 2).
    let log_port: u16 = match flag("--log-port") {
        Some(port) => port.parse()?,
        None => options.port.saturating_add(2),
    };
    let log_addr: std::net::SocketAddr = format!("{}:{log_port}", options.bind_host).parse()?;
    let token = std::env::var("SPARK_RUST_TOKEN").ok().filter(|t| !t.is_empty());
    tokio::spawn(async move {
        let served = match engine_platform::worker_logs::ClusterTls::from_env() {
            Ok(tls) => engine_platform::worker_logs::serve(log_addr, token, tls).await,
            Err(error) => Err(std::io::Error::other(error)),
        };
        if let Err(error) = served {
            eprintln!("worker logs not served on {log_addr}: {error}");
        }
    });
    println!("spark-rust worker for {} on port {}", options.master, options.port);
    run_worker(options).await?;
    Ok(())
}
