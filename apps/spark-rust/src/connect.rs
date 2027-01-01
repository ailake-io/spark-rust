//! Spark Connect gRPC server entrypoint (`connect` / `spark-rust-connect`).

use std::net::SocketAddr;

use engine_connect::server::SparkConnectServer;

use crate::cli_args::check_args;

pub fn main_connect(args: Vec<String>) -> Result<(), Box<dyn std::error::Error>> {
    // Deeply nested Spark plans recurse past tokio's default 2 MiB stacks.
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(16 * 1024 * 1024)
        .build()?
        .block_on(run(args))
}

async fn run(args: Vec<String>) -> Result<(), Box<dyn std::error::Error>> {
    // RUST_LOG=info|debug for cluster diagnostics; warnings by default.
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("warn")).init();
    // Java/Scala UDFs in distributed plans.
    engine_connect::register_jvm_cluster_codec();
    if !check_args(
        &args,
        "spark-rust-connect",
        "usage: connect\n\
         Configured through the environment: SPARK_RUST_CONNECT_ADDR (127.0.0.1:15002),\n\
         SPARK_RUST_MASTER (sr://host:7077 to run on a cluster), SPARK_RUST_TOKEN,\n\
         SPARK_RUST_TLS_CERT / SPARK_RUST_TLS_KEY, SPARK_RUST_UC_URL / SPARK_RUST_UC_TOKEN,\n\
         SPARK_RUST_WAREHOUSE_DIR, SPARK_RUST_PYTHON_EXECUTABLE (see docs/en/deployment.md).",
        &[],
        0,
    ) {
        return Ok(());
    }
    let address = std::env::var("SPARK_RUST_CONNECT_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:15002".to_owned())
        .parse::<SocketAddr>()?;

    println!("Spark Connect Rust server listening on {address}");
    SparkConnectServer::new()
        .serve(address)
        .await
        .map_err(|e| e as Box<dyn std::error::Error>)?;
    Ok(())
}
