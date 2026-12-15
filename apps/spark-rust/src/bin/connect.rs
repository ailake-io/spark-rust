use engine_connect::server::SparkConnectServer;
use std::net::SocketAddr;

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
    let address = std::env::var("SPARK_RUST_CONNECT_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:15002".to_owned())
        .parse::<SocketAddr>()?;

    println!("Spark Connect Rust server listening on {address}");
    SparkConnectServer::new().serve(address).await.map_err(|e| e as Box<dyn std::error::Error>)?;
    Ok(())
}
