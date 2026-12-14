//! Cluster scheduler, like Spark's `start-master.sh`.
//!
//! `master [--host 127.0.0.1] [--port 7077]` (or SPARK_RUST_MASTER_HOST/PORT).
//!
//! The cluster protocol has no authentication yet: binding beyond loopback
//! (`--host 0.0.0.0`) is only safe on a trusted private network.

use engine_cluster::DEFAULT_MASTER_PORT;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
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
    let addr = format!("{host}:{port}").parse()?;
    println!("spark-rust master listening on {addr}");
    engine_cluster::run_master(addr).await?;
    Ok(())
}
