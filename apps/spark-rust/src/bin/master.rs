//! Cluster scheduler, like Spark's `start-master.sh`.
//!
//! `master [--host 0.0.0.0] [--port 7077]` (or SPARK_RUST_MASTER_HOST/PORT).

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
    let host = flag("--host", "SPARK_RUST_MASTER_HOST").unwrap_or_else(|| "0.0.0.0".into());
    let port = flag("--port", "SPARK_RUST_MASTER_PORT")
        .map(|p| p.parse())
        .transpose()?
        .unwrap_or(DEFAULT_MASTER_PORT);
    let addr = format!("{host}:{port}").parse()?;
    println!("spark-rust master listening on {addr}");
    engine_cluster::run_master(addr).await?;
    Ok(())
}
