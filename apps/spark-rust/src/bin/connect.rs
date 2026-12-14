use engine_connect::server::SparkConnectServer;
use std::net::SocketAddr;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let address = std::env::var("SPARK_RUST_CONNECT_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:15002".to_owned())
        .parse::<SocketAddr>()?;

    println!("Spark Connect Rust server listening on {address}");
    SparkConnectServer::new().serve(address).await.map_err(|e| e as Box<dyn std::error::Error>)?;
    Ok(())
}
