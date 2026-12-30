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
    let args: Vec<String> = std::env::args().skip(1).collect();
    if !check_args(
        &args,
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

/// `--help` prints `usage` and returns false; `--version` prints the binary
/// version and returns false; an unknown flag, a flag without a value or an
/// extra positional argument exits with status 2.
fn check_args(args: &[String], usage: &str, flags: &[&str], positionals: usize) -> bool {
    if args.iter().any(|a| a == "-h" || a == "--help") {
        println!("{usage}");
        return false;
    }
    if args.iter().any(|a| a == "-V" || a == "--version") {
        println!("spark-rust-connect {}", env!("CARGO_PKG_VERSION"));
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
