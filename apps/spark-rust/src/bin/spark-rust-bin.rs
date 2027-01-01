//! Unified multicall binary for spark-rust (`connect`, `master`, `worker`).
//!
//! Dispatches either by `argv[0]` symlink name (`connect`, `spark-rust-connect`,
//! `master`, `spark-rust-master`, `worker`, `spark-rust-worker`) or by explicit
//! subcommand (`spark-rust-bin <connect|master|worker> [args...]`).

use std::path::Path;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut raw_args = std::env::args();
    let argv0 = raw_args.next().unwrap_or_default();
    let rest: Vec<String> = raw_args.collect();

    let exe_name = Path::new(&argv0)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or_default();

    match exe_name {
        "connect" | "spark-rust-connect" => return spark_rust::main_connect(rest),
        "master" | "spark-rust-master" => return spark_rust::main_master(rest),
        "worker" | "spark-rust-worker" => return spark_rust::main_worker(rest),
        _ => {}
    }

    let Some((cmd, sub_args)) = rest.split_first() else {
        print_usage();
        return Ok(());
    };
    match cmd.as_str() {
        "connect" | "spark-rust-connect" => spark_rust::main_connect(sub_args.to_vec()),
        "master" | "spark-rust-master" => spark_rust::main_master(sub_args.to_vec()),
        "worker" | "spark-rust-worker" => spark_rust::main_worker(sub_args.to_vec()),
        "-V" | "--version" | "version" => {
            println!("spark-rust {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        "-h" | "--help" | "help" => {
            print_usage();
            Ok(())
        }
        other => {
            eprintln!("spark-rust-bin: unknown subcommand {other:?}\n");
            print_usage();
            std::process::exit(2);
        }
    }
}

fn print_usage() {
    println!(
        "usage: spark-rust-bin <connect|master|worker> [args...]\n\
         Also supports multicall invocation via symlinks: connect, master, worker,\n\
         spark-rust-connect, spark-rust-master, spark-rust-worker."
    );
}
