//! Entrypoints for `spark-rust` server daemons (`connect`, `master`, `worker`).
//!
//! Sharing these modules inside a single library lets `spark-rust-bin` link the
//! entire workspace once as a multicall binary (cutting release LTO/link time
//! and distribution archive size by ~3×), while keeping standalone `connect`,
//! `master`, `worker` and `sql` Cargo binaries available for local workflows.

mod cli_args;
pub mod connect;
pub mod master;
pub mod worker;

pub use connect::main_connect;
pub use master::main_master;
pub use worker::main_worker;
