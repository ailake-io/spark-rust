//! Platform services around the Spark engine, served by the cluster master:
//! Unity Catalog, declarative pipelines, jobs, managed ingestion and the
//! web UI.

pub mod cron;
pub mod ingest;
pub mod jobs;
pub mod notebook;
pub mod pipelines;
pub mod server;
pub mod store;
pub mod uc;
pub mod uc_catalog;
pub mod ui;
pub mod worker_logs;
