//! Platform services around the Spark engine, served by the cluster master:
//! Unity Catalog, declarative pipelines, jobs, managed ingestion and the
//! web UI.

pub mod store;
pub mod uc;
pub mod uc_catalog;
pub mod cron;
pub mod jobs;
pub mod pipelines;
pub mod ingest;
pub mod server;
pub mod ui;
