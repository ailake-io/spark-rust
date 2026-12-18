//! End-to-end checks of the platform services on a local session.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use datafusion::arrow::util::pretty::pretty_format_batches;
use engine_platform::ingest::{Destination, IngestionSpec, Ingestions, Source};
use engine_platform::jobs::{
    JobSettings, Jobs, SqlTask, TaskDependency, TaskExecutor, TaskSettings,
};
use engine_platform::pipelines::{FileRef, Library, PipelineSpec, Pipelines, SessionFactory};
use engine_platform::uc::{PermissionsChange, UnityCatalog};
use engine_platform::uc_catalog::{UcBackend, register_unity_catalog};
use engine_sql::NativeSession;

fn temp(name: &str) -> std::path::PathBuf {
    let dir =
        std::env::temp_dir().join(format!("spark-rust-platform-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

async fn rows(session: &NativeSession, sql: &str) -> String {
    let batches = session.sql(sql).await.unwrap().collect().await.unwrap();
    pretty_format_batches(&batches).unwrap().to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unity_catalog_tables_and_grants() {
    let dir = temp("uc");
    let uc = UnityCatalog::open(&dir).unwrap();
    let admin = NativeSession::new();
    register_unity_catalog(&admin, UcBackend::Local(uc.clone()), None).unwrap();

    admin
        .sql("CREATE TABLE main.default.sales AS SELECT * FROM VALUES (1, 'a', 10.5), (2, 'b', 3.0) AS t(id, name, amount)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    admin
        .sql("INSERT INTO main.default.sales VALUES (3, 'c', 7.25)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let out = rows(
        &admin,
        "SELECT count(*) AS n, sum(amount) AS s FROM main.default.sales",
    )
    .await;
    assert!(out.contains("| 3 | 20.8 |"), "{out}"); // 7.25 rounds into DECIMAL(3,1), like Spark

    let info = uc.get_table("main.default.sales").unwrap();
    assert_eq!(info.data_source_format, "DELTA");
    assert_eq!(info.columns.len(), 3);

    // A non-owner sees nothing until granted.
    let bob = NativeSession::new();
    register_unity_catalog(&bob, UcBackend::Local(uc.clone()), Some("bob".into())).unwrap();
    let denied = bob.sql("SELECT * FROM main.default.sales").await;
    let message = match denied {
        Ok(q) => q
            .collect()
            .await
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default(),
        Err(e) => e.to_string(),
    };
    assert!(
        message.contains("PERMISSION_DENIED") || message.contains("SELECT"),
        "{message}"
    );

    for (securable, name, privilege) in [
        ("catalog", "main", "USE_CATALOG"),
        ("schema", "main.default", "USE_SCHEMA"),
        ("table", "main.default.sales", "SELECT"),
    ] {
        uc.update_permissions(
            securable,
            name,
            &[PermissionsChange {
                principal: "bob".into(),
                add: vec![privilege.into()],
                remove: vec![],
            }],
        )
        .unwrap();
    }
    let out = rows(&bob, "SELECT name FROM main.default.sales WHERE id = 2").await;
    assert!(out.contains("| b "), "{out}");
    let write = bob
        .sql("INSERT INTO main.default.sales VALUES (4, 'd', 1.0)")
        .await;
    let failed = match write {
        Ok(q) => q.collect().await.is_err(),
        Err(_) => true,
    };
    assert!(failed, "bob has no MODIFY");

    // Row filter and column mask, bound to the reader.
    uc.update_group("finance", &["carol".into()], &[]).unwrap();
    uc.set_table_policies(
        "main.default.sales",
        Some("is_account_group_member('finance') OR id <> 2".into()),
        Some(
            [(
                "name".to_string(),
                "CASE WHEN current_user() = 'bob' THEN '***' ELSE name END".to_string(),
            )]
            .into(),
        ),
    )
    .unwrap();
    let out = rows(&bob, "SELECT id, name FROM main.default.sales ORDER BY id").await;
    assert!(
        out.contains("| 1  | *** ") && out.contains("| 3  | *** ") && !out.contains("| 2 "),
        "{out}"
    );
    // Predicates see masked values only: no probing the real names.
    let out = rows(
        &bob,
        "SELECT count(*) AS n FROM main.default.sales WHERE name = 'a'",
    )
    .await;
    assert!(out.contains("| 0 |"), "{out}");
    let out = rows(&bob, "SELECT sum(amount) AS s FROM main.default.sales").await;
    assert!(out.contains("17.8"), "{out}");
    let carol = NativeSession::new();
    register_unity_catalog(&carol, UcBackend::Local(uc.clone()), Some("carol".into())).unwrap();
    uc.update_permissions(
        "table",
        "main.default.sales",
        &[PermissionsChange {
            principal: "account users".into(),
            add: vec!["SELECT".into()],
            remove: vec![],
        }],
    )
    .unwrap();
    for (securable, name, privilege) in [
        ("catalog", "main", "USE_CATALOG"),
        ("schema", "main.default", "USE_SCHEMA"),
    ] {
        uc.update_permissions(
            securable,
            name,
            &[PermissionsChange {
                principal: "finance".into(),
                add: vec![privilege.into()],
                remove: vec![],
            }],
        )
        .unwrap();
    }
    let out = rows(&carol, "SELECT name FROM main.default.sales ORDER BY id").await;
    assert!(
        out.contains("| a ") && out.contains("| b ") && out.contains("| c "),
        "{out}"
    );

    admin
        .sql("DROP TABLE main.default.sales")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert!(uc.get_table("main.default.sales").is_err());
}

fn session_factory() -> SessionFactory {
    Arc::new(NativeSession::new)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declarative_pipeline_with_expectations_and_cdc() {
    let dir = temp("pipeline");
    let raw = dir.join("raw");
    std::fs::create_dir_all(&raw).unwrap();
    std::fs::write(raw.join("1.csv"), "id,v\n1,10\n2,-5\n3,7\n").unwrap();
    std::fs::write(
        dir.join("changes.csv"),
        "id,name,op,ts\n1,ann,U,1\n2,bo,U,1\n1,anna,U,2\n2,bo,D,3\n",
    )
    .unwrap();
    let sql = dir.join("pipeline.sql");
    std::fs::write(
        &sql,
        format!(
            "CREATE OR REFRESH STREAMING TABLE bronze AS SELECT * FROM STREAM(read_files('{raw}', format => 'csv'));
             CREATE OR REFRESH MATERIALIZED VIEW silver (
               CONSTRAINT positive EXPECT (v > 0) ON VIOLATION DROP ROW
             ) AS SELECT id, v FROM bronze;
             CREATE MATERIALIZED VIEW gold AS SELECT count(*) AS n, sum(v) AS total FROM silver;
             CREATE STREAMING TABLE changes AS SELECT * FROM STREAM(read_files('{changes}', format => 'csv'));
             CREATE STREAMING TABLE customers;
             AUTO CDC INTO customers FROM STREAM(changes) KEYS (id)
               APPLY AS DELETE WHEN op = 'D' SEQUENCE BY ts COLUMNS * EXCEPT (op) STORED AS SCD TYPE 1;",
            raw = raw.display(),
            changes = dir.join("changes.csv").display()
        ),
    )
    .unwrap();
    let pipelines = Pipelines::open(dir.join("state"), session_factory(), None).unwrap();
    let id = pipelines
        .create(PipelineSpec {
            name: "demo".into(),
            libraries: vec![Library {
                file: Some(FileRef {
                    path: sql.display().to_string(),
                }),
                glob: None,
            }],
            storage: dir.join("storage").display().to_string(),
            ..Default::default()
        })
        .unwrap();
    let update = pipelines.run_once(&id, false).await.unwrap();
    let silver = update.datasets.iter().find(|d| d.name == "silver").unwrap();
    assert_eq!(silver.rows_written, 2);
    assert_eq!(silver.expectations[0].failed, 1);
    let customers = update
        .datasets
        .iter()
        .find(|d| d.kind == "AUTO_CDC")
        .unwrap();
    assert_eq!(customers.rows_written, 1, "id 2 deleted, id 1 latest");

    let session = NativeSession::new();
    let gold = session
        .read_delta(&dir.join("storage/tables/gold").display().to_string())
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let gold = pretty_format_batches(&gold).unwrap().to_string();
    assert!(gold.contains("| 2 | 17"), "{gold}");

    // Second update: only the new file reaches the streaming table.
    std::fs::write(raw.join("2.csv"), "id,v\n4,5\n").unwrap();
    let update = pipelines.run_once(&id, false).await.unwrap();
    let bronze = update.datasets.iter().find(|d| d.name == "bronze").unwrap();
    assert_eq!(bronze.rows_written, 1);
    let silver = update.datasets.iter().find(|d| d.name == "silver").unwrap();
    assert_eq!(silver.rows_written, 3);

    // FAIL UPDATE stops the update.
    std::fs::write(
        dir.join("fail.sql"),
        "CREATE MATERIALIZED VIEW strict (CONSTRAINT nonneg EXPECT (x >= 0) ON VIOLATION FAIL UPDATE) AS SELECT -1 AS x;",
    )
    .unwrap();
    let failing = pipelines
        .create(PipelineSpec {
            name: "strict".into(),
            libraries: vec![Library {
                file: Some(FileRef {
                    path: dir.join("fail.sql").display().to_string(),
                }),
                glob: None,
            }],
            storage: dir.join("strict").display().to_string(),
            ..Default::default()
        })
        .unwrap();
    let error = pipelines.run_once(&failing, false).await.unwrap_err();
    assert!(error.contains("EXPECTATION_VIOLATION"), "{error}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ingestion_is_incremental() {
    let dir = temp("ingest");
    let landing = dir.join("landing");
    std::fs::create_dir_all(&landing).unwrap();
    std::fs::write(landing.join("a.csv"), "id,v\n1,a\n2,b\n").unwrap();
    let ingestions = Ingestions::open(dir.join("state"), session_factory(), None).unwrap();
    let id = ingestions
        .create(IngestionSpec {
            name: "landing".into(),
            source: Source {
                kind: "files".into(),
                path: Some(landing.display().to_string()),
                format: Some("csv".into()),
                ..Default::default()
            },
            destination: Destination {
                table: "events".into(),
                location: Some(dir.join("events").display().to_string()),
                ..Default::default()
            },
            trigger_interval_seconds: 0,
        })
        .unwrap();
    assert_eq!(ingestions.run(&id).await.unwrap(), 2);
    assert_eq!(ingestions.run(&id).await.unwrap(), 0);
    std::fs::write(landing.join("b.csv"), "id,v\n3,c\n").unwrap();
    assert_eq!(ingestions.run(&id).await.unwrap(), 1);
    let status = ingestions.get(&id).unwrap().status;
    assert_eq!(status.rows_ingested, 3);
    assert_eq!(status.files_ingested, 2);

    // Watermark source.
    let session_dir = dir.join("events").display().to_string();
    let q = ingestions
        .create(IngestionSpec {
            name: "copy".into(),
            source: Source {
                kind: "query".into(),
                query: Some(format!("SELECT * FROM delta.`{session_dir}`")),
                cursor_column: Some("id".into()),
                ..Default::default()
            },
            destination: Destination {
                table: "copy".into(),
                location: Some(dir.join("copy").display().to_string()),
                ..Default::default()
            },
            trigger_interval_seconds: 0,
        })
        .unwrap();
    assert_eq!(ingestions.run(&q).await.unwrap(), 3);
    assert_eq!(
        ingestions.get(&q).unwrap().status.watermark.as_deref(),
        Some("3")
    );
    assert_eq!(ingestions.run(&q).await.unwrap(), 0);
}

struct FlakyExecutor {
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl TaskExecutor for FlakyExecutor {
    async fn run_sql(&self, sql: &str) -> Result<String, String> {
        if sql.contains("flaky") && self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err("transient".into());
        }
        if sql.contains("boom") {
            return Err("boom".into());
        }
        if sql.contains("slow") {
            tokio::time::sleep(Duration::from_secs(30)).await;
        }
        Ok("ok".into())
    }
    async fn run_pipeline(&self, _: &str, _: bool) -> Result<String, String> {
        Ok("ok".into())
    }
    fn python(&self) -> (String, Option<String>) {
        ("python3".into(), None)
    }
}

fn task(key: &str, sql: &str, deps: &[&str]) -> TaskSettings {
    TaskSettings {
        task_key: key.into(),
        depends_on: deps
            .iter()
            .map(|d| TaskDependency {
                task_key: (*d).into(),
            })
            .collect(),
        sql_task: Some(SqlTask {
            query: Some(sql.into()),
            ..Default::default()
        }),
        max_retries: 1,
        min_retry_interval_millis: 10,
        ..Default::default()
    }
}

async fn finished(jobs: &Jobs, run_id: u64) -> engine_platform::jobs::Run {
    for _ in 0..200 {
        let run = jobs.run(run_id).unwrap();
        if run.state.life_cycle_state == "TERMINATED" || run.state.life_cycle_state == "SKIPPED" {
            return run;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("run {run_id} did not finish");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jobs_run_dags_with_retries_failures_and_cancel() {
    let dir = temp("jobs");
    let jobs = Jobs::open(
        &dir,
        Arc::new(FlakyExecutor {
            calls: AtomicUsize::new(0),
        }),
    )
    .unwrap();

    let ok = jobs
        .create(JobSettings {
            name: "chain".into(),
            tasks: vec![
                task("a", "SELECT 1", &[]),
                task("b", "SELECT flaky", &["a"]),
                task("c", "SELECT 3", &["b"]),
            ],
            max_concurrent_runs: 1,
            ..Default::default()
        })
        .unwrap();
    let run = finished(
        &jobs,
        jobs.run_now(ok, BTreeMap::new(), "ONE_TIME").unwrap(),
    )
    .await;
    assert_eq!(
        run.state.result_state.as_deref(),
        Some("SUCCESS"),
        "{run:?}"
    );
    let b = run
        .tasks
        .iter()
        .filter(|t| t.task_key == "b")
        .max_by_key(|t| t.attempt_number)
        .unwrap();
    assert_eq!(b.attempt_number, 1, "retried once");

    let bad = jobs
        .create(JobSettings {
            name: "fails".into(),
            tasks: vec![task("a", "SELECT boom", &[]), task("b", "SELECT 2", &["a"])],
            max_concurrent_runs: 1,
            ..Default::default()
        })
        .unwrap();
    let run = finished(
        &jobs,
        jobs.run_now(bad, BTreeMap::new(), "ONE_TIME").unwrap(),
    )
    .await;
    assert_eq!(run.state.result_state.as_deref(), Some("FAILED"));
    let b = run.tasks.iter().find(|t| t.task_key == "b").unwrap();
    assert_eq!(b.state.result_state.as_deref(), Some("UPSTREAM_FAILED"));

    let slow = jobs
        .create(JobSettings {
            name: "slow".into(),
            tasks: vec![task("a", "SELECT slow", &[])],
            max_concurrent_runs: 1,
            ..Default::default()
        })
        .unwrap();
    let first = jobs.run_now(slow, BTreeMap::new(), "ONE_TIME").unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let second = finished(
        &jobs,
        jobs.run_now(slow, BTreeMap::new(), "ONE_TIME").unwrap(),
    )
    .await;
    assert_eq!(
        second.state.life_cycle_state, "SKIPPED",
        "max_concurrent_runs"
    );
    jobs.cancel(first).unwrap();
    let first = finished(&jobs, first).await;
    assert_eq!(first.state.result_state.as_deref(), Some("CANCELED"));
}
