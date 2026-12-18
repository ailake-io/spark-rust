//! One scheduler and two executors in this process: Spark queries must
//! return the same rows on the cluster as on a local session.

use std::net::{SocketAddr, TcpListener};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use datafusion::arrow::util::pretty::pretty_format_batches;
use engine_cluster::{WorkerOptions, attach, run_master_until, run_worker};
use engine_sql::NativeSession;

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn rows(session: &NativeSession, sql: &str, mode: &str) -> String {
    let batches = session
        .sql(sql)
        .await
        .unwrap_or_else(|e| panic!("{mode} plan {sql}: {e}"))
        .collect()
        .await
        .unwrap_or_else(|e| panic!("{mode} run {sql}: {e}"));
    pretty_format_batches(&batches).unwrap().to_string()
}

const QUERIES: &[&str] = &[
    // Spark scalar functions resolved on executors.
    "SELECT concat_ws('-', 'a', NULL, 'b') AS s, instr('spark', 'ar') AS i, \
            date_add(DATE '2024-02-28', 2) AS d, 7 / 2 AS q",
    // Shuffle: grouped aggregation over several partitions.
    "SELECT id % 7 AS k, count(*) AS n, sum(id) AS s, avg(id) AS a \
     FROM range(0, 100000, 1, 8) GROUP BY id % 7 ORDER BY k",
    // Shuffle join.
    "SELECT count(*) AS n, sum(a.id) AS s FROM range(0, 20000, 1, 4) a \
     JOIN range(0, 20000, 3, 4) b ON a.id = b.id",
    // Window.
    "SELECT id, rank() OVER (PARTITION BY id % 3 ORDER BY id DESC) AS r \
     FROM range(0, 12) ORDER BY id",
    // Spark-only aggregate.
    "SELECT max_by(id, id % 5) AS m, collect_set(id % 3) AS c FROM range(0, 30)",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_returns_same_rows_as_local() {
    let master_port = free_port();
    let addr: SocketAddr = format!("127.0.0.1:{master_port}").parse().unwrap();
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let view = Arc::new(Mutex::new(None));
    let view_slot = Arc::clone(&view);
    tokio::spawn(async move {
        let stopped = stopped.clone();
        run_master_until(
            addr,
            move || {
                let mut stopped = stopped.clone();
                async move {
                    let _ = stopped.changed().await;
                }
            },
            move |v| *view_slot.lock().unwrap() = Some(v),
        )
        .await
        .unwrap();
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    for _ in 0..2 {
        let options = WorkerOptions {
            master: format!("127.0.0.1:{master_port}"),
            bind_host: "127.0.0.1".into(),
            external_host: Some("127.0.0.1".into()),
            port: free_port(),
            cores: 2,
            work_dir: Some(std::env::temp_dir().to_string_lossy().into_owned()),
        };
        tokio::spawn(async move { run_worker(options).await.unwrap() });
    }
    tokio::time::sleep(Duration::from_secs(2)).await;

    let local = NativeSession::new();
    let mut cluster = NativeSession::new();
    attach(&mut cluster, &format!("sr://127.0.0.1:{master_port}")).unwrap();
    for sql in QUERIES {
        let expected = rows(&local, sql, "local").await;
        assert_eq!(rows(&cluster, sql, "cluster").await, expected, "{sql}");
    }
    let view = view.lock().unwrap().clone().expect("scheduler started");
    let workers = view.workers().await.unwrap();
    assert_eq!(workers.len(), 2, "{workers:?}");
    assert!(
        workers.iter().all(|w| w.status == "ALIVE" && w.cores == 2),
        "{workers:?}"
    );
    let queries = view.queries().await.unwrap();
    assert!(
        queries.iter().any(|q| q.status == "SUCCESSFUL"),
        "{queries:?}"
    );
    let _ = stop.send(true);
}
