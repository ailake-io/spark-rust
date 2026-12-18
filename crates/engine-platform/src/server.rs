//! The master's HTTP server: web UI, Unity Catalog, Jobs, Pipelines and
//! Ingestion APIs on one port (default 8080, like Spark's master UI).
//!
//! With `token` set every API call needs `Authorization: Bearer <token>`
//! (the UI asks for it once and keeps it in the browser session).

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{Value, json};

use crate::ingest::Ingestions;
use crate::jobs::Jobs;
use crate::pipelines::Pipelines;
use crate::uc::{Caller, UnityCatalog};

/// What the master knows about the cluster.
#[async_trait::async_trait]
pub trait ClusterInfo: Send + Sync {
    /// Workers: id, host, ports, cores, last heartbeat, status.
    async fn workers(&self) -> Value;
    /// Distributed queries: id, name, status, stages, times.
    async fn queries(&self) -> Value;
    /// Master URL, versions, uptime.
    fn summary(&self) -> Value;
    /// Stages of one query (state, tasks, rows, plan); `None` if unknown.
    async fn query(&self, _id: &str) -> Option<Value> {
        None
    }
    /// Recent log lines of a worker; `None` if the worker is unknown.
    async fn worker_logs(&self, _id: &str) -> Option<Result<String, String>> {
        None
    }
    /// Cancel a running query.
    async fn cancel_query(&self, _id: &str) -> Result<(), String> {
        Err("this master cannot cancel queries".into())
    }
}

#[derive(Clone)]
pub struct Platform {
    pub cluster: Option<Arc<dyn ClusterInfo>>,
    pub uc: Option<UnityCatalog>,
    pub jobs: Option<Jobs>,
    pub pipelines: Option<Pipelines>,
    pub ingestions: Option<Ingestions>,
    pub token: Option<String>,
}

pub fn router(platform: Platform) -> Router {
    let mut api: Router = Router::new()
        .route("/api/ui/overview", get(overview))
        .route("/api/ui/workers", get(workers))
        .route("/api/ui/queries", get(queries))
        .route("/api/ui/workers/{id}/logs", get(worker_logs))
        .route("/api/ui/queries/{id}", get(query))
        .route(
            "/api/ui/queries/{id}/cancel",
            axum::routing::post(cancel_query),
        )
        .with_state(platform.clone());
    if let Some(uc) = platform.uc.clone() {
        api = api.nest(
            "/api/2.1/unity-catalog",
            crate::uc::router(uc.clone()).merge(effective_permissions(uc)),
        );
    }
    if let Some(jobs) = platform.jobs.clone() {
        api = api.nest("/api/2.2/jobs", crate::jobs::router(jobs));
    }
    if let Some(pipelines) = platform.pipelines.clone() {
        api = api.nest("/api/2.0/pipelines", crate::pipelines::router(pipelines));
    }
    if let Some(ingestions) = platform.ingestions.clone() {
        api = api.nest("/api/2.0/ingestion", crate::ingest::router(ingestions));
    }
    let api = api.layer(middleware::from_fn_with_state(
        (platform.token.clone(), platform.uc.clone()),
        require_token,
    ));
    Router::new()
        .route("/", get(|| async { Html(crate::ui::INDEX_HTML) }))
        .route("/health", get(|| async { "ok" }))
        .merge(api)
}

/// Extra Unity Catalog routes used by remote sessions.
fn effective_permissions(uc: UnityCatalog) -> Router {
    use axum::extract::{Path, Query};
    #[derive(serde::Deserialize)]
    struct Who {
        principal: String,
    }
    #[derive(serde::Deserialize)]
    struct SchemaOf {
        principal: String,
        schema: String,
    }
    /// `action=create` with a catalog name, `action=drop` with a schema name.
    #[derive(serde::Deserialize)]
    struct SchemaAction {
        principal: String,
        name: String,
        action: String,
    }
    #[derive(serde::Deserialize)]
    struct Lineage {
        sources: Vec<String>,
        target: String,
        by: String,
    }
    #[derive(serde::Deserialize)]
    struct ExternalCreate {
        principal: String,
        schema: String,
        location: String,
    }
    let read = uc.clone();
    let check = uc.clone();
    Router::new()
        .route(
            "/effective-permissions/create-external-table",
            get(move |Query(q): Query<ExternalCreate>| {
                let uc = check.clone();
                async move {
                    uc.check_create_external_table(&q.principal, &q.schema, &q.location)
                        .map(|()| Json(json!({})))
                }
            }),
        )
        .route(
            "/effective-permissions/schema",
            get({
                let uc = uc.clone();
                move |Query(q): Query<SchemaAction>| {
                    let uc = uc.clone();
                    async move {
                        let allowed = match q.action.as_str() {
                            "create" => uc.can_create_schema(&q.principal, &q.name),
                            "drop" => uc.owns_schema(&q.principal, &q.name),
                            _ => false,
                        };
                        Json(json!({ "allowed": allowed }))
                    }
                }
            }),
        )
        .route(
            "/effective-permissions/create-table",
            get({
                let uc = uc.clone();
                move |Query(q): Query<SchemaOf>| {
                    let uc = uc.clone();
                    async move {
                        Json(json!({ "allowed": uc.can_create_table(&q.principal, &q.schema) }))
                    }
                }
            }),
        )
        .route(
            "/effective-permissions/identities",
            get({
                let uc = uc.clone();
                move |Query(who): Query<Who>| {
                    let uc = uc.clone();
                    async move { Json(json!({ "identities": uc.identities(&who.principal) })) }
                }
            }),
        )
        .route(
            "/effective-permissions/table/{full_name}",
            get(move |Path(name): Path<String>, Query(who): Query<Who>| {
                let uc = read.clone();
                async move {
                    let mut privileges: Vec<&str> = ["SELECT", "MODIFY"]
                        .into_iter()
                        .filter(|p| uc.has_table_privilege(&who.principal, &name, p))
                        .collect();
                    if uc.owns_table(&who.principal, &name) {
                        privileges.push("OWNER");
                    }
                    Json(json!({ "privileges": privileges }))
                }
            }),
        )
        .route(
            "/lineage",
            axum::routing::post(move |Json(event): Json<Lineage>| {
                let uc = uc.clone();
                async move {
                    uc.record_lineage(event.sources, event.target, event.by);
                    Json(json!({}))
                }
            }),
        )
}

fn changes_state(request: &Request) -> bool {
    !matches!(
        *request.method(),
        axum::http::Method::GET | axum::http::Method::HEAD | axum::http::Method::OPTIONS
    )
}

/// Whether a browser sent `request` from another site (CSRF). Without a
/// token nothing else proves the caller; with one, the bearer header does.
/// Clients that are not browsers (curl, SDKs) send neither header.
fn from_other_site(request: &Request) -> bool {
    let header = |name| request.headers().get(name).and_then(|v| v.to_str().ok());
    if header("sec-fetch-site").is_some_and(|site| site != "same-origin" && site != "none") {
        return true;
    }
    header(header::ORIGIN.as_str()).is_some_and(|origin| {
        let host = origin.split_once("://").map_or(origin, |(_, rest)| rest);
        let name = host.rsplit_once(':').map_or(host, |(name, _)| name);
        !matches!(name, "localhost" | "127.0.0.1" | "[::1]")
    })
}

fn deny(status: StatusCode, code: &str, message: &str) -> Response {
    (
        status,
        Json(json!({"error_code": code, "message": message})),
    )
        .into_response()
}

/// Authenticate the caller: the platform token (an administrator) or a
/// user's personal access token. Without a platform token only loopback is
/// served and an anonymous caller is an administrator. Users who are not
/// administrators can only read.
async fn require_token(
    State((token, uc)): State<(Option<String>, Option<UnityCatalog>)>,
    mut request: Request,
    next: Next,
) -> Response {
    let given = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::to_owned);
    let user = given
        .as_deref()
        .and_then(|g| uc.as_ref()?.user_for_token(g));
    let caller = match &token {
        None => {
            // Also require a loopback Host header so a web page cannot
            // reach it through DNS rebinding.
            let host = request
                .headers()
                .get(header::HOST)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default();
            let name = host.rsplit_once(':').map_or(host, |(name, port)| {
                if port.chars().all(|c| c.is_ascii_digit()) {
                    name
                } else {
                    host
                }
            });
            if !matches!(name, "localhost" | "127.0.0.1" | "[::1]") {
                return deny(
                    StatusCode::FORBIDDEN,
                    "PERMISSION_DENIED",
                    "set a token to serve requests for other host names",
                );
            }
            if changes_state(&request) && from_other_site(&request) {
                return deny(
                    StatusCode::FORBIDDEN,
                    "PERMISSION_DENIED",
                    "cross-site requests cannot change state",
                );
            }
            match (given.is_some(), user) {
                (_, Some((name, admin))) => Caller { name, admin },
                // A bearer that is not a user's token is refused rather than
                // treated as the anonymous loopback administrator.
                (true, None) => {
                    return deny(
                        StatusCode::UNAUTHORIZED,
                        "UNAUTHENTICATED",
                        "invalid bearer token",
                    );
                }
                (false, None) => Caller {
                    name: "admin".into(),
                    admin: true,
                },
            }
        }
        Some(token) => {
            // Constant-time comparison of the shared secret.
            let platform = given.as_deref().is_some_and(|g| {
                g.len() == token.len()
                    && g.bytes()
                        .zip(token.bytes())
                        .fold(0u8, |acc, (a, b)| acc | (a ^ b))
                        == 0
            });
            match (platform, user) {
                (true, _) => Caller {
                    name: "admin".into(),
                    admin: true,
                },
                (false, Some((name, admin))) => Caller { name, admin },
                (false, None) => {
                    return deny(
                        StatusCode::UNAUTHORIZED,
                        "UNAUTHENTICATED",
                        "missing or invalid bearer token",
                    );
                }
            }
        }
    };
    // Users who are not administrators only learn who they are (Spark
    // Connect uses this to resolve their token); their data access is
    // governed by grants in Spark Connect, everything else needs an
    // administrator.
    if !caller.admin
        && !(request.method() == axum::http::Method::GET
            && request
                .uri()
                .path()
                .ends_with("/api/2.1/unity-catalog/users/me"))
    {
        return deny(
            StatusCode::FORBIDDEN,
            "PERMISSION_DENIED",
            "only administrators can use this",
        );
    }
    request.extensions_mut().insert(caller);
    next.run(request).await
}

async fn overview(State(p): State<Platform>) -> Json<Value> {
    let cluster = p
        .cluster
        .as_ref()
        .map(|c| c.summary())
        .unwrap_or(json!(null));
    let workers = match &p.cluster {
        Some(c) => c.workers().await,
        None => json!([]),
    };
    let jobs = p.jobs.as_ref().map(|j| {
        let list = j.list();
        let runs = j.runs(None);
        let next: Vec<Value> = list
            .iter()
            .filter_map(|job| j.next_fire(job).map(|t| json!({"job_id": job.job_id, "name": job.settings.name, "next_run_time": t})))
            .collect();
        json!({
            "count": list.len(),
            "active_runs": runs.iter().filter(|r| matches!(r.state.life_cycle_state.as_str(), "QUEUED" | "RUNNING")).count(),
            "failed_runs": runs.iter().take(100).filter(|r| r.state.result_state.as_deref() == Some("FAILED")).count(),
            "upcoming": next,
        })
    });
    let uc = p.uc.as_ref().map(|uc| {
        let catalogs = uc.list_catalogs();
        json!({"catalogs": catalogs.len()})
    });
    Json(json!({
        "cluster": cluster,
        "workers": workers,
        "jobs": jobs,
        "unity_catalog": uc,
        "pipelines": p.pipelines.as_ref().map(|x| x.list().len()),
        "ingestions": p.ingestions.as_ref().map(|x| x.list().len()),
    }))
}

async fn workers(State(p): State<Platform>) -> Json<Value> {
    Json(match &p.cluster {
        Some(c) => c.workers().await,
        None => json!([]),
    })
}

async fn queries(State(p): State<Platform>) -> Json<Value> {
    Json(match &p.cluster {
        Some(c) => c.queries().await,
        None => json!([]),
    })
}

async fn query(
    State(p): State<Platform>,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Result<Json<Value>, (axum::http::StatusCode, String)> {
    let found = match &p.cluster {
        Some(c) => c.query(&id).await,
        None => None,
    };
    found.map(Json).ok_or((
        axum::http::StatusCode::NOT_FOUND,
        format!("query {id} not found"),
    ))
}

async fn worker_logs(
    State(p): State<Platform>,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Result<String, (axum::http::StatusCode, String)> {
    let found = match &p.cluster {
        Some(c) => c.worker_logs(&id).await,
        None => None,
    };
    match found {
        Some(Ok(logs)) => Ok(logs),
        Some(Err(error)) => Err((axum::http::StatusCode::BAD_GATEWAY, error)),
        None => Err((
            axum::http::StatusCode::NOT_FOUND,
            format!("worker {id} not found"),
        )),
    }
}

async fn cancel_query(
    State(p): State<Platform>,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Result<Json<Value>, (axum::http::StatusCode, String)> {
    let Some(c) = &p.cluster else {
        return Err((axum::http::StatusCode::NOT_FOUND, "no cluster".into()));
    };
    c.cancel_query(&id)
        .await
        .map(|()| Json(json!({"cancelled": true})))
        .map_err(|e| (axum::http::StatusCode::CONFLICT, e))
}

/// Serve `platform` on `addr` until `shutdown`.
pub async fn serve(
    platform: Platform,
    addr: std::net::SocketAddr,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    // Jobs run SQL and Python: never serve them unauthenticated off-host.
    if platform.token.is_none() && !addr.ip().is_loopback() {
        return Err(std::io::Error::other(format!(
            "refusing to serve the web UI/API on {addr} without a token: set --token or SPARK_RUST_TOKEN"
        )));
    }
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, router(platform))
        .with_graceful_shutdown(shutdown)
        .await
}

#[cfg(test)]
mod csrf_tests {
    use super::*;

    fn post(headers: &[(&str, &str)]) -> Request {
        let mut builder = axum::http::Request::builder()
            .method("POST")
            .uri("/api/ui/queries/q/cancel");
        for (k, v) in headers {
            builder = builder.header(*k, *v);
        }
        builder.body(axum::body::Body::empty()).unwrap()
    }

    #[test]
    fn cross_site_posts_are_detected() {
        assert!(changes_state(&post(&[])));
        // curl / SDKs and the UI itself.
        assert!(!from_other_site(&post(&[])));
        assert!(!from_other_site(&post(&[
            ("sec-fetch-site", "same-origin"),
            ("origin", "http://127.0.0.1:8080")
        ])));
        // Another site, or another local port (same-site), in a browser.
        assert!(from_other_site(&post(&[("sec-fetch-site", "cross-site")])));
        assert!(from_other_site(&post(&[
            ("sec-fetch-site", "same-site"),
            ("origin", "http://localhost:3000")
        ])));
        assert!(from_other_site(&post(&[(
            "origin",
            "https://evil.example"
        )])));
    }
}
