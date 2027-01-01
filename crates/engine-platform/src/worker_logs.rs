//! Recent log lines of a worker, for the master's web UI.
//!
//! The worker keeps its last log lines in memory (besides writing them to
//! stderr as usual) and serves them on `GET /logs`; the master fetches
//! them for `GET /api/ui/workers/{id}/logs`. With cluster TLS the endpoint
//! requires mutual TLS: only peers holding a certificate signed by the
//! cluster CA (the master) can read it, and no token is sent. Without
//! cluster TLS it is only served on loopback (requiring the token, if set).

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::Mutex;

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::routing::get;

/// Lines kept in memory.
const MAX_LINES: usize = 2000;

static LINES: Mutex<VecDeque<String>> = Mutex::new(VecDeque::new());

/// Logs go to stderr (RUST_LOG, `default_filter` otherwise) and the
/// most recent ones also to memory.
pub fn install_logger(default_filter: &str) {
    struct Tee(env_logger::Logger);
    impl log::Log for Tee {
        fn enabled(&self, metadata: &log::Metadata) -> bool {
            self.0.enabled(metadata)
        }
        fn log(&self, record: &log::Record) {
            if !self.0.matches(record) {
                return;
            }
            self.0.log(record);
            let line = format!(
                "{} {} {}: {}",
                chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ"),
                record.level(),
                record.target(),
                record.args()
            );
            let mut lines = LINES.lock().unwrap_or_else(|e| e.into_inner());
            if lines.len() == MAX_LINES {
                lines.pop_front();
            }
            lines.push_back(line);
        }
        fn flush(&self) {
            self.0.flush()
        }
    }
    let logger =
        env_logger::Builder::from_env(env_logger::Env::default().default_filter_or(default_filter))
            .build();
    let level = logger.filter();
    if log::set_boxed_logger(Box::new(Tee(logger))).is_ok() {
        log::set_max_level(level);
    }
}

/// The lines kept so far, oldest first.
pub fn recent() -> String {
    let lines = LINES.lock().unwrap_or_else(|e| e.into_inner());
    lines
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join("\n")
}

/// Cluster TLS files (SPARK_RUST_CLUSTER_TLS_CERT/KEY/CA, and _DOMAIN, the
/// name in the certificates); `None` when cluster TLS is off.
pub struct ClusterTls {
    cert: Vec<u8>,
    key: Vec<u8>,
    ca: Vec<u8>,
    domain: String,
}

impl ClusterTls {
    pub fn from_env() -> Result<Option<Self>, String> {
        let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
        let (Some(cert), Some(key), Some(ca)) = (
            var("SPARK_RUST_CLUSTER_TLS_CERT"),
            var("SPARK_RUST_CLUSTER_TLS_KEY"),
            var("SPARK_RUST_CLUSTER_TLS_CA"),
        ) else {
            return Ok(None);
        };
        let read =
            |path: String| std::fs::read(&path).map_err(|e| format!("cannot read {path}: {e}"));
        Ok(Some(Self {
            cert: read(cert)?,
            key: read(key)?,
            ca: read(ca)?,
            domain: var("SPARK_RUST_CLUSTER_TLS_DOMAIN")
                .unwrap_or_else(|| "spark-rust-cluster".into()),
        }))
    }

    fn server_config(&self) -> Result<rustls::ServerConfig, String> {
        use rustls::pki_types::pem::PemObject;
        use rustls::pki_types::{CertificateDer, PrivateKeyDer};
        let certs = CertificateDer::pem_slice_iter(&self.cert)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("cluster TLS certificate: {e}"))?;
        let key = PrivateKeyDer::from_pem_slice(&self.key)
            .map_err(|e| format!("cluster TLS key: {e}"))?;
        #[allow(deprecated)]
        let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());
        let mut roots = rustls::RootCertStore::empty();
        for ca in CertificateDer::pem_slice_iter(&self.ca) {
            roots
                .add(ca.map_err(|e| format!("cluster TLS CA: {e}"))?)
                .map_err(|e| format!("cluster TLS CA: {e}"))?;
        }
        // Clients must present a certificate signed by the cluster CA.
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            roots.into(),
            provider.clone(),
        )
        .build()
        .map_err(|e| format!("cluster TLS client verifier: {e}"))?;
        rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| e.to_string())?
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .map_err(|e| format!("cluster TLS: {e}"))
    }
}

fn is_loopback(host: &str) -> bool {
    host == "localhost"
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// A bare IP address or DNS name, nothing that could change the URL.
fn valid_host(host: &str) -> bool {
    host.parse::<std::net::IpAddr>().is_ok()
        || (!host.is_empty()
            && host.len() <= 253
            && host
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '-'))
}

/// Serve `GET /logs` on `addr` until the process exits: over TLS with the
/// cluster certificate when cluster TLS is on, otherwise only on loopback.
pub async fn serve(
    addr: SocketAddr,
    token: Option<String>,
    tls: Option<ClusterTls>,
) -> std::io::Result<()> {
    if tls.is_none() && !addr.ip().is_loopback() {
        return Err(std::io::Error::other(
            "worker logs beyond loopback need cluster TLS (SPARK_RUST_CLUSTER_TLS_*)",
        ));
    }
    async fn logs(State(token): State<Option<String>>, headers: HeaderMap) -> (StatusCode, String) {
        if let Some(token) = token {
            let given = headers
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("Bearer "))
                .unwrap_or_default();
            let ok = given.len() == token.len()
                && given
                    .bytes()
                    .zip(token.bytes())
                    .fold(0u8, |acc, (a, b)| acc | (a ^ b))
                    == 0;
            if !ok {
                return (
                    StatusCode::UNAUTHORIZED,
                    "missing or invalid bearer token".into(),
                );
            }
        }
        (StatusCode::OK, recent())
    }
    // Under TLS the client certificate is the credential (the master does
    // not send the token there).
    let token = if tls.is_some() { None } else { token };
    let app = Router::new().route("/logs", get(logs)).with_state(token);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let Some(tls) = tls else {
        return axum::serve(listener, app).await;
    };
    let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(
        tls.server_config().map_err(std::io::Error::other)?,
    ));
    loop {
        let (stream, _) = listener.accept().await?;
        let (acceptor, app) = (acceptor.clone(), app.clone());
        tokio::spawn(async move {
            let Ok(stream) = acceptor.accept(stream).await else {
                return;
            };
            let service = hyper_util::service::TowerToHyperService::new(app);
            let _ =
                hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new())
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                    .await;
        });
    }
}

/// A worker's recent logs from its log endpoint. With cluster TLS both
/// sides prove cluster membership with their certificates (mutual TLS) and
/// no token is sent; without it only loopback workers are asked.
pub async fn fetch(
    host: &str,
    port: u16,
    token: Option<&str>,
    tls: Option<&ClusterTls>,
) -> Result<String, String> {
    if !valid_host(host) {
        return Err(format!("worker host {host:?} is not a valid host name"));
    }
    let builder = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none());
    let (client, url) = match tls {
        Some(tls) => {
            let ip = tokio::net::lookup_host((host, port))
                .await
                .ok()
                .and_then(|mut addrs| addrs.next())
                .ok_or_else(|| format!("cannot resolve worker {host}"))?;
            let ca = reqwest::Certificate::from_pem(&tls.ca)
                .map_err(|e| format!("cluster TLS CA: {e}"))?;
            let identity = reqwest::Identity::from_pem(
                &[tls.cert.as_slice(), b"\n", tls.key.as_slice()].concat(),
            )
            .map_err(|e| format!("cluster TLS identity: {e}"))?;
            let client = builder
                .tls_certs_only([ca])
                .identity(identity)
                .resolve(&tls.domain, ip)
                .build()
                .map_err(|e| e.to_string())?;
            (client, format!("https://{}:{port}/logs", tls.domain))
        }
        None if is_loopback(host) => (
            builder.build().map_err(|e| e.to_string())?,
            format!("http://{host}:{port}/logs"),
        ),
        None => {
            return Err(
                "worker logs from other hosts need cluster TLS (SPARK_RUST_CLUSTER_TLS_*)".into(),
            );
        }
    };
    let mut request = client.get(url);
    // Over TLS the client certificate authenticates; the token never leaves
    // this host.
    if let (None, Some(token)) = (tls, token) {
        request = request.bearer_auth(token);
    }
    let response = request
        .send()
        .await
        .map_err(|_| format!("worker {host}:{port} did not answer"))?;
    let status = response.status();
    if !status.is_success() {
        return Err(format!("worker {host}:{port} answered {status}"));
    }
    response
        .text()
        .await
        .map_err(|_| format!("worker {host}:{port} sent an unreadable answer"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hosts_cannot_change_the_url() {
        assert!(
            valid_host("10.0.0.5") && valid_host("::1") && valid_host("worker-1.cluster.local")
        );
        for bad in ["", "a/b", "a@b", "a?b", "a#b", "a b", "a:80"] {
            assert!(!valid_host(bad), "{bad}");
        }
        assert!(is_loopback("127.0.0.1") && is_loopback("localhost") && !is_loopback("10.0.0.5"));
    }
}
