//! Servidor gRPC Spark Connect com sessões SQL nativas em Rust.

use crate::{ConnectError, ConnectSession, proto};
use datafusion::arrow::datatypes::{DataType as ArrowDataType, Schema};
use prost::Message;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, RwLock};
use tokio_stream::Iter;
use tonic::{Request, Response, Status};
use uuid::Uuid;

#[derive(Clone)]
pub struct SparkConnectServer {
    sessions: Arc<RwLock<HashMap<(SessionOwner, String), Arc<SessionState>>>>,
    running: Arc<std::sync::Mutex<RunningOperations>>,
    /// Reattachable executions' responses.
    reattach: crate::reattach::Operations,
}

pub(crate) type SessionKey = (SessionOwner, String);

/// ExecutePlan calls in flight, by session and operation id, so Interrupt
/// can cancel them (dropping the execution also cancels cluster jobs).
#[derive(Default)]
struct RunningOperations {
    by_session: HashMap<SessionKey, HashMap<String, RunningOperation>>,
}

struct RunningOperation {
    tags: Vec<String>,
    cancel: Arc<tokio::sync::Notify>,
}

impl RunningOperations {
    /// Cancels the session's operations `matches` selects; returns their ids.
    fn interrupt(
        &mut self,
        key: &SessionKey,
        matches: impl Fn(&str, &RunningOperation) -> bool,
    ) -> Vec<String> {
        let Some(operations) = self.by_session.get(key) else {
            return Vec::new();
        };
        let mut ids = Vec::new();
        for (id, operation) in operations {
            if matches(id, operation) {
                operation.cancel.notify_one();
                ids.push(id.clone());
            }
        }
        ids
    }
}

/// Removes an operation from the registry when its ExecutePlan ends.
struct RunningGuard {
    running: Arc<std::sync::Mutex<RunningOperations>>,
    key: SessionKey,
    operation_id: String,
}

impl Drop for RunningGuard {
    fn drop(&mut self) {
        if let Ok(mut running) = self.running.lock() {
            if let Some(operations) = running.by_session.get_mut(&self.key) {
                operations.remove(&self.operation_id);
                if operations.is_empty() {
                    running.by_session.remove(&self.key);
                }
            }
        }
    }
}

/// Where uploaded artifacts live: `$SPARK_RUST_ARTIFACT_DIR`, else
/// `spark-rust-artifacts-<uid>` under the temp dir. `jars/` is the JVM
/// bridge's. JARs are shared by every session of this server (one JVM
/// bridge): run one Connect server per tenant when that matters.
pub fn artifact_dir() -> std::path::PathBuf {
    std::env::var_os("SPARK_RUST_ARTIFACT_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::env::temp_dir().join(format!("spark-rust-artifacts-{}", current_uid()))
        })
}

#[cfg(unix)]
fn current_uid() -> u32 {
    use std::os::unix::fs::MetadataExt;
    // `/proc/self` is owned by the process's uid (Linux); else the home dir.
    std::fs::metadata("/proc/self")
        .or_else(|_| std::fs::metadata(std::env::var_os("HOME").unwrap_or_default()))
        .map(|m| m.uid())
        .unwrap_or(0)
}

#[cfg(not(unix))]
fn current_uid() -> u32 {
    0
}

/// The artifact root, created private (0700). Refuses a root owned by
/// another user or writable by others: anything in `jars/` runs in the JVM.
pub(crate) fn private_artifact_root() -> Result<std::path::PathBuf, Status> {
    let root = artifact_dir();
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
        if !root.exists() {
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&root)
                .map_err(|e| Status::internal(e.to_string()))?;
        }
        let meta = std::fs::symlink_metadata(&root).map_err(|e| Status::internal(e.to_string()))?;
        if meta.file_type().is_symlink()
            || meta.uid() != current_uid()
            || meta.permissions().mode() & 0o022 != 0
        {
            return Err(Status::failed_precondition(format!(
                "artifact directory {} must be a directory owned by this user and not writable by others",
                root.display()
            )));
        }
    }
    #[cfg(not(unix))]
    std::fs::create_dir_all(&root).map_err(|e| Status::internal(e.to_string()))?;
    Ok(root)
}

/// Path for artifact `name` (`jars/x.jar`, `pyfiles/y.py`, ...); names with
/// absolute paths or `..` are refused so uploads stay inside the directory.
pub(crate) fn artifact_path(name: &str) -> Result<std::path::PathBuf, Status> {
    use std::path::Component;
    let relative = std::path::Path::new(name);
    if name.is_empty()
        || !relative
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
    {
        return Err(Status::invalid_argument(format!(
            "invalid artifact name '{name}'"
        )));
    }
    let path = private_artifact_root()?.join(relative);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| Status::internal(e.to_string()))?;
    }
    if std::fs::symlink_metadata(&path).is_ok_and(|m| m.file_type().is_symlink()) {
        return Err(Status::invalid_argument(format!(
            "artifact '{name}' is a symbolic link"
        )));
    }
    Ok(path)
}

/// Where a client's artifact `name` is stored: class files (`classes/...`)
/// under `sessions/<session>/classes/`, the rest as named. `sessions` is
/// the server's namespace: a client name may never start there.
fn stored_artifact_name(name: &str, session: &str) -> Result<String, Status> {
    let first = std::path::Path::new(name).components().next();
    if matches!(first, Some(std::path::Component::Normal(part)) if part == "sessions") {
        return Err(Status::invalid_argument(format!("invalid artifact name '{name}'")));
    }
    Ok(match name.strip_prefix("classes/") {
        Some(rest) => format!("sessions/{session}/classes/{rest}"),
        None => name.to_owned(),
    })
}

/// Cache payloads never use the shared JAR/file directory: they belong to one session.
enum ArtifactSink {
    File(std::fs::File),
    Cache(Vec<u8>),
}

struct ArtifactUpload {
    name: String,
    sink: ArtifactSink,
    crc_ok: bool,
}

impl ArtifactUpload {
    /// `session` is the server-side id of the uploading session: class files
    /// (`classes/...`, a Scala REPL's) are kept per session, so one
    /// session's classes never load in another's functions.
    fn new(name: String, session: &str) -> Result<Self, Status> {
        let sink = if let Some(hash) = name.strip_prefix("cache/") {
            crate::local_relation_cache::validate_hash(hash)
                .map_err(|error| Status::invalid_argument(error.to_string()))?;
            ArtifactSink::Cache(Vec::new())
        } else {
            ArtifactSink::File(
                std::fs::File::create(artifact_path(&stored_artifact_name(&name, session)?)?)
                    .map_err(|error| Status::internal(error.to_string()))?,
            )
        };
        Ok(Self {
            name,
            sink,
            crc_ok: true,
        })
    }

    fn write(&mut self, chunk: &proto::add_artifacts_request::ArtifactChunk) -> Result<(), Status> {
        use std::io::Write;
        self.crc_ok &= i64::from(crc32fast::hash(&chunk.data)) == chunk.crc;
        match &mut self.sink {
            ArtifactSink::File(file) => file
                .write_all(&chunk.data)
                .map_err(|error| Status::internal(error.to_string()))?,
            ArtifactSink::Cache(bytes) => bytes.extend_from_slice(&chunk.data),
        }
        Ok(())
    }

    fn finish(
        self,
        session: &ConnectSession,
    ) -> Result<proto::add_artifacts_response::ArtifactSummary, Status> {
        if let ArtifactSink::Cache(bytes) = self.sink {
            if self.crc_ok {
                session
                    .local_relation_artifacts
                    .insert(
                        self.name
                            .strip_prefix("cache/")
                            .expect("cache upload prefix"),
                        bytes,
                    )
                    .map_err(|error| Status::invalid_argument(error.to_string()))?;
            }
        }
        Ok(proto::add_artifacts_response::ArtifactSummary {
            name: self.name,
            is_crc_successful: self.crc_ok,
        })
    }
}

/// The Unity Catalog user a call authenticated as with a personal access
/// token; `None` for the shared token or when no token is configured.
#[derive(Clone, Default)]
struct Caller {
    user: Option<String>,
    /// An ordinary user (not an administrator): restricted session.
    restricted: bool,
}

/// Personal access tokens recently checked against Unity Catalog, by
/// SHA-256: (user, when checked). A rotated or deleted token keeps working
/// here for at most [`TOKEN_CACHE_TTL`].
static TOKEN_CACHE: std::sync::LazyLock<
    std::sync::Mutex<HashMap<[u8; 32], (Option<(String, bool)>, std::time::Instant)>>,
> = std::sync::LazyLock::new(Default::default);
const TOKEN_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(30);

/// (user, administrator) of a personal access token.
fn user_for_token(given: &str) -> Option<(String, bool)> {
    use sha2::Digest;
    let hash: [u8; 32] = sha2::Sha256::digest(given.as_bytes()).into();
    let now = std::time::Instant::now();
    if let Some((user, at)) = TOKEN_CACHE.lock().ok()?.get(&hash) {
        if now.duration_since(*at) < TOKEN_CACHE_TTL {
            return user.clone();
        }
    }
    let backend = engine_platform::uc_catalog::UcBackend::from_env()?;
    let user = tokio::task::block_in_place(|| backend.user_for_token(given));
    let mut cache = TOKEN_CACHE.lock().ok()?;
    if cache.len() > 10_000 {
        cache.clear();
    }
    cache.insert(hash, (user.clone(), now));
    user
}

/// Accept the call when no token is configured, the shared token matches,
/// or the bearer is a Unity Catalog user's personal access token (that
/// user's grants then apply to the session).
fn check_token(token: Option<&str>, mut request: Request<()>) -> Result<Request<()>, Status> {
    let Some(token) = token else {
        request.extensions_mut().insert(Caller::default());
        return Ok(request);
    };
    let given = request
        .metadata()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or_default()
        .to_owned();
    // Constant-time comparison of the shared secret.
    let same = given.len() == token.len()
        && given
            .bytes()
            .zip(token.bytes())
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0;
    let caller = if same {
        Caller::default()
    } else if let Some((user, admin)) = (!given.is_empty())
        .then(|| user_for_token(&given))
        .flatten()
    {
        // Ordinary users get restricted sessions: their code would run in
        // this process, next to its credentials.
        Caller {
            user: Some(user),
            restricted: !admin,
        }
    } else {
        return Err(Status::unauthenticated("missing or invalid bearer token"));
    };
    request.extensions_mut().insert(caller);
    Ok(request)
}

/// Whose a session is: a Unity Catalog user authenticated by token, or the
/// user_id a client claims (shared token or no token). Separate variants,
/// so no claimed user_id can name an authenticated user's sessions.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum SessionOwner {
    /// User name and whether the session is restricted.
    User(String, bool),
    Claimed(String),
}

fn session_owner(caller: &Caller, user_context: Option<&proto::UserContext>) -> SessionOwner {
    match &caller.user {
        Some(user) => SessionOwner::User(user.clone(), caller.restricted),
        None => SessionOwner::Claimed(
            user_context
                .map(|c| c.user_id.clone())
                .unwrap_or_else(|| "anonymous".into()),
        ),
    }
}

struct SessionState {
    connect: ConnectSession,
    server_side_session_id: String,
    configs: RwLock<HashMap<String, String>>,
}

impl SparkConnectServer {
    pub fn new() -> Self {
        Self {
            sessions: Arc::new(RwLock::new(HashMap::new())),
            running: Arc::default(),
            reattach: Default::default(),
        }
    }

    /// Serve on `address`. With `SPARK_RUST_TOKEN` set, every call needs
    /// `Authorization: Bearer <token>` (PySpark: `sc://host:15002/;token=...`,
    /// which also turns TLS on in the client); with `SPARK_RUST_TLS_CERT` and
    /// `SPARK_RUST_TLS_KEY` (PEM files) the server speaks TLS.
    pub async fn serve(
        self,
        address: SocketAddr,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if std::env::var_os("SPARK_RUST_CONNECT_URL").is_none() {
            std::env::set_var("SPARK_RUST_CONNECT_URL", format!("sc://{address}"));
        }
        engine_sql::set_reflect_hook(Box::new(crate::jvm_plugin::reflect_call));
        let token = std::env::var("SPARK_RUST_TOKEN")
            .ok()
            .filter(|t| !t.is_empty());
        // Both rustls providers are compiled in; pick one for the process
        // (an error means one is already installed, which is fine).
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        // TCP_NODELAY like grpc-java/Netty, so small final frames are not
        // held back by Nagle.
        let mut builder = tonic::transport::Server::builder().tcp_nodelay(true);
        if let (Ok(cert), Ok(key)) = (
            std::env::var("SPARK_RUST_TLS_CERT"),
            std::env::var("SPARK_RUST_TLS_KEY"),
        ) {
            let identity =
                tonic::transport::Identity::from_pem(std::fs::read(cert)?, std::fs::read(key)?);
            builder =
                builder.tls_config(tonic::transport::ServerTlsConfig::new().identity(identity))?;
        }
        let service =
            proto::spark_connect_service_server::SparkConnectServiceServer::with_interceptor(
                self,
                move |request: Request<()>| check_token(token.as_deref(), request),
            );
        builder.add_service(service).serve(address).await?;
        Ok(())
    }

    fn session(
        &self,
        caller: &Caller,
        session_id: &str,
        user_context: Option<&proto::UserContext>,
    ) -> Result<Arc<SessionState>, Status> {
        if session_id.is_empty() {
            return Err(Status::invalid_argument("session_id is required"));
        }
        let key = (session_owner(caller, user_context), session_id.to_owned());
        // Fast path: existing session under a read lock.
        {
            let sessions = self
                .sessions
                .read()
                .map_err(|_| Status::internal("session registry lock is poisoned"))?;
            if let Some(existing) = sessions.get(&key) {
                return Ok(Arc::clone(existing));
            }
        }
        // Construct outside the lock: NativeSession creation is heavy
        // and must not block unrelated session lookups.
        let connect = ConnectSession::for_principal(caller.user.clone(), caller.restricted);
        // Cluster jobs carry an opaque id of this session so the master UI
        // can group them. Never the client's session_id: it identifies the
        // session to this server, so showing it would let others reuse it.
        // (Fails harmlessly when the session runs locally.)
        let server_side_session_id = Uuid::new_v4().to_string();
        let _ = connect.sql_session().set_spark_config(
            "ballista.job.name",
            &format!("connect {server_side_session_id}"),
        );
        // `spark.sql.ansi.enabled` is read from the engine: SQL `SET` changes it
        // there, and Spark lists it only once set.
        let mut configs = HashMap::new();
        if let Some(timezone) = connect
            .sql_session()
            .get_spark_config("spark.sql.session.timeZone")
        {
            configs.insert("spark.sql.session.timeZone".into(), timezone);
        }
        // Its own random id: the server-side session id is shown in job names.
        connect.set_artifact_session(&Uuid::new_v4().to_string());
        let created = Arc::new(SessionState {
            connect,
            server_side_session_id,
            configs: RwLock::new(configs),
        });
        let mut sessions = self
            .sessions
            .write()
            .map_err(|_| Status::internal("session registry lock is poisoned"))?;
        Ok(Arc::clone(
            sessions.entry(key).or_insert_with(|| Arc::clone(&created)),
        ))
    }

    fn validate_observed_session_id(
        session: &SessionState,
        observed_session_id: Option<&str>,
    ) -> Result<(), Status> {
        if observed_session_id.is_some_and(|observed| observed != session.server_side_session_id) {
            return Err(Status::failed_precondition(
                "client observed a different server-side session id",
            ));
        }
        Ok(())
    }
}

impl Default for SparkConnectServer {
    fn default() -> Self {
        Self::new()
    }
}

fn result_complete_response(
    session_id: &str,
    server_side_session_id: &str,
    operation_id: &str,
) -> proto::ExecutePlanResponse {
    proto::ExecutePlanResponse {
        session_id: session_id.to_owned(),
        server_side_session_id: server_side_session_id.to_owned(),
        operation_id: operation_id.to_owned(),
        response_id: Uuid::new_v4().to_string(),
        metrics: None,
        observed_metrics: Vec::new(),
        schema: None,
        response_type: Some(proto::execute_plan_response::ResponseType::ResultComplete(
            proto::execute_plan_response::ResultComplete {},
        )),
    }
}

/// Largest plan accepted after decompression.
const MAX_DECOMPRESSED_PLAN_BYTES: u64 = 256 * 1024 * 1024;

/// Replaces a client-compressed (ZSTD) relation or command by the decoded one.
fn decompress_plan(plan: &mut proto::Plan) -> Result<(), Status> {
    use proto::plan::compressed_operation::OpType;
    use std::io::Read;
    let Some(proto::plan::OpType::CompressedOperation(compressed)) = plan.op_type.as_ref() else {
        return Ok(());
    };
    if compressed.compression_codec != proto::CompressionCodec::Zstd as i32 {
        return Err(spark_status(
            tonic::Code::InvalidArgument,
            "[CONNECT_INVALID_PLAN.CANNOT_PARSE] Unsupported plan compression codec. SQLSTATE: 56K00"
                .to_owned(),
        ));
    }
    let invalid = |detail: String| {
        spark_status(
            tonic::Code::InvalidArgument,
            format!(
                "[CONNECT_INVALID_PLAN.CANNOT_PARSE] Cannot decompress or parse the input plan ({detail}). SQLSTATE: 56K00"
            ),
        )
    };
    let mut data = Vec::new();
    zstd::stream::read::Decoder::new(compressed.data.as_slice())
        .map_err(|error| invalid(error.to_string()))?
        .take(MAX_DECOMPRESSED_PLAN_BYTES + 1)
        .read_to_end(&mut data)
        .map_err(|error| invalid(error.to_string()))?;
    if data.len() as u64 > MAX_DECOMPRESSED_PLAN_BYTES {
        return Err(invalid("plan too large".to_owned()));
    }
    plan.op_type = Some(match OpType::try_from(compressed.op_type) {
        Ok(OpType::Relation) => proto::plan::OpType::Root(
            proto::Relation::decode(data.as_slice()).map_err(|error| invalid(error.to_string()))?,
        ),
        Ok(OpType::Command) => proto::plan::OpType::Command(
            proto::Command::decode(data.as_slice()).map_err(|error| invalid(error.to_string()))?,
        ),
        _ => return Err(invalid("unknown operation type".to_owned())),
    });
    Ok(())
}

/// Replaces any client-compressed (ZSTD) plan carried inside an `AnalyzePlanRequest`.
fn decompress_analyze_request(
    analyze: &mut Option<proto::analyze_plan_request::Analyze>,
) -> Result<(), Status> {
    use proto::analyze_plan_request::Analyze;
    match analyze.as_mut() {
        Some(Analyze::Schema(query)) => {
            if let Some(plan) = query.plan.as_mut() {
                decompress_plan(plan)?;
            }
        }
        Some(Analyze::Explain(query)) => {
            if let Some(plan) = query.plan.as_mut() {
                decompress_plan(plan)?;
            }
        }
        Some(Analyze::TreeString(query)) => {
            if let Some(plan) = query.plan.as_mut() {
                decompress_plan(plan)?;
            }
        }
        Some(Analyze::InputFiles(query)) => {
            if let Some(plan) = query.plan.as_mut() {
                decompress_plan(plan)?;
            }
        }
        Some(Analyze::IsLocal(query)) => {
            if let Some(plan) = query.plan.as_mut() {
                decompress_plan(plan)?;
            }
        }
        Some(Analyze::IsStreaming(query)) => {
            if let Some(plan) = query.plan.as_mut() {
                decompress_plan(plan)?;
            }
        }
        Some(Analyze::SameSemantics(query)) => {
            if let Some(plan) = query.target_plan.as_mut() {
                decompress_plan(plan)?;
            }
            if let Some(plan) = query.other_plan.as_mut() {
                decompress_plan(plan)?;
            }
        }
        Some(Analyze::SemanticHash(query)) => {
            if let Some(plan) = query.plan.as_mut() {
                decompress_plan(plan)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn connect_status(error: ConnectError) -> Status {
    match error {
        ConnectError::UnsupportedPlan(message) => spark_status(tonic::Code::Unimplemented, message),
        ConnectError::Sql(error) => spark_status(
            tonic::Code::InvalidArgument,
            engine_sql::user_error_message(&error),
        ),
        ConnectError::Arrow(error) => spark_status(tonic::Code::Internal, error.to_string()),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RpcErrorInfo {
    #[prost(string, tag = "1")]
    reason: String,
    #[prost(string, tag = "2")]
    domain: String,
    #[prost(map = "string, string", tag = "3")]
    metadata: HashMap<String, String>,
}

/// Leading `[ERROR_CLASS]` and trailing `SQLSTATE: xxxxx` of a Spark-style message.
fn spark_error_parts(message: &str) -> (Option<&str>, Option<&str>) {
    // Parse errors start with a line break, as Spark's `ParseException`.
    let class = message
        .trim_start()
        .strip_prefix('[')
        .and_then(|rest| rest.split_once(']'))
        .map(|(class, _)| class)
        .filter(|class| {
            !class.is_empty()
                && class
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_' || c == '.')
        });
    let state = message
        .rfind("SQLSTATE: ")
        .map(|at| &message[at + 10..])
        .and_then(|rest| rest.get(..5))
        .filter(|state| state.chars().all(|c| c.is_ascii_alphanumeric()));
    (class, state)
}

fn known_sql_state(class: &str) -> Option<&'static str> {
    Some(match class {
        "TABLE_OR_VIEW_NOT_FOUND" => "42P01",
        "TABLE_OR_VIEW_ALREADY_EXISTS" | "TEMP_TABLE_OR_VIEW_ALREADY_EXISTS" => "42P07",
        "SCHEMA_NOT_FOUND" => "42704",
        "UNRESOLVED_ROUTINE" => "42883",
        "UNRESOLVED_COLUMN" => "42703",
        "PARSE_SYNTAX_ERROR" => "42601",
        "DIVIDE_BY_ZERO" => "22012",
        "ARITHMETIC_OVERFLOW"
        | "CAST_OVERFLOW"
        | "INVALID_ARRAY_INDEX"
        | "INVALID_ARRAY_INDEX_IN_ELEMENT_AT"
        | "INVALID_INDEX_OF_ZERO" => "22003",
        "CAST_INVALID_INPUT" => "22018",
        "USER_RAISED_EXCEPTION" => "P0001",
        "INTERNAL_ERROR" => "XX000",
        _ => return None,
    })
}

/// JVM class hierarchy Spark would report, which PySpark maps to its exception types.
fn spark_exception_classes(class: Option<&str>, state: Option<&str>) -> &'static [&'static str] {
    const RUNTIME: [&str; 3] = [
        "java.lang.RuntimeException",
        "java.lang.Exception",
        "java.lang.Throwable",
    ];
    let class = class.unwrap_or("");
    let state = state.unwrap_or("");
    let base = class.split('.').next().unwrap_or("");
    if base == "STREAM_FAILED" {
        &[
            "org.apache.spark.sql.streaming.StreamingQueryException",
            "org.apache.spark.SparkThrowable",
            "java.lang.Exception",
            "java.lang.Throwable",
        ]
    } else if base == "OPERATION_CANCELED" {
        &[
            "org.apache.spark.SparkSQLException",
            "java.sql.SQLException",
            "java.lang.Exception",
            "java.lang.Throwable",
        ]
    } else if class == "INVALID_FORMAT.MISMATCH_INPUT"
        || class == "INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_WEEK_BASED_PATTERN"
    {
        // to_number's runtime refusal of a value (the format's own errors
        // are analysis errors) and week-based datetime pattern errors.
        &[
            "org.apache.spark.SparkIllegalArgumentException",
            "java.lang.IllegalArgumentException",
            RUNTIME[0],
            RUNTIME[1],
            RUNTIME[2],
        ]
    } else if base.starts_with("PARSE_")
        || base == "INVALID_SQL_SYNTAX"
        || state == "42601" && base != "INVALID_FORMAT"
    {
        &[
            "org.apache.spark.sql.catalyst.parser.ParseException",
            "org.apache.spark.sql.AnalysisException",
            "java.lang.Exception",
            "java.lang.Throwable",
        ]
    } else if state.starts_with("42")
        || base == "FAILED_FUNCTION_CALL"
        || base == "ALL_PARTITION_COLUMNS_NOT_ALLOWED"
        || base == "_LEGACY_ERROR_TEMP_1298"
        || base == "_LEGACY_ERROR_TEMP_1299"
        || base == "_LEGACY_ERROR_TEMP_3102"
    {
        &[
            "org.apache.spark.sql.AnalysisException",
            "java.lang.Exception",
            "java.lang.Throwable",
        ]
    } else if base == "INVALID_INDEX_OF_ZERO" {
        &[
            "org.apache.spark.SparkRuntimeException",
            RUNTIME[0],
            RUNTIME[1],
            RUNTIME[2],
        ]
    } else if base.starts_with("INVALID_ARRAY_INDEX") {
        &[
            "org.apache.spark.SparkArrayIndexOutOfBoundsException",
            "java.lang.ArrayIndexOutOfBoundsException",
            "java.lang.IndexOutOfBoundsException",
            RUNTIME[0],
            RUNTIME[1],
            RUNTIME[2],
        ]
    } else if base == "CAST_INVALID_INPUT" || state == "22018" {
        &[
            "org.apache.spark.SparkNumberFormatException",
            "java.lang.NumberFormatException",
            "java.lang.IllegalArgumentException",
            RUNTIME[0],
            RUNTIME[1],
            RUNTIME[2],
        ]
    } else if base.contains("OVERFLOW")
        || base == "DIVIDE_BY_ZERO"
        || state == "22012"
        || state == "22003"
    {
        &[
            "org.apache.spark.SparkArithmeticException",
            "java.lang.ArithmeticException",
            RUNTIME[0],
            RUNTIME[1],
            RUNTIME[2],
        ]
    } else if base.contains("DATETIME")
        || base.contains("TIMESTAMP")
        || state == "22007"
        || state == "22008"
    {
        &[
            "org.apache.spark.SparkDateTimeException",
            "java.time.DateTimeException",
            RUNTIME[0],
            RUNTIME[1],
            RUNTIME[2],
        ]
    } else if state == "22023" {
        &[
            "org.apache.spark.SparkIllegalArgumentException",
            "java.lang.IllegalArgumentException",
            RUNTIME[0],
            RUNTIME[1],
            RUNTIME[2],
        ]
    } else if state.starts_with("XX") || class.is_empty() || base == "FAILED_READ_FILE" {
        &[
            "org.apache.spark.SparkException",
            "java.lang.Exception",
            "java.lang.Throwable",
        ]
    } else {
        &[
            "org.apache.spark.SparkRuntimeException",
            RUNTIME[0],
            RUNTIME[1],
            RUNTIME[2],
        ]
    }
}

/// Spark's exception for classes whose JVM type depends on the case.
fn exception_override(class: &str, message: &str) -> Option<&'static [&'static str]> {
    const RUNTIME: &[&str] = &[
        "org.apache.spark.SparkRuntimeException",
        "java.lang.RuntimeException",
        "java.lang.Exception",
        "java.lang.Throwable",
    ];
    const ANALYSIS: &[&str] = &[
        "org.apache.spark.sql.AnalysisException",
        "java.lang.Exception",
        "java.lang.Throwable",
    ];
    const DATETIME: &[&str] = &[
        "org.apache.spark.SparkDateTimeException",
        "java.time.DateTimeException",
        "java.lang.RuntimeException",
        "java.lang.Exception",
        "java.lang.Throwable",
    ];
    match class {
        // Malformed dates/timestamps raise SparkDateTimeException, booleans
        // SparkRuntimeException, numbers SparkNumberFormatException.
        "CAST_INVALID_INPUT" => match between_text(message, "cannot be cast to \"", "\"")? {
            "DATE" | "TIMESTAMP" | "TIMESTAMP_NTZ" => Some(DATETIME),
            "BOOLEAN" => Some(RUNTIME),
            _ => None,
        },
        // The parser checks an inline table's widths.
        "INVALID_INLINE_TABLE.NUM_COLUMNS_MISMATCH" => Some(&[
            "org.apache.spark.sql.catalyst.parser.ParseException",
            "org.apache.spark.sql.AnalysisException",
            "java.lang.Exception",
            "java.lang.Throwable",
        ]),
        "UNSUPPORTED_FEATURE.TEMPORARY_VIEW_WITH_SCHEMA_BINDING_MODE"
        | "UNSUPPORTED_FEATURE.TRANSFORM_NON_HIVE"
        | "INVALID_SQL_SYNTAX.UNSUPPORTED_ROW_FORMAT_LINES_TERMINATED_BY" => Some(&[
            "org.apache.spark.sql.catalyst.parser.ParseException",
            "org.apache.spark.sql.AnalysisException",
            "java.lang.Exception",
            "java.lang.Throwable",
        ]),
        "UNSUPPORTED_FEATURE.TABLE_OPERATION"
        | "UNSUPPORTED_FEATURE.TIME_TRAVEL"
        | "UNSUPPORTED_FEATURE.COLLATIONS_IN_MAP_KEYS"
        | "MISSING_CATALOG_ABILITY.PROCEDURES"
        | "NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT"
        | "CANNOT_LOAD_FUNCTION_CLASS"
        | "UNSUPPORTED_TIME_TYPE" => Some(ANALYSIS),
        "INVALID_PARAMETER_VALUE.START"
        | "INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX"
        | "INVALID_PARAMETER_VALUE.PATTERN"
        | "NOT_NULL_ASSERT_VIOLATION" => Some(RUNTIME),
        // Analysis errors whose SQLSTATE is not of class 42 (or is 42601).
        _ if matches!(
            class.split('.').next(),
            Some(
                "INCOMPATIBLE_DATA_FOR_TABLE"
                    | "INSERT_COLUMN_ARITY_MISMATCH"
                    | "INVALID_BUCKET_COUNT"
                    | "INVALID_PARTITION_OPERATION"
                    | "PARTITION_BY_NOT_ALLOWED_WITH_INSERT_INTO"
                    | "PARTITIONS_NOT_FOUND"
                    | "SCHEMA_NOT_EMPTY"
                    | "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE"
                    | "INDETERMINATE_COLLATION_IN_EXPRESSION"
            )
        ) =>
        {
            Some(ANALYSIS)
        }
        _ => None,
    }
}

/// gRPC status carrying a `google.rpc.ErrorInfo` like Spark Connect's, so
/// clients raise AnalysisException/ParseException/... with errorClass and SQLSTATE.
pub(crate) fn spark_status(code: tonic::Code, message: String) -> Status {
    // `[_JVM_EXCEPTION:a.B,c.D] rest`: Spark throws a.B (a subclass of c.D).
    // Wrapped errors (`Execution error: [_JVM_EXCEPTION:...`) keep the
    // exception they carry.
    let jvm = message
        .find(crate::JVM_EXCEPTION_PREFIX)
        .map(|at| &message[at + crate::JVM_EXCEPTION_PREFIX.len()..])
        .and_then(|rest| rest.split_once("] "))
        .map(|(classes, rest)| (classes.to_owned(), rest.to_owned()));
    let message = jvm.as_ref().map_or(message, |(_, rest)| rest.clone());
    let unclassified = message
        .strip_prefix(crate::UNCLASSIFIED_ANALYSIS_ERROR)
        .map(str::to_owned);
    let message = unclassified.clone().unwrap_or(message);
    // Spark's layout of the message and its parameters (getMessageParameters()).
    let condition = unclassified
        .is_none()
        .then(|| crate::spark_error_conditions::spark_condition(&message))
        .flatten();
    let (message, parameters) = match condition {
        Some((text, values)) => (text, values),
        None => (message, Vec::new()),
    };
    let (class, mut state) = if unclassified.is_some() {
        (None, None)
    } else {
        spark_error_parts(&message)
    };
    if state.is_none() {
        state = class.and_then(|class| {
            crate::spark_error_conditions::condition(class)
                .and_then(|(state, _)| state)
                .or_else(|| known_sql_state(class.split('.').next().unwrap_or(class)))
        });
    }
    let classes = if unclassified.is_some() {
        &[
            "org.apache.spark.sql.AnalysisException",
            "java.lang.Exception",
            "java.lang.Throwable",
        ][..]
    } else if let Some(classes) = class.and_then(|class| exception_override(class, &message)) {
        classes
    } else {
        spark_exception_classes(class, state)
    };
    let classes: Vec<&str> = match &jvm {
        Some((named, _)) => named
            .split(',')
            .chain([
                "java.lang.RuntimeException",
                "java.lang.Exception",
                "java.lang.Throwable",
            ])
            .collect(),
        None => classes.to_vec(),
    };
    let mut metadata = HashMap::new();
    metadata.insert(
        "classes".to_owned(),
        serde_json::to_string(&classes).unwrap_or_default(),
    );
    if let Some(class) = class {
        metadata.insert("errorClass".to_owned(), class.to_owned());
    }
    if let Some(state) = state {
        metadata.insert("sqlState".to_owned(), state.to_owned());
    }
    if !parameters.is_empty() {
        let parameters: std::collections::BTreeMap<&str, &str> = parameters
            .iter()
            .map(|(name, value)| (*name, value.as_str()))
            .collect();
        metadata.insert(
            "messageParameters".to_owned(),
            serde_json::to_string(&parameters).unwrap_or_default(),
        );
    }
    // Spark prints legacy error messages without their `[class]` prefix.
    let display = match class {
        Some(class) if class.starts_with("_LEGACY_ERROR_") => message
            .strip_prefix(&format!("[{class}]"))
            .map_or_else(|| message.clone(), |rest| rest.trim_start().to_owned()),
        _ => message.clone(),
    };
    let info = RpcErrorInfo {
        reason: classes[0].to_owned(),
        domain: "org.apache.spark".to_owned(),
        metadata,
    };
    let details = RpcStatus {
        code: code as i32,
        message: display.clone(),
        details: vec![prost_types::Any {
            type_url: "type.googleapis.com/google.rpc.ErrorInfo".to_owned(),
            value: info.encode_to_vec(),
        }],
    };
    Status::with_details(code, display, details.encode_to_vec().into())
}

/// Defaults of client-side display configs PySpark reads (`df.cache()`
/// and `__repr__` consult the eager-evaluation settings).
fn spark_display_config_default(key: &str) -> Option<String> {
    Some(
        match key {
            // Spark Connect defaults; clients compress plans above the threshold.
            "spark.connect.session.planCompression.threshold" => "10485760",
            "spark.connect.session.planCompression.defaultAlgorithm" => "ZSTD",
            "spark.sql.repl.eagerEval.enabled" => "false",
            "spark.sql.repl.eagerEval.maxNumRows" => "20",
            "spark.sql.repl.eagerEval.truncate" => "20",
            "spark.sql.sources.partitionOverwriteMode" => "STATIC",
            _ => return None,
        }
        .to_owned(),
    )
}

fn default_spark_config_value(key: &str) -> Option<String> {
    // Resolve defaults through a fresh native session so UNSET stays aligned
    // with the engine's actual defaults as they evolve.
    ConnectSession::new().sql_session().get_spark_config(key)
}

/// Comandos SQL viram `CommandResult` (executados na análise); consultas não.
// ponytail: decide pela primeira palavra; um parser completo só se surgir caso ambíguo.
fn is_sql_command(query: &str) -> bool {
    let first = query
        .trim_start()
        .trim_start_matches('(')
        .split(|c: char| c.is_whitespace() || c == '(')
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
    !matches!(
        first.as_str(),
        "SELECT" | "WITH" | "VALUES" | "FROM" | "TABLE" | ""
    )
}

/// SQL text of a `spark.sql` relation (bare, or under `WithRelations`) is a
/// command (DDL/DML/SET/SHOW...) rather than a query.
fn sql_relation_is_command(relation: &proto::Relation) -> bool {
    match relation.rel_type.as_ref() {
        Some(proto::relation::RelType::Sql(sql)) => is_sql_command(&sql.query),
        Some(proto::relation::RelType::WithRelations(with)) => {
            with.root.as_deref().is_some_and(sql_relation_is_command)
        }
        _ => false,
    }
}

/// An interval type with the fields of its Spark qualifier (`day`,
/// `hour to second`, `year to month`...).
fn qualified_interval(
    mut data_type: proto::DataType,
    qualifier: Option<&String>,
) -> proto::DataType {
    let Some(qualifier) = qualifier else {
        return data_type;
    };
    let mut ends = qualifier.split(" to ");
    let start = ends.next().unwrap_or_default();
    let end = ends.next().unwrap_or(start);
    let index = |unit: &str| match unit {
        "day" | "year" => Some(0),
        "hour" | "month" => Some(1),
        "minute" => Some(2),
        "second" => Some(3),
        _ => None,
    };
    // A day-time literal runs as a calendar interval without months, which
    // the collected batches carry as a duration.
    if matches!(
        data_type.kind,
        Some(proto::data_type::Kind::CalendarInterval(_))
    ) && !matches!(start, "year" | "month")
    {
        data_type.kind = Some(proto::data_type::Kind::DayTimeInterval(
            proto::data_type::DayTimeInterval::default(),
        ));
    }
    match data_type.kind.as_mut() {
        Some(proto::data_type::Kind::DayTimeInterval(interval)) => {
            interval.start_field = index(start);
            interval.end_field = index(end);
        }
        Some(proto::data_type::Kind::YearMonthInterval(interval)) => {
            interval.start_field = index(start);
            interval.end_field = index(end);
        }
        _ => {}
    }
    data_type
}

fn schema_to_connect(schema: &Schema) -> proto::DataType {
    let fields = schema
        .fields()
        .iter()
        .map(|field| proto::data_type::StructField {
            name: engine_sql::spark_output_name(field.name()).to_string(),
            data_type: Some(collated(
                qualified_interval(
                    arrow_type_to_connect(field.data_type()),
                    field
                        .metadata()
                        .get(engine_sql::SPARK_INTERVAL_TYPE_METADATA),
                ),
                crate::field_collation(field),
            )),
            nullable: field.is_nullable(),
            metadata: crate::arrow_metadata_to_connect(field.metadata()),
        })
        .collect();
    proto::DataType {
        kind: Some(proto::data_type::Kind::Struct(proto::data_type::Struct {
            fields,
            type_variation_reference: 0,
        })),
    }
}

/// A STRING column's collation (`string collate UTF8_LCASE`).
fn collated(mut data_type: proto::DataType, collation: Option<&str>) -> proto::DataType {
    if let (Some(proto::data_type::Kind::String(string)), Some(collation)) =
        (data_type.kind.as_mut(), collation)
    {
        if !collation.eq_ignore_ascii_case("UTF8_BINARY") {
            string.collation = collation.to_owned();
        }
    }
    data_type
}

fn input_files_for_plan(plan: &proto::Plan) -> Result<Vec<String>, Status> {
    let Some(proto::plan::OpType::Root(root)) = plan.op_type.as_ref() else {
        return Err(Status::unimplemented(
            "input files analysis requires a root relation plan",
        ));
    };
    let mut files = Vec::new();
    collect_input_files(root, &mut files)?;
    let mut seen = HashSet::new();
    files.retain(|file| seen.insert(file.clone()));
    files.sort();
    Ok(files)
}

fn collect_input_files(relation: &proto::Relation, output: &mut Vec<String>) -> Result<(), Status> {
    use proto::relation::RelType;

    let visit = |input: Option<&Box<proto::Relation>>, output: &mut Vec<String>| {
        let input = input
            .map(Box::as_ref)
            .ok_or_else(|| Status::invalid_argument("relation is missing its input"))?;
        collect_input_files(input, output)
    };

    match relation.rel_type.as_ref() {
        Some(RelType::Read(read)) => {
            if let Some(proto::read::ReadType::DataSource(source)) = read.read_type.as_ref() {
                for path in &source.paths {
                    append_local_input_files(path, output)?;
                }
                for (key, value) in &source.options {
                    if key.eq_ignore_ascii_case("path") && !value.is_empty() {
                        append_local_input_files(value, output)?;
                    }
                }
            }
            Ok(())
        }
        Some(RelType::Project(project)) => match project.input.as_ref() {
            Some(input) => collect_input_files(input, output),
            None => Ok(()),
        },
        Some(RelType::Filter(filter)) => visit(filter.input.as_ref(), output),
        Some(RelType::Sort(sort)) => visit(sort.input.as_ref(), output),
        Some(RelType::Limit(limit)) => visit(limit.input.as_ref(), output),
        Some(RelType::Aggregate(aggregate)) => visit(aggregate.input.as_ref(), output),
        Some(RelType::Sample(sample)) => visit(sample.input.as_ref(), output),
        Some(RelType::Offset(offset)) => visit(offset.input.as_ref(), output),
        Some(RelType::Deduplicate(deduplicate)) => visit(deduplicate.input.as_ref(), output),
        Some(RelType::SubqueryAlias(alias)) => visit(alias.input.as_ref(), output),
        Some(RelType::Repartition(repartition)) => visit(repartition.input.as_ref(), output),
        Some(RelType::ToDf(rename)) => visit(rename.input.as_ref(), output),
        Some(RelType::WithColumnsRenamed(rename)) => visit(rename.input.as_ref(), output),
        Some(RelType::ShowString(show)) => visit(show.input.as_ref(), output),
        Some(RelType::Drop(drop)) => visit(drop.input.as_ref(), output),
        Some(RelType::Tail(tail)) => visit(tail.input.as_ref(), output),
        Some(RelType::WithColumns(columns)) => visit(columns.input.as_ref(), output),
        Some(RelType::Hint(hint)) => visit(hint.input.as_ref(), output),
        Some(RelType::Unpivot(unpivot)) => visit(unpivot.input.as_ref(), output),
        Some(RelType::ToSchema(to_schema)) => visit(to_schema.input.as_ref(), output),
        Some(RelType::RepartitionByExpression(repartition)) => {
            visit(repartition.input.as_ref(), output)
        }
        Some(RelType::MapPartitions(map)) => visit(map.input.as_ref(), output),
        Some(RelType::CollectMetrics(metrics)) => visit(metrics.input.as_ref(), output),
        Some(RelType::Parse(parse)) => visit(parse.input.as_ref(), output),
        Some(RelType::GroupMap(group_map)) => {
            visit(group_map.input.as_ref(), output)?;
            if let Some(initial) = group_map.initial_input.as_ref() {
                collect_input_files(initial, output)?;
            }
            Ok(())
        }
        Some(RelType::CoGroupMap(cogroup)) => {
            visit(cogroup.input.as_ref(), output)?;
            visit(cogroup.other.as_ref(), output)
        }
        Some(RelType::WithWatermark(watermark)) => visit(watermark.input.as_ref(), output),
        Some(RelType::ApplyInPandasWithState(state)) => visit(state.input.as_ref(), output),
        Some(RelType::HtmlString(html)) => visit(html.input.as_ref(), output),
        Some(RelType::Transpose(transpose)) => visit(transpose.input.as_ref(), output),
        Some(RelType::FillNa(fill)) => visit(fill.input.as_ref(), output),
        Some(RelType::DropNa(drop)) => visit(drop.input.as_ref(), output),
        Some(RelType::Replace(replace)) => visit(replace.input.as_ref(), output),
        Some(RelType::Describe(describe)) => visit(describe.input.as_ref(), output),
        Some(RelType::Summary(summary)) => visit(summary.input.as_ref(), output),
        Some(RelType::Cov(cov)) => visit(cov.input.as_ref(), output),
        Some(RelType::Corr(corr)) => visit(corr.input.as_ref(), output),
        Some(RelType::ApproxQuantile(quantile)) => visit(quantile.input.as_ref(), output),
        Some(RelType::Join(join)) => {
            visit(join.left.as_ref(), output)?;
            visit(join.right.as_ref(), output)
        }
        Some(RelType::AsOfJoin(join)) => {
            visit(join.left.as_ref(), output)?;
            visit(join.right.as_ref(), output)
        }
        Some(RelType::LateralJoin(join)) => {
            visit(join.left.as_ref(), output)?;
            visit(join.right.as_ref(), output)
        }
        Some(RelType::NearestByJoin(join)) => {
            visit(join.left.as_ref(), output)?;
            visit(join.right.as_ref(), output)
        }
        Some(RelType::SetOp(set_op)) => {
            visit(set_op.left_input.as_ref(), output)?;
            visit(set_op.right_input.as_ref(), output)
        }
        Some(RelType::Zip(zip)) => {
            visit(zip.left.as_ref(), output)?;
            visit(zip.right.as_ref(), output)
        }
        Some(RelType::WithRelations(with)) => {
            if let Some(root) = with.root.as_ref() {
                collect_input_files(root, output)?;
            }
            for reference in &with.references {
                collect_input_files(reference, output)?;
            }
            Ok(())
        }
        Some(RelType::MlRelation(ml)) => {
            if let Some(proto::ml_relation::MlType::Transform(transform)) = ml.ml_type.as_ref() {
                if let Some(input) = transform.input.as_ref() {
                    collect_input_files(input, output)?;
                }
            }
            if let Some(dataset) = ml.model_summary_dataset.as_ref() {
                collect_input_files(dataset, output)?;
            }
            Ok(())
        }
        Some(RelType::Crosstab(crosstab)) => visit(crosstab.input.as_ref(), output),
        Some(RelType::FreqItems(freq_items)) => visit(freq_items.input.as_ref(), output),
        Some(RelType::SampleBy(sample_by)) => visit(sample_by.input.as_ref(), output),
        Some(
            RelType::Sql(_)
            | RelType::LocalRelation(_)
            | RelType::Range(_)
            | RelType::CachedLocalRelation(_)
            | RelType::CachedRemoteRelation(_)
            | RelType::ChunkedCachedLocalRelation(_)
            | RelType::RelationChanges(_)
            | RelType::CommonInlineUserDefinedTableFunction(_)
            | RelType::CommonInlineUserDefinedDataSource(_)
            | RelType::UnresolvedTableValuedFunction(_)
            | RelType::Catalog(_)
            | RelType::Extension(_)
            | RelType::Unknown(_),
        ) => Ok(()),
        None => Err(Status::invalid_argument("relation type is unset")),
    }
}

fn append_local_input_files(path: &str, output: &mut Vec<String>) -> Result<(), Status> {
    let local_path = path.strip_prefix("file://").unwrap_or(path);
    let path_ref = Path::new(local_path);
    if path_ref.is_file() {
        output.push(path.to_owned());
        return Ok(());
    }
    if !path_ref.is_dir() {
        // Non-local URIs and globs cannot be enumerated by this local executor.
        // Keep the requested path as a best-effort description of the source.
        output.push(path.to_owned());
        return Ok(());
    }

    let mut pending = vec![path_ref.to_path_buf()];
    while let Some(directory) = pending.pop() {
        let entries = std::fs::read_dir(&directory)
            .map_err(|error| Status::internal(format!("cannot list input path: {error}")))?;
        for entry in entries {
            let entry = entry
                .map_err(|error| Status::internal(format!("cannot read input path: {error}")))?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with('.') || name.starts_with('_') {
                continue;
            }
            let entry_path = entry.path();
            let metadata = entry
                .metadata()
                .map_err(|error| Status::internal(format!("cannot inspect input path: {error}")))?;
            if metadata.is_dir() {
                pending.push(entry_path);
            } else if metadata.is_file() {
                output.push(entry_path.to_string_lossy().into_owned());
            }
        }
    }
    Ok(())
}

/// Spark ML vectors and matrices travel as their UDT storage structs; the
/// exact storage shape marks the column as `VectorUDT` / `MatrixUDT`.
/// ponytail: shape-based, a user struct with these exact fields is also
/// reported as a vector/matrix.
fn ml_linalg_udt(fields: &datafusion::arrow::datatypes::Fields) -> Option<(&'static str, &'static str)> {
    let shape: Vec<(&str, &ArrowDataType)> =
        fields.iter().map(|field| (field.name().as_str(), field.data_type())).collect();
    let is_list = |data_type: &ArrowDataType, element: &ArrowDataType| {
        matches!(data_type, ArrowDataType::List(item) if item.data_type() == element)
    };
    match shape.as_slice() {
        [("type", ArrowDataType::Int8), ("size", ArrowDataType::Int32), ("indices", indices), ("values", values)]
            if is_list(indices, &ArrowDataType::Int32) && is_list(values, &ArrowDataType::Float64) =>
        {
            Some(("org.apache.spark.ml.linalg.VectorUDT", "pyspark.ml.linalg.VectorUDT"))
        }
        [("type", ArrowDataType::Int8), ("numRows", ArrowDataType::Int32), ("numCols", ArrowDataType::Int32), ("colPtrs", col_ptrs), ("rowIndices", row_indices), ("values", values), ("isTransposed", ArrowDataType::Boolean)]
            if is_list(col_ptrs, &ArrowDataType::Int32)
                && is_list(row_indices, &ArrowDataType::Int32)
                && is_list(values, &ArrowDataType::Float64) =>
        {
            Some(("org.apache.spark.ml.linalg.MatrixUDT", "pyspark.ml.linalg.MatrixUDT"))
        }
        _ => None,
    }
}

/// A struct (at any depth) with repeated field names, like `arrays_zip(a, a)`.
fn has_duplicate_struct_names(data_type: &ArrowDataType) -> bool {
    match data_type {
        ArrowDataType::Struct(fields) => {
            let names: std::collections::HashSet<&String> = fields.iter().map(|f| f.name()).collect();
            names.len() < fields.len() || fields.iter().any(|f| has_duplicate_struct_names(f.data_type()))
        }
        ArrowDataType::List(item) | ArrowDataType::LargeList(item) => has_duplicate_struct_names(item.data_type()),
        ArrowDataType::Map(entries, _) => has_duplicate_struct_names(entries.data_type()),
        _ => false,
    }
}

/// Spark's Arrow names for repeated struct fields (`ArrowUtils`
/// `deduplicateFieldNames`): `a`, `a` become `a_0`, `a_1`. The Connect schema
/// keeps the real names.
fn deduplicate_struct_names(
    array: &datafusion::arrow::array::ArrayRef,
) -> datafusion::arrow::error::Result<datafusion::arrow::array::ArrayRef> {
    use datafusion::arrow::array::{Array, AsArray, ListArray, StructArray};
    use datafusion::arrow::datatypes::{Field, Fields};
    use std::sync::Arc;
    Ok(match array.data_type() {
        ArrowDataType::Struct(fields) => {
            let array = array.as_struct();
            let columns = array
                .columns()
                .iter()
                .map(deduplicate_struct_names)
                .collect::<datafusion::arrow::error::Result<Vec<_>>>()?;
            let mut seen = std::collections::HashMap::<&String, usize>::new();
            let fields: Fields = fields
                .iter()
                .zip(&columns)
                .map(|(field, column)| {
                    let repeated = fields.iter().filter(|f| f.name() == field.name()).count() > 1;
                    let name = if repeated {
                        let next = seen.entry(field.name()).or_default();
                        *next += 1;
                        format!("{}_{}", field.name(), *next - 1)
                    } else {
                        field.name().clone()
                    };
                    Arc::new(
                        Field::new(name, column.data_type().clone(), field.is_nullable())
                            .with_metadata(field.metadata().clone()),
                    )
                })
                .collect();
            Arc::new(StructArray::try_new(fields, columns, array.nulls().cloned())?)
        }
        ArrowDataType::List(item) => {
            let list = array.as_list::<i32>();
            let values = deduplicate_struct_names(list.values())?;
            let item = Field::new(item.name(), values.data_type().clone(), item.is_nullable())
                .with_metadata(item.metadata().clone());
            Arc::new(ListArray::try_new(
                Arc::new(item),
                list.offsets().clone(),
                values,
                list.nulls().cloned(),
            )?)
        }
        _ => Arc::clone(array),
    })
}

/// [`deduplicate_struct_names`] of an Arrow IPC stream's batches.
fn deduplicate_ipc_struct_names(data: &[u8]) -> datafusion::arrow::error::Result<Vec<u8>> {
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    let reader = datafusion::arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(data), None)?;
    let schema = reader.schema();
    let batches = reader.collect::<datafusion::arrow::error::Result<Vec<_>>>()?;
    let renamed = |batch: &RecordBatch| -> datafusion::arrow::error::Result<RecordBatch> {
        let columns = batch
            .columns()
            .iter()
            .map(deduplicate_struct_names)
            .collect::<datafusion::arrow::error::Result<Vec<_>>>()?;
        let fields = schema
            .fields()
            .iter()
            .zip(&columns)
            .map(|(field, column)| {
                Field::new(field.name(), column.data_type().clone(), field.is_nullable())
                    .with_metadata(field.metadata().clone())
            })
            .collect::<Vec<_>>();
        RecordBatch::try_new(
            std::sync::Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
            columns,
        )
    };
    let batches = batches.iter().map(renamed).collect::<datafusion::arrow::error::Result<Vec<_>>>()?;
    let empty = || -> datafusion::arrow::error::Result<RecordBatch> {
        renamed(&RecordBatch::new_empty(std::sync::Arc::clone(&schema)))
    };
    let out_schema = match batches.first() {
        Some(batch) => batch.schema(),
        None => empty()?.schema(),
    };
    let mut writer = datafusion::arrow::ipc::writer::StreamWriter::try_new(Vec::new(), &out_schema)?;
    for batch in &batches {
        writer.write(batch)?;
    }
    writer.into_inner()
}

fn contains_ml_udt(data_type: &ArrowDataType) -> bool {
    match data_type {
        ArrowDataType::Struct(fields) => {
            ml_linalg_udt(fields).is_some() || fields.iter().any(|f| contains_ml_udt(f.data_type()))
        }
        ArrowDataType::List(item) | ArrowDataType::LargeList(item) => contains_ml_udt(item.data_type()),
        ArrowDataType::Map(entries, _) => contains_ml_udt(entries.data_type()),
        _ => false,
    }
}

/// The plain struct mapping (UDT storage type).
fn arrow_type_to_connect_struct(data_type: &ArrowDataType) -> Option<proto::data_type::Kind> {
    use proto::data_type::{self, Kind};
    let ArrowDataType::Struct(fields) = data_type else { return None };
    Some(Kind::Struct(data_type::Struct {
        fields: fields
            .iter()
            .map(|field| proto::data_type::StructField {
                name: field.name().clone(),
                data_type: Some(collated(arrow_type_to_connect(field.data_type()), crate::field_collation(field))),
                nullable: field.is_nullable(),
                metadata: crate::arrow_metadata_to_connect(field.metadata()),
            })
            .collect(),
        type_variation_reference: 0,
    }))
}

pub(crate) fn arrow_type_to_connect(data_type: &ArrowDataType) -> proto::DataType {
    use proto::data_type::{self, Kind};
    let kind = match data_type {
        ArrowDataType::Null => Kind::Null(data_type::Null {
            type_variation_reference: 0,
        }),
        ArrowDataType::Boolean => Kind::Boolean(data_type::Boolean {
            type_variation_reference: 0,
        }),
        ArrowDataType::Int8 => Kind::Byte(data_type::Byte {
            type_variation_reference: 0,
        }),
        ArrowDataType::Int16 => Kind::Short(data_type::Short {
            type_variation_reference: 0,
        }),
        ArrowDataType::Int32 => Kind::Integer(data_type::Integer {
            type_variation_reference: 0,
        }),
        // No unsigned types in Spark: results reach clients widened.
        ArrowDataType::Int64 | ArrowDataType::UInt32 | ArrowDataType::UInt64 => {
            Kind::Long(data_type::Long {
                type_variation_reference: 0,
            })
        }
        ArrowDataType::UInt16 => Kind::Integer(data_type::Integer {
            type_variation_reference: 0,
        }),
        ArrowDataType::UInt8 => Kind::Short(data_type::Short {
            type_variation_reference: 0,
        }),
        ArrowDataType::Float32 => Kind::Float(data_type::Float {
            type_variation_reference: 0,
        }),
        ArrowDataType::Float64 => Kind::Double(data_type::Double {
            type_variation_reference: 0,
        }),
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View => {
            Kind::String(data_type::String {
                type_variation_reference: 0,
                collation: "".into(),
            })
        }
        ArrowDataType::Binary
        | ArrowDataType::LargeBinary
        | ArrowDataType::BinaryView
        | ArrowDataType::FixedSizeBinary(_) => Kind::Binary(data_type::Binary {
            type_variation_reference: 0,
        }),
        ArrowDataType::Date32 | ArrowDataType::Date64 => Kind::Date(data_type::Date {
            type_variation_reference: 0,
        }),
        ArrowDataType::Time32(unit) | ArrowDataType::Time64(unit) => {
            let precision = match unit {
                datafusion::arrow::datatypes::TimeUnit::Second => 0,
                datafusion::arrow::datatypes::TimeUnit::Millisecond => 3,
                datafusion::arrow::datatypes::TimeUnit::Microsecond => 6,
                datafusion::arrow::datatypes::TimeUnit::Nanosecond => 9,
            };
            Kind::Time(data_type::Time {
                precision: Some(precision),
                type_variation_reference: 0,
            })
        }
        ArrowDataType::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano) => {
            Kind::CalendarInterval(data_type::CalendarInterval {
                type_variation_reference: 0,
            })
        }
        ArrowDataType::Interval(datafusion::arrow::datatypes::IntervalUnit::YearMonth) => {
            Kind::YearMonthInterval(data_type::YearMonthInterval {
                start_field: None,
                end_field: None,
                type_variation_reference: 0,
            })
        }
        // Spark's day-time intervals run as microsecond durations.
        ArrowDataType::Interval(datafusion::arrow::datatypes::IntervalUnit::DayTime)
        | ArrowDataType::Duration(datafusion::arrow::datatypes::TimeUnit::Microsecond) => {
            Kind::DayTimeInterval(data_type::DayTimeInterval {
                start_field: None,
                end_field: None,
                type_variation_reference: 0,
            })
        }
        ArrowDataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Nanosecond, Some(_)) => {
            Kind::TimestampLtzNanos(data_type::TimestampLtzNanos {
                precision: Some(9),
                type_variation_reference: 0,
            })
        }
        ArrowDataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Nanosecond, None) => {
            Kind::TimestampNtzNanos(data_type::TimestampNtzNanos {
                precision: Some(9),
                type_variation_reference: 0,
            })
        }
        ArrowDataType::Timestamp(_, timezone) if timezone.is_some() => {
            Kind::Timestamp(data_type::Timestamp {
                type_variation_reference: 0,
            })
        }
        ArrowDataType::Timestamp(_, _) => Kind::TimestampNtz(data_type::TimestampNtz {
            type_variation_reference: 0,
        }),
        ArrowDataType::Decimal128(precision, scale) => Kind::Decimal(data_type::Decimal {
            scale: Some(i32::from(*scale)),
            precision: Some(i32::from(*precision)),
            type_variation_reference: 0,
        }),
        ArrowDataType::List(field)
        | ArrowDataType::LargeList(field)
        | ArrowDataType::FixedSizeList(field, _) => Kind::Array(Box::new(data_type::Array {
            element_type: Some(Box::new(collated(
                arrow_type_to_connect(field.data_type()),
                crate::field_collation(field),
            ))),
            contains_null: field.is_nullable(),
            type_variation_reference: 0,
        })),
        data_type if engine_sql::geo_type_info(data_type).is_some() => {
            match engine_sql::geo_type_info(data_type).unwrap_or_default() {
                (true, srid) => Kind::Geography(data_type::Geography { srid, type_variation_reference: 0 }),
                (false, srid) => Kind::Geometry(data_type::Geometry { srid, type_variation_reference: 0 }),
            }
        }
        data_type if engine_sql::is_variant_type(data_type) => Kind::Variant(data_type::Variant {
            type_variation_reference: 0,
        }),
        ArrowDataType::Struct(fields) if ml_linalg_udt(fields).is_some() => {
            let (jvm_class, python_class) = ml_linalg_udt(fields).unwrap_or_default();
            let storage = ArrowDataType::Struct(fields.clone());
            Kind::Udt(Box::new(data_type::Udt {
                r#type: "udt".into(),
                jvm_class: Some(jvm_class.into()),
                python_class: Some(python_class.into()),
                serialized_python_class: None,
                sql_type: Some(Box::new(proto::DataType {
                    kind: arrow_type_to_connect_struct(&storage),
                })),
            }))
        }
        ArrowDataType::Struct(fields) => Kind::Struct(data_type::Struct {
            fields: fields
                .iter()
                .map(|field| proto::data_type::StructField {
                    name: field.name().clone(),
                    data_type: Some(collated(arrow_type_to_connect(field.data_type()), crate::field_collation(field))),
                    nullable: field.is_nullable(),
                    metadata: crate::arrow_metadata_to_connect(field.metadata()),
                })
                .collect(),
            type_variation_reference: 0,
        }),
        ArrowDataType::Map(entries, _) => {
            let entry = entries.data_type();
            if let ArrowDataType::Struct(fields) = entry {
                let typed = |field: &datafusion::arrow::datatypes::FieldRef| {
                    Box::new(collated(arrow_type_to_connect(field.data_type()), crate::field_collation(field)))
                };
                let key_type = fields.first().map(typed);
                let value_type = fields.get(1).map(typed);
                Kind::Map(Box::new(data_type::Map {
                    key_type,
                    value_type,
                    value_contains_null: fields.get(1).is_some_and(|field| field.is_nullable()),
                    type_variation_reference: 0,
                }))
            } else {
                Kind::Unparsed(data_type::Unparsed {
                    data_type_string: format!("{data_type:?}"),
                })
            }
        }
        ArrowDataType::Dictionary(_, value_type) => return arrow_type_to_connect(value_type),
        _ => Kind::Unparsed(data_type::Unparsed {
            data_type_string: format!("{data_type:?}"),
        }),
    };
    proto::DataType { kind: Some(kind) }
}

impl SparkConnectServer {
    async fn execute_plan_inner(
        &self,
        request: Request<proto::ExecutePlanRequest>,
    ) -> Result<
        Response<Iter<std::vec::IntoIter<Result<proto::ExecutePlanResponse, Status>>>>,
        Status,
    > {
        let caller = request
            .extensions()
            .get::<Caller>()
            .cloned()
            .unwrap_or_default();
        let mut request = request.into_inner();
        let session = self.session(&caller, &request.session_id, request.user_context.as_ref())?;
        Self::validate_observed_session_id(
            &session,
            request.client_observed_server_side_session_id.as_deref(),
        )?;
        if let Some(plan) = request.plan.as_mut() {
            decompress_plan(plan)?;
        }
        let plan = request
            .plan
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("plan is required"))?;
        if let (true, Some(proto::plan::OpType::Command(command))) =
            (session.connect.is_restricted(), plan.op_type.as_ref())
        {
            ConnectSession::restricted_command_ok(command)
                .map_err(|e| Status::permission_denied(e.to_string()))?;
        }
        if let Some(proto::plan::OpType::Command(command)) = plan.op_type.as_ref() {
            // PySpark wraps relation plans in SqlCommand{input} (and SQL text
            // in SqlCommand{sql}); execute those as root relations.
            let sql_command_relation = match &command.command_type {
                #[allow(deprecated)]
                Some(proto::command::CommandType::SqlCommand(sql_command)) => {
                    if let Some(input) = &sql_command.input {
                        Some((*input).clone())
                    } else if !sql_command.sql.trim().is_empty() {
                        Some(proto::Relation {
                            common: None,
                            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                                query: sql_command.sql.clone(),
                                ..Default::default()
                            })),
                        })
                    } else {
                        None
                    }
                }
                _ => None,
            };
            if let Some(relation) = sql_command_relation {
                // As in Spark: a query comes back as its (lazy) relation; a
                // command runs now and comes back as its local result rows.
                // Inside PipelineAnalysisContext, keep queries lazy so they can
                // reference pipeline-local views/datasets before StartRun.
                let in_pipeline_ctx =
                    crate::pipelines::has_pipeline_analysis_context(request.user_context.as_ref());
                let result = if !in_pipeline_ctx && sql_relation_is_command(&relation) {
                    let root_plan = proto::Plan {
                        op_type: Some(proto::plan::OpType::Root(relation)),
                    };
                    let (data, _, _) = session
                        .connect
                        .execute_plan_arrow_response_with_metrics(&root_plan)
                        .await
                        .map_err(connect_status)?;
                    proto::Relation {
                        common: None,
                        rel_type: Some(proto::relation::RelType::LocalRelation(
                            proto::LocalRelation {
                                data: Some(data),
                                schema: None,
                            },
                        )),
                    }
                } else {
                    relation
                };
                let response = proto::ExecutePlanResponse {
                    session_id: request.session_id.clone(),
                    server_side_session_id: session.server_side_session_id.clone(),
                    operation_id: request
                        .operation_id
                        .clone()
                        .unwrap_or_else(|| Uuid::new_v4().to_string()),
                    response_id: Uuid::new_v4().to_string(),
                    metrics: None,
                    observed_metrics: Vec::new(),
                    schema: None,
                    response_type: Some(
                        proto::execute_plan_response::ResponseType::SqlCommandResult(
                            proto::execute_plan_response::SqlCommandResult {
                                relation: Some(result),
                            },
                        ),
                    ),
                };
                let complete = result_complete_response(
                    &response.session_id,
                    &session.server_side_session_id,
                    &response.operation_id,
                );
                return Ok(Response::new(tokio_stream::iter(vec![
                    Ok(response),
                    Ok(complete),
                ])));
            }
            if let Some(proto::command::CommandType::GetResourcesCommand(_)) =
                command.command_type.as_ref()
            {
                let operation_id = request
                    .operation_id
                    .unwrap_or_else(|| Uuid::new_v4().to_string());
                let response = proto::ExecutePlanResponse {
                    session_id: request.session_id.clone(),
                    server_side_session_id: session.server_side_session_id.clone(),
                    operation_id: operation_id.clone(),
                    response_id: Uuid::new_v4().to_string(),
                    metrics: None,
                    observed_metrics: Vec::new(),
                    schema: None,
                    response_type: Some(
                        proto::execute_plan_response::ResponseType::GetResourcesCommandResult(
                            proto::GetResourcesCommandResult {
                                resources: HashMap::new(),
                            },
                        ),
                    ),
                };
                let complete = result_complete_response(
                    &response.session_id,
                    &session.server_side_session_id,
                    &operation_id,
                );
                return Ok(Response::new(tokio_stream::iter(vec![
                    Ok(response),
                    Ok(complete),
                ])));
            }
            if let Some(proto::command::CommandType::CreateResourceProfileCommand(_)) =
                command.command_type.as_ref()
            {
                return Err(spark_status(
                    tonic::Code::Internal,
                    "[_JVM_EXCEPTION:org.apache.spark.SparkException] ResourceProfiles are only supported on YARN and Kubernetes and Standalone with dynamic allocation enabled.".to_owned(),
                ));
            }
            if let Some(proto::command::CommandType::RemoveCachedRemoteRelationCommand(remove)) =
                command.command_type.as_ref()
            {
                let relation = remove.relation.as_ref().ok_or_else(|| {
                    Status::invalid_argument("RemoveCachedRemoteRelationCommand requires relation")
                })?;
                session
                    .connect
                    .remove_cached_remote_relation(&relation.relation_id)
                    .map_err(connect_status)?;
                let operation_id = request
                    .operation_id
                    .unwrap_or_else(|| Uuid::new_v4().to_string());
                let complete = result_complete_response(
                    &request.session_id,
                    &session.server_side_session_id,
                    &operation_id,
                );
                return Ok(Response::new(tokio_stream::iter(vec![Ok(complete)])));
            }
            if let Some(proto::command::CommandType::CheckpointCommand(checkpoint)) =
                command.command_type.as_ref()
            {
                let relation = session
                    .connect
                    .checkpoint_relation(checkpoint)
                    .await
                    .map_err(connect_status)?;
                let response = proto::ExecutePlanResponse {
                    session_id: request.session_id,
                    server_side_session_id: session.server_side_session_id.clone(),
                    operation_id: request
                        .operation_id
                        .unwrap_or_else(|| Uuid::new_v4().to_string()),
                    response_id: Uuid::new_v4().to_string(),
                    metrics: None,
                    observed_metrics: Vec::new(),
                    schema: None,
                    response_type: Some(
                        proto::execute_plan_response::ResponseType::CheckpointCommandResult(
                            proto::CheckpointCommandResult {
                                relation: Some(relation),
                            },
                        ),
                    ),
                };
                let complete = result_complete_response(
                    &response.session_id,
                    &session.server_side_session_id,
                    &response.operation_id,
                );
                return Ok(Response::new(tokio_stream::iter(vec![
                    Ok(response),
                    Ok(complete),
                ])));
            }
            if let Some(proto::command::CommandType::ExecuteExternalCommand(ext)) =
                command.command_type.as_ref()
            {
                let data = crate::jvm_plugin::execute_external_command(
                    &ext.runner,
                    &ext.command,
                    &ext.options,
                )
                .await
                .map_err(connect_status)?;
                let operation_id = request
                    .operation_id
                    .clone()
                    .unwrap_or_else(|| Uuid::new_v4().to_string());
                let response = proto::ExecutePlanResponse {
                    session_id: request.session_id.clone(),
                    server_side_session_id: session.server_side_session_id.clone(),
                    operation_id: operation_id.clone(),
                    response_id: Uuid::new_v4().to_string(),
                    metrics: None,
                    observed_metrics: Vec::new(),
                    schema: None,
                    response_type: Some(
                        proto::execute_plan_response::ResponseType::SqlCommandResult(
                            proto::execute_plan_response::SqlCommandResult {
                                relation: Some(proto::Relation {
                                    common: None,
                                    rel_type: Some(proto::relation::RelType::LocalRelation(
                                        proto::LocalRelation {
                                            data: Some(data),
                                            schema: None,
                                        },
                                    )),
                                }),
                            },
                        ),
                    ),
                };
                let complete = result_complete_response(
                    &request.session_id,
                    &session.server_side_session_id,
                    &operation_id,
                );
                return Ok(Response::new(tokio_stream::iter(vec![
                    Ok(response),
                    Ok(complete),
                ])));
            }
            if let Some(proto::command::CommandType::RegisterDataSource(ds)) =
                command.command_type.as_ref()
            {
                session
                    .connect
                    .register_python_data_source(ds)
                    .map_err(connect_status)?;
                let operation_id = request
                    .operation_id
                    .unwrap_or_else(|| Uuid::new_v4().to_string());
                let complete = result_complete_response(
                    &request.session_id,
                    &session.server_side_session_id,
                    &operation_id,
                );
                return Ok(Response::new(tokio_stream::iter(vec![Ok(complete)])));
            }
            if let Some(proto::command::CommandType::PipelineCommand(pipeline_command)) =
                command.command_type.as_ref()
            {
                let responses = session
                    .connect
                    .execute_pipeline_command(pipeline_command)
                    .await
                    .map_err(connect_status)?;
                let operation_id = request
                    .operation_id
                    .clone()
                    .unwrap_or_else(|| Uuid::new_v4().to_string());
                let mut stream_items: Vec<Result<proto::ExecutePlanResponse, Status>> = responses
                    .items
                    .into_iter()
                    .map(|response_type| {
                        Ok(proto::ExecutePlanResponse {
                            session_id: request.session_id.clone(),
                            server_side_session_id: session.server_side_session_id.clone(),
                            operation_id: operation_id.clone(),
                            response_id: Uuid::new_v4().to_string(),
                            metrics: None,
                            observed_metrics: Vec::new(),
                            schema: None,
                            response_type: Some(response_type),
                        })
                    })
                    .collect();
                stream_items.push(Ok(result_complete_response(
                    &request.session_id,
                    &session.server_side_session_id,
                    &operation_id,
                )));
                return Ok(Response::new(tokio_stream::iter(stream_items)));
            }
            if let Some(proto::command::CommandType::MlCommand(ml_command)) =
                command.command_type.as_ref()
            {
                let needs_result = matches!(
                    ml_command.command,
                    Some(
                        proto::ml_command::Command::Fit(_)
                            | proto::ml_command::Command::CleanCache(_)
                            | proto::ml_command::Command::Delete(_)
                            | proto::ml_command::Command::Fetch(_)
                            | proto::ml_command::Command::Write(_)
                            | proto::ml_command::Command::Read(_)
                            | proto::ml_command::Command::Evaluate(_)
                            | proto::ml_command::Command::GetCacheInfo(_)
                            | proto::ml_command::Command::CreateSummary(_)
                            | proto::ml_command::Command::GetModelSize(_)
                    )
                );
                if needs_result {
                    let result = session
                        .connect
                        .execute_ml_command(ml_command)
                        .await
                        .map_err(connect_status)?;
                    let response = proto::ExecutePlanResponse {
                        session_id: request.session_id.clone(),
                        server_side_session_id: session.server_side_session_id.clone(),
                        operation_id: request
                            .operation_id
                            .clone()
                            .unwrap_or_else(|| Uuid::new_v4().to_string()),
                        response_id: Uuid::new_v4().to_string(),
                        metrics: None,
                        observed_metrics: Vec::new(),
                        schema: None,
                        response_type: Some(
                            proto::execute_plan_response::ResponseType::MlCommandResult(result),
                        ),
                    };
                    let complete = result_complete_response(
                        &response.session_id,
                        &session.server_side_session_id,
                        &response.operation_id,
                    );
                    return Ok(Response::new(tokio_stream::iter(vec![
                        Ok(response),
                        Ok(complete),
                    ])));
                }
            }
            if let Some(proto::command::CommandType::WriteStreamOperationStart(start)) =
                command.command_type.as_ref()
            {
                let result = session
                    .connect
                    .start_streaming_query(start)
                    .await
                    .map_err(connect_status)?;
                let response = proto::ExecutePlanResponse {
                    session_id: request.session_id.clone(),
                    server_side_session_id: session.server_side_session_id.clone(),
                    operation_id: request
                        .operation_id
                        .clone()
                        .unwrap_or_else(|| Uuid::new_v4().to_string()),
                    response_id: Uuid::new_v4().to_string(),
                    metrics: None,
                    observed_metrics: Vec::new(),
                    schema: None,
                    response_type: Some(
                        proto::execute_plan_response::ResponseType::WriteStreamOperationStartResult(
                            result,
                        ),
                    ),
                };
                let complete = result_complete_response(
                    &response.session_id,
                    &session.server_side_session_id,
                    &response.operation_id,
                );
                return Ok(Response::new(tokio_stream::iter(vec![
                    Ok(response),
                    Ok(complete),
                ])));
            }
            if let Some(proto::command::CommandType::StreamingQueryCommand(query_command)) =
                command.command_type.as_ref()
            {
                let result = session
                    .connect
                    .execute_streaming_query_command(query_command)
                    .await
                    .map_err(connect_status)?;
                let response = proto::ExecutePlanResponse {
                    session_id: request.session_id.clone(),
                    server_side_session_id: session.server_side_session_id.clone(),
                    operation_id: request
                        .operation_id
                        .clone()
                        .unwrap_or_else(|| Uuid::new_v4().to_string()),
                    response_id: Uuid::new_v4().to_string(),
                    metrics: None,
                    observed_metrics: Vec::new(),
                    schema: None,
                    response_type: Some(
                        proto::execute_plan_response::ResponseType::StreamingQueryCommandResult(
                            result,
                        ),
                    ),
                };
                let complete = result_complete_response(
                    &response.session_id,
                    &session.server_side_session_id,
                    &response.operation_id,
                );
                return Ok(Response::new(tokio_stream::iter(vec![
                    Ok(response),
                    Ok(complete),
                ])));
            }
            if let Some(proto::command::CommandType::StreamingQueryManagerCommand(
                manager_command,
            )) = command.command_type.as_ref()
            {
                let result = session
                    .connect
                    .execute_streaming_query_manager_command(manager_command)
                    .await
                    .map_err(connect_status)?;
                let response = proto::ExecutePlanResponse {
                    session_id: request.session_id.clone(),
                    server_side_session_id: session.server_side_session_id.clone(),
                    operation_id: request
                        .operation_id
                        .clone()
                        .unwrap_or_else(|| Uuid::new_v4().to_string()),
                    response_id: Uuid::new_v4().to_string(),
                    metrics: None,
                    observed_metrics: Vec::new(),
                    schema: None,
                    response_type: Some(
                        proto::execute_plan_response::ResponseType::StreamingQueryManagerCommandResult(
                            result,
                        ),
                    ),
                };
                let complete = result_complete_response(
                    &response.session_id,
                    &session.server_side_session_id,
                    &response.operation_id,
                );
                return Ok(Response::new(tokio_stream::iter(vec![
                    Ok(response),
                    Ok(complete),
                ])));
            }
            session
                .connect
                .execute_command(command)
                .await
                .map_err(connect_status)?;
            // Spark's ExecutePlan command path completes without emitting a
            // relational response for CreateDataFrameViewCommand.
            let complete = result_complete_response(
                &request.session_id,
                &session.server_side_session_id,
                &request
                    .operation_id
                    .clone()
                    .unwrap_or_else(|| Uuid::new_v4().to_string()),
            );
            return Ok(Response::new(tokio_stream::iter(vec![Ok(complete)])));
        }
        let (mut chunks, observed_metrics) = match plan.op_type.as_ref() {
            Some(proto::plan::OpType::Command(_)) => unreachable!("command handled above"),
            Some(proto::plan::OpType::Root(root)) if crate::streaming::contains_streaming(root) => {
                return Err(spark_status(
                    tonic::Code::InvalidArgument,
                    format!(
                        "{}Queries with streaming sources must be executed with writeStream.start(), or from a streaming table or flow definition within a Spark Declarative Pipeline.;",
                        crate::UNCLASSIFIED_ANALYSIS_ERROR
                    ),
                ));
            }
            Some(proto::plan::OpType::Root(_)) => session
                .connect
                .execute_plan_arrow_chunks(plan)
                .await
                .map_err(connect_status)?,
            Some(proto::plan::OpType::CompressedOperation(_)) => {
                return Err(Status::unimplemented(
                    "compressed Connect plans are not implemented",
                ));
            }
            None => return Err(Status::invalid_argument("plan operation is required")),
        };
        let operation_id = request
            .operation_id
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        let mut responses = Vec::with_capacity(chunks.len() + 2);
        // Spark announces the result schema first; PySpark converts UDT
        // columns (ML vectors/matrices) only with it.
        // ponytail: sent only when a top-level column is an ML UDT.
        if let Some(schema) = chunks.first().and_then(|(data, _)| {
            datafusion::arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(data.as_slice()), None)
                .ok()
                .map(|reader| reader.schema())
        }) {
            let has_udt = schema.fields().iter().any(|field| contains_ml_udt(field.data_type()));
            let duplicated = schema
                .fields()
                .iter()
                .any(|field| has_duplicate_struct_names(field.data_type()));
            if duplicated {
                for (data, _) in chunks.iter_mut() {
                    if let Ok(renamed) = deduplicate_ipc_struct_names(data) {
                        *data = renamed;
                    }
                }
            }
            if has_udt || duplicated {
                responses.push(Ok(proto::ExecutePlanResponse {
                    session_id: request.session_id.clone(),
                    server_side_session_id: session.server_side_session_id.clone(),
                    operation_id: operation_id.clone(),
                    response_id: Uuid::new_v4().to_string(),
                    metrics: None,
                    observed_metrics: Vec::new(),
                    schema: Some(schema_to_connect(schema.as_ref())),
                    response_type: None,
                }));
            }
        }
        let mut start_offset = 0_i64;
        let last = chunks.len().saturating_sub(1);
        for (index, (data, row_count)) in chunks.into_iter().enumerate() {
            responses.push(Ok(proto::ExecutePlanResponse {
                session_id: request.session_id.clone(),
                server_side_session_id: session.server_side_session_id.clone(),
                operation_id: operation_id.clone(),
                response_id: Uuid::new_v4().to_string(),
                metrics: None,
                // Spark sends observed metrics after the result batches.
                observed_metrics: if index == last {
                    observed_metrics.clone()
                } else {
                    Vec::new()
                },
                schema: None,
                response_type: Some(proto::execute_plan_response::ResponseType::ArrowBatch(
                    proto::execute_plan_response::ArrowBatch {
                        row_count,
                        data: data.into(),
                        start_offset: Some(start_offset),
                        chunk_index: None,
                        num_chunks_in_batch: None,
                    },
                )),
            }));
            start_offset += row_count;
        }
        responses.push(Ok(result_complete_response(
            &request.session_id,
            &session.server_side_session_id,
            &operation_id,
        )));
        Ok(Response::new(tokio_stream::iter(responses)))
    }
}

/// An ExecutePlan answer built whole (all but the listener bus).
type ExecutePlanBatch = Iter<std::vec::IntoIter<Result<proto::ExecutePlanResponse, Status>>>;

impl SparkConnectServer {
    async fn execute_plan_batch(
        &self,
        request: Request<proto::ExecutePlanRequest>,
    ) -> Result<Response<ExecutePlanBatch>, Status> {
        use tokio_stream::StreamExt;
        let mut request = request;
        let caller = request
            .extensions()
            .get::<Caller>()
            .cloned()
            .unwrap_or_default();
        let key = (
            session_owner(&caller, request.get_ref().user_context.as_ref()),
            request.get_ref().session_id.clone(),
        );
        let operation_id = request
            .get_ref()
            .operation_id
            .clone()
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        request.get_mut().operation_id = Some(operation_id.clone());
        let cancel = Arc::new(tokio::sync::Notify::new());
        {
            let mut running = self
                .running
                .lock()
                .map_err(|_| Status::internal("operation registry lock is poisoned"))?;
            let operations = running.by_session.entry(key.clone()).or_default();
            if operations.contains_key(&operation_id) {
                return Err(spark_status(
                    tonic::Code::AlreadyExists,
                    format!(
                        "[INVALID_HANDLE.OPERATION_ALREADY_EXISTS] The handle {operation_id} is invalid. Operation already exists. SQLSTATE: HY000"
                    ),
                ));
            }
            operations.insert(
                operation_id.clone(),
                RunningOperation {
                    tags: request.get_ref().tags.clone(),
                    cancel: Arc::clone(&cancel),
                },
            );
        }
        let database_of = |key: &(SessionOwner, String)| {
            self.sessions
                .read()
                .ok()
                .and_then(|sessions| {
                    sessions
                        .get(key)
                        .and_then(|s| s.connect.current_database().ok())
                })
                .unwrap_or_else(|| "default".to_owned())
        };
        let session_key = key.clone();
        let _guard = RunningGuard {
            running: Arc::clone(&self.running),
            key,
            operation_id,
        };
        let sql_text = plan_sql_text(request.get_ref());
        let origins = plan_origins(request.get_ref());
        // A DataFrame plan's analysis errors at execution, named from its
        // expressions as Spark names them.
        let dataframe_texts = match request.get_ref().plan.as_ref().and_then(|plan| plan.op_type.as_ref()) {
            Some(proto::plan::OpType::Root(relation)) if sql_text.is_none() => {
                let mut texts = Vec::new();
                crate::relation_tree_expression_texts(relation, &mut texts);
                texts
            }
            _ => Vec::new(),
        };
        let (response, updates) = tokio::select! {
            result = crate::rdd_accumulator_updates::capture(self.execute_plan_inner(request)) => {
                result.map_err(|status| {
                    let status = match crate::spark_dataframe_text(status.message(), &dataframe_texts) {
                        Some(text) => spark_status(status.code(), text),
                        None => status,
                    };
                    let status = expression_parse_error(status, &dataframe_texts, sql_text.as_deref());
                    with_error_position(
                        status,
                        sql_text.as_deref(),
                        &origins,
                        &database_of(&session_key),
                    )
                })?
            }
            _ = cancel.notified() => {
                return Err(spark_status(
                    tonic::Code::Cancelled,
                    "[OPERATION_CANCELED] Operation has been canceled. SQLSTATE: HY008".to_owned(),
                ));
            }
        };
        if updates.is_empty() {
            return Ok(response);
        }
        let mut responses = response.into_inner().collect::<Vec<_>>().await;
        if responses.iter().any(Result::is_err) {
            return Ok(Response::new(tokio_stream::iter(responses)));
        }
        if let Some(Ok(first)) = responses.first() {
            let controls = proto::ExecutePlanResponse {
                session_id: first.session_id.clone(),
                server_side_session_id: first.server_side_session_id.clone(),
                operation_id: first.operation_id.clone(),
                response_id: Uuid::new_v4().to_string(),
                observed_metrics: vec![proto::execute_plan_response::ObservedMetrics {
                    name: crate::rdd_accumulator_updates::METRIC_NAME.into(),
                    values: updates
                        .into_iter()
                        .map(|value| proto::expression::Literal {
                            literal_type: Some(proto::expression::literal::LiteralType::String(
                                value,
                            )),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                }],
                ..Default::default()
            };
            let index = responses.iter().position(|response| matches!(response,Ok(response) if matches!(response.response_type.as_ref(),Some(proto::execute_plan_response::ResponseType::ResultComplete(_))))).unwrap_or(responses.len());
            responses.insert(index, Ok(controls));
        }
        Ok(Response::new(tokio_stream::iter(responses)))
    }

    /// `StreamingQueryListenerBusCommand`: adding the bus answers
    /// `listener_bus_listener_added` and then keeps the response open with
    /// the session's query events until the bus is removed (Spark 4 clients
    /// run their listeners themselves); removing it closes that stream.
    fn listener_bus_stream(
        &self,
        request: &Request<proto::ExecutePlanRequest>,
    ) -> Result<Option<std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<proto::ExecutePlanResponse, Status>> + Send>>>, Status> {
        let message = request.get_ref();
        let Some(proto::plan::OpType::Command(command)) = message.plan.as_ref().and_then(|p| p.op_type.as_ref()) else {
            return Ok(None);
        };
        let Some(proto::command::CommandType::StreamingQueryListenerBusCommand(bus)) = command.command_type.as_ref() else {
            return Ok(None);
        };
        let caller = request.extensions().get::<Caller>().cloned().unwrap_or_default();
        let session = self.session(&caller, &message.session_id, message.user_context.as_ref())?;
        let operation_id = message.operation_id.clone().unwrap_or_else(|| Uuid::new_v4().to_string());
        let (session_id, server_side) = (message.session_id.clone(), session.server_side_session_id.clone());
        let response = {
            let (session_id, server_side, operation_id) = (session_id.clone(), server_side.clone(), operation_id.clone());
            move |events: Vec<proto::StreamingQueryListenerEvent>, added: Option<bool>| proto::ExecutePlanResponse {
                session_id: session_id.clone(),
                server_side_session_id: server_side.clone(),
                operation_id: operation_id.clone(),
                response_id: Uuid::new_v4().to_string(),
                metrics: None,
                observed_metrics: Vec::new(),
                schema: None,
                response_type: Some(proto::execute_plan_response::ResponseType::StreamingQueryListenerEventsResult(
                    proto::StreamingQueryListenerEventsResult { events, listener_bus_listener_added: added },
                )),
            }
        };
        let complete = result_complete_response(&session_id, &server_side, &operation_id);
        let mut slot = session
            .connect
            .listener_bus
            .lock()
            .map_err(|_| Status::internal("listener bus lock is poisoned"))?;
        use proto::streaming_query_listener_bus_command::Command;
        match bus.command {
            Some(Command::RemoveListenerBusListener(true)) => {
                // Dropping the sender ends the open event stream.
                *slot = None;
                Ok(Some(Box::pin(tokio_stream::iter(vec![Ok(complete)]))))
            }
            Some(Command::AddListenerBusListener(true)) => {
                let receiver = slot.get_or_insert_with(|| tokio::sync::broadcast::channel(1024).0).subscribe();
                let added = tokio_stream::iter(vec![Ok(response(Vec::new(), Some(true)))]);
                let events = futures::stream::unfold(Some(receiver), move |state| {
                    let response = response.clone();
                    async move {
                        let mut receiver = state?;
                        loop {
                            match receiver.recv().await {
                                Ok(event) => return Some((Ok(response(vec![event], None)), Some(receiver))),
                                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                                Err(tokio::sync::broadcast::error::RecvError::Closed) => return None,
                            }
                        }
                    }
                });
                let done = tokio_stream::iter(vec![Ok(complete)]);
                use tokio_stream::StreamExt as _;
                Ok(Some(Box::pin(added.chain(events).chain(done))))
            }
            _ => Ok(Some(Box::pin(tokio_stream::iter(vec![Ok(complete)])))),
        }
    }
}

#[tonic::async_trait]
impl proto::spark_connect_service_server::SparkConnectService for SparkConnectServer {
    type ExecutePlanStream =
        std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<proto::ExecutePlanResponse, Status>> + Send>>;
    type ReattachExecuteStream =
        std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<proto::ExecutePlanResponse, Status>> + Send>>;

    async fn execute_plan(
        &self,
        mut request: Request<proto::ExecutePlanRequest>,
    ) -> Result<Response<Self::ExecutePlanStream>, Status> {
        if let Some(plan) = request.get_mut().plan.as_mut() {
            decompress_plan(plan)?;
        }
        if let Some(stream) = self.listener_bus_stream(&request)? {
            return Ok(Response::new(stream));
        }
        let reattachable = request.get_ref().request_options.iter().any(|option| {
            matches!(
                &option.request_option,
                Some(proto::execute_plan_request::request_option::RequestOption::ReattachOptions(options))
                    if options.reattachable
            )
        });
        if reattachable {
            // Runs apart from this RPC: a broken stream or the client's
            // per-RPC deadline does not cancel it; ReattachExecute resumes.
            let mut request = request;
            let operation_id = request
                .get_ref()
                .operation_id
                .clone()
                .unwrap_or_else(|| Uuid::new_v4().to_string());
            request.get_mut().operation_id = Some(operation_id.clone());
            let caller = request.extensions().get::<Caller>().cloned().unwrap_or_default();
            let key = (
                (session_owner(&caller, request.get_ref().user_context.as_ref()), request.get_ref().session_id.clone()),
                operation_id.clone(),
            );
            let Some(operation) = self.reattach.insert(key) else {
                return Err(spark_status(
                    tonic::Code::AlreadyExists,
                    format!(
                        "[INVALID_HANDLE.OPERATION_ALREADY_EXISTS] The handle {operation_id} is invalid. Operation already exists. SQLSTATE: HY000"
                    ),
                ));
            };
            let server = self.clone();
            let running = Arc::clone(&operation);
            let task = tokio::spawn(async move {
                use tokio_stream::StreamExt;
                let items = match server.execute_plan_batch(request).await {
                    Ok(response) => response.into_inner().collect::<Vec<_>>().await,
                    Err(status) => vec![Err(status)],
                };
                running.finish(items);
            });
            operation.set_task(task.abort_handle());
            return Ok(Response::new(Box::pin(operation.stream(0)) as Self::ExecutePlanStream));
        }
        let response = self.execute_plan_batch(request).await?;
        Ok(response.map(|stream| Box::pin(stream) as Self::ExecutePlanStream))
    }

    async fn analyze_plan(
        &self,
        request: Request<proto::AnalyzePlanRequest>,
    ) -> Result<Response<proto::AnalyzePlanResponse>, Status> {
        let caller = request
            .extensions()
            .get::<Caller>()
            .cloned()
            .unwrap_or_default();
        let mut request = request.into_inner();
        let session = self.session(&caller, &request.session_id, request.user_context.as_ref())?;
        Self::validate_observed_session_id(
            &session,
            request.client_observed_server_side_session_id.as_deref(),
        )?;
        decompress_analyze_request(&mut request.analyze)?;
        let result = match request.analyze {
            Some(proto::analyze_plan_request::Analyze::Schema(query)) => {
                let plan = query
                    .plan
                    .as_ref()
                    .ok_or_else(|| Status::invalid_argument("schema analysis requires a plan"))?;
                let schema = session
                    .connect
                    .analyze_plan_schema(plan)
                    .await
                    .map_err(|error| {
                        // The same Spark texts as executing the plan.
                        let request = proto::ExecutePlanRequest {
                            plan: Some(plan.clone()),
                            ..Default::default()
                        };
                        let sql = plan_sql_text(&request);
                        let mut texts = Vec::new();
                        if let Some(proto::plan::OpType::Root(relation)) = plan.op_type.as_ref() {
                            crate::relation_tree_expression_texts(relation, &mut texts);
                        }
                        with_error_position(
                            expression_parse_error(connect_status(error), &texts, sql.as_deref()),
                            sql.as_deref(),
                            &plan_origins(&request),
                            &session
                                .connect
                                .current_database()
                                .unwrap_or_else(|_| "default".to_owned()),
                        )
                    })?;
                proto::analyze_plan_response::Result::Schema(proto::analyze_plan_response::Schema {
                    schema: Some(schema_to_connect(schema.as_ref())),
                })
            }
            Some(proto::analyze_plan_request::Analyze::Explain(query)) => {
                let plan = query
                    .plan
                    .as_ref()
                    .ok_or_else(|| Status::invalid_argument("explain analysis requires a plan"))?;
                // Private spark-rust AnalyzePlan extension. Value 99 is outside
                // Spark 4.3.0's ExplainMode enum and is used by the RDD shim to
                // read physical partition metadata without running the query.
                if query.explain_mode == 99 {
                    let partition_count = session
                        .connect
                        .analyze_plan_partition_count(plan)
                        .await
                        .map_err(connect_status)?;
                    proto::analyze_plan_response::Result::Explain(
                        proto::analyze_plan_response::Explain {
                            explain_string: format!("SPARK_RUST_PARTITION_COUNT={partition_count}"),
                        },
                    )
                } else {
                    proto::analyze_plan_request::explain::ExplainMode::try_from(query.explain_mode)
                        .map_err(|_| Status::invalid_argument("unknown explain mode"))?;
                    let explain_string = session
                        .connect
                        .explain_plan(plan, query.explain_mode)
                        .await
                        .map_err(connect_status)?;
                    proto::analyze_plan_response::Result::Explain(
                        proto::analyze_plan_response::Explain { explain_string },
                    )
                }
            }
            Some(proto::analyze_plan_request::Analyze::TreeString(query)) => {
                let plan = query.plan.as_ref().ok_or_else(|| {
                    Status::invalid_argument("treeString analysis requires a plan")
                })?;
                let tree_string = session
                    .connect
                    .analyze_plan_tree_string(plan, query.level)
                    .await
                    .map_err(connect_status)?;
                proto::analyze_plan_response::Result::TreeString(
                    proto::analyze_plan_response::TreeString { tree_string },
                )
            }
            Some(proto::analyze_plan_request::Analyze::InputFiles(query)) => {
                let plan = query.plan.as_ref().ok_or_else(|| {
                    Status::invalid_argument("input files analysis requires a plan")
                })?;
                proto::analyze_plan_response::Result::InputFiles(
                    proto::analyze_plan_response::InputFiles {
                        files: input_files_for_plan(plan)?,
                    },
                )
            }
            Some(proto::analyze_plan_request::Analyze::DdlParse(query)) => {
                let parsed = session
                    .connect
                    .parse_type_ddl(&query.ddl_string)
                    .map_err(connect_status)?;
                proto::analyze_plan_response::Result::DdlParse(
                    proto::analyze_plan_response::DdlParse {
                        parsed: Some(arrow_type_to_connect(&parsed)),
                    },
                )
            }
            Some(proto::analyze_plan_request::Analyze::JsonToDdl(query)) => {
                let ddl_string = session
                    .connect
                    .schema_json_to_ddl(&query.json_string)
                    .map_err(connect_status)?;
                proto::analyze_plan_response::Result::JsonToDdl(
                    proto::analyze_plan_response::JsonToDdl { ddl_string },
                )
            }
            Some(proto::analyze_plan_request::Analyze::SparkVersion(_)) => {
                proto::analyze_plan_response::Result::SparkVersion(
                    proto::analyze_plan_response::SparkVersion {
                        version: "4.3.0".into(),
                    },
                )
            }
            Some(proto::analyze_plan_request::Analyze::IsLocal(query)) => {
                // `Dataset.isLocal`: o plano analisado é `LocalRelation` ou `CommandResult`.
                let is_local = match query.plan.as_ref().and_then(|plan| plan.op_type.as_ref()) {
                    Some(proto::plan::OpType::Root(root)) => match root.rel_type.as_ref() {
                        Some(
                            proto::relation::RelType::LocalRelation(_)
                            | proto::relation::RelType::CachedLocalRelation(_)
                            | proto::relation::RelType::ChunkedCachedLocalRelation(_),
                        ) => true,
                        Some(proto::relation::RelType::Sql(sql)) => is_sql_command(&sql.query),
                        _ => false,
                    },
                    _ => false,
                };
                proto::analyze_plan_response::Result::IsLocal(
                    proto::analyze_plan_response::IsLocal { is_local },
                )
            }
            Some(proto::analyze_plan_request::Analyze::IsStreaming(query)) => {
                let is_streaming = query
                    .plan
                    .as_ref()
                    .and_then(|plan| match &plan.op_type {
                        Some(proto::plan::OpType::Root(relation)) => {
                            Some(crate::streaming::contains_streaming(relation))
                        }
                        _ => None,
                    })
                    .unwrap_or(false);
                proto::analyze_plan_response::Result::IsStreaming(
                    proto::analyze_plan_response::IsStreaming { is_streaming },
                )
            }
            Some(proto::analyze_plan_request::Analyze::Persist(query)) => {
                let relation = query.relation.as_ref().ok_or_else(|| {
                    Status::invalid_argument("persist analysis requires a relation")
                })?;
                session
                    .connect
                    .persist_relation(relation, query.storage_level.as_ref())
                    .await
                    .map_err(connect_status)?;
                proto::analyze_plan_response::Result::Persist(
                    proto::analyze_plan_response::Persist {},
                )
            }
            Some(proto::analyze_plan_request::Analyze::Unpersist(query)) => {
                let relation = query.relation.as_ref().ok_or_else(|| {
                    Status::invalid_argument("unpersist analysis requires a relation")
                })?;
                session
                    .connect
                    .unpersist_relation(relation)
                    .map_err(connect_status)?;
                proto::analyze_plan_response::Result::Unpersist(
                    proto::analyze_plan_response::Unpersist {},
                )
            }
            Some(proto::analyze_plan_request::Analyze::GetStorageLevel(query)) => {
                let relation = query.relation.as_ref().ok_or_else(|| {
                    Status::invalid_argument("getStorageLevel analysis requires a relation")
                })?;
                let storage_level = session
                    .connect
                    .get_storage_level(relation)
                    .map_err(connect_status)?;
                proto::analyze_plan_response::Result::GetStorageLevel(
                    proto::analyze_plan_response::GetStorageLevel {
                        storage_level: Some(storage_level),
                    },
                )
            }
            Some(proto::analyze_plan_request::Analyze::SameSemantics(query)) => {
                let target_plan = query.target_plan.as_ref().ok_or_else(|| {
                    Status::invalid_argument("sameSemantics requires a target plan")
                })?;
                let other_plan = query.other_plan.as_ref().ok_or_else(|| {
                    Status::invalid_argument("sameSemantics requires an other plan")
                })?;
                let target = session
                    .connect
                    .query_for_plan(target_plan)
                    .await
                    .map_err(connect_status)?;
                let other = session
                    .connect
                    .query_for_plan(other_plan)
                    .await
                    .map_err(connect_status)?;
                let same_semantics = match (
                    semantics_fingerprint(target_plan, target.logical_plan()),
                    semantics_fingerprint(other_plan, other.logical_plan()),
                ) {
                    (SemanticsFingerprint::Canonical(a), SemanticsFingerprint::Canonical(b)) => {
                        a == b
                    }
                    (SemanticsFingerprint::NonDeterministic, _)
                    | (_, SemanticsFingerprint::NonDeterministic) => false,
                    _ => target.logical_plan() == other.logical_plan() && target_plan == other_plan,
                };
                proto::analyze_plan_response::Result::SameSemantics(
                    proto::analyze_plan_response::SameSemantics {
                        result: same_semantics,
                    },
                )
            }
            Some(proto::analyze_plan_request::Analyze::SemanticHash(query)) => {
                let plan = query
                    .plan
                    .as_ref()
                    .ok_or_else(|| Status::invalid_argument("semanticHash requires a plan"))?;
                let query = session
                    .connect
                    .query_for_plan(plan)
                    .await
                    .map_err(connect_status)?;
                let hash_i32 = match semantics_fingerprint(plan, query.logical_plan()) {
                    SemanticsFingerprint::Canonical(bytes) => stable_semantic_hash(&bytes),
                    SemanticsFingerprint::NonDeterministic => {
                        stable_semantic_hash(Uuid::new_v4().as_bytes())
                    }
                    SemanticsFingerprint::Fallback => {
                        let fallback_key = format!("{}", query.logical_plan().display_indent());
                        stable_semantic_hash(fallback_key.as_bytes())
                    }
                };
                proto::analyze_plan_response::Result::SemanticHash(
                    proto::analyze_plan_response::SemanticHash { result: hash_i32 },
                )
            }
            _ => {
                return Err(Status::unimplemented(
                    "analyze operation is not implemented",
                ));
            }
        };
        Ok(Response::new(proto::AnalyzePlanResponse {
            session_id: request.session_id,
            server_side_session_id: session.server_side_session_id.clone(),
            result: Some(result),
        }))
    }

    async fn config(
        &self,
        request: Request<proto::ConfigRequest>,
    ) -> Result<Response<proto::ConfigResponse>, Status> {
        let caller = request
            .extensions()
            .get::<Caller>()
            .cloned()
            .unwrap_or_default();
        let request = request.into_inner();
        let session = self.session(&caller, &request.session_id, request.user_context.as_ref())?;
        Self::validate_observed_session_id(
            &session,
            request.client_observed_server_side_session_id.as_deref(),
        )?;
        let operation = request
            .operation
            .and_then(|operation| operation.op_type)
            .ok_or_else(|| Status::invalid_argument("config operation is required"))?;
        let mut pairs = Vec::new();
        let mut warnings = Vec::new();
        match operation {
            proto::config_request::operation::OpType::Set(set) => {
                for pair in set.pairs {
                    // Restricted sessions may only tune query semantics.
                    if session.connect.is_restricted()
                        && !(pair.key.starts_with("spark.sql.repl.eagerEval.")
                            || matches!(
                                pair.key.as_str(),
                                "spark.sql.session.timeZone"
                                    | "spark.sql.ansi.enabled"
                                    | "spark.sql.shuffle.partitions"
                                    | "spark.sql.caseSensitive"
                                    | "spark.sql.execution.arrow.pyspark.enabled"
                            ))
                    {
                        return Err(Status::permission_denied(format!(
                            "[INSUFFICIENT_PERMISSIONS] config {} cannot be set by this user",
                            pair.key
                        )));
                    }
                    let value = pair.value.ok_or_else(|| {
                        Status::invalid_argument(format!("config {} has no value", pair.key))
                    })?;
                    if pair.key == "spark.rust.checkpoint.dir" {
                        session
                            .connect
                            .set_checkpoint_directory(&value)
                            .map_err(connect_status)?;
                        continue;
                    }
                    if pair.key.starts_with("spark.rust.checkpoint.") {
                        return Err(Status::invalid_argument(
                            "checkpoint status configs are read-only",
                        ));
                    }
                    if let Err(error) = session
                        .connect
                        .sql_session()
                        .set_spark_config(&pair.key, &value)
                    {
                        // Spark keeps any key; only SQL configs change engine behaviour,
                        // so an unknown one still fails instead of being ignored.
                        if !pair.key.starts_with("spark.sql.") {
                            session.connect.record_config(&pair.key, Some(&value));
                            session
                                .configs
                                .write()
                                .map_err(|_| Status::internal("config lock is poisoned"))?
                                .insert(pair.key, value);
                            continue;
                        }
                        if set.silent.unwrap_or(false) {
                            warnings.push(error.to_string());
                            continue;
                        }
                        // SQLConf value checks: Spark's IllegalArgumentException.
                        let text = error.to_string();
                        if let Some(start) = text.find("[INVALID_CONF_VALUE.") {
                            return Err(connect_status(crate::ConnectError::UnsupportedPlan(format!(
                                "[_JVM_EXCEPTION:java.lang.IllegalArgumentException] {}",
                                &text[start..]
                            ))));
                        }
                        return Err(Status::invalid_argument(text));
                    }
                    session.connect.record_config(&pair.key, Some(&value));
                    session
                        .configs
                        .write()
                        .map_err(|_| Status::internal("config lock is poisoned"))?
                        .insert(pair.key, value);
                }
            }
            proto::config_request::operation::OpType::Get(get) => {
                let configs = session
                    .configs
                    .read()
                    .map_err(|_| Status::internal("config lock is poisoned"))?;
                for key in get.keys {
                    let value = session
                        .connect
                        .checkpoint_config_value(&key)
                        .map_err(connect_status)?
                        .or_else(|| configs.get(&key).filter(|_| session.connect.is_config_set(&key)).cloned())
                        .or_else(|| session.connect.sql_session().get_spark_config(&key))
                        .or_else(|| spark_display_config_default(&key))
                        .ok_or_else(|| {
                            spark_status(
                                tonic::Code::NotFound,
                                format!(
                                    "[SQL_CONF_NOT_FOUND] The SQL config \"{key}\" cannot be found. Please verify that the config exists. SQLSTATE: 42K0I"
                                ),
                            )
                        })?;
                    pairs.push(proto::KeyValue {
                        key,
                        value: Some(value),
                    });
                }
            }
            proto::config_request::operation::OpType::GetWithDefault(get) => {
                let configs = session
                    .configs
                    .read()
                    .map_err(|_| Status::internal("config lock is poisoned"))?;
                for pair in get.pairs {
                    let value = session
                        .connect
                        .checkpoint_config_value(&pair.key)
                        .map_err(connect_status)?
                        .or_else(|| configs.get(&pair.key).filter(|_| session.connect.is_config_set(&pair.key)).cloned())
                        .or_else(|| session.connect.sql_session().get_spark_config(&pair.key))
                        .or_else(|| pair.value.clone())
                        .unwrap_or_default();
                    pairs.push(proto::KeyValue {
                        key: pair.key,
                        value: Some(value),
                    });
                }
            }
            proto::config_request::operation::OpType::GetOption(get) => {
                let configs = session
                    .configs
                    .read()
                    .map_err(|_| Status::internal("config lock is poisoned"))?;
                for key in get.keys {
                    let value = session
                        .connect
                        .checkpoint_config_value(&key)
                        .map_err(connect_status)?
                        .or_else(|| configs.get(&key).filter(|_| session.connect.is_config_set(&key)).cloned())
                        .or_else(|| session.connect.sql_session().get_spark_config(&key))
                        .or_else(|| spark_display_config_default(&key));
                    pairs.push(proto::KeyValue { value, key });
                }
            }
            proto::config_request::operation::OpType::GetAll(get) => {
                // Spark lists the application's configs and those set.
                let configs = session.connect.listed_configs();
                pairs.extend(
                    configs
                        .iter()
                        .filter(|(key, _)| {
                            get.prefix
                                .as_ref()
                                .is_none_or(|prefix| key.starts_with(prefix))
                        })
                        .map(|(key, value)| proto::KeyValue {
                            key: key.clone(),
                            value: Some(value.clone()),
                        }),
                );
            }
            proto::config_request::operation::OpType::Unset(unset) => {
                for key in unset.keys {
                    session.connect.record_config(&key, None);
                    let Some(default_value) = default_spark_config_value(&key) else {
                        // A key with no engine setting returns to unset.
                        session
                            .configs
                            .write()
                            .map_err(|_| Status::internal("config lock is poisoned"))?
                            .remove(&key);
                        continue;
                    };
                    session
                        .connect
                        .sql_session()
                        .set_spark_config(&key, &default_value)
                        .map_err(|error| Status::invalid_argument(error.to_string()))?;
                    session
                        .configs
                        .write()
                        .map_err(|_| Status::internal("config lock is poisoned"))?
                        .insert(key, default_value);
                }
            }
            proto::config_request::operation::OpType::IsModifiable(is_modifiable) => {
                for key in is_modifiable.keys {
                    let modifiable = matches!(
                        key.as_str(),
                        "spark.sql.ansi.enabled"
                            | "spark.sql.caseSensitive"
                            | "spark.sql.session.timeZone"
                            | "spark.sql.legacy.lpadRpadAlwaysReturnString"
                    );
                    pairs.push(proto::KeyValue {
                        key,
                        value: Some(modifiable.to_string()),
                    });
                }
            }
        }
        Ok(Response::new(proto::ConfigResponse {
            session_id: request.session_id,
            server_side_session_id: session.server_side_session_id.clone(),
            pairs,
            warnings,
        }))
    }

    /// `spark.addArtifacts(...)`: files land under the artifact directory
    /// (`jars/x.jar` is picked up by the JVM bridge on its next call).
    async fn add_artifacts(
        &self,
        request: Request<tonic::Streaming<proto::AddArtifactsRequest>>,
    ) -> Result<Response<proto::AddArtifactsResponse>, Status> {
        use proto::add_artifacts_request::Payload;
        let caller = request
            .extensions()
            .get::<Caller>()
            .cloned()
            .unwrap_or_default();
        if caller.restricted {
            return Err(Status::permission_denied(
                "[INSUFFICIENT_PERMISSIONS] artifacts are not available to this user",
            ));
        }
        let mut stream = request.into_inner();
        let mut summaries = Vec::new();
        let mut session_ids = None;
        let mut upload_session: Option<Arc<SessionState>> = None;
        let mut chunked: Option<ArtifactUpload> = None;
        while let Some(message) = stream.message().await? {
            let session =
                self.session(&caller, &message.session_id, message.user_context.as_ref())?;
            Self::validate_observed_session_id(
                &session,
                message.client_observed_server_side_session_id.as_deref(),
            )?;
            if upload_session
                .as_ref()
                .is_some_and(|previous| !Arc::ptr_eq(previous, &session))
            {
                return Err(Status::invalid_argument(
                    "artifact upload cannot change session or user",
                ));
            }
            if session_ids.is_none() {
                session_ids = Some((
                    message.session_id.clone(),
                    session.server_side_session_id.clone(),
                ));
                upload_session = Some(session.clone());
            }
            match message.payload {
                Some(Payload::Batch(batch)) => {
                    for artifact in batch.artifacts {
                        let mut upload = ArtifactUpload::new(artifact.name, session.connect.artifact_session_id())?;
                        if let Some(data) = artifact.data.as_ref() {
                            upload.write(data)?;
                        }
                        summaries.push(upload.finish(&session.connect)?);
                    }
                }
                Some(Payload::BeginChunk(begin)) => {
                    if let Some(upload) = chunked.take() {
                        summaries.push(upload.finish(&session.connect)?);
                    }
                    let mut upload = ArtifactUpload::new(begin.name, session.connect.artifact_session_id())?;
                    if let Some(data) = begin.initial_chunk.as_ref() {
                        upload.write(data)?;
                    }
                    chunked = Some(upload);
                }
                Some(Payload::Chunk(chunk)) => {
                    chunked
                        .as_mut()
                        .ok_or_else(|| {
                            Status::invalid_argument("artifact chunk without a begin_chunk")
                        })?
                        .write(&chunk)?;
                }
                None => {}
            }
        }
        if let Some(upload) = chunked.take() {
            let session = upload_session
                .as_ref()
                .ok_or_else(|| Status::invalid_argument("artifact upload has no session"))?;
            summaries.push(upload.finish(&session.connect)?);
        }
        let (session_id, server_side_session_id) = session_ids.unwrap_or_default();
        Ok(Response::new(proto::AddArtifactsResponse {
            session_id,
            server_side_session_id,
            artifacts: summaries,
        }))
    }

    async fn artifact_status(
        &self,
        request: Request<proto::ArtifactStatusesRequest>,
    ) -> Result<Response<proto::ArtifactStatusesResponse>, Status> {
        let caller = request
            .extensions()
            .get::<Caller>()
            .cloned()
            .unwrap_or_default();
        let request = request.into_inner();
        let session = self.session(&caller, &request.session_id, request.user_context.as_ref())?;
        Self::validate_observed_session_id(
            &session,
            request.client_observed_server_side_session_id.as_deref(),
        )?;
        let statuses = request
            .names
            .iter()
            .map(|name| {
                let exists = if let Some(hash) = name.strip_prefix("cache/") {
                    session.connect.local_relation_artifacts.contains(hash)
                } else {
                    stored_artifact_name(name, session.connect.artifact_session_id())
                        .and_then(|stored| artifact_path(&stored))
                        .map(|p| p.exists())
                        .unwrap_or(false)
                };
                (
                    name.clone(),
                    proto::artifact_statuses_response::ArtifactStatus { exists },
                )
            })
            .collect();
        Ok(Response::new(proto::ArtifactStatusesResponse {
            session_id: request.session_id,
            server_side_session_id: session.server_side_session_id.clone(),
            statuses,
        }))
    }

    async fn interrupt(
        &self,
        request: Request<proto::InterruptRequest>,
    ) -> Result<Response<proto::InterruptResponse>, Status> {
        let caller = request
            .extensions()
            .get::<Caller>()
            .cloned()
            .unwrap_or_default();
        let request = request.into_inner();
        let session = self.session(&caller, &request.session_id, request.user_context.as_ref())?;
        Self::validate_observed_session_id(
            &session,
            request.client_observed_server_side_session_id.as_deref(),
        )?;
        use proto::interrupt_request::{Interrupt, InterruptType};
        let key = (
            session_owner(&caller, request.user_context.as_ref()),
            request.session_id.clone(),
        );
        let mut running = self
            .running
            .lock()
            .map_err(|_| Status::internal("operation registry lock is poisoned"))?;
        let interrupted_ids = match (
            InterruptType::try_from(request.interrupt_type),
            request.interrupt.as_ref(),
        ) {
            (Ok(InterruptType::All), _) => running.interrupt(&key, |_, _| true),
            (Ok(InterruptType::Tag), Some(Interrupt::OperationTag(tag))) => {
                running.interrupt(&key, |_, operation| operation.tags.contains(tag))
            }
            (Ok(InterruptType::OperationId), Some(Interrupt::OperationId(id))) => {
                running.interrupt(&key, |operation_id, _| operation_id == id)
            }
            _ => {
                return Err(Status::invalid_argument(
                    "interrupt type and its tag or operation id are required",
                ));
            }
        };
        Ok(Response::new(proto::InterruptResponse {
            session_id: request.session_id,
            server_side_session_id: session.server_side_session_id.clone(),
            interrupted_ids,
        }))
    }

    async fn reattach_execute(
        &self,
        request: Request<proto::ReattachExecuteRequest>,
    ) -> Result<Response<Self::ReattachExecuteStream>, Status> {
        let caller = request
            .extensions()
            .get::<Caller>()
            .cloned()
            .unwrap_or_default();
        let request = request.into_inner();
        let session = self.session(&caller, &request.session_id, request.user_context.as_ref())?;
        Self::validate_observed_session_id(
            &session,
            request.client_observed_server_side_session_id.as_deref(),
        )?;
        let key = (
            (session_owner(&caller, request.user_context.as_ref()), request.session_id.clone()),
            request.operation_id.clone(),
        );
        let stream = self.reattach.reattach(&key, request.last_response_id.as_deref())?;
        Ok(Response::new(Box::pin(stream) as Self::ReattachExecuteStream))
    }

    async fn release_execute(
        &self,
        request: Request<proto::ReleaseExecuteRequest>,
    ) -> Result<Response<proto::ReleaseExecuteResponse>, Status> {
        let caller = request
            .extensions()
            .get::<Caller>()
            .cloned()
            .unwrap_or_default();
        let request = request.into_inner();
        let session = self.session(&caller, &request.session_id, request.user_context.as_ref())?;
        Self::validate_observed_session_id(
            &session,
            request.client_observed_server_side_session_id.as_deref(),
        )?;
        let session_key = (session_owner(&caller, request.user_context.as_ref()), request.session_id.clone());
        let until = match &request.release {
            Some(proto::release_execute_request::Release::ReleaseUntil(until)) => Some(until.response_id.as_str()),
            _ => None,
        };
        let key = (session_key.clone(), request.operation_id.clone());
        // Releasing a running execution abandons it, as in Spark.
        if self.reattach.release(&key, until) {
            if let Ok(mut running) = self.running.lock() {
                running.interrupt(&session_key, |id, _| id == request.operation_id);
            }
        }
        Ok(Response::new(proto::ReleaseExecuteResponse {
            session_id: request.session_id.clone(),
            server_side_session_id: session.server_side_session_id.clone(),
            operation_id: Some(request.operation_id.clone()),
            ..Default::default()
        }))
    }

    async fn release_session(
        &self,
        request: Request<proto::ReleaseSessionRequest>,
    ) -> Result<Response<proto::ReleaseSessionResponse>, Status> {
        let caller = request
            .extensions()
            .get::<Caller>()
            .cloned()
            .unwrap_or_default();
        let request = request.into_inner();
        let key = (
            session_owner(&caller, request.user_context.as_ref()),
            request.session_id.clone(),
        );
        self.reattach.release_session(&key);
        if let Ok(mut running) = self.running.lock() {
            running.interrupt(&key, |_, _| true);
        }
        let state = self
            .sessions
            .write()
            .map_err(|_| Status::internal("session registry lock is poisoned"))?
            .remove(&key);
        Ok(Response::new(proto::ReleaseSessionResponse {
            session_id: request.session_id,
            server_side_session_id: state
                .map(|state| state.server_side_session_id.clone())
                .unwrap_or_default(),
        }))
    }

    async fn fetch_error_details(
        &self,
        request: Request<proto::FetchErrorDetailsRequest>,
    ) -> Result<Response<proto::FetchErrorDetailsResponse>, Status> {
        let caller = request
            .extensions()
            .get::<Caller>()
            .cloned()
            .unwrap_or_default();
        let request = request.into_inner();
        let session = self.session(&caller, &request.session_id, request.user_context.as_ref())?;
        Self::validate_observed_session_id(
            &session,
            request.client_observed_server_side_session_id.as_deref(),
        )?;
        // Errors carry their details inline (no errorId), so there is never
        // a cached entry to return; Spark answers unknown ids the same way.
        Ok(Response::new(proto::FetchErrorDetailsResponse {
            server_side_session_id: session.server_side_session_id.clone(),
            session_id: request.session_id,
            ..Default::default()
        }))
    }

    async fn clone_session(
        &self,
        request: Request<proto::CloneSessionRequest>,
    ) -> Result<Response<proto::CloneSessionResponse>, Status> {
        let caller = request
            .extensions()
            .get::<Caller>()
            .cloned()
            .unwrap_or_default();
        let request = request.into_inner();
        let session = self.session(&caller, &request.session_id, request.user_context.as_ref())?;
        Self::validate_observed_session_id(
            &session,
            request.client_observed_server_side_session_id.as_deref(),
        )?;
        let new_session_id = match request.new_session_id.filter(|id| !id.is_empty()) {
            Some(id) => {
                Uuid::parse_str(&id).map_err(|_| {
                    spark_status(
                        tonic::Code::InvalidArgument,
                        format!(
                            "[INVALID_HANDLE.FORMAT] The handle {id} is invalid. Handle must be \
                             an UUID string of the format '00112233-4455-6677-8899-aabbccddeeff'. \
                             SQLSTATE: HY000"
                        ),
                    )
                })?;
                id
            }
            None => Uuid::new_v4().to_string(),
        };
        let owner = session_owner(&caller, request.user_context.as_ref());
        let exists = self
            .sessions
            .read()
            .map_err(|_| Status::internal("session registry lock is poisoned"))?
            .contains_key(&(owner, new_session_id.clone()));
        if exists || new_session_id == request.session_id {
            return Err(spark_status(
                tonic::Code::AlreadyExists,
                "[INVALID_HANDLE.SESSION_ALREADY_EXISTS] Session already exists. SQLSTATE: HY000"
                    .into(),
            ));
        }
        let clone = self.session(&caller, &new_session_id, request.user_context.as_ref())?;
        let configs = session
            .configs
            .read()
            .map_err(|_| Status::internal("session config lock is poisoned"))?
            .clone();
        for (key, value) in &configs {
            let _ = clone.connect.sql_session().set_spark_config(key, value);
        }
        clone
            .configs
            .write()
            .map_err(|_| Status::internal("session config lock is poisoned"))?
            .extend(configs);
        session
            .connect
            .copy_session_state_to(&clone.connect)
            .await
            .map_err(connect_status)?;
        Ok(Response::new(proto::CloneSessionResponse {
            session_id: request.session_id,
            server_side_session_id: session.server_side_session_id.clone(),
            new_session_id,
            new_server_side_session_id: clone.server_side_session_id.clone(),
        }))
    }

    async fn get_status(
        &self,
        request: Request<proto::GetStatusRequest>,
    ) -> Result<Response<proto::GetStatusResponse>, Status> {
        let caller = request
            .extensions()
            .get::<Caller>()
            .cloned()
            .unwrap_or_default();
        let request = request.into_inner();
        let session = self.session(&caller, &request.session_id, request.user_context.as_ref())?;
        Self::validate_observed_session_id(
            &session,
            request.client_observed_server_side_session_id.as_deref(),
        )?;
        Ok(Response::new(proto::GetStatusResponse {
            session_id: request.session_id,
            server_side_session_id: session.server_side_session_id.clone(),
            operation_statuses: Vec::new(),
            extensions: Vec::new(),
        }))
    }
}

enum SemanticsFingerprint {
    Canonical(Vec<u8>),
    NonDeterministic,
    Fallback,
}

/// Cross-process deterministic 31-bit semantic hash (SHA-256 folded to `i32`),
/// guaranteed consistent with [`semantics_fingerprint`] across Rust versions
/// and runs.
fn stable_semantic_hash(bytes: &[u8]) -> i32 {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(bytes);
    let raw = u32::from_le_bytes([digest[0], digest[1], digest[2], digest[3]]);
    (raw & 0x7fff_ffff) as i32
}

fn semantics_fingerprint(
    plan: &proto::Plan,
    logical_plan: &datafusion::logical_expr::LogicalPlan,
) -> SemanticsFingerprint {
    match canonicalize_semantics_plan(plan) {
        Some(SemanticsProtoKey::Canonical(normalized)) => {
            let mut bytes = b"proto:".to_vec();
            bytes.extend_from_slice(&normalized.encode_to_vec());
            SemanticsFingerprint::Canonical(bytes)
        }
        Some(SemanticsProtoKey::NonDeterministic) => SemanticsFingerprint::NonDeterministic,
        None => match canonical_logical_plan_key(logical_plan) {
            LogicalPlanKey::Canonical(key) => {
                let mut bytes = b"lp:".to_vec();
                bytes.extend_from_slice(key.as_bytes());
                SemanticsFingerprint::Canonical(bytes)
            }
            LogicalPlanKey::NonDeterministic => SemanticsFingerprint::NonDeterministic,
            LogicalPlanKey::Unsupported => SemanticsFingerprint::Fallback,
        },
    }
}

#[allow(dead_code)]
fn is_sql_root_plan(plan: &proto::Plan) -> bool {
    matches!(
        plan.op_type.as_ref(),
        Some(proto::plan::OpType::Root(proto::Relation {
            rel_type: Some(proto::relation::RelType::Sql(_)),
            ..
        }))
    )
}

enum SemanticsProtoKey {
    Canonical(proto::Plan),
    NonDeterministic,
}

/// Canonicalizes Connect plans for Catalyst-like semantic comparison:
/// strips cosmetic IDs/aliases, normalizes join qualifier aliases by side,
/// flattens/sorts commutative expressions (`and`, `or`, `+`, `*`, `&`, `|`, `^`),
/// normalizes symmetric/flipped comparisons (`=`, `!=`, `<=>`, `>`/`<`, `>=`/`<=`),
/// and marks unseeded random expressions as non-deterministic.
fn canonicalize_semantics_plan(plan: &proto::Plan) -> Option<SemanticsProtoKey> {
    let mut normalized = plan.clone();
    match normalized.op_type.as_mut()? {
        proto::plan::OpType::Root(root) => {
            let (deterministic, _) = normalize_semantics_relation(root)?;
            if !deterministic {
                return Some(SemanticsProtoKey::NonDeterministic);
            }
        }
        _ => return None,
    }
    Some(SemanticsProtoKey::Canonical(normalized))
}

fn normalize_semantics_relation(
    relation: &mut proto::Relation,
) -> Option<(bool, HashMap<String, String>)> {
    use proto::relation::RelType as RelationType;

    relation.common = None;
    match relation.rel_type.as_mut()? {
        // Same data or source: same relation (Catalyst compares contents).
        RelationType::Range(_)
        | RelationType::LocalRelation(_)
        | RelationType::CachedLocalRelation(_)
        | RelationType::CachedRemoteRelation(_)
        | RelationType::Read(_) => Some((true, HashMap::new())),
        RelationType::SubqueryAlias(alias) => {
            let alias_name = alias.alias.to_ascii_lowercase();
            let mut inner = *alias.input.take()?;
            let (det, mut aliases) = normalize_semantics_relation(&mut inner)?;
            aliases.insert(alias_name, String::new());
            *relation = inner;
            Some((det, aliases))
        }
        RelationType::ToDf(to_df) => {
            let (det, aliases) = normalize_semantics_relation(to_df.input.as_mut()?)?;
            // Renaming output columns via toDF is cosmetic in Catalyst canonicalization.
            for name in &mut to_df.column_names {
                name.clear();
            }
            Some((det, aliases))
        }
        RelationType::Deduplicate(dedup) => {
            let (det, aliases) = normalize_semantics_relation(dedup.input.as_mut()?)?;
            if dedup.column_names.is_empty() && dedup.within_watermark != Some(true) {
                dedup.all_columns_as_keys = Some(true);
            }
            Some((det, aliases))
        }
        RelationType::Limit(limit) => normalize_semantics_relation(limit.input.as_mut()?),
        RelationType::Offset(offset) => normalize_semantics_relation(offset.input.as_mut()?),
        RelationType::Sort(sort) => {
            let (mut det, aliases) = normalize_semantics_relation(sort.input.as_mut()?)?;
            for order in &mut sort.order {
                det &= normalize_semantics_expression(order.child.as_mut()?, &aliases)?;
            }
            Some((det, aliases))
        }
        RelationType::Aggregate(aggregate) => {
            let (mut det, aliases) = normalize_semantics_relation(aggregate.input.as_mut()?)?;
            for expression in aggregate
                .grouping_expressions
                .iter_mut()
                .chain(aggregate.aggregate_expressions.iter_mut())
            {
                det &= normalize_semantics_expression(expression, &aliases)?;
            }
            Some((det, HashMap::new()))
        }
        RelationType::Project(project) => {
            let (mut det, aliases) = match project.input.as_mut() {
                Some(input) => normalize_semantics_relation(input)?,
                None => (true, HashMap::new()),
            };
            for expression in &mut project.expressions {
                det &= normalize_semantics_expression(expression, &aliases)?;
            }
            Some((det, HashMap::new()))
        }
        RelationType::Filter(filter) => {
            let (mut det, aliases) = normalize_semantics_relation(filter.input.as_mut()?)?;
            det &= normalize_semantics_expression(filter.condition.as_mut()?, &aliases)?;
            Some((det, aliases))
        }
        RelationType::Join(join) => {
            let (det_left, left_aliases) = normalize_semantics_relation(join.left.as_mut()?)?;
            let (det_right, right_aliases) = normalize_semantics_relation(join.right.as_mut()?)?;
            let mut join_aliases = HashMap::new();
            for (alias, target) in left_aliases {
                let mapped = if target.is_empty() {
                    "#0".to_owned()
                } else {
                    format!("#0.{target}")
                };
                join_aliases.insert(alias, mapped);
            }
            for (alias, target) in right_aliases {
                let mapped = if target.is_empty() {
                    "#1".to_owned()
                } else {
                    format!("#1.{target}")
                };
                join_aliases.insert(alias, mapped);
            }
            let mut det = det_left && det_right;
            if let Some(condition) = join.join_condition.as_mut() {
                det &= normalize_semantics_expression(condition, &join_aliases)?;
            }
            Some((det, join_aliases))
        }
        RelationType::SetOp(set_op) => {
            let (det_left, _) = normalize_semantics_relation(set_op.left_input.as_mut()?)?;
            let (det_right, _) = normalize_semantics_relation(set_op.right_input.as_mut()?)?;
            Some((det_left && det_right, HashMap::new()))
        }
        RelationType::Repartition(repart) => {
            normalize_semantics_relation(repart.input.as_mut()?)
        }
        RelationType::Drop(drop) => {
            let (det, aliases) = normalize_semantics_relation(drop.input.as_mut()?)?;
            drop.column_names.sort();
            Some((det, aliases))
        }
        RelationType::WithColumnsRenamed(renamed) => {
            let (det, aliases) = normalize_semantics_relation(renamed.input.as_mut()?)?;
            renamed.rename_columns_map.clear();
            renamed.renames.clear();
            Some((det, aliases))
        }
        RelationType::Sample(sample) => {
            let (det, aliases) = normalize_semantics_relation(sample.input.as_mut()?)?;
            // Unseeded sample is non-deterministic unless seed is explicitly set
            Some((det && sample.seed.is_some(), aliases))
        }
        _ => None,
    }
}

/// Normalizes a Connect expression in place.
/// Returns `Some(true)` if deterministic, `Some(false)` if unseeded non-deterministic,
/// or `None` if unsupported for canonicalization.
fn normalize_semantics_expression(
    expression: &mut proto::Expression,
    aliases: &HashMap<String, String>,
) -> Option<bool> {
    use proto::expression::ExprType as ExpressionType;

    expression.common = None;
    match expression.expr_type.as_mut()? {
        ExpressionType::Literal(_) => Some(true),
        ExpressionType::UnresolvedAttribute(attribute) => {
            attribute.plan_id = None;
            attribute.unparsed_identifier =
                rewrite_qualified_identifier(&attribute.unparsed_identifier, aliases);
            Some(true)
        }
        ExpressionType::Alias(alias) => {
            let mut inner = *alias.expr.take()?;
            let det = normalize_semantics_expression(&mut inner, aliases)?;
            // Catalyst's Alias.doCanonicalize drops cosmetic names and metadata;
            // unwrapping aligns aliased and unaliased expressions.
            *expression = inner;
            Some(det)
        }
        ExpressionType::UnresolvedFunction(function) => {
            if is_unseeded_random_proto(function) {
                return Some(false);
            }
            let mut det = true;
            for argument in &mut function.arguments {
                det &= normalize_semantics_expression(argument, aliases)?;
            }
            if !det {
                return Some(false);
            }
            canonicalize_proto_function(function);
            Some(true)
        }
        ExpressionType::Cast(cast) => {
            normalize_semantics_expression(cast.expr.as_mut()?, aliases)
        }
        _ => None,
    }
}

fn rewrite_qualified_identifier(identifier: &str, aliases: &HashMap<String, String>) -> String {
    let trimmed = identifier.trim();
    if let Some((qual, rest)) = trimmed.split_once('.') {
        let bare_qual = qual.trim_matches('`').to_ascii_lowercase();
        if let Some(mapped) = aliases.get(&bare_qual) {
            if mapped.is_empty() {
                return rest.to_owned();
            }
            return format!("{mapped}.{rest}");
        }
    }
    trimmed.to_owned()
}

fn is_unseeded_random_proto(function: &proto::expression::UnresolvedFunction) -> bool {
    if function.is_user_defined_function {
        return false;
    }
    let name = function.function_name.to_ascii_lowercase();
    match name.as_str() {
        "rand" | "randn" | "random" | "uuid" => function.arguments.is_empty(),
        "randstr" => function.arguments.len() < 2,
        "uniform" => function.arguments.len() < 3,
        _ => false,
    }
}

fn is_unseeded_random_name(name: &str, arg_count: usize) -> bool {
    match name.to_ascii_lowercase().as_str() {
        "rand" | "randn" | "random" | "uuid" => arg_count == 0,
        "randstr" => arg_count < 2,
        "uniform" => arg_count < 3,
        _ => false,
    }
}

fn is_nondeterministic_for_reorder(name: &str, arg_count: usize) -> bool {
    if is_unseeded_random_name(name, arg_count) {
        return true;
    }
    matches!(
        name.to_ascii_lowercase().as_str(),
        "monotonically_increasing_id"
            | "spark_partition_id"
            | "input_file_name"
            | "input_file_block_start"
            | "input_file_block_length"
            | "shuffle"
    )
}

fn canonical_proto_op_name(name: &str) -> String {
    match name.to_ascii_lowercase().as_str() {
        "==" => "=".to_owned(),
        "<>" => "!=".to_owned(),
        "eqnullsafe" => "<=>".to_owned(),
        "bitwiseand" => "&".to_owned(),
        "bitwiseor" => "|".to_owned(),
        "bitwisexor" => "^".to_owned(),
        "random" => "rand".to_owned(),
        other => other.to_owned(),
    }
}

/// Catalyst canonicalizes deterministic commutative/associative trees
/// (`and`, `or`, `+`, `*`, `&`, `|`, `^`), symmetric comparisons (`=`, `!=`, `<=>`),
/// and flips `>`/`>=` into `<`/`<=`.
fn canonicalize_proto_function(function: &mut proto::expression::UnresolvedFunction) {
    if function.is_user_defined_function || function.is_distinct {
        return;
    }
    let op = canonical_proto_op_name(&function.function_name);
    function.function_name = op.clone();
    if function.arguments.len() != 2 {
        return;
    }

    if !function
        .arguments
        .iter()
        .all(semantics_expression_is_reorderable)
    {
        return;
    }

    match op.as_str() {
        ">" => {
            function.function_name = "<".to_owned();
            function.arguments.swap(0, 1);
            return;
        }
        ">=" => {
            function.function_name = "<=".to_owned();
            function.arguments.swap(0, 1);
            return;
        }
        "=" | "!=" | "<=>" => {
            function
                .arguments
                .sort_by_key(|argument| argument.encode_to_vec());
            return;
        }
        "and" | "or" | "+" | "*" | "&" | "|" | "^" => {}
        _ => return,
    }

    let mut operands = Vec::new();
    if !collect_commutative_operands(function, &op, &mut operands) || operands.len() < 2 {
        return;
    }
    operands.sort_by_key(|operand| operand.encode_to_vec());

    let mut operands = operands.into_iter();
    let Some(mut expression) = operands.next() else {
        return;
    };
    for right in operands {
        let mut node = function.clone();
        node.arguments = vec![expression, right];
        expression = proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::UnresolvedFunction(node)),
        };
    }
    if let Some(proto::expression::ExprType::UnresolvedFunction(node)) = expression.expr_type {
        function.arguments = node.arguments;
    }
}

fn collect_commutative_operands(
    function: &proto::expression::UnresolvedFunction,
    operator: &str,
    operands: &mut Vec<proto::Expression>,
) -> bool {
    if canonical_proto_op_name(&function.function_name) == operator
        && !function.is_user_defined_function
        && !function.is_distinct
        && function.arguments.len() == 2
    {
        return function
            .arguments
            .iter()
            .all(|argument| match argument.expr_type.as_ref() {
                Some(proto::expression::ExprType::UnresolvedFunction(child))
                    if !child.is_user_defined_function
                        && !child.is_distinct
                        && child.arguments.len() == 2
                        && canonical_proto_op_name(&child.function_name) == operator =>
                {
                    collect_commutative_operands(child, operator, operands)
                }
                _ if semantics_expression_is_reorderable(argument) => {
                    operands.push(argument.clone());
                    true
                }
                _ => false,
            });
    }
    false
}

fn semantics_expression_is_reorderable(expression: &proto::Expression) -> bool {
    use proto::expression::ExprType as ExpressionType;

    match expression.expr_type.as_ref() {
        Some(ExpressionType::Literal(_)) | Some(ExpressionType::UnresolvedAttribute(_)) => true,
        Some(ExpressionType::Alias(alias)) => alias
            .expr
            .as_deref()
            .is_some_and(semantics_expression_is_reorderable),
        Some(ExpressionType::Cast(cast)) => cast
            .expr
            .as_deref()
            .is_some_and(semantics_expression_is_reorderable),
        Some(ExpressionType::UnresolvedFunction(function)) => {
            !function.is_user_defined_function
                && !function.is_distinct
                && !is_nondeterministic_for_reorder(
                    &function.function_name,
                    function.arguments.len(),
                )
                && function
                    .arguments
                    .iter()
                    .all(semantics_expression_is_reorderable)
        }
        _ => false,
    }
}

enum LogicalPlanKey {
    Canonical(String),
    NonDeterministic,
    Unsupported,
}

fn canonical_logical_plan_key(plan: &datafusion::logical_expr::LogicalPlan) -> LogicalPlanKey {
    match canonicalize_lp(plan) {
        Some((true, key, _)) => LogicalPlanKey::Canonical(key),
        Some((false, _, _)) => LogicalPlanKey::NonDeterministic,
        None => LogicalPlanKey::Unsupported,
    }
}

fn canonicalize_lp(
    plan: &datafusion::logical_expr::LogicalPlan,
) -> Option<(bool, String, HashMap<String, String>)> {
    use datafusion::logical_expr::LogicalPlan;

    match plan {
        LogicalPlan::SubqueryAlias(sa) => {
            let (det, key, mut aliases) = canonicalize_lp(&sa.input)?;
            aliases.insert(sa.alias.table().to_ascii_lowercase(), String::new());
            Some((det, key, aliases))
        }
        LogicalPlan::Projection(proj) => {
            let (mut det, child_key, aliases) = canonicalize_lp(&proj.input)?;
            let mut exprs = Vec::with_capacity(proj.expr.len());
            for expr in &proj.expr {
                let (e_det, e_key) = canonicalize_df_expr(expr, &aliases, true)?;
                det &= e_det;
                exprs.push(e_key);
            }
            Some((det, format!("Proj([{}], {child_key})", exprs.join(",")), HashMap::new()))
        }
        LogicalPlan::Filter(filter) => {
            let (mut det, child_key, aliases) = canonicalize_lp(&filter.input)?;
            let (e_det, pred) = canonicalize_df_expr(&filter.predicate, &aliases, false)?;
            det &= e_det;
            Some((det, format!("Filter({pred}, {child_key})"), aliases))
        }
        LogicalPlan::Aggregate(agg) => {
            let (mut det, child_key, aliases) = canonicalize_lp(&agg.input)?;
            let mut groups = Vec::with_capacity(agg.group_expr.len());
            for expr in &agg.group_expr {
                let (e_det, e_key) = canonicalize_df_expr(expr, &aliases, true)?;
                det &= e_det;
                groups.push(e_key);
            }
            let mut aggrs = Vec::with_capacity(agg.aggr_expr.len());
            for expr in &agg.aggr_expr {
                let (e_det, e_key) = canonicalize_df_expr(expr, &aliases, true)?;
                det &= e_det;
                aggrs.push(e_key);
            }
            Some((
                det,
                format!("Agg([{}], [{}], {child_key})", groups.join(","), aggrs.join(",")),
                HashMap::new(),
            ))
        }
        LogicalPlan::Sort(sort) => {
            let (mut det, child_key, aliases) = canonicalize_lp(&sort.input)?;
            let mut items = Vec::with_capacity(sort.expr.len());
            for item in &sort.expr {
                let (e_det, e_key) = canonicalize_df_expr(&item.expr, &aliases, false)?;
                det &= e_det;
                items.push(format!("{e_key}:{}:{}", item.asc, item.nulls_first));
            }
            Some((det, format!("Sort([{}], {:?}, {child_key})", items.join(","), sort.fetch), aliases))
        }
        LogicalPlan::Limit(limit) => {
            let (det, child_key, aliases) = canonicalize_lp(&limit.input)?;
            Some((det, format!("Limit({:?}, {:?}, {child_key})", limit.skip, limit.fetch), aliases))
        }
        LogicalPlan::Distinct(distinct) => match distinct {
            datafusion::logical_expr::Distinct::All(input) => {
                let (det, child_key, aliases) = canonicalize_lp(input)?;
                Some((det, format!("DistinctAll({child_key})"), aliases))
            }
            datafusion::logical_expr::Distinct::On(on) => {
                let (mut det, child_key, aliases) = canonicalize_lp(&on.input)?;
                let mut keys = Vec::with_capacity(on.on_expr.len());
                for expr in &on.on_expr {
                    let (e_det, e_key) = canonicalize_df_expr(expr, &aliases, false)?;
                    det &= e_det;
                    keys.push(e_key);
                }
                Some((det, format!("DistinctOn([{}], {child_key})", keys.join(",")), aliases))
            }
        },
        LogicalPlan::Join(join) => {
            let (det_l, key_l, left_aliases) = canonicalize_lp(&join.left)?;
            let (det_r, key_r, right_aliases) = canonicalize_lp(&join.right)?;
            let mut join_aliases = HashMap::new();
            for (alias, target) in left_aliases {
                join_aliases.insert(
                    alias,
                    if target.is_empty() { "#0".to_owned() } else { format!("#0.{target}") },
                );
            }
            for (alias, target) in right_aliases {
                join_aliases.insert(
                    alias,
                    if target.is_empty() { "#1".to_owned() } else { format!("#1.{target}") },
                );
            }
            let mut det = det_l && det_r;
            let mut on_keys = Vec::with_capacity(join.on.len());
            for (l, r) in &join.on {
                let (dl, kl) = canonicalize_df_expr(l, &join_aliases, false)?;
                let (dr, kr) = canonicalize_df_expr(r, &join_aliases, false)?;
                det &= dl && dr;
                on_keys.push(format!("{kl}={kr}"));
            }
            on_keys.sort();
            let filter_key = match &join.filter {
                Some(expr) => {
                    let (df, kf) = canonicalize_df_expr(expr, &join_aliases, false)?;
                    det &= df;
                    kf
                }
                None => String::new(),
            };
            Some((
                det,
                format!(
                    "Join({:?}, {:?}, [{}], {filter_key}, {key_l}, {key_r})",
                    join.join_type,
                    join.null_equality,
                    on_keys.join(",")
                ),
                join_aliases,
            ))
        }
        LogicalPlan::Union(union) => {
            let mut det = true;
            let mut parts = Vec::with_capacity(union.inputs.len());
            for input in &union.inputs {
                let (di, ki, _) = canonicalize_lp(input)?;
                det &= di;
                parts.push(ki);
            }
            Some((det, format!("Union([{}])", parts.join(",")), HashMap::new()))
        }
        LogicalPlan::EmptyRelation(empty) => Some((
            true,
            format!("Empty({}, {})", empty.produce_one_row, empty.schema.fields().len()),
            HashMap::new(),
        )),
        LogicalPlan::Values(values) => {
            let mut det = true;
            let mut rows = Vec::with_capacity(values.values.len());
            let empty_aliases = HashMap::new();
            for row in &values.values {
                let mut cols = Vec::with_capacity(row.len());
                for expr in row {
                    let (de, ke) = canonicalize_df_expr(expr, &empty_aliases, false)?;
                    det &= de;
                    cols.push(ke);
                }
                rows.push(format!("[{}]", cols.join(",")));
            }
            Some((det, format!("Values([{}])", rows.join(",")), HashMap::new()))
        }
        LogicalPlan::Extension(ext) => {
            let mut det = true;
            let mut inputs = Vec::new();
            for input in ext.node.inputs() {
                let (di, ki, _) = canonicalize_lp(input)?;
                det &= di;
                inputs.push(ki);
            }
            let desc = format!("{:?}", ext.node);
            Some((det, format!("Ext({desc}, [{}])", inputs.join(",")), HashMap::new()))
        }
        LogicalPlan::TableScan(scan) => {
            // Avoid equating distinct anonymous in-memory tables if the provider has no stable name.
            let name = scan.table_name.to_string();
            if name.is_empty() {
                return None;
            }
            let mut det = true;
            let empty_aliases = HashMap::new();
            let mut filters = Vec::with_capacity(scan.filters.len());
            for expr in &scan.filters {
                let (de, ke) = canonicalize_df_expr(expr, &empty_aliases, false)?;
                det &= de;
                filters.push(ke);
            }
            filters.sort();
            Some((
                det,
                format!(
                    "Scan({name}, {:?}, [{}], {:?})",
                    scan.projection,
                    filters.join(","),
                    scan.fetch
                ),
                HashMap::new(),
            ))
        }
        _ => None,
    }
}

fn canonicalize_df_expr(
    expr: &datafusion::logical_expr::Expr,
    aliases: &HashMap<String, String>,
    strip_top_alias: bool,
) -> Option<(bool, String)> {
    use datafusion::logical_expr::{Expr, Operator};

    match expr {
        Expr::Alias(alias) => {
            if strip_top_alias {
                canonicalize_df_expr(&alias.expr, aliases, true)
            } else {
                // Cosmetic alias inside an expression tree is also ignored in Catalyst.
                canonicalize_df_expr(&alias.expr, aliases, false)
            }
        }
        Expr::Column(col) => {
            let qual = col
                .relation
                .as_ref()
                .map(|r| {
                    let lower = r.table().to_ascii_lowercase();
                    aliases.get(&lower).cloned().unwrap_or(lower)
                })
                .unwrap_or_default();
            let name = col.name.to_ascii_lowercase();
            let full = if qual.is_empty() {
                name
            } else {
                format!("{qual}.{name}")
            };
            Some((true, format!("Col({full})")))
        }
        Expr::Literal(val, _) => Some((true, format!("Lit({val:?})"))),
        Expr::Cast(cast) => {
            let (det, inner) = canonicalize_df_expr(&cast.expr, aliases, false)?;
            Some((det, format!("Cast({inner}, {:?})", cast.field.data_type())))
        }
        Expr::TryCast(cast) => {
            let (det, inner) = canonicalize_df_expr(&cast.expr, aliases, false)?;
            Some((det, format!("TryCast({inner}, {:?})", cast.field.data_type())))
        }
        Expr::Not(inner) => {
            let (det, k) = canonicalize_df_expr(inner, aliases, false)?;
            Some((det, format!("Not({k})")))
        }
        Expr::Negative(inner) => {
            let (det, k) = canonicalize_df_expr(inner, aliases, false)?;
            Some((det, format!("Neg({k})")))
        }
        Expr::IsNull(inner) => {
            let (det, k) = canonicalize_df_expr(inner, aliases, false)?;
            Some((det, format!("IsNull({k})")))
        }
        Expr::IsNotNull(inner) => {
            let (det, k) = canonicalize_df_expr(inner, aliases, false)?;
            Some((det, format!("IsNotNull({k})")))
        }
        Expr::BinaryExpr(bin) => {
            let (dl, kl) = canonicalize_df_expr(&bin.left, aliases, false)?;
            let (dr, kr) = canonicalize_df_expr(&bin.right, aliases, false)?;
            if !dl || !dr {
                return Some((false, String::new()));
            }
            match bin.op {
                Operator::Gt => Some((true, format!("Bin(Lt, {kr}, {kl})"))),
                Operator::GtEq => Some((true, format!("Bin(LtEq, {kr}, {kl})"))),
                Operator::Eq
                | Operator::NotEq
                | Operator::IsDistinctFrom
                | Operator::IsNotDistinctFrom => {
                    let (a, b) = if kl <= kr { (kl, kr) } else { (kr, kl) };
                    Some((true, format!("Bin({:?}, {a}, {b})", bin.op)))
                }
                Operator::And
                | Operator::Or
                | Operator::Plus
                | Operator::Multiply
                | Operator::BitwiseAnd
                | Operator::BitwiseOr
                | Operator::BitwiseXor => {
                    let mut operands = Vec::new();
                    if !collect_df_commutative_operands(expr, bin.op, aliases, &mut operands)? {
                        return Some((false, String::new()));
                    }
                    operands.sort();
                    Some((true, format!("Comm({:?}, [{}])", bin.op, operands.join(","))))
                }
                op => Some((true, format!("Bin({op:?}, {kl}, {kr})"))),
            }
        }
        Expr::ScalarFunction(func) => {
            let name = func.name().to_ascii_lowercase();
            if is_unseeded_random_name(&name, func.args.len()) {
                return Some((false, String::new()));
            }
            let mut det = true;
            let mut args = Vec::with_capacity(func.args.len());
            for arg in &func.args {
                let (da, ka) = canonicalize_df_expr(arg, aliases, false)?;
                det &= da;
                args.push(ka);
            }
            Some((det, format!("Fn({name}, [{}])", args.join(","))))
        }
        Expr::AggregateFunction(agg) => {
            let name = agg.func.name().to_ascii_lowercase();
            let mut det = true;
            let mut args = Vec::with_capacity(agg.params.args.len());
            for arg in &agg.params.args {
                let (da, ka) = canonicalize_df_expr(arg, aliases, false)?;
                det &= da;
                args.push(ka);
            }
            let filter_key = match &agg.params.filter {
                Some(f) => {
                    let (df, kf) = canonicalize_df_expr(f, aliases, false)?;
                    det &= df;
                    kf
                }
                None => String::new(),
            };
            Some((
                det,
                format!(
                    "Aggr({name}, {}, [{}], {filter_key})",
                    agg.params.distinct,
                    args.join(",")
                ),
            ))
        }
        Expr::Case(case) => {
            let mut det = true;
            let base = match &case.expr {
                Some(e) => {
                    let (de, ke) = canonicalize_df_expr(e, aliases, false)?;
                    det &= de;
                    ke
                }
                None => String::new(),
            };
            let mut branches = Vec::with_capacity(case.when_then_expr.len());
            for (w, t) in &case.when_then_expr {
                let (dw, kw) = canonicalize_df_expr(w, aliases, false)?;
                let (dt, kt) = canonicalize_df_expr(t, aliases, false)?;
                det &= dw && dt;
                branches.push(format!("{kw}=>{kt}"));
            }
            let else_k = match &case.else_expr {
                Some(e) => {
                    let (de, ke) = canonicalize_df_expr(e, aliases, false)?;
                    det &= de;
                    ke
                }
                None => String::new(),
            };
            Some((det, format!("Case({base}, [{}], {else_k})", branches.join(","))))
        }
        Expr::InList(in_list) => {
            let (mut det, target) = canonicalize_df_expr(&in_list.expr, aliases, false)?;
            let mut list = Vec::with_capacity(in_list.list.len());
            for item in &in_list.list {
                let (di, ki) = canonicalize_df_expr(item, aliases, false)?;
                det &= di;
                list.push(ki);
            }
            list.sort();
            Some((det, format!("InList({}, {target}, [{}])", in_list.negated, list.join(","))))
        }
        Expr::Between(between) => {
            let (de, ke) = canonicalize_df_expr(&between.expr, aliases, false)?;
            let (dl, kl) = canonicalize_df_expr(&between.low, aliases, false)?;
            let (dh, kh) = canonicalize_df_expr(&between.high, aliases, false)?;
            Some((de && dl && dh, format!("Between({}, {ke}, {kl}, {kh})", between.negated)))
        }
        _ => None,
    }
}

fn collect_df_commutative_operands(
    expr: &datafusion::logical_expr::Expr,
    op: datafusion::logical_expr::Operator,
    aliases: &HashMap<String, String>,
    operands: &mut Vec<String>,
) -> Option<bool> {
    use datafusion::logical_expr::Expr;
    match expr {
        Expr::BinaryExpr(bin) if bin.op == op => {
            let l = collect_df_commutative_operands(&bin.left, op, aliases, operands)?;
            let r = collect_df_commutative_operands(&bin.right, op, aliases, operands)?;
            Some(l && r)
        }
        Expr::Alias(alias) => collect_df_commutative_operands(&alias.expr, op, aliases, operands),
        _ => {
            let (det, key) = canonicalize_df_expr(expr, aliases, false)?;
            if !det {
                return Some(false);
            }
            operands.push(key);
            Some(true)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{SparkConnectServer, default_spark_config_value, proto};
    use std::collections::HashMap;
    use tonic::Request;

    #[test]
    fn cached_local_upload_requires_valid_crc_hash_and_session_ownership() {
        use sha2::{Digest, Sha256};
        let bytes = b"session-owned payload";
        let hash = Sha256::digest(bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let name = format!("cache/{hash}");
        let session = crate::ConnectSession::new();
        let chunk = |data: &[u8], valid: bool| proto::add_artifacts_request::ArtifactChunk {
            data: data.to_vec(),
            crc: i64::from(crc32fast::hash(data)) + if valid { 0 } else { 1 },
        };
        let mut bad = super::ArtifactUpload::new(name.clone(), "test").unwrap();
        bad.write(&chunk(bytes, false)).unwrap();
        assert!(!bad.finish(&session).unwrap().is_crc_successful);
        assert!(!session.local_relation_artifacts.contains(&hash));
        let mut upload = super::ArtifactUpload::new(name.clone(), "test").unwrap();
        upload.write(&chunk(&bytes[..5], true)).unwrap();
        upload.write(&chunk(&bytes[5..], true)).unwrap();
        assert!(upload.finish(&session).unwrap().is_crc_successful);
        assert!(session.local_relation_artifacts.contains(&hash));
        assert!(
            !crate::ConnectSession::new()
                .local_relation_artifacts
                .contains(&hash)
        );
        let mut bad_hash = super::ArtifactUpload::new(name, "test").unwrap();
        bad_hash.write(&chunk(b"different", true)).unwrap();
        assert!(bad_hash.finish(&session).is_err());
        assert!(super::ArtifactUpload::new("cache/../escape".into(), "test").is_err());
    }

    fn config_request(operation: proto::config_request::operation::OpType) -> proto::ConfigRequest {
        proto::ConfigRequest {
            session_id: "unset-test".into(),
            client_observed_server_side_session_id: None,
            user_context: None,
            operation: Some(proto::config_request::Operation {
                op_type: Some(operation),
            }),
            client_type: None,
        }
    }

    #[tokio::test]
    async fn unset_restores_modifiable_native_spark_config_defaults() {
        use proto::config_request::operation::OpType;

        let server = SparkConnectServer::new();
        let keys = [
            "spark.sql.ansi.enabled",
            "spark.sql.caseSensitive",
            "spark.sql.session.timeZone",
            "spark.sql.legacy.lpadRpadAlwaysReturnString",
        ];
        let defaults = keys
            .iter()
            .map(|key| (key.to_string(), default_spark_config_value(key).unwrap()))
            .collect::<HashMap<_, _>>();

        let set = proto::config_request::Set {
            pairs: keys
                .iter()
                .map(|key| proto::KeyValue {
                    key: key.to_string(),
                    value: Some(
                        match *key {
                            "spark.sql.ansi.enabled" => "false",
                            "spark.sql.caseSensitive" => "true",
                            "spark.sql.session.timeZone" => "America/Los_Angeles",
                            _ => "true",
                        }
                        .to_string(),
                    ),
                })
                .collect(),
            silent: None,
        };
        proto::spark_connect_service_server::SparkConnectService::config(
            &server,
            Request::new(config_request(OpType::Set(set))),
        )
        .await
        .unwrap();

        let unset = proto::config_request::Unset {
            keys: keys.iter().map(|key| key.to_string()).collect(),
        };
        proto::spark_connect_service_server::SparkConnectService::config(
            &server,
            Request::new(config_request(OpType::Unset(unset))),
        )
        .await
        .unwrap();

        let get = proto::config_request::Get {
            keys: keys.iter().map(|key| key.to_string()).collect(),
        };
        let response = proto::spark_connect_service_server::SparkConnectService::config(
            &server,
            Request::new(config_request(OpType::Get(get))),
        )
        .await
        .unwrap()
        .into_inner();
        for pair in response.pairs {
            assert_eq!(pair.value.as_ref(), defaults.get(&pair.key));
        }

        let modifiable = proto::config_request::IsModifiable {
            keys: vec!["spark.sql.caseSensitive".into()],
        };
        let response = proto::spark_connect_service_server::SparkConnectService::config(
            &server,
            Request::new(config_request(OpType::IsModifiable(modifiable))),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(response.pairs[0].value.as_deref(), Some("true"));
    }

    fn sql_plan(query: &str) -> proto::Plan {
        relation_plan(proto::relation::RelType::Sql(proto::Sql {
            query: query.into(),
            ..Default::default()
        }))
    }

    fn relation_plan(rel_type: proto::relation::RelType) -> proto::Plan {
        proto::Plan {
            op_type: Some(proto::plan::OpType::Root(proto::Relation {
                common: None,
                rel_type: Some(rel_type),
            })),
        }
    }

    async fn analyze(
        server: &SparkConnectServer,
        analyze: proto::analyze_plan_request::Analyze,
    ) -> proto::analyze_plan_response::Result {
        use proto::spark_connect_service_server::SparkConnectService;
        server
            .analyze_plan(Request::new(proto::AnalyzePlanRequest {
                session_id: "analyze-test".into(),
                analyze: Some(analyze),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner()
            .result
            .unwrap()
    }

    #[tokio::test]
    async fn same_semantics_distinguishes_ranges_with_different_values() {
        use proto::analyze_plan_request::{Analyze, SameSemantics, SemanticHash};
        use proto::analyze_plan_response::Result;

        let server = SparkConnectServer::new();
        let range = |end| {
            relation_plan(proto::relation::RelType::Range(proto::Range {
                start: Some(0),
                end,
                step: 1,
                num_partitions: Some(1),
            }))
        };
        let target = range(3);
        let other = range(4);

        let Result::SameSemantics(same) = analyze(
            &server,
            Analyze::SameSemantics(SameSemantics {
                target_plan: Some(target.clone()),
                other_plan: Some(other.clone()),
            }),
        )
        .await
        else {
            panic!("sameSemantics response expected");
        };
        assert!(
            !same.result,
            "ranges with different values are not equivalent"
        );

        let Result::SameSemantics(same) = analyze(
            &server,
            Analyze::SameSemantics(SameSemantics {
                target_plan: Some(target.clone()),
                other_plan: Some(target.clone()),
            }),
        )
        .await
        else {
            panic!("sameSemantics response expected");
        };
        assert!(same.result, "identical range plans are equivalent");

        let Result::SemanticHash(target_hash) = analyze(
            &server,
            Analyze::SemanticHash(SemanticHash {
                plan: Some(target.clone()),
            }),
        )
        .await
        else {
            panic!("semanticHash response expected");
        };
        let Result::SemanticHash(other_hash) = analyze(
            &server,
            Analyze::SemanticHash(SemanticHash { plan: Some(target) }),
        )
        .await
        else {
            panic!("semanticHash response expected");
        };
        assert_eq!(target_hash.result, other_hash.result);
    }

    #[tokio::test]
    async fn same_semantics_normalizes_simple_join_ids_and_preserves_join_type() {
        use proto::analyze_plan_request::{Analyze, SameSemantics, SemanticHash};
        use proto::analyze_plan_response::Result;

        let server = SparkConnectServer::new();
        let range = |end, plan_id| proto::Relation {
            common: Some(proto::RelationCommon {
                plan_id: Some(plan_id),
                ..Default::default()
            }),
            rel_type: Some(proto::relation::RelType::Range(proto::Range {
                start: Some(0),
                end,
                step: 1,
                num_partitions: Some(1),
            })),
        };
        let alias_input = |name: &str, end, source_id, project_id| proto::Relation {
            common: Some(proto::RelationCommon {
                plan_id: Some(project_id),
                ..Default::default()
            }),
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(range(end, source_id))),
                    expressions: vec![proto::Expression {
                        common: None,
                        expr_type: Some(proto::expression::ExprType::Alias(Box::new(
                            proto::expression::Alias {
                                expr: Some(Box::new(proto::Expression {
                                    common: None,
                                    expr_type: Some(
                                        proto::expression::ExprType::UnresolvedAttribute(
                                            proto::expression::UnresolvedAttribute {
                                                unparsed_identifier: "id".into(),
                                                plan_id: Some(source_id),
                                                ..Default::default()
                                            },
                                        ),
                                    ),
                                })),
                                name: vec![name.to_owned()],
                                ..Default::default()
                            },
                        ))),
                    }],
                    ..Default::default()
                },
            ))),
        };
        let attribute = |name: &str, plan_id| proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
                proto::expression::UnresolvedAttribute {
                    unparsed_identifier: name.into(),
                    plan_id: Some(plan_id),
                    ..Default::default()
                },
            )),
        };
        let join_plan = |left_end, right_end, left_id, right_id, join_type, reverse| {
            let (left_input, right_input, left_name, right_name, left_project_id, right_project_id) =
                if reverse {
                    (
                        alias_input("right_id", right_end, right_id, right_id + 1000),
                        alias_input("left_id", left_end, left_id, left_id + 1000),
                        "right_id",
                        "left_id",
                        right_id + 1000,
                        left_id + 1000,
                    )
                } else {
                    (
                        alias_input("left_id", left_end, left_id, left_id + 1000),
                        alias_input("right_id", right_end, right_id, right_id + 1000),
                        "left_id",
                        "right_id",
                        left_id + 1000,
                        right_id + 1000,
                    )
                };
            let condition = proto::Expression {
                common: None,
                expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
                    proto::expression::UnresolvedFunction {
                        function_name: "=".into(),
                        arguments: vec![
                            attribute(left_name, left_project_id),
                            attribute(right_name, right_project_id),
                        ],
                        ..Default::default()
                    },
                )),
            };
            relation_plan(proto::relation::RelType::Join(Box::new(proto::Join {
                left: Some(Box::new(left_input)),
                right: Some(Box::new(right_input)),
                join_condition: Some(condition),
                join_type,
                ..Default::default()
            })))
        };

        let target = join_plan(8, 8, 101, 202, 1, false);
        let aliases_and_ids = join_plan(8, 8, 303, 404, 1, false);
        let swapped_inputs = join_plan(8, 8, 505, 606, 1, true);

        async fn assert_same(server: &SparkConnectServer, target: proto::Plan, other: proto::Plan) {
            let Result::SameSemantics(same) = analyze(
                server,
                Analyze::SameSemantics(SameSemantics {
                    target_plan: Some(target.clone()),
                    other_plan: Some(other.clone()),
                }),
            )
            .await
            else {
                panic!("sameSemantics response expected");
            };
            assert!(same.result, "equivalent simple joins should match");
            let Result::SemanticHash(target_hash) = analyze(
                server,
                Analyze::SemanticHash(SemanticHash { plan: Some(target) }),
            )
            .await
            else {
                panic!("semanticHash response expected");
            };
            let Result::SemanticHash(other_hash) = analyze(
                server,
                Analyze::SemanticHash(SemanticHash { plan: Some(other) }),
            )
            .await
            else {
                panic!("semanticHash response expected");
            };
            assert_eq!(target_hash.result, other_hash.result);
        }

        assert_same(&server, target.clone(), aliases_and_ids).await;
        assert_same(&server, target.clone(), swapped_inputs).await;

        let different_type = join_plan(8, 8, 707, 808, 3, false);
        let Result::SameSemantics(same) = analyze(
            &server,
            Analyze::SameSemantics(SameSemantics {
                target_plan: Some(target.clone()),
                other_plan: Some(different_type),
            }),
        )
        .await
        else {
            panic!("sameSemantics response expected");
        };
        assert!(!same.result, "inner and left joins are not equivalent");

        let different_range = join_plan(8, 9, 909, 1001, 1, false);
        let Result::SameSemantics(same) = analyze(
            &server,
            Analyze::SameSemantics(SameSemantics {
                target_plan: Some(target),
                other_plan: Some(different_range),
            }),
        )
        .await
        else {
            panic!("sameSemantics response expected");
        };
        assert!(!same.result, "join child ranges remain part of semantics");
    }

    #[tokio::test]
    async fn same_semantics_normalizes_simple_projection_aliases_and_plan_ids() {
        use proto::analyze_plan_request::{Analyze, SameSemantics, SemanticHash};
        use proto::analyze_plan_response::Result;

        let server = SparkConnectServer::new();
        let projected = |name: &str, source_id, project_id, reference_id| {
            let source = proto::Relation {
                common: Some(proto::RelationCommon {
                    source_info: format!("source-{source_id}"),
                    plan_id: Some(source_id),
                    origin: None,
                }),
                rel_type: Some(proto::relation::RelType::Range(proto::Range {
                    start: Some(0),
                    end: 5,
                    step: 1,
                    num_partitions: Some(1),
                })),
            };
            let attribute = proto::Expression {
                common: Some(proto::ExpressionCommon::default()),
                expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
                    proto::expression::UnresolvedAttribute {
                        unparsed_identifier: "id".into(),
                        plan_id: Some(reference_id),
                        is_metadata_column: None,
                    },
                )),
            };
            let alias = proto::Expression {
                common: Some(proto::ExpressionCommon::default()),
                expr_type: Some(proto::expression::ExprType::Alias(Box::new(
                    proto::expression::Alias {
                        expr: Some(Box::new(attribute)),
                        name: vec![name.into()],
                        metadata: Some(format!("{{\"display\":\"{name}\"}}")),
                    },
                ))),
            };
            proto::Plan {
                op_type: Some(proto::plan::OpType::Root(proto::Relation {
                    common: Some(proto::RelationCommon {
                        source_info: format!("project-{project_id}"),
                        plan_id: Some(project_id),
                        origin: None,
                    }),
                    rel_type: Some(proto::relation::RelType::Project(Box::new(
                        proto::Project {
                            input: Some(Box::new(source)),
                            expressions: vec![alias],
                        },
                    ))),
                })),
            }
        };

        let target = projected("left_name", 101, 201, 101);
        let other = projected("right_name", 102, 202, 102);
        let Result::SameSemantics(result) = analyze(
            &server,
            Analyze::SameSemantics(SameSemantics {
                target_plan: Some(target.clone()),
                other_plan: Some(other.clone()),
            }),
        )
        .await
        else {
            panic!("sameSemantics response expected");
        };
        assert!(
            result.result,
            "cosmetic aliases and plan IDs should be canonicalized"
        );

        let Result::SemanticHash(target_hash) = analyze(
            &server,
            Analyze::SemanticHash(SemanticHash { plan: Some(target) }),
        )
        .await
        else {
            panic!("semanticHash response expected");
        };
        let Result::SemanticHash(other_hash) = analyze(
            &server,
            Analyze::SemanticHash(SemanticHash { plan: Some(other) }),
        )
        .await
        else {
            panic!("semanticHash response expected");
        };
        assert_eq!(
            target_hash.result, other_hash.result,
            "same-semantics plans must have the same semantic hash"
        );
    }

    #[tokio::test]
    async fn same_semantics_canonicalizes_deterministic_and_or_operands() {
        use proto::analyze_plan_request::{Analyze, SameSemantics, SemanticHash};
        use proto::analyze_plan_response::Result;

        let server = SparkConnectServer::new();
        let function = |name: &str, arguments| proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
                proto::expression::UnresolvedFunction {
                    function_name: name.into(),
                    arguments,
                    ..Default::default()
                },
            )),
        };
        let attribute = || proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
                proto::expression::UnresolvedAttribute {
                    unparsed_identifier: "id".into(),
                    ..Default::default()
                },
            )),
        };
        let literal = |value| proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::Literal(
                proto::expression::Literal {
                    literal_type: Some(proto::expression::literal::LiteralType::Integer(value)),
                    ..Default::default()
                },
            )),
        };
        let predicate =
            |operator: &str, value| function(operator, vec![attribute(), literal(value)]);
        let filtered_range = |condition| {
            relation_plan(proto::relation::RelType::Filter(Box::new(proto::Filter {
                input: Some(Box::new(proto::Relation {
                    common: None,
                    rel_type: Some(proto::relation::RelType::Range(proto::Range {
                        start: Some(0),
                        end: 10,
                        step: 1,
                        num_partitions: Some(1),
                    })),
                })),
                condition: Some(condition),
            })))
        };

        async fn assert_equivalent(
            server: &SparkConnectServer,
            target: proto::Plan,
            other: proto::Plan,
        ) {
            let Result::SameSemantics(same) = analyze(
                server,
                Analyze::SameSemantics(SameSemantics {
                    target_plan: Some(target.clone()),
                    other_plan: Some(other.clone()),
                }),
            )
            .await
            else {
                panic!("sameSemantics response expected");
            };
            assert!(same.result, "commutative deterministic plans should match");

            let Result::SemanticHash(target_hash) = analyze(
                server,
                Analyze::SemanticHash(SemanticHash { plan: Some(target) }),
            )
            .await
            else {
                panic!("semanticHash response expected");
            };
            let Result::SemanticHash(other_hash) = analyze(
                server,
                Analyze::SemanticHash(SemanticHash { plan: Some(other) }),
            )
            .await
            else {
                panic!("semanticHash response expected");
            };
            assert_eq!(target_hash.result, other_hash.result);
        }

        let and_ab = function("and", vec![predicate(">", 1), predicate("<", 8)]);
        let and_ba = function("and", vec![predicate("<", 8), predicate(">", 1)]);
        assert_equivalent(&server, filtered_range(and_ab), filtered_range(and_ba)).await;

        let or_ab = function("or", vec![predicate(">", 1), predicate("<", 8)]);
        let or_ba = function("or", vec![predicate("<", 8), predicate(">", 1)]);
        assert_equivalent(&server, filtered_range(or_ab), filtered_range(or_ba)).await;

        let and_left = function(
            "and",
            vec![
                function("and", vec![predicate(">", 1), predicate("<", 8)]),
                predicate("!=", 5),
            ],
        );
        let and_right = function(
            "and",
            vec![
                predicate("!=", 5),
                function("and", vec![predicate("<", 8), predicate(">", 1)]),
            ],
        );
        assert_equivalent(&server, filtered_range(and_left), filtered_range(and_right)).await;

        let random = function("rand", Vec::new());
        let random_predicate = function(">", vec![random, literal(0)]);
        let ordered = filtered_range(function(
            "and",
            vec![random_predicate.clone(), predicate(">", 1)],
        ));
        let reversed = filtered_range(function("and", vec![predicate(">", 1), random_predicate]));
        let Result::SameSemantics(same) = analyze(
            &server,
            Analyze::SameSemantics(SameSemantics {
                target_plan: Some(ordered),
                other_plan: Some(reversed),
            }),
        )
        .await
        else {
            panic!("sameSemantics response expected");
        };
        assert!(
            !same.result,
            "unknown/non-deterministic calls keep input order"
        );
    }

    #[tokio::test]
    async fn analyze_schema_tree_string_and_is_local_follow_spark() {
        use proto::analyze_plan_request::{Analyze, IsLocal, Schema, TreeString};
        use proto::analyze_plan_response::Result;
        use proto::data_type::Kind;

        let server = SparkConnectServer::new();
        let plan = sql_plan("SELECT 14 AS age, CAST(NULL AS STRING) AS name");
        let Result::Schema(schema) = analyze(
            &server,
            Analyze::Schema(Schema {
                plan: Some(plan.clone()),
            }),
        )
        .await
        else {
            panic!("schema response expected");
        };
        let Some(Kind::Struct(fields)) = schema.schema.unwrap().kind else {
            panic!("struct schema expected");
        };
        let fields = fields
            .fields
            .iter()
            .map(|field| {
                (
                    field.name.as_str(),
                    matches!(
                        field.data_type.as_ref().unwrap().kind,
                        Some(Kind::Integer(_)) | Some(Kind::String(_))
                    ),
                    field.nullable,
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(fields, [("age", true, false), ("name", true, true)]);

        let Result::TreeString(tree) = analyze(
            &server,
            Analyze::TreeString(TreeString {
                plan: Some(plan.clone()),
                level: None,
            }),
        )
        .await
        else {
            panic!("tree string response expected");
        };
        assert_eq!(
            tree.tree_string,
            "root\n |-- age: integer (nullable = false)\n |-- name: string (nullable = true)\n"
        );

        for (plan, expected) in [
            (plan, false),
            (
                relation_plan(proto::relation::RelType::Range(proto::Range {
                    end: 10,
                    step: 1,
                    ..Default::default()
                })),
                false,
            ),
            (
                relation_plan(proto::relation::RelType::LocalRelation(
                    proto::LocalRelation::default(),
                )),
                true,
            ),
            (sql_plan("SHOW TABLES"), true),
            (sql_plan("  (SELECT 1)"), false),
        ] {
            let Result::IsLocal(local) = analyze(
                &server,
                Analyze::IsLocal(IsLocal {
                    plan: Some(plan.clone()),
                }),
            )
            .await
            else {
                panic!("isLocal response expected");
            };
            assert_eq!(local.is_local, expected, "{plan:?}");
        }
    }

    #[tokio::test]
    async fn analyze_and_execute_accept_zstd_compressed_plans() {
        use prost::Message as _;
        use proto::analyze_plan_request::{
            Analyze, Explain, InputFiles, IsLocal, IsStreaming, SameSemantics, Schema,
            SemanticHash, TreeString,
        };
        use proto::analyze_plan_response::Result;
        use proto::spark_connect_service_server::SparkConnectService;
        use tokio_stream::StreamExt;

        let compress_relation = |relation: &proto::Relation| -> proto::Plan {
            let encoded = relation.encode_to_vec();
            let data = zstd::bulk::compress(&encoded, 1).expect("zstd compress");
            proto::Plan {
                op_type: Some(proto::plan::OpType::CompressedOperation(
                    proto::plan::CompressedOperation {
                        data,
                        op_type: proto::plan::compressed_operation::OpType::Relation as i32,
                        compression_codec: proto::CompressionCodec::Zstd as i32,
                    },
                )),
            }
        };

        let server = SparkConnectServer::new();
        let raw_relation = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT 14 AS age, CAST(NULL AS STRING) AS name".to_owned(),
                ..Default::default()
            })),
        };
        let compressed = compress_relation(&raw_relation);

        let Result::Schema(schema) = analyze(
            &server,
            Analyze::Schema(Schema {
                plan: Some(compressed.clone()),
            }),
        )
        .await
        else {
            panic!("schema response expected");
        };
        assert!(schema.schema.is_some());

        let Result::TreeString(tree) = analyze(
            &server,
            Analyze::TreeString(TreeString {
                plan: Some(compressed.clone()),
                level: None,
            }),
        )
        .await
        else {
            panic!("treeString response expected");
        };
        assert!(tree.tree_string.contains("age: integer"));

        let Result::Explain(explain) = analyze(
            &server,
            Analyze::Explain(Explain {
                plan: Some(compressed.clone()),
                explain_mode: 1,
            }),
        )
        .await
        else {
            panic!("explain response expected");
        };
        assert!(!explain.explain_string.is_empty());

        let Result::InputFiles(files) = analyze(
            &server,
            Analyze::InputFiles(InputFiles {
                plan: Some(compressed.clone()),
            }),
        )
        .await
        else {
            panic!("inputFiles response expected");
        };
        assert!(files.files.is_empty());

        let Result::IsLocal(local) = analyze(
            &server,
            Analyze::IsLocal(IsLocal {
                plan: Some(compressed.clone()),
            }),
        )
        .await
        else {
            panic!("isLocal response expected");
        };
        assert!(!local.is_local);

        let Result::IsStreaming(streaming) = analyze(
            &server,
            Analyze::IsStreaming(IsStreaming {
                plan: Some(compressed.clone()),
            }),
        )
        .await
        else {
            panic!("isStreaming response expected");
        };
        assert!(!streaming.is_streaming);

        let raw_plan = proto::Plan {
            op_type: Some(proto::plan::OpType::Root(raw_relation.clone())),
        };
        let Result::SameSemantics(same) = analyze(
            &server,
            Analyze::SameSemantics(SameSemantics {
                target_plan: Some(compressed.clone()),
                other_plan: Some(raw_plan.clone()),
            }),
        )
        .await
        else {
            panic!("sameSemantics response expected");
        };
        assert!(same.result);

        let Result::SemanticHash(hash_compressed) = analyze(
            &server,
            Analyze::SemanticHash(SemanticHash {
                plan: Some(compressed.clone()),
            }),
        )
        .await
        else {
            panic!("semanticHash response expected");
        };
        let Result::SemanticHash(hash_raw) = analyze(
            &server,
            Analyze::SemanticHash(SemanticHash {
                plan: Some(raw_plan),
            }),
        )
        .await
        else {
            panic!("semanticHash response expected");
        };
        assert_eq!(hash_compressed.result, hash_raw.result);

        // Compressed ExecutePlan still preserves SQL error position formatting.
        let bad_sql = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT missing_col FROM range(1)".to_owned(),
                ..Default::default()
            })),
        };
        let err = server
            .execute_plan(Request::new(proto::ExecutePlanRequest {
                session_id: "compressed-err".to_owned(),
                plan: Some(compress_relation(&bad_sql)),
                ..Default::default()
            }))
            .await
            .err()
            .expect("compressed bad SQL should fail");
        assert!(
            err.message().contains("UNRESOLVED_COLUMN"),
            "unexpected error: {}",
            err.message()
        );
        assert!(
            err.message().contains("line 1 pos 7"),
            "missing SQL error position for compressed plan: {}",
            err.message()
        );

        // ExecutePlan succeeds on valid compressed plan.
        let mut stream = server
            .execute_plan(Request::new(proto::ExecutePlanRequest {
                session_id: "compressed-ok".to_owned(),
                plan: Some(compressed),
                ..Default::default()
            }))
            .await
            .expect("compressed plan execute")
            .into_inner();
        let mut saw_batch = false;
        while let Some(item) = stream.next().await {
            let resp = item.expect("response ok");
            if matches!(
                resp.response_type,
                Some(proto::execute_plan_response::ResponseType::ArrowBatch(_))
            ) {
                saw_batch = true;
            }
        }
        assert!(saw_batch);
    }

    #[tokio::test]
    async fn same_semantics_matches_spark_4_3_matrix() {
        use proto::analyze_plan_request::{Analyze, SameSemantics, SemanticHash};
        use proto::analyze_plan_response::Result;

        let server = SparkConnectServer::new();
        let fn_expr = |name: &str, arguments: Vec<proto::Expression>| proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
                proto::expression::UnresolvedFunction {
                    function_name: name.into(),
                    arguments,
                    ..Default::default()
                },
            )),
        };
        let col = |name: &str| proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
                proto::expression::UnresolvedAttribute {
                    unparsed_identifier: name.into(),
                    ..Default::default()
                },
            )),
        };
        let lit_i32 = |v: i32| proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::Literal(
                proto::expression::Literal {
                    literal_type: Some(proto::expression::literal::LiteralType::Integer(v)),
                    ..Default::default()
                },
            )),
        };
        let lit_str = |s: &str| proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::Literal(
                proto::expression::Literal {
                    literal_type: Some(proto::expression::literal::LiteralType::String(s.into())),
                    ..Default::default()
                },
            )),
        };
        let range_rel = |end: i64| proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Range(proto::Range {
                start: Some(0),
                end,
                step: 1,
                num_partitions: Some(1),
            })),
        };
        let project_range = |expr: proto::Expression| {
            relation_plan(proto::relation::RelType::Project(Box::new(proto::Project {
                input: Some(Box::new(range_rel(5))),
                expressions: vec![expr],
            })))
        };
        let filter_range = |cond: proto::Expression| {
            relation_plan(proto::relation::RelType::Filter(Box::new(proto::Filter {
                input: Some(Box::new(range_rel(5))),
                condition: Some(cond),
            })))
        };
        let aliased = |rel: proto::Relation, alias: &str| proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::SubqueryAlias(Box::new(
                proto::SubqueryAlias {
                    input: Some(Box::new(rel)),
                    alias: alias.into(),
                    qualifier: Vec::new(),
                },
            ))),
        };

        async fn check(
            server: &SparkConnectServer,
            label: &str,
            a: proto::Plan,
            b: proto::Plan,
            expected: bool,
        ) {
            let Result::SameSemantics(same) = analyze(
                server,
                Analyze::SameSemantics(SameSemantics {
                    target_plan: Some(a.clone()),
                    other_plan: Some(b.clone()),
                }),
            )
            .await
            else {
                panic!("sameSemantics response expected");
            };
            assert_eq!(same.result, expected, "sameSemantics mismatch for {label}");
            let Result::SemanticHash(ha) =
                analyze(server, Analyze::SemanticHash(SemanticHash { plan: Some(a) })).await
            else {
                panic!("semanticHash expected");
            };
            let Result::SemanticHash(hb) =
                analyze(server, Analyze::SemanticHash(SemanticHash { plan: Some(b) })).await
            else {
                panic!("semanticHash expected");
            };
            if expected {
                assert_eq!(ha.result, hb.result, "semanticHash must match for {label}");
            }
        }

        // Commutative arithmetic & bitwise
        check(
            &server,
            "add_commuted",
            project_range(fn_expr("+", vec![col("id"), lit_i32(1)])),
            project_range(fn_expr("+", vec![lit_i32(1), col("id")])),
            true,
        )
        .await;
        check(
            &server,
            "mul_commuted",
            project_range(fn_expr("*", vec![col("id"), lit_i32(2)])),
            project_range(fn_expr("*", vec![lit_i32(2), col("id")])),
            true,
        )
        .await;
        check(
            &server,
            "bitand_comm",
            project_range(fn_expr("&", vec![col("id"), lit_i32(3)])),
            project_range(fn_expr("&", vec![lit_i32(3), col("id")])),
            true,
        )
        .await;
        check(
            &server,
            "sub_not_comm",
            project_range(fn_expr("-", vec![col("id"), lit_i32(1)])),
            project_range(fn_expr("-", vec![lit_i32(1), col("id")])),
            false,
        )
        .await;

        // Comparison flipping & symmetry
        check(
            &server,
            "lt_gt_swap",
            filter_range(fn_expr("<", vec![col("id"), lit_i32(3)])),
            filter_range(fn_expr(">", vec![lit_i32(3), col("id")])),
            true,
        )
        .await;
        check(
            &server,
            "le_ge_swap",
            filter_range(fn_expr("<=", vec![col("id"), lit_i32(3)])),
            filter_range(fn_expr(">=", vec![lit_i32(3), col("id")])),
            true,
        )
        .await;
        check(
            &server,
            "neq_swap",
            filter_range(fn_expr("!=", vec![col("id"), lit_i32(3)])),
            filter_range(fn_expr("<>", vec![lit_i32(3), col("id")])),
            true,
        )
        .await;

        // Deterministic function (`upper`) and seeded `rand(7)` reordered under AND
        let upper_eq = fn_expr(
            "=",
            vec![fn_expr("upper", vec![col("id")]), lit_str("1")],
        );
        let id_gt = fn_expr(">", vec![col("id"), lit_i32(1)]);
        check(
            &server,
            "and_upper_reordered",
            filter_range(fn_expr("and", vec![upper_eq.clone(), id_gt.clone()])),
            filter_range(fn_expr("and", vec![id_gt.clone(), upper_eq])),
            true,
        )
        .await;

        let rand7 = fn_expr(">", vec![fn_expr("rand", vec![lit_i32(7)]), lit_i32(0)]);
        let rand8 = fn_expr(">", vec![fn_expr("rand", vec![lit_i32(8)]), lit_i32(0)]);
        check(
            &server,
            "rand_seeded_reordered",
            filter_range(fn_expr("and", vec![rand7.clone(), id_gt.clone()])),
            filter_range(fn_expr("and", vec![id_gt.clone(), rand7.clone()])),
            true,
        )
        .await;
        check(
            &server,
            "rand_diff_seed",
            filter_range(fn_expr("and", vec![rand7, id_gt.clone()])),
            filter_range(fn_expr("and", vec![rand8, id_gt])),
            false,
        )
        .await;
        let rand_unseeded = fn_expr(">", vec![fn_expr("rand", Vec::new()), lit_i32(0)]);
        check(
            &server,
            "rand_unseeded_same_order",
            filter_range(rand_unseeded.clone()),
            filter_range(rand_unseeded),
            false,
        )
        .await;

        // Join alias rename & swap vs self-join condition
        let join_plan = |l_alias: &str, r_alias: &str, lhs: &str, rhs: &str| {
            relation_plan(proto::relation::RelType::Join(Box::new(proto::Join {
                left: Some(Box::new(aliased(range_rel(5), l_alias))),
                right: Some(Box::new(aliased(range_rel(5), r_alias))),
                join_condition: Some(fn_expr("=", vec![col(lhs), col(rhs)])),
                join_type: proto::join::JoinType::Inner as i32,
                ..Default::default()
            })))
        };
        check(
            &server,
            "join_alias_rename",
            join_plan("a", "b", "a.id", "b.id"),
            join_plan("x", "y", "x.id", "y.id"),
            true,
        )
        .await;
        check(
            &server,
            "join_swap_identical",
            join_plan("a", "b", "a.id", "b.id"),
            join_plan("a", "b", "b.id", "a.id"),
            true,
        )
        .await;
        check(
            &server,
            "join_alias_self_vs_cross",
            join_plan("a", "b", "a.id", "b.id"),
            join_plan("a", "b", "a.id", "a.id"),
            false,
        )
        .await;

        // SQL equivalence: whitespace, alias, predicate reorder, commutative arithmetic
        check(
            &server,
            "sql_whitespace",
            sql_plan("SELECT id FROM range(5)"),
            sql_plan("select   id   from   range(5)"),
            true,
        )
        .await;
        check(
            &server,
            "sql_alias",
            sql_plan("SELECT id AS a FROM range(5)"),
            sql_plan("SELECT id AS b FROM range(5)"),
            true,
        )
        .await;
        check(
            &server,
            "sql_predicate_reorder",
            sql_plan("SELECT id FROM range(5) WHERE id > 1 AND id < 4"),
            sql_plan("SELECT id FROM range(5) WHERE id < 4 AND id > 1"),
            true,
        )
        .await;
        check(
            &server,
            "sql_comm_add",
            sql_plan("SELECT id + 1 AS a FROM range(5)"),
            sql_plan("SELECT 1 + id AS b FROM range(5)"),
            true,
        )
        .await;

        // toDF cosmetic rename & distinct vs dropDuplicates
        let to_df = |name: &str| {
            relation_plan(proto::relation::RelType::ToDf(Box::new(proto::ToDf {
                input: Some(Box::new(range_rel(5))),
                column_names: vec![name.into()],
            })))
        };
        check(&server, "toDF_alias", to_df("a"), to_df("b"), true).await;

        let distinct = relation_plan(proto::relation::RelType::Deduplicate(Box::new(
            proto::Deduplicate {
                input: Some(Box::new(range_rel(5))),
                all_columns_as_keys: Some(true),
                ..Default::default()
            },
        )));
        let drop_dups = relation_plan(proto::relation::RelType::Deduplicate(Box::new(
            proto::Deduplicate {
                input: Some(Box::new(range_rel(5))),
                all_columns_as_keys: None,
                ..Default::default()
            },
        )));
        check(&server, "distinct_same", distinct, drop_dups, true).await;
    }

    #[tokio::test]
    async fn analyze_input_files_traverses_all_spark_4_3_relations() {
        use proto::analyze_plan_request::{Analyze, InputFiles};
        use proto::analyze_plan_response::Result;

        let server = SparkConnectServer::new();
        let temp_dir = std::env::temp_dir()
            .join(format!("spark-rust-input-files-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&temp_dir).unwrap();
        let file_a = temp_dir.join("a.csv");
        let file_b = temp_dir.join("b.csv");
        std::fs::write(&file_a, "id\n1\n").unwrap();
        std::fs::write(&file_b, "id\n2\n").unwrap();

        let read_path = |path: &std::path::Path| proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Read(proto::Read {
                is_streaming: false,
                read_type: Some(proto::read::ReadType::DataSource(
                    proto::read::DataSource {
                        format: Some("csv".into()),
                        paths: vec![path.to_string_lossy().into_owned()],
                        ..Default::default()
                    },
                )),
            })),
        };
        let read_option_path = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Read(proto::Read {
                is_streaming: false,
                read_type: Some(proto::read::ReadType::DataSource(
                    proto::read::DataSource {
                        format: Some("csv".into()),
                        options: HashMap::from([(
                            "path".into(),
                            file_b.to_string_lossy().into_owned(),
                        )]),
                        ..Default::default()
                    },
                )),
            })),
        };

        // Transpose over Range returns empty list (no Unimplemented error).
        let transpose = relation_plan(proto::relation::RelType::Transpose(Box::new(
            proto::Transpose {
                input: Some(Box::new(proto::Relation {
                    common: None,
                    rel_type: Some(proto::relation::RelType::Range(proto::Range {
                        end: 3,
                        step: 1,
                        ..Default::default()
                    })),
                })),
                index_columns: Vec::new(),
            },
        )));
        let Result::InputFiles(files) =
            analyze(&server, Analyze::InputFiles(InputFiles { plan: Some(transpose) })).await
        else {
            panic!("inputFiles expected");
        };
        assert!(files.files.is_empty());

        // Project without input (e.g. SELECT 1) returns empty list.
        let bare_project = relation_plan(proto::relation::RelType::Project(Box::new(
            proto::Project {
                input: None,
                expressions: Vec::new(),
            },
        )));
        let Result::InputFiles(files) = analyze(
            &server,
            Analyze::InputFiles(InputFiles {
                plan: Some(bare_project),
            }),
        )
        .await
        else {
            panic!("inputFiles expected");
        };
        assert!(files.files.is_empty());

        // LateralJoin wrapping Parse(read_a) and HtmlString(read_option_b) collects both files.
        let lateral = relation_plan(proto::relation::RelType::LateralJoin(Box::new(
            proto::LateralJoin {
                left: Some(Box::new(proto::Relation {
                    common: None,
                    rel_type: Some(proto::relation::RelType::Parse(Box::new(proto::Parse {
                        input: Some(Box::new(read_path(&file_a))),
                        format: proto::parse::ParseFormat::Csv as i32,
                        ..Default::default()
                    }))),
                })),
                right: Some(Box::new(proto::Relation {
                    common: None,
                    rel_type: Some(proto::relation::RelType::HtmlString(Box::new(
                        proto::HtmlString {
                            input: Some(Box::new(read_option_path)),
                            num_rows: 5,
                            truncate: 20,
                        },
                    ))),
                })),
                ..Default::default()
            },
        )));
        let Result::InputFiles(files) =
            analyze(&server, Analyze::InputFiles(InputFiles { plan: Some(lateral) })).await
        else {
            panic!("inputFiles expected");
        };
        assert_eq!(
            files.files,
            vec![
                file_a.to_string_lossy().into_owned(),
                file_b.to_string_lossy().into_owned(),
            ]
        );
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[tokio::test]
    async fn execute_plan_handles_resources_resource_profile_and_remove_cached_remote_relation() {
        use proto::spark_connect_service_server::SparkConnectService;
        use tokio_stream::StreamExt;

        let server = SparkConnectServer::new();
        let session_id = "commands-parity-test".to_owned();

        // 1. GetResourcesCommand returns an empty resources map + ResultComplete.
        let mut stream = server
            .execute_plan(Request::new(proto::ExecutePlanRequest {
                session_id: session_id.clone(),
                plan: Some(proto::Plan {
                    op_type: Some(proto::plan::OpType::Command(proto::Command {
                        command_type: Some(proto::command::CommandType::GetResourcesCommand(
                            proto::GetResourcesCommand {},
                        )),
                    })),
                }),
                ..Default::default()
            }))
            .await
            .expect("GetResourcesCommand ok")
            .into_inner();
        let mut saw_resources = false;
        while let Some(item) = stream.next().await {
            let resp = item.expect("response ok");
            if let Some(proto::execute_plan_response::ResponseType::GetResourcesCommandResult(res)) =
                resp.response_type
            {
                assert!(res.resources.is_empty());
                saw_resources = true;
            }
        }
        assert!(saw_resources, "expected GetResourcesCommandResult");

        // 2. CreateResourceProfileCommand matches Spark 4.3.0 local-mode error.
        let err = server
            .execute_plan(Request::new(proto::ExecutePlanRequest {
                session_id: session_id.clone(),
                plan: Some(proto::Plan {
                    op_type: Some(proto::plan::OpType::Command(proto::Command {
                        command_type: Some(
                            proto::command::CommandType::CreateResourceProfileCommand(
                                proto::CreateResourceProfileCommand { profile: None },
                            ),
                        ),
                    })),
                }),
                ..Default::default()
            }))
            .await
            .err()
            .expect("CreateResourceProfileCommand should fail in local mode");
        assert!(
            err.message()
                .contains("ResourceProfiles are only supported on YARN and Kubernetes"),
            "unexpected error: {}",
            err.message()
        );

        // 3. Checkpoint -> read CachedRemoteRelation -> RemoveCachedRemoteRelationCommand -> read fails.
        let mut cp_stream = server
            .execute_plan(Request::new(proto::ExecutePlanRequest {
                session_id: session_id.clone(),
                plan: Some(proto::Plan {
                    op_type: Some(proto::plan::OpType::Command(proto::Command {
                        command_type: Some(proto::command::CommandType::CheckpointCommand(
                            proto::CheckpointCommand {
                                relation: Some(proto::Relation {
                                    common: None,
                                    rel_type: Some(proto::relation::RelType::Range(proto::Range {
                                        start: Some(0),
                                        end: 3,
                                        step: 1,
                                        num_partitions: Some(1),
                                    })),
                                }),
                                local: true,
                                eager: true,
                                storage_level: None,
                            },
                        )),
                    })),
                }),
                ..Default::default()
            }))
            .await
            .expect("local checkpoint ok")
            .into_inner();
        let mut relation_id = None;
        while let Some(item) = cp_stream.next().await {
            let resp = item.expect("cp resp ok");
            if let Some(proto::execute_plan_response::ResponseType::CheckpointCommandResult(res)) =
                resp.response_type
            {
                relation_id = res.relation.map(|r| r.relation_id);
            }
        }
        let relation_id = relation_id.expect("checkpoint relation_id");

        // Remove the cached remote relation.
        let mut rm_stream = server
            .execute_plan(Request::new(proto::ExecutePlanRequest {
                session_id: session_id.clone(),
                plan: Some(proto::Plan {
                    op_type: Some(proto::plan::OpType::Command(proto::Command {
                        command_type: Some(
                            proto::command::CommandType::RemoveCachedRemoteRelationCommand(
                                proto::RemoveCachedRemoteRelationCommand {
                                    relation: Some(proto::CachedRemoteRelation {
                                        relation_id: relation_id.clone(),
                                    }),
                                },
                            ),
                        ),
                    })),
                }),
                ..Default::default()
            }))
            .await
            .expect("RemoveCachedRemoteRelationCommand ok")
            .into_inner();
        let mut saw_complete = false;
        while let Some(item) = rm_stream.next().await {
            let resp = item.expect("rm resp ok");
            if matches!(
                resp.response_type,
                Some(proto::execute_plan_response::ResponseType::ResultComplete(_))
            ) {
                saw_complete = true;
            }
        }
        assert!(saw_complete);

        // Reading the removed relation now fails instead of leaking cached state.
        let read_removed = server
            .execute_plan(Request::new(proto::ExecutePlanRequest {
                session_id,
                plan: Some(relation_plan(
                    proto::relation::RelType::CachedRemoteRelation(proto::CachedRemoteRelation {
                        relation_id,
                    }),
                )),
                ..Default::default()
            }))
            .await;
        assert!(
            read_removed.is_err(),
            "reading removed CachedRemoteRelation should fail"
        );
    }

    #[tokio::test]
    async fn catalog_refresh_by_path_create_external_table_and_drop_view() {
        use proto::catalog::CatType;
        use proto::spark_connect_service_server::SparkConnectService;
        use tokio_stream::StreamExt;

        let server = SparkConnectServer::new();
        let session_id = "catalog-parity-test".to_owned();
        let temp_dir = std::env::temp_dir()
            .join(format!("spark-rust-cat-parity-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&temp_dir).unwrap();
        let csv_path = temp_dir.join("items.csv");
        std::fs::write(&csv_path, "x,y\n1,hi\n2,ok\n").unwrap();

        let run_rel = |rel_type: proto::relation::RelType| {
            let server = server.clone();
            let session_id = session_id.clone();
            async move {
                let mut stream = server
                    .execute_plan(Request::new(proto::ExecutePlanRequest {
                        session_id,
                        plan: Some(relation_plan(rel_type)),
                        ..Default::default()
                    }))
                    .await?
                    .into_inner();
                let mut rows = 0usize;
                while let Some(item) = stream.next().await {
                    let resp = item?;
                    if let Some(proto::execute_plan_response::ResponseType::ArrowBatch(batch)) =
                        resp.response_type
                    {
                        rows += batch.row_count as usize;
                    }
                }
                Ok::<usize, tonic::Status>(rows)
            }
        };

        // 1. RefreshByPath succeeds for existing and non-existing paths.
        assert_eq!(
            run_rel(proto::relation::RelType::Catalog(proto::Catalog {
                cat_type: Some(CatType::RefreshByPath(proto::RefreshByPath {
                    path: csv_path.to_string_lossy().into_owned(),
                })),
            }))
            .await
            .expect("refreshByPath existing"),
            0
        );
        assert_eq!(
            run_rel(proto::relation::RelType::Catalog(proto::Catalog {
                cat_type: Some(CatType::RefreshByPath(proto::RefreshByPath {
                    path: "/tmp/nonexistent-path-spark-rust-test".into(),
                })),
            }))
            .await
            .expect("refreshByPath missing"),
            0
        );

        // 2. CreateExternalTable creates and returns the table rows.
        let ext_rows = run_rel(proto::relation::RelType::Catalog(proto::Catalog {
            cat_type: Some(CatType::CreateExternalTable(proto::CreateExternalTable {
                table_name: "ext_cat_parity".into(),
                path: Some(csv_path.to_string_lossy().into_owned()),
                source: Some("csv".into()),
                schema: None,
                options: vec![
                    proto::CatalogOption {
                        key: "header".into(),
                        value: "true".into(),
                    },
                    proto::CatalogOption {
                        key: "inferSchema".into(),
                        value: "true".into(),
                    },
                ],
            })),
        }))
        .await
        .expect("createExternalTable ok");
        assert_eq!(ext_rows, 2);

        // 3. DropView drops persistent views, temp views, handles if_exists, and rejects tables.
        run_rel(proto::relation::RelType::Sql(proto::Sql {
            query: "CREATE VIEW v_cat_parity AS SELECT 1 AS a".into(),
            ..Default::default()
        }))
        .await
        .expect("create view");
        run_rel(proto::relation::RelType::Catalog(proto::Catalog {
            cat_type: Some(CatType::DropView(proto::DropView {
                view_name: "v_cat_parity".into(),
                if_exists: false,
            })),
        }))
        .await
        .expect("dropView persistent");

        // Missing view with if_exists=true succeeds, if_exists=false fails with TABLE_OR_VIEW_NOT_FOUND.
        run_rel(proto::relation::RelType::Catalog(proto::Catalog {
            cat_type: Some(CatType::DropView(proto::DropView {
                view_name: "v_cat_parity".into(),
                if_exists: true,
            })),
        }))
        .await
        .expect("dropView if_exists=true");
        let missing_err = run_rel(proto::relation::RelType::Catalog(proto::Catalog {
            cat_type: Some(CatType::DropView(proto::DropView {
                view_name: "v_cat_parity".into(),
                if_exists: false,
            })),
        }))
        .await
        .err()
        .expect("dropView missing should fail");
        assert!(
            missing_err.message().contains("TABLE_OR_VIEW_NOT_FOUND"),
            "unexpected error: {}",
            missing_err.message()
        );

        // DropView on a table fails with WRONG_COMMAND_FOR_OBJECT_TYPE.
        let table_err = run_rel(proto::relation::RelType::Catalog(proto::Catalog {
            cat_type: Some(CatType::DropView(proto::DropView {
                view_name: "ext_cat_parity".into(),
                if_exists: false,
            })),
        }))
        .await
        .err()
        .expect("dropView on table should fail");
        assert!(
            table_err.message().contains("WRONG_COMMAND_FOR_OBJECT_TYPE"),
            "unexpected error: {}",
            table_err.message()
        );

        // Cleanup
        let _ = run_rel(proto::relation::RelType::Sql(proto::Sql {
            query: "DROP TABLE IF EXISTS ext_cat_parity".into(),
            ..Default::default()
        }))
        .await;
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[tokio::test]
    async fn html_string_matches_spark_4_3_exact_output() {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::ipc::reader::StreamReader;
        use proto::spark_connect_service_server::SparkConnectService;
        use tokio_stream::StreamExt;

        let server = SparkConnectServer::new();
        let session_id = "html-string-test".to_owned();

        let run_html = |sql: &str, num_rows: i32, truncate: i32| {
            let server = server.clone();
            let session_id = session_id.clone();
            let sql = sql.to_owned();
            async move {
                let mut stream = server
                    .execute_plan(Request::new(proto::ExecutePlanRequest {
                        session_id,
                        plan: Some(relation_plan(proto::relation::RelType::HtmlString(
                            Box::new(proto::HtmlString {
                                input: Some(Box::new(proto::Relation {
                                    common: None,
                                    rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                                        query: sql,
                                        ..Default::default()
                                    })),
                                })),
                                num_rows,
                                truncate,
                            }),
                        ))),
                        ..Default::default()
                    }))
                    .await
                    .expect("HtmlString ok")
                    .into_inner();
                while let Some(item) = stream.next().await {
                    let resp = item.expect("response ok");
                    if let Some(proto::execute_plan_response::ResponseType::ArrowBatch(batch)) =
                        resp.response_type
                    {
                        let mut reader = StreamReader::try_new(
                            std::io::Cursor::new(&batch.data),
                            None,
                        )
                        .expect("ipc reader");
                        let schema = reader.schema();
                        assert_eq!(schema.fields().len(), 1);
                        assert_eq!(schema.field(0).name(), "html_string");
                        assert!(!schema.field(0).is_nullable());
                        let rec = reader.next().unwrap().expect("record batch");
                        return rec.column(0).as_string::<i32>().value(0).to_owned();
                    }
                }
                panic!("missing ArrowBatch for HtmlString");
            }
        };

        let sample_sql = "SELECT * FROM VALUES (1, 'a<b>&\"''c'), (2, CAST(NULL AS STRING)), (3, '1234567890') AS t(id, `x<y>`)";
        assert_eq!(
            run_html(sample_sql, 20, 20).await,
            "<table border='1'>\n<tr><th>id</th><th>x&lt;y&gt;</th></tr>\n<tr><td>1</td><td>a&lt;b&gt;&amp;&quot;'c</td></tr>\n<tr><td>2</td><td>NULL</td></tr>\n<tr><td>3</td><td>1234567890</td></tr>\n</table>\n"
        );
        assert_eq!(
            run_html(sample_sql, 1, 20).await,
            "<table border='1'>\n<tr><th>id</th><th>x&lt;y&gt;</th></tr>\n<tr><td>1</td><td>a&lt;b&gt;&amp;&quot;'c</td></tr>\n</table>\nonly showing top 1 row\n"
        );
        assert_eq!(
            run_html(sample_sql, 2, 20).await,
            "<table border='1'>\n<tr><th>id</th><th>x&lt;y&gt;</th></tr>\n<tr><td>1</td><td>a&lt;b&gt;&amp;&quot;'c</td></tr>\n<tr><td>2</td><td>NULL</td></tr>\n</table>\nonly showing top 2 rows\n"
        );
        assert_eq!(
            run_html(sample_sql, 20, 5).await,
            "<table border='1'>\n<tr><th>id</th><th>x&lt;y&gt;</th></tr>\n<tr><td>1</td><td>a&lt;...</td></tr>\n<tr><td>2</td><td>NULL</td></tr>\n<tr><td>3</td><td>12...</td></tr>\n</table>\n"
        );
        assert_eq!(
            run_html(sample_sql, 20, 0).await,
            "<table border='1'>\n<tr><th>id</th><th>x&lt;y&gt;</th></tr>\n<tr><td>1</td><td>a&lt;b&gt;&amp;&quot;'c</td></tr>\n<tr><td>2</td><td>NULL</td></tr>\n<tr><td>3</td><td>1234567890</td></tr>\n</table>\n"
        );
        assert_eq!(
            run_html("SELECT id, `x<y>` FROM (SELECT 1 AS id, 'a' AS `x<y>`) WHERE id < 0", 20, 20).await,
            "<table border='1'>\n<tr><th>id</th><th>x&lt;y&gt;</th></tr>\n</table>\n"
        );
    }

    #[tokio::test]
    async fn parse_relation_handles_csv_json_and_xml() {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::ipc::reader::StreamReader;
        use proto::spark_connect_service_server::SparkConnectService;
        use tokio_stream::StreamExt;

        let server = SparkConnectServer::new();
        let session_id = "parse-relation-test".to_owned();

        let run_parse = |sql: &str,
                         format: proto::parse::ParseFormat,
                         options: HashMap<String, String>| {
            let server = server.clone();
            let session_id = session_id.clone();
            let sql = sql.to_owned();
            async move {
                let mut stream = server
                    .execute_plan(Request::new(proto::ExecutePlanRequest {
                        session_id,
                        plan: Some(relation_plan(proto::relation::RelType::Parse(Box::new(
                            proto::Parse {
                                input: Some(Box::new(proto::Relation {
                                    common: None,
                                    rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                                        query: sql,
                                        ..Default::default()
                                    })),
                                })),
                                format: format as i32,
                                schema: None,
                                options,
                            },
                        )))),
                        ..Default::default()
                    }))
                    .await?
                    .into_inner();
                let mut batches = Vec::new();
                while let Some(item) = stream.next().await {
                    let resp = item?;
                    if let Some(proto::execute_plan_response::ResponseType::ArrowBatch(batch)) =
                        resp.response_type
                    {
                        let reader =
                            StreamReader::try_new(std::io::Cursor::new(&batch.data), None)
                                .expect("ipc reader");
                        for rec in reader {
                            batches.push(rec.expect("batch"));
                        }
                    }
                }
                Ok::<Vec<datafusion::arrow::record_batch::RecordBatch>, tonic::Status>(batches)
            }
        };

        // 1. Parse CSV with header & inferSchema.
        let csv_batches = run_parse(
            "SELECT * FROM VALUES ('a,b'), ('1,hello'), ('2,world') AS t(value)",
            proto::parse::ParseFormat::Csv,
            HashMap::from([
                ("header".into(), "true".into()),
                ("inferSchema".into(), "true".into()),
            ]),
        )
        .await
        .expect("parse csv ok");
        assert_eq!(csv_batches.len(), 1);
        assert_eq!(csv_batches[0].num_rows(), 2);
        assert_eq!(csv_batches[0].schema().field(0).name(), "a");
        assert_eq!(csv_batches[0].schema().field(1).name(), "b");
        assert_eq!(
            csv_batches[0]
                .column(0)
                .as_primitive::<datafusion::arrow::datatypes::Int32Type>()
                .values(),
            &[1, 2]
        );
        assert_eq!(csv_batches[0].column(1).as_string::<i32>().value(0), "hello");
        assert_eq!(csv_batches[0].column(1).as_string::<i32>().value(1), "world");

        // 2. Parse JSON with schema inference.
        let json_batches = run_parse(
            r#"SELECT * FROM VALUES ('{"a":1,"b":"hello"}'), ('{"a":2,"b":"world"}') AS t(value)"#,
            proto::parse::ParseFormat::Json,
            HashMap::new(),
        )
        .await
        .expect("parse json ok");
        assert_eq!(json_batches.len(), 1);
        assert_eq!(json_batches[0].num_rows(), 2);
        assert_eq!(
            json_batches[0]
                .column(0)
                .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                .values(),
            &[1, 2]
        );
        assert_eq!(json_batches[0].column(1).as_string::<i32>().value(1), "world");

        // 3. Parse XML with rowTag.
        let xml_batches = run_parse(
            "SELECT * FROM VALUES ('<row><a>1</a><b>hello</b></row>') AS t(value)",
            proto::parse::ParseFormat::Xml,
            HashMap::from([("rowTag".into(), "row".into())]),
        )
        .await
        .expect("parse xml ok");
        assert_eq!(xml_batches.len(), 1);
        assert_eq!(xml_batches[0].num_rows(), 1);
        assert_eq!(
            xml_batches[0]
                .column(0)
                .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                .values(),
            &[1]
        );
        assert_eq!(xml_batches[0].column(1).as_string::<i32>().value(0), "hello");

        // 4. Reject non-string or multi-column input.
        let bad = run_parse(
            "SELECT 1 AS a, 2 AS b",
            proto::parse::ParseFormat::Csv,
            HashMap::new(),
        )
        .await;
        assert!(bad.is_err(), "Parse should reject non-single-string input");
    }

    #[tokio::test]
    async fn pipeline_command_covers_graph_lifecycle_sql_cdc_and_output_flows() {
        use datafusion::arrow::array::AsArray;
        use proto::spark_connect_service_server::SparkConnectService;
        use tokio_stream::StreamExt as _;
        use tonic::Status;
        use uuid::Uuid;

        let server = SparkConnectServer::new();
        let session_id = Uuid::new_v4().to_string();
        let storage_dir = std::env::temp_dir().join(format!(
            "spark_rust_pipeline_test_{}",
            Uuid::new_v4()
        ));
        std::fs::create_dir_all(&storage_dir).expect("create storage dir");
        let storage_uri = format!("file://{}", storage_dir.display());
        let suffix = Uuid::new_v4().simple().to_string();
        let tv_name = format!("p_tv_{suffix}");
        let mv1_name = format!("p_mv1_{suffix}");
        let mv2_name = format!("p_mv2_{suffix}");
        let cdc_src = format!("p_cdc_src_{suffix}");
        let cdc_tgt = format!("p_cdc_tgt_{suffix}");
        let out_mv = format!("p_out_mv_{suffix}");

        let exec_pipe = |cmd: proto::PipelineCommand| {
            let server = server.clone();
            let session_id = session_id.clone();
            async move {
                let mut stream = server
                    .execute_plan(Request::new(proto::ExecutePlanRequest {
                        session_id,
                        plan: Some(proto::Plan {
                            op_type: Some(proto::plan::OpType::Command(proto::Command {
                                command_type: Some(proto::command::CommandType::PipelineCommand(
                                    cmd,
                                )),
                            })),
                        }),
                        ..Default::default()
                    }))
                    .await?
                    .into_inner();
                let mut items = Vec::new();
                while let Some(item) = stream.next().await {
                    items.push(item?);
                }
                Ok::<Vec<proto::ExecutePlanResponse>, Status>(items)
            }
        };

        // 1. CreateDataflowGraph
        let create_resp = exec_pipe(proto::PipelineCommand {
            command_type: Some(proto::pipeline_command::CommandType::CreateDataflowGraph(
                proto::pipeline_command::CreateDataflowGraph {
                    default_catalog: None,
                    default_database: Some("default".into()),
                    sql_conf: HashMap::from([("spark.sql.shuffle.partitions".into(), "2".into())]),
                },
            )),
        })
        .await
        .expect("create graph");
        let graph_id = create_resp
            .iter()
            .find_map(|r| match r.response_type.as_ref() {
                Some(proto::execute_plan_response::ResponseType::PipelineCommandResult(res)) => {
                    match res.result_type.as_ref() {
                        Some(
                            proto::pipeline_command_result::ResultType::CreateDataflowGraphResult(
                                g,
                            ),
                        ) => g.dataflow_graph_id.clone(),
                        _ => None,
                    }
                }
                _ => None,
            })
            .expect("graph_id returned");

        // 2. DefineOutput: TemporaryView (unqualified) & MaterializedView (qualified)
        let tv_out = exec_pipe(proto::PipelineCommand {
            command_type: Some(proto::pipeline_command::CommandType::DefineOutput(
                proto::pipeline_command::DefineOutput {
                    dataflow_graph_id: Some(graph_id.clone()),
                    output_name: Some(tv_name.clone()),
                    output_type: Some(proto::OutputType::TemporaryView as i32),
                    ..Default::default()
                },
            )),
        })
        .await
        .expect("define tv");
        let tv_id = tv_out
            .iter()
            .find_map(|r| match r.response_type.as_ref() {
                Some(proto::execute_plan_response::ResponseType::PipelineCommandResult(res)) => {
                    match res.result_type.as_ref() {
                        Some(proto::pipeline_command_result::ResultType::DefineOutputResult(o)) => {
                            o.resolved_identifier.clone()
                        }
                        _ => None,
                    }
                }
                _ => None,
            })
            .expect("tv resolved_identifier");
        assert!(tv_id.catalog_name.is_empty() && tv_id.namespace.is_empty());
        assert_eq!(tv_id.table_name, tv_name);

        let mv1_out = exec_pipe(proto::PipelineCommand {
            command_type: Some(proto::pipeline_command::CommandType::DefineOutput(
                proto::pipeline_command::DefineOutput {
                    dataflow_graph_id: Some(graph_id.clone()),
                    output_name: Some(mv1_name.clone()),
                    output_type: Some(proto::OutputType::MaterializedView as i32),
                    details: Some(
                        proto::pipeline_command::define_output::Details::TableDetails(
                            proto::pipeline_command::define_output::TableDetails::default(),
                        ),
                    ),
                    ..Default::default()
                },
            )),
        })
        .await
        .expect("define mv1");
        let mv1_id = mv1_out
            .iter()
            .find_map(|r| match r.response_type.as_ref() {
                Some(proto::execute_plan_response::ResponseType::PipelineCommandResult(res)) => {
                    match res.result_type.as_ref() {
                        Some(proto::pipeline_command_result::ResultType::DefineOutputResult(o)) => {
                            o.resolved_identifier.clone()
                        }
                        _ => None,
                    }
                }
                _ => None,
            })
            .expect("mv1 resolved_identifier");
        assert_eq!(mv1_id.catalog_name, "spark_catalog");
        assert_eq!(mv1_id.namespace, vec!["default".to_owned()]);
        assert_eq!(mv1_id.table_name, mv1_name);

        // 3. DefineFlow (including lazy flow resolved via GetQueryFunctionExecutionSignalStream + DefineFlowQueryFunctionResult)
        exec_pipe(proto::PipelineCommand {
            command_type: Some(proto::pipeline_command::CommandType::DefineFlow(
                proto::pipeline_command::DefineFlow {
                    dataflow_graph_id: Some(graph_id.clone()),
                    flow_name: Some(tv_name.clone()),
                    target_dataset_name: Some(tv_name.clone()),
                    client_id: Some("client-1".into()),
                    details: Some(
                        proto::pipeline_command::define_flow::Details::RelationFlowDetails(
                            proto::pipeline_command::define_flow::WriteRelationFlowDetails {
                                relation: None,
                            },
                        ),
                    ),
                    ..Default::default()
                },
            )),
        })
        .await
        .expect("define deferred tv flow");

        let sigs = exec_pipe(proto::PipelineCommand {
            command_type: Some(
                proto::pipeline_command::CommandType::GetQueryFunctionExecutionSignalStream(
                    proto::pipeline_command::GetQueryFunctionExecutionSignalStream {
                        dataflow_graph_id: Some(graph_id.clone()),
                        client_id: Some("client-1".into()),
                    },
                ),
            ),
        })
        .await
        .expect("signal stream");
        let signaled_ids: Vec<proto::ResolvedIdentifier> = sigs
            .iter()
            .filter_map(|r| match r.response_type.as_ref() {
                Some(
                    proto::execute_plan_response::ResponseType::PipelineQueryFunctionExecutionSignal(
                        s,
                    ),
                ) => Some(s.flow_identifiers.clone()),
                _ => None,
            })
            .flatten()
            .collect();
        assert_eq!(signaled_ids.len(), 1);
        assert_eq!(signaled_ids[0].table_name, tv_name);

        exec_pipe(proto::PipelineCommand {
            command_type: Some(
                proto::pipeline_command::CommandType::DefineFlowQueryFunctionResult(
                    proto::pipeline_command::DefineFlowQueryFunctionResult {
                        dataflow_graph_id: Some(graph_id.clone()),
                        flow_identifier: Some(tv_id.clone()),
                        relation: Some(proto::Relation {
                            common: None,
                            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                                query: "SELECT 1 AS id, 'a' AS val UNION ALL SELECT 2 AS id, 'b' AS val".into(),
                                ..Default::default()
                            })),
                        }),
                        ..Default::default()
                    },
                ),
            ),
        })
        .await
        .expect("resolve tv flow relation");

        exec_pipe(proto::PipelineCommand {
            command_type: Some(proto::pipeline_command::CommandType::DefineFlow(
                proto::pipeline_command::DefineFlow {
                    dataflow_graph_id: Some(graph_id.clone()),
                    flow_name: Some(mv1_name.clone()),
                    target_dataset_name: Some(mv1_name.clone()),
                    details: Some(
                        proto::pipeline_command::define_flow::Details::RelationFlowDetails(
                            proto::pipeline_command::define_flow::WriteRelationFlowDetails {
                                relation: Some(proto::Relation {
                                    common: None,
                                    rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                                        query: format!(
                                            "SELECT id, upper(val) AS uval FROM {tv_name}"
                                        ),
                                        ..Default::default()
                                    })),
                                }),
                            },
                        ),
                    ),
                    ..Default::default()
                },
            )),
        })
        .await
        .expect("define mv1 flow");

        // 4. DefineSqlGraphElements (MV2 depending on MV1 + AutoCDC SCD1)
        exec_pipe(proto::PipelineCommand {
            command_type: Some(
                proto::pipeline_command::CommandType::DefineSqlGraphElements(
                    proto::pipeline_command::DefineSqlGraphElements {
                        dataflow_graph_id: Some(graph_id.clone()),
                        sql_file_path: Some("pipe.sql".into()),
                        sql_text: Some(format!(
                            "CREATE MATERIALIZED VIEW {mv2_name} AS SELECT id, uval FROM {mv1_name} WHERE id = 2;\n\
                             CREATE TEMPORARY VIEW {cdc_src} AS SELECT 1 AS k, 'v1' AS v, 1 AS seq, false AS is_del \
                             UNION ALL SELECT 1 AS k, 'v2' AS v, 2 AS seq, false AS is_del \
                             UNION ALL SELECT 2 AS k, 'x' AS v, 1 AS seq, true AS is_del;\n\
                             CREATE STREAMING TABLE {cdc_tgt};\n\
                             AUTO CDC INTO {cdc_tgt} FROM STREAM({cdc_src}) KEYS (k) APPLY AS DELETE WHEN is_del SEQUENCE BY seq COLUMNS * EXCEPT (is_del) STORED AS SCD TYPE 1;"
                        )),
                    },
                ),
            ),
        })
        .await
        .expect("define sql elements");

        // 5. Storage validation errors match Spark 4.3.0
        let empty_err = exec_pipe(proto::PipelineCommand {
            command_type: Some(proto::pipeline_command::CommandType::StartRun(
                proto::pipeline_command::StartRun {
                    dataflow_graph_id: Some(graph_id.clone()),
                    dry: Some(true),
                    storage: Some(String::new()),
                    ..Default::default()
                },
            )),
        })
        .await
        .expect_err("empty storage should fail");
        assert!(empty_err.message().contains("Storage must be specified"));

        let bad_uri_err = exec_pipe(proto::PipelineCommand {
            command_type: Some(proto::pipeline_command::CommandType::StartRun(
                proto::pipeline_command::StartRun {
                    dataflow_graph_id: Some(graph_id.clone()),
                    dry: Some(true),
                    storage: Some("/tmp/no_scheme".into()),
                    ..Default::default()
                },
            )),
        })
        .await
        .expect_err("missing URI scheme should fail");
        assert!(bad_uri_err.message().contains("PIPELINE_STORAGE_ROOT_INVALID"));

        // 6. Dry run
        let dry_res = exec_pipe(proto::PipelineCommand {
            command_type: Some(proto::pipeline_command::CommandType::StartRun(
                proto::pipeline_command::StartRun {
                    dataflow_graph_id: Some(graph_id.clone()),
                    dry: Some(true),
                    storage: Some(storage_uri.clone()),
                    ..Default::default()
                },
            )),
        })
        .await
        .expect("dry run ok");
        let dry_msgs: Vec<String> = dry_res
            .iter()
            .filter_map(|r| match r.response_type.as_ref() {
                Some(proto::execute_plan_response::ResponseType::PipelineEventResult(e)) => {
                    e.event.as_ref().and_then(|ev| ev.message.clone())
                }
                _ => None,
            })
            .collect();
        assert_eq!(dry_msgs, vec!["Run is COMPLETED.".to_owned()]);

        // 7. Real StartRun
        let run_res = exec_pipe(proto::PipelineCommand {
            command_type: Some(proto::pipeline_command::CommandType::StartRun(
                proto::pipeline_command::StartRun {
                    dataflow_graph_id: Some(graph_id.clone()),
                    dry: Some(false),
                    storage: Some(storage_uri.clone()),
                    ..Default::default()
                },
            )),
        })
        .await
        .expect("start run ok");
        let run_msgs: Vec<String> = run_res
            .iter()
            .filter_map(|r| match r.response_type.as_ref() {
                Some(proto::execute_plan_response::ResponseType::PipelineEventResult(e)) => {
                    e.event.as_ref().and_then(|ev| ev.message.clone())
                }
                _ => None,
            })
            .collect();
        assert!(run_msgs.iter().any(|m| m.contains(&format!("Flow spark_catalog.default.{mv1_name} has COMPLETED."))));
        assert!(run_msgs.iter().any(|m| m.contains(&format!("Flow spark_catalog.default.{mv2_name} has COMPLETED."))));
        assert_eq!(run_msgs.last().map(String::as_str), Some("Run is COMPLETED."));

        // Verify materialized tables via SQL
        let query_rows = |sql: String| {
            let server = server.clone();
            let session_id = session_id.clone();
            async move {
                let mut stream = server
                    .execute_plan(Request::new(proto::ExecutePlanRequest {
                        session_id,
                        plan: Some(proto::Plan {
                            op_type: Some(proto::plan::OpType::Root(proto::Relation {
                                common: None,
                                rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                                    query: sql,
                                    ..Default::default()
                                })),
                            })),
                        }),
                        ..Default::default()
                    }))
                    .await
                    .expect("sql ok")
                    .into_inner();
                let mut batches = Vec::new();
                while let Some(item) = stream.next().await {
                    let resp = item.expect("frame ok");
                    if let Some(proto::execute_plan_response::ResponseType::ArrowBatch(ab)) =
                        resp.response_type
                    {
                        let reader = datafusion::arrow::ipc::reader::StreamReader::try_new(
                            std::io::Cursor::new(&ab.data),
                            None,
                        )
                        .expect("ipc");
                        for b in reader {
                            batches.push(b.expect("batch"));
                        }
                    }
                }
                batches
            }
        };

        let mv2_batches = query_rows(format!("SELECT id, uval FROM {mv2_name}")).await;
        assert_eq!(mv2_batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        assert_eq!(mv2_batches[0].column(1).as_string::<i32>().value(0), "B");

        let cdc_batches = query_rows(format!("SELECT k, v, seq FROM {cdc_tgt}")).await;
        assert_eq!(cdc_batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        assert_eq!(cdc_batches[0].column(1).as_string::<i32>().value(0), "v2");

        // 8. ExecuteOutputFlows standalone
        exec_pipe(proto::PipelineCommand {
            command_type: Some(proto::pipeline_command::CommandType::ExecuteOutputFlows(
                proto::pipeline_command::ExecuteOutputFlows {
                    define_output: Some(proto::pipeline_command::DefineOutput {
                        output_name: Some(out_mv.clone()),
                        output_type: Some(proto::OutputType::MaterializedView as i32),
                        details: Some(
                            proto::pipeline_command::define_output::Details::TableDetails(
                                proto::pipeline_command::define_output::TableDetails::default(),
                            ),
                        ),
                        ..Default::default()
                    }),
                    define_flows: vec![proto::pipeline_command::DefineFlow {
                        flow_name: Some(out_mv.clone()),
                        target_dataset_name: Some(out_mv.clone()),
                        details: Some(
                            proto::pipeline_command::define_flow::Details::RelationFlowDetails(
                                proto::pipeline_command::define_flow::WriteRelationFlowDetails {
                                    relation: Some(proto::Relation {
                                        common: None,
                                        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                                            query: "SELECT 42 AS answer".into(),
                                            ..Default::default()
                                        })),
                                    }),
                                },
                            ),
                        ),
                        ..Default::default()
                    }],
                    full_refresh: Some(true),
                    storage: Some(storage_uri.clone()),
                    ..Default::default()
                },
            )),
        })
        .await
        .expect("execute output flows");
        let out_batches = query_rows(format!("SELECT answer FROM {out_mv}")).await;
        assert_eq!(out_batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);

        // 9. DropDataflowGraph (idempotent) + DATAFLOW_GRAPH_NOT_FOUND afterwards
        for _ in 0..2 {
            exec_pipe(proto::PipelineCommand {
                command_type: Some(proto::pipeline_command::CommandType::DropDataflowGraph(
                    proto::pipeline_command::DropDataflowGraph {
                        dataflow_graph_id: Some(graph_id.clone()),
                    },
                )),
            })
            .await
            .expect("drop graph idempotent");
        }
        let not_found = exec_pipe(proto::PipelineCommand {
            command_type: Some(proto::pipeline_command::CommandType::StartRun(
                proto::pipeline_command::StartRun {
                    dataflow_graph_id: Some(graph_id.clone()),
                    dry: Some(true),
                    storage: Some(storage_uri),
                    ..Default::default()
                },
            )),
        })
        .await
        .expect_err("dropped graph should return DATAFLOW_GRAPH_NOT_FOUND");
        assert!(not_found.message().contains("DATAFLOW_GRAPH_NOT_FOUND"));

        // Cleanup catalog tables & storage dir
        for tbl in [&mv1_name, &mv2_name, &cdc_tgt, &out_mv] {
            let _ = query_rows(format!("DROP TABLE IF EXISTS {tbl}")).await;
        }
        let _ = std::fs::remove_dir_all(&storage_dir);
    }

    #[tokio::test]
    async fn python_data_source_register_read_write_and_inline() {
        use datafusion::arrow::array::AsArray;
        use proto::spark_connect_service_server::SparkConnectService;
        use tokio_stream::StreamExt as _;
        use uuid::Uuid;

        let py_exe = std::env::var("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|_| {
            let venv = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../.venv/connect-worker-3.14/bin/python");
            if venv.exists() {
                venv.to_string_lossy().into_owned()
            } else {
                "python3".to_owned()
            }
        });
        let probe = std::process::Command::new(&py_exe)
            .args([
                "-c",
                "import sys, cloudpickle, pyarrow; print(f'{sys.version_info.major}.{sys.version_info.minor}')",
            ])
            .output();
        let Ok(probe) = probe else {
            return;
        };
        if !probe.status.success() {
            return;
        }
        let py_ver = String::from_utf8_lossy(&probe.stdout).trim().to_owned();

        // Cloudpickle a custom Python DataSource class with reader + writer.
        let pickle_out = std::process::Command::new(&py_exe)
            .args([
                "-c",
                r#"
import cloudpickle, json

class Part:
    def __init__(self, idx):
        self.value = idx

class CustomReader:
    def __init__(self, schema, options):
        self.schema = schema
        self.options = options
    def partitions(self):
        n = int(self.options.get("num_parts", "2"))
        return [Part(i) for i in range(n)]
    def read(self, partition):
        tag = self.options.get("tag", "def")
        yield (partition.value, f"p{partition.value}_{tag}")

class CustomWriter:
    def __init__(self, options, overwrite):
        self.options = options
        self.overwrite = overwrite
    def write(self, iterator):
        return [dict(r.asDict()) for r in iterator]
    def commit(self, messages):
        path = self.options["path"]
        mode = "w" if self.overwrite else "a"
        with open(path, mode) as f:
            for msg in messages:
                for row in msg:
                    f.write(json.dumps(row, sort_keys=True) + "\n")

class CustomDataSource:
    def __init__(self, options):
        self.options = options
    @classmethod
    def name(cls):
        return "custom_py_ds"
    def schema(self):
        return "id INT, label STRING"
    def reader(self, schema):
        return CustomReader(schema, self.options)
    def writer(self, schema, overwrite):
        return CustomWriter(self.options, overwrite)

import sys
sys.stdout.buffer.write(cloudpickle.dumps(CustomDataSource))
"#,
            ])
            .output()
            .expect("pickle datasource");
        assert!(
            pickle_out.status.success(),
            "pickle script failed: {}",
            String::from_utf8_lossy(&pickle_out.stderr)
        );
        let command_bytes = pickle_out.stdout;

        let server = SparkConnectServer::new();
        let session_id = Uuid::new_v4().to_string();

        // 1. RegisterDataSource
        let reg_stream = server
            .execute_plan(Request::new(proto::ExecutePlanRequest {
                session_id: session_id.clone(),
                plan: Some(proto::Plan {
                    op_type: Some(proto::plan::OpType::Command(proto::Command {
                        command_type: Some(proto::command::CommandType::RegisterDataSource(
                            proto::CommonInlineUserDefinedDataSource {
                                name: "custom_py_ds".into(),
                                data_source: Some(
                                    proto::common_inline_user_defined_data_source::DataSource::PythonDataSource(
                                        proto::PythonDataSource {
                                            command: command_bytes.clone(),
                                            python_ver: py_ver.clone(),
                                        },
                                    ),
                                ),
                            },
                        )),
                    })),
                }),
                ..Default::default()
            }))
            .await
            .expect("register python datasource");
        let mut reg_stream = reg_stream.into_inner();
        while let Some(item) = reg_stream.next().await {
            item.expect("register frame ok");
        }

        // 2. Read via format("custom_py_ds") with options
        let mut read_stream = server
            .execute_plan(Request::new(proto::ExecutePlanRequest {
                session_id: session_id.clone(),
                plan: Some(proto::Plan {
                    op_type: Some(proto::plan::OpType::Root(proto::Relation {
                        common: None,
                        rel_type: Some(proto::relation::RelType::Read(proto::Read {
                            read_type: Some(proto::read::ReadType::DataSource(
                                proto::read::DataSource {
                                    format: Some("custom_py_ds".into()),
                                    options: HashMap::from([
                                        ("num_parts".into(), "3".into()),
                                        ("TAG".into(), "ok".into()),
                                    ]),
                                    ..Default::default()
                                },
                            )),
                            is_streaming: false,
                        })),
                    })),
                }),
                ..Default::default()
            }))
            .await
            .expect("read python datasource")
            .into_inner();
        let mut pairs = Vec::new();
        while let Some(item) = read_stream.next().await {
            let resp = item.expect("read frame ok");
            if let Some(proto::execute_plan_response::ResponseType::ArrowBatch(ab)) =
                resp.response_type
            {
                let reader = datafusion::arrow::ipc::reader::StreamReader::try_new(
                    std::io::Cursor::new(&ab.data),
                    None,
                )
                .expect("arrow ipc");
                for batch in reader {
                    let batch = batch.expect("batch");
                    let ids = batch
                        .column(0)
                        .as_primitive::<datafusion::arrow::datatypes::Int32Type>();
                    let labels = batch.column(1).as_string::<i32>();
                    for i in 0..batch.num_rows() {
                        pairs.push((ids.value(i), labels.value(i).to_owned()));
                    }
                }
            }
        }
        pairs.sort();
        assert_eq!(
            pairs,
            vec![
                (0, "p0_ok".into()),
                (1, "p1_ok".into()),
                (2, "p2_ok".into()),
            ]
        );

        // 3. Write via WriteOperation(source="custom_py_ds")
        let out_file = std::env::temp_dir().join(format!("spark_rust_pyds_{}.jsonl", Uuid::new_v4()));
        let mut write_stream = server
            .execute_plan(Request::new(proto::ExecutePlanRequest {
                session_id: session_id.clone(),
                plan: Some(proto::Plan {
                    op_type: Some(proto::plan::OpType::Command(proto::Command {
                        command_type: Some(proto::command::CommandType::WriteOperation(
                            proto::WriteOperation {
                                input: Some(proto::Relation {
                                    common: None,
                                    rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                                        query: "SELECT 10 AS id, 'ten' AS label UNION ALL SELECT 20 AS id, 'twenty' AS label".into(),
                                        ..Default::default()
                                    })),
                                }),
                                source: Some("custom_py_ds".into()),
                                mode: proto::write_operation::SaveMode::Overwrite as i32,
                                save_type: Some(proto::write_operation::SaveType::Path(
                                    out_file.to_string_lossy().into_owned(),
                                )),
                                ..Default::default()
                            },
                        )),
                    })),
                }),
                ..Default::default()
            }))
            .await
            .expect("write python datasource")
            .into_inner();
        while let Some(item) = write_stream.next().await {
            item.expect("write frame ok");
        }
        let mut written: Vec<String> = std::fs::read_to_string(&out_file)
            .expect("read written file")
            .lines()
            .map(str::to_owned)
            .collect();
        written.sort();
        assert_eq!(
            written,
            vec![
                r#"{"id": 10, "label": "ten"}"#.to_owned(),
                r#"{"id": 20, "label": "twenty"}"#.to_owned(),
            ]
        );
        let _ = std::fs::remove_file(&out_file);

        // 4. Inline CommonInlineUserDefinedDataSource relation
        let mut inline_stream = server
            .execute_plan(Request::new(proto::ExecutePlanRequest {
                session_id: session_id.clone(),
                plan: Some(proto::Plan {
                    op_type: Some(proto::plan::OpType::Root(proto::Relation {
                        common: None,
                        rel_type: Some(
                            proto::relation::RelType::CommonInlineUserDefinedDataSource(
                                proto::CommonInlineUserDefinedDataSource {
                                    name: "inline_py_ds".into(),
                                    data_source: Some(
                                        proto::common_inline_user_defined_data_source::DataSource::PythonDataSource(
                                            proto::PythonDataSource {
                                                command: command_bytes,
                                                python_ver: py_ver,
                                            },
                                        ),
                                    ),
                                },
                            ),
                        ),
                    })),
                }),
                ..Default::default()
            }))
            .await
            .expect("inline python datasource")
            .into_inner();
        let mut inline_rows = 0usize;
        while let Some(item) = inline_stream.next().await {
            let resp = item.expect("inline frame ok");
            if let Some(proto::execute_plan_response::ResponseType::ArrowBatch(ab)) =
                resp.response_type
            {
                let reader = datafusion::arrow::ipc::reader::StreamReader::try_new(
                    std::io::Cursor::new(&ab.data),
                    None,
                )
                .expect("arrow ipc");
                for batch in reader {
                    inline_rows += batch.expect("batch").num_rows();
                }
            }
        }
        assert_eq!(inline_rows, 2);
    }

    #[tokio::test]
    async fn execute_external_command_validates_inputs_and_routes_to_jvm_bridge() {
        use proto::spark_connect_service_server::SparkConnectService;
        use uuid::Uuid;

        let server = SparkConnectServer::new();
        let session_id = Uuid::new_v4().to_string();

        // Empty runner must fail like Spark 4.3.0
        let empty_runner = server
            .execute_plan(Request::new(proto::ExecutePlanRequest {
                session_id: session_id.clone(),
                plan: Some(proto::Plan {
                    op_type: Some(proto::plan::OpType::Command(proto::Command {
                        command_type: Some(proto::command::CommandType::ExecuteExternalCommand(
                            proto::ExecuteExternalCommand {
                                runner: String::new(),
                                command: "echo hi".into(),
                                options: HashMap::new(),
                            },
                        )),
                    })),
                }),
                ..Default::default()
            }))
            .await
            .err()
            .expect("empty runner should fail");
        assert!(empty_runner.message().contains("runner cannot be empty"));

        // Empty command must fail like Spark 4.3.0
        let empty_cmd = server
            .execute_plan(Request::new(proto::ExecutePlanRequest {
                session_id,
                plan: Some(proto::Plan {
                    op_type: Some(proto::plan::OpType::Command(proto::Command {
                        command_type: Some(proto::command::CommandType::ExecuteExternalCommand(
                            proto::ExecuteExternalCommand {
                                runner: "com.example.MyRunner".into(),
                                command: String::new(),
                                options: HashMap::new(),
                            },
                        )),
                    })),
                }),
                ..Default::default()
            }))
            .await
            .err()
            .expect("empty command should fail");
        assert!(empty_cmd.message().contains("command cannot be empty"));
    }
}

/// SQL text of a plan whose root is a SQL relation or SQL command.
fn plan_sql_text(request: &proto::ExecutePlanRequest) -> Option<String> {
    let relation_sql = |relation: &proto::Relation| match &relation.rel_type {
        Some(proto::relation::RelType::Sql(sql)) => Some(sql.query.clone()),
        _ => None,
    };
    match request.plan.as_ref()?.op_type.as_ref()? {
        proto::plan::OpType::Root(relation) => relation_sql(relation),
        proto::plan::OpType::Command(command) => match command.command_type.as_ref()? {
            proto::command::CommandType::SqlCommand(sql) => {
                #[allow(deprecated)]
                let text = sql.sql.clone();
                sql.input
                    .as_ref()
                    .and_then(relation_sql)
                    .or((!text.is_empty()).then_some(text))
            }
            _ => None,
        },
        _ => None,
    }
}

/// Spark ends analysis errors with the query position: `; line L pos P;`
/// for SQL text, `;` for DataFrame plans.
/// Spark's `; line L pos P;` origin of a failing CAST: the `CAST(` whose
/// `AS <type>` names the message's target type.
fn cast_error_position(message: &str, sql: &str) -> Option<String> {
    let target = between_text(message, "\" to \"", "\".")?.to_ascii_lowercase();
    let lower = sql.to_ascii_lowercase();
    let squash = |text: &str| text.split_whitespace().collect::<Vec<_>>().join(" ");
    lower.match_indices("cast(").find_map(|(at, _)| {
        let mut depth = 0_i32;
        let mut end = None;
        for (offset, c) in lower[at + 4..].char_indices() {
            match c {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        end = Some(at + 4 + offset);
                        break;
                    }
                }
                _ => {}
            }
        }
        let body = squash(&lower[at + 5..end?]);
        if !body.ends_with(&format!(" as {target}")) {
            return None;
        }
        let before = &sql[..at];
        let line = before.matches('\n').count() + 1;
        let pos = before.rsplit('\n').next().unwrap_or(before).chars().count();
        Some(format!("; line {line} pos {pos};"))
    })
}

/// `trunc(<TIME>, fmt)`: Spark's DATATYPE_MISMATCH naming the TIME operand.
fn trunc_time_error(message: &str, sql: &str) -> Option<String> {
    if !message.contains("Function 'trunc' requires Date, but received Time") {
        return None;
    }
    let lower = sql.to_ascii_lowercase();
    let at = lower
        .match_indices("trunc(")
        .find(|(at, _)| !lower[..*at].ends_with(|c: char| c.is_alphanumeric() || c == '_'))?
        .0;
    let rest = &sql[at + 6..];
    let mut depth = 0_i32;
    let mut quote = None::<char>;
    let end = rest
        .char_indices()
        .find(|&(_, c)| {
            match (quote, c) {
                (Some(q), c) if c == q => quote = None,
                (Some(_), _) => {}
                (None, '\'' | '"') => quote = Some(c),
                (None, '(') => depth += 1,
                (None, ')') if depth > 0 => depth -= 1,
                (None, ',' | ')') if depth == 0 => return true,
                _ => {}
            }
            false
        })?
        .0;
    let argument = rest[..end].trim();
    // `TIME'09:32:05'` prints as `TIME '09:32:05'`.
    let shown = match argument.get(..4) {
        Some(head)
            if head.eq_ignore_ascii_case("TIME")
                && argument[4..].trim_start().starts_with('\'') =>
        {
            format!("TIME {}", argument[4..].trim_start())
        }
        _ => argument.trim_matches('`').to_owned(),
    };
    let before = &sql[..at];
    let line = before.matches('\n').count() + 1;
    let pos = before.rsplit('\n').next().unwrap_or(before).chars().count();
    Some(format!(
        "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve \"{shown}\" due to data type mismatch: cannot cast \"TIME(6)\" to \"DATE\". SQLSTATE: 42K09; line {line} pos {pos};"
    ))
}

/// Spark's `ParseException` text: the message, its `(line L, pos P)` and
/// the query with a `^^^` marker under the failing line.
fn parse_error_text(message: &str, sql: &str) -> Option<String> {
    let lines: Vec<&str> = sql.split('\n').collect();
    let (message, line, pos) = match message.rsplit_once(" (line ") {
        Some((head, place)) if head.ends_with("SQLSTATE: 42601") => {
            let (line, pos) = place.strip_suffix(')')?.split_once(", pos ")?;
            (
                head,
                line.parse::<usize>().ok()?,
                pos.parse::<usize>().ok()?,
            )
        }
        // End of input: the end of the last line.
        _ if message.contains(" at or near end of input.") => {
            (message, lines.len(), lines.last()?.chars().count())
        }
        _ => return None,
    };
    // The marker stays inside the query whatever the message claims.
    let line = line.clamp(1, lines.len());
    let pos = pos.min(lines[line - 1].chars().count());
    // ANTLR's `extra input` names a last token only.
    let message = match between_text(message, "near '", "': extra input '") {
        Some(token) => {
            let tail: String = lines[line - 1].chars().skip(pos).collect::<String>()
                + "\n"
                + &lines[line..].join("\n");
            let last = tail.strip_prefix(token).is_some_and(|rest| {
                rest.trim_matches(|c: char| c.is_whitespace() || c == ';')
                    .is_empty()
            });
            // A script's SET VAR keeps Spark's hint wherever it stands.
            let script = sql.trim_start().get(..5).is_some_and(|w| w.eq_ignore_ascii_case("begin"));
            if last || script {
                message.to_owned()
            } else {
                message.replacen(&format!(": extra input '{token}'"), "", 1)
            }
        }
        None => message.to_owned(),
    };
    let (above, below) = lines.split_at(line);
    let mut text = format!("\n{message} (line {line}, pos {pos})\n\n== SQL ==\n");
    for part in above {
        text.push_str(part);
        text.push('\n');
    }
    text.push_str(&"-".repeat(pos));
    text.push_str("^^^\n");
    for part in below {
        text.push_str(part);
        text.push('\n');
    }
    Some(text)
}

/// `; line L pos P` of a DDL command's table: the word after its keywords
/// (`SHOW TABLE EXTENDED`: the LIKE pattern).
fn command_table_position(sql: &str) -> Option<String> {
    const KEYWORDS: [&str; 8] =
        ["ALTER", "TABLE", "VIEW", "TRUNCATE", "MSCK", "REPAIR", "SHOW", "PARTITIONS"];
    let upper = sql.to_ascii_uppercase();
    let skip = |at: usize| at + (upper[at..].len() - upper[at..].trim_start().len());
    let mut at = skip(0);
    if upper[at..].starts_with("SHOW TABLE EXTENDED") {
        at = skip(upper.find(" LIKE ")? + 6);
    } else {
        loop {
            let end = upper[at..].find(char::is_whitespace).map_or(upper.len(), |end| at + end);
            if !KEYWORDS.contains(&&upper[at..end]) {
                break;
            }
            at = skip(end);
        }
    }
    let before = sql.get(..at)?;
    let line = before.matches('\n').count() + 1;
    let pos = before.rsplit('\n').next().unwrap_or(before).chars().count();
    (at < sql.len()).then(|| format!("; line {line} pos {pos}"))
}

/// `; line L pos P` of the `GROUP BY`/`ORDER BY` item `index` (a number).
fn clause_item_position(sql: &str, clause: &str, index: &str) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    let token = |at: usize| {
        !lower[..at].ends_with(|c: char| c.is_alphanumeric() || c == '_' || c == '.' || c == '-')
            && !lower[at + index.len()..]
                .starts_with(|c: char| c.is_alphanumeric() || c == '_' || c == '.')
    };
    let at = lower.match_indices(clause).find_map(|(start, _)| {
        let by = lower[start + clause.len()..]
            .trim_start()
            .strip_prefix("by")?;
        let from = lower.len() - by.len();
        lower[from..]
            .match_indices(index)
            .map(|(at, _)| from + at)
            .find(|&at| token(at))
    })?;
    let before = &sql[..at];
    let line = before.matches('\n').count() + 1;
    let pos = before.rsplit('\n').next().unwrap_or(before).chars().count();
    Some(format!("; line {line} pos {pos}"))
}

/// `; line L pos P;` of the first aggregate call inside another one.
fn nested_aggregate_position(sql: &str) -> Option<String> {
    // Spark's aggregate functions, space separated.
    const AGGREGATES: &str = " any any_value approx_count_distinct array_agg avg bool_and bool_or collect_list collect_set \
        corr count count_if covar_pop covar_samp every first kurtosis last listagg \
        max max_by mean median min min_by mode percentile percentile_approx skewness some \
        stddev stddev_pop stddev_samp string_agg sum try_avg try_sum var_pop var_samp variance ";
    let lower = sql.to_ascii_lowercase();
    let calls: Vec<(usize, usize)> = lower
        .match_indices('(')
        .filter_map(|(open, _)| {
            let start = lower[..open]
                .trim_end_matches(|c: char| c.is_ascii_alphanumeric() || c == '_')
                .len();
            if start == open || !AGGREGATES.contains(&format!(" {} ", &lower[start..open])) {
                return None;
            }
            let mut depth = 0_i32;
            let close = lower[open..].char_indices().find_map(|(offset, c)| {
                match c {
                    '(' => depth += 1,
                    ')' => {
                        depth -= 1;
                        if depth == 0 {
                            return Some(open + offset);
                        }
                    }
                    _ => {}
                }
                None
            })?;
            Some((start, close))
        })
        .collect();
    let at = calls.iter().find_map(|&(start, _)| {
        calls
            .iter()
            .any(|&(outer, close)| outer < start && start < close)
            .then_some(start)
    })?;
    let before = &sql[..at];
    let line = before.matches('\n').count() + 1;
    let pos = before.rsplit('\n').next().unwrap_or(before).chars().count();
    Some(format!("; line {line} pos {pos};"))
}

/// The one candidate of `spans`.
fn single(spans: &[(usize, usize)]) -> Option<(usize, usize)> {
    match spans {
        [only] => Some(*only),
        _ => None,
    }
}

/// Byte span of the expression a runtime error comes from, when the query
/// has a single candidate: the `CAST(... AS <type>)` of a malformed value,
/// or the division/remainder by a literal zero.
fn runtime_error_fragment(message: &str, sql: &str) -> Option<(usize, usize)> {
    let lower = sql.to_ascii_lowercase();
    if message.starts_with("[CAST_INVALID_INPUT]") {
        let value = between_text(message, "The value ", " of the type")?.to_ascii_lowercase();
        let target = between_text(message, "cannot be cast to \"", "\"")?.to_ascii_lowercase();
        let squash = |text: &str| text.split_whitespace().collect::<Vec<_>>().join(" ");
        let mut casts = Vec::new();
        let mut literal = Vec::new();
        for (at, _) in lower.match_indices("cast(") {
            if lower[..at].ends_with(|c: char| c.is_alphanumeric() || c == '_') {
                continue;
            }
            let mut depth = 0_i32;
            let close = lower[at + 4..].char_indices().find_map(|(offset, c)| {
                match c {
                    '(' => depth += 1,
                    ')' => {
                        depth -= 1;
                        if depth == 0 {
                            return Some(at + 4 + offset);
                        }
                    }
                    _ => {}
                }
                None
            });
            let Some(close) = close else { continue };
            let body = squash(&lower[at + 5..close]);
            if body.ends_with(&format!(" as {target}")) {
                casts.push((at, close + 1));
                if body.starts_with(&format!("{value} ")) {
                    literal.push((at, close + 1));
                }
            }
        }
        return single(&literal).or_else(|| single(&casts));
    }
    // `<dividend> / 0`, `<dividend> div 0`, `<dividend> % 0`.
    let operators: &[&str] = if message.starts_with("[DIVIDE_BY_ZERO]") {
        &["/", "div"]
    } else {
        &["%"]
    };
    let mut spans = Vec::new();
    for operator in operators {
        for (at, _) in lower.match_indices(operator) {
            let word = |c: char| c.is_alphanumeric() || c == '_';
            if operator.starts_with(char::is_alphabetic)
                && (lower[..at].ends_with(word) || lower[at + operator.len()..].starts_with(word))
            {
                continue;
            }
            let zero = lower[at + operator.len()..].trim_start();
            if !zero.starts_with('0') || zero[1..].starts_with(|c: char| word(c) || c == '.') {
                continue;
            }
            let end = lower.len() - zero.len() + 1;
            // The dividend: a name, a number or a (call) parenthesis.
            let left = lower[..at].trim_end();
            let start = if left.ends_with(')') {
                let mut depth = 0_i32;
                let open = left.char_indices().rev().find_map(|(offset, c)| {
                    match c {
                        ')' => depth += 1,
                        '(' => {
                            depth -= 1;
                            if depth == 0 {
                                return Some(offset);
                            }
                        }
                        _ => {}
                    }
                    None
                });
                let Some(open) = open else { continue };
                left[..open].trim_end_matches(word).len()
            } else {
                left.trim_end_matches(|c: char| word(c) || c == '.' || c == '`')
                    .len()
            };
            if start < left.len() {
                spans.push((start, end));
            }
        }
    }
    single(&spans)
}

/// `[UNSUPPORTED_DATATYPE]` points at the type name: `== SQL (line L, position P) ==`.
fn datatype_error_text(message: &str, sql: &str) -> Option<String> {
    let name = between_text(message, "Unsupported data type \"", "\".")?.to_ascii_lowercase();
    let lower = sql.to_ascii_lowercase();
    let at = lower.match_indices(&name).map(|(at, _)| at).find(|&at| {
        !lower[..at].ends_with(|c: char| c.is_alphanumeric() || c == '_')
            && !lower[at + name.len()..].starts_with(|c: char| c.is_alphanumeric() || c == '_')
    })?;
    let before = &sql[..at];
    let line_start = before.rfind('\n').map_or(0, |at| at + 1);
    let line = before.matches('\n').count() + 1;
    let column = sql[line_start..at].chars().count();
    let line_text = sql[line_start..].split('\n').next().unwrap_or_default();
    Some(format!(
        "\n{message}\n== SQL (line {line}, position {}) ==\n{line_text}\n{}{}\n",
        column + 1,
        " ".repeat(column),
        "^".repeat(name.chars().count())
    ))
}

/// Spark's full `TABLE_OR_VIEW_NOT_FOUND`: the search path, the hints and
/// the query position (`;` for DataFrame plans; none for DROP, which names
/// the table in the current schema).
fn missing_table_text(message: &str, sql: Option<&str>, database: &str) -> Option<String> {
    let name = between_text(message, "The table or view ", " cannot be found")?;
    let drop = sql.is_some_and(|sql| {
        sql.trim_start()
            .get(..5)
            .is_some_and(|word| word.eq_ignore_ascii_case("drop "))
    });
    let current = format!("`spark_catalog`.`{database}`");
    let (shown, search, suffix) = if drop {
        let shown = match name.matches("`.`").count() {
            0 => format!("{current}.{name}"),
            1 => format!("`spark_catalog`.{name}"),
            _ => name.to_owned(),
        };
        // DROP searches the namespace the name resolves to.
        let search = shown
            .rsplit_once("`.`")
            .map_or_else(|| current.clone(), |(namespace, _)| format!("{namespace}`"));
        (shown, search, String::new())
    } else {
        let plain = name.replace('`', "").to_ascii_lowercase();
        // Spark names the table as the query spells it.
        let found = sql.and_then(|sql| {
            let lower = sql.to_ascii_lowercase();
            let boundary = |c: Option<char>| {
                c.is_none_or(|c| !(c.is_alphanumeric() || c == '_' || c == '.' || c == '`'))
            };
            let (at, _) = lower.match_indices(&plain).find(|(at, _)| {
                boundary(lower[..*at].chars().next_back())
                    && boundary(lower[at + plain.len()..].chars().next())
            })?;
            let before = &sql[..at];
            let line = before.matches('\n').count() + 1;
            let pos = before.rsplit('\n').next().unwrap_or(before).chars().count();
            let written = sql[at..at + plain.len()]
                .split('.')
                .map(|part| format!("`{part}`"))
                .collect::<Vec<_>>()
                .join(".");
            Some((format!("; line {line} pos {pos};"), written))
        });
        // SHOW TABLE EXTENDED ... PARTITION names the table by its LIKE text.
        let found = found.or_else(|| {
            sql.filter(|sql| sql.trim_start().to_ascii_uppercase().starts_with("SHOW TABLE EXTENDED"))
                .and_then(command_table_position)
                .map(|suffix| (format!("{suffix};"), name.to_owned()))
        });
        let (suffix, shown) = found.unwrap_or_else(|| (";".to_owned(), name.to_owned()));
        // DDL commands resolve a table or view only (no builtin namespace).
        let like = sql.is_some_and(|sql| {
            let upper = sql.trim_start().to_ascii_uppercase();
            (upper.starts_with("CREATE TABLE") && upper.contains(" LIKE "))
                || ["ALTER ", "SHOW ", "TRUNCATE ", "ANALYZE ", "REFRESH ", "MSCK ", "COMMENT "]
                    .iter()
                    .any(|command| upper.starts_with(command))
        });
        let builtin = if like { "" } else { "`system`.`builtin`, " };
        (
            shown,
            format!("{builtin}`system`.`session`, {current}"),
            suffix,
        )
    };
    Some(format!(
        "[TABLE_OR_VIEW_NOT_FOUND] The table or view {shown} cannot be found. Verify the spelling and correctness of the schema and catalog.\nSearch path: [{search}].\nIf you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.\nTo tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01{suffix}"
    ))
}

/// Python call sites (`PythonOrigin`) and expression strings of a
/// DataFrame plan: Spark's `== DataFrame ==` context and the positions of
/// errors inside `filter("...")`/`selectExpr` strings.
#[derive(Default)]
struct PlanOrigins {
    origins: Vec<(String, String)>,
    expressions: Vec<String>,
}

fn plan_origins(request: &proto::ExecutePlanRequest) -> PlanOrigins {
    let Some(plan) = request.plan.as_ref() else {
        return PlanOrigins::default();
    };
    // ponytail: read from the plan's Debug text; big plans (local data) are skipped.
    if prost::Message::encoded_len(plan) > 1 << 20 {
        return PlanOrigins::default();
    }
    let text = format!("{plan:?}");
    let origins = text
        .match_indices("PythonOrigin { fragment: \"")
        .filter_map(|(at, marker)| {
            let (fragment, rest) = debug_string(&text[at + marker.len()..])?;
            let (call_site, _) = debug_string(rest.strip_prefix(", call_site: \"")?)?;
            Some((fragment, call_site))
        })
        .collect();
    let expressions = text
        .match_indices("ExpressionString { expression: \"")
        .filter_map(|(at, marker)| Some(debug_string(&text[at + marker.len()..])?.0))
        .collect();
    PlanOrigins {
        origins,
        expressions,
    }
}

/// The `{:?}`-escaped string that `text` starts with (after its opening
/// quote) and the text after its closing quote.
fn debug_string(text: &str) -> Option<(String, &str)> {
    let mut out = String::new();
    let mut chars = text.char_indices();
    while let Some((at, c)) = chars.next() {
        match c {
            '"' => return Some((out, &text[at + 1..])),
            '\\' => match chars.next()?.1 {
                'n' => out.push('\n'),
                't' => out.push('\t'),
                'r' => out.push('\r'),
                '0' => out.push('\0'),
                'u' => {
                    // `\u{hex}`
                    let rest = &text[at + 2..];
                    let close = rest.find('}')?;
                    let code = u32::from_str_radix(rest.get(1..close)?, 16).ok()?;
                    out.push(char::from_u32(code)?);
                    for _ in 0..=close {
                        chars.next();
                    }
                }
                other => out.push(other),
            },
            c => out.push(c),
        }
    }
    None
}

/// Spark's `== DataFrame ==` block of a runtime error: the call site of the
/// one Python operation (`__add__`, `__getitem__`, ...) it can come from.
fn dataframe_context(message: &str, origins: &PlanOrigins) -> Option<String> {
    const ARITHMETIC: &[&str] = &[
        "__add__",
        "__radd__",
        "__sub__",
        "__rsub__",
        "__mul__",
        "__rmul__",
        "__truediv__",
        "__rtruediv__",
        "__mod__",
        "__rmod__",
    ];
    let candidates: &[&[&str]] = if message.starts_with("[DIVIDE_BY_ZERO]") {
        &[&["__truediv__", "__rtruediv__", "__floordiv__"]]
    } else if message.starts_with("[REMAINDER_BY_ZERO]") {
        &[&["__mod__", "__rmod__"]]
    } else if message.starts_with("[INVALID_ARRAY_INDEX]") {
        &[&["__getitem__"]]
    } else if message.starts_with("[CAST_INVALID_INPUT]") {
        &[ARITHMETIC, &["cast"]]
    } else if message.contains("'try_add'") {
        &[&["__add__", "__radd__"]]
    } else if message.contains("'try_subtract'") {
        &[&["__sub__", "__rsub__"]]
    } else if message.contains("'try_multiply'") {
        &[&["__mul__", "__rmul__"]]
    } else {
        return None;
    };
    candidates.iter().find_map(|fragments| {
        let mut found: Vec<&(String, String)> = origins
            .origins
            .iter()
            .filter(|(fragment, _)| fragments.contains(&fragment.as_str()))
            .collect();
        found.sort();
        found.dedup();
        match found.as_slice() {
            [(fragment, call_site)] => Some(format!(
                "\n== DataFrame ==\n\"{fragment}\" was called from\n{call_site}\n"
            )),
            _ => None,
        }
    })
}

/// `; line L pos P;` of column `name` in the one expression string naming it.
fn expression_string_position(name: &str, origins: &PlanOrigins) -> Option<String> {
    let needle = name.replace('`', "").to_ascii_lowercase();
    let word = |c: Option<char>| c.is_some_and(|c| c.is_alphanumeric() || c == '_');
    let mut found = origins.expressions.iter().filter_map(|text| {
        let lower = text.to_ascii_lowercase();
        let at = lower.match_indices(&needle).map(|(at, _)| at).find(|&at| {
            !word(lower[..at].chars().next_back())
                && !word(lower[at + needle.len()..].chars().next())
        })?;
        let before = &text[..at];
        let line = before.matches('\n').count() + 1;
        let pos = before.rsplit('\n').next().unwrap_or(before).chars().count();
        Some(format!("; line {line} pos {pos};"))
    });
    let first = found.next()?;
    found.next().is_none().then_some(first)
}

/// The function an unresolved-routine or argument-count error names.
fn routine_name(message: &str) -> Option<Option<&str>> {
    if message.starts_with("[UNRESOLVED_ROUTINE]") && message.ends_with("SQLSTATE: 42883") {
        Some(between_text(message, "routine `", "`"))
    } else if message.starts_with("[WRONG_NUM_ARGS.") && message.ends_with("SQLSTATE: 42605") {
        Some(between_text(message, "The `", "` requires"))
    } else if message.starts_with("[NOT_A_SCALAR_FUNCTION]") && message.ends_with("SQLSTATE: 42887") {
        Some(between_text(message, "] `", "` appears"))
    } else {
        None
    }
}

/// `; line L pos P` of the first call of `name` in `sql`.
fn routine_position(sql: &str, name: &str) -> Option<String> {
    let (lower, name) = (sql.to_ascii_lowercase(), name.to_ascii_lowercase());
    let at = lower.match_indices(&name).map(|(at, _)| at).find(|&at| {
        !lower[..at].ends_with(|c: char| c.is_alphanumeric() || c == '_' || c == '.')
            && lower[at + name.len()..].trim_start().starts_with('(')
    })?;
    let before = &sql[..at];
    let line = before.matches('\n').count() + 1;
    let pos = before.rsplit('\n').next().unwrap_or(before).chars().count();
    Some(format!("; line {line} pos {pos}"))
}

/// Runtime errors Spark shows with their `== SQL ==` context.
fn has_runtime_context(message: &str) -> bool {
    (message.starts_with("[CAST_INVALID_INPUT]") && message.ends_with("SQLSTATE: 22018"))
        || ((message.starts_with("[DIVIDE_BY_ZERO]") || message.starts_with("[REMAINDER_BY_ZERO]"))
            && message.ends_with("SQLSTATE: 22012"))
        || ((message.starts_with("[INVALID_ARRAY_INDEX]")
            || message.starts_with("[INVALID_ARRAY_INDEX_IN_ELEMENT_AT]")
            || message.starts_with("[ARITHMETIC_OVERFLOW]"))
            && message.ends_with("SQLSTATE: 22003"))
}

/// A `selectExpr`/`expr` string's `ParseException` with Spark's context:
/// the first string of the plan that does not parse.
/// `texts` are the plan's [`crate::relation_tree_expression_texts`].
fn expression_parse_error(status: Status, texts: &[String], sql: Option<&str>) -> Status {
    if sql.is_some() {
        return status;
    }
    let strings = || texts.iter().filter_map(|t| t.strip_prefix(crate::EXPRESSION_STRING));
    // A runtime error raised within a string: its `== SQL ==` context there.
    if has_runtime_context(status.message()) {
        let context = strings().find_map(|text| {
            // Found in `SELECT text`, shown within the text.
            let sql = format!("SELECT {text}");
            let (start, end) = runtime_error_fragment(status.message(), &sql)
                .or_else(|| engine_sql::spark_runtime_fragment(status.message(), &sql))?;
            Some(engine_sql::spark_sql_context(text, start.checked_sub(7)?, end.checked_sub(7)?))
        });
        return match context {
            Some(context) => spark_status(status.code(), format!("{}{context}", status.message())),
            None => status,
        };
    }
    if let Some(Some(name)) = routine_name(status.message()) {
        return match strings().find_map(|text| routine_position(text, name)) {
            Some(suffix) => spark_status(status.code(), format!("{}{suffix}", status.message())),
            None => status,
        };
    }
    if !status.message().starts_with("[PARSE_SYNTAX_ERROR]") {
        return status;
    }
    let failing = strings().find(|text| {
        engine_sql::parse_spark_sql(&format!("SELECT {text}")).is_none()
    });
    match failing.and_then(|text| parse_error_text(status.message(), text)) {
        Some(text) => spark_status(status.code(), text),
        None => status,
    }
}

fn with_error_position(
    status: Status,
    sql: Option<&str>,
    origins: &PlanOrigins,
    database: &str,
) -> Status {
    let message = status.message();
    if message.starts_with("[TABLE_OR_VIEW_NOT_FOUND]")
        && message.ends_with("correctness of the schema and catalog.")
    {
        if let Some(text) = missing_table_text(message, sql, database) {
            return spark_status(status.code(), text);
        }
        return status;
    }
    // Spark points at the command's table name (not for RENAME).
    if (message.starts_with("[EXPECT_TABLE_NOT_VIEW.")
        || message.starts_with("[EXPECT_VIEW_NOT_TABLE.")
        || message.starts_with("[EXPECT_PERMANENT_VIEW_NOT_TEMP]"))
        && message.ends_with("SQLSTATE: 42809")
        && !message.contains("'ALTER TABLE' expects")
        && !message.contains("does not support ALTER VIEW.")
    {
        if let Some(suffix) = sql.and_then(command_table_position) {
            return spark_status(status.code(), format!("{message}{suffix}"));
        }
        return status;
    }
    if message.starts_with("[PARSE_SYNTAX_ERROR]") {
        if let Some(text) = sql.and_then(|sql| parse_error_text(message, sql)) {
            return spark_status(status.code(), text);
        }
        return status;
    }
    if message.starts_with("[UNSUPPORTED_DATATYPE]") && message.ends_with("SQLSTATE: 0A000") {
        if let Some(text) = sql.and_then(|sql| datatype_error_text(message, sql)) {
            return spark_status(status.code(), text);
        }
        return status;
    }
    // DataFusion's analysis errors, named as Spark names the expression.
    if let Some(text) = sql.and_then(|sql| engine_sql::spark_sql_error(message, sql)) {
        return spark_status(status.code(), text);
    }
    // DataFrame `filter(lit('abc'))`: Spark's FILTER_NOT_BOOLEAN.
    if let Some(rest) = message
        .split_once("Cannot create filter with non-boolean predicate '")
        .map(|(_, rest)| rest)
        .filter(|_| sql.is_none())
    {
        let parsed = rest.rsplit_once("' returning ").and_then(|(predicate, data_type)| {
            let data_type = data_type.lines().next()?.trim();
            let data_type: datafusion::arrow::datatypes::DataType = data_type.parse().ok()?;
            // `Utf8("abc")` / `Int64(1)` literals print as their value.
            let name = match predicate.split_once('(') {
                Some((head, value))
                    if !head.is_empty() && head.chars().all(|c| c.is_ascii_alphanumeric()) =>
                {
                    let value = value.strip_suffix(')')?;
                    value
                        .strip_prefix('"')
                        .and_then(|v| v.strip_suffix('"'))
                        .unwrap_or(value)
                        .to_owned()
                }
                // A column of an unnamed relation: Spark shows the name.
                _ => predicate.strip_prefix("?table?.").unwrap_or(predicate).to_owned(),
            };
            Some((name, crate::spark_type_name(&data_type)))
        });
        if let Some((name, data_type)) = parsed {
            return spark_status(
                status.code(),
                format!(
                    "[DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN] Cannot resolve \"{name}\" due to data type mismatch: Filter expression \"{name}\" of type \"{data_type}\" is not a boolean. SQLSTATE: 42K09;"
                ),
            );
        }
    }
    // Spark appends the plan to these: `;` (and the SELECT's origin in SQL).
    if ((message.starts_with("[MISSING_AGGREGATION]") || message.starts_with("[MISSING_GROUP_BY]"))
        && message.ends_with("SQLSTATE: 42803"))
        || (sql.is_none() && message.starts_with("[DATATYPE_MISMATCH.") && message.ends_with("SQLSTATE: 42K09"))
    {
        return spark_status(status.code(), format!("{message};"));
    }
    // Spark points at the call: `; line L pos P`.
    if let Some(name) = routine_name(message) {
        let suffix = sql.zip(name).and_then(|(sql, name)| routine_position(sql, name));
        if let Some(suffix) = suffix {
            return spark_status(status.code(), format!("{message}{suffix}"));
        }
        return status;
    }
    if let Some(text) = sql.and_then(|sql| trunc_time_error(message, sql)) {
        return spark_status(status.code(), text);
    }
    for (class, clause) in [
        ("[GROUP_BY_POS_OUT_OF_RANGE]", "group"),
        ("[ORDER_BY_POS_OUT_OF_RANGE]", "order"),
    ] {
        if !message.starts_with(class) || !message.ends_with("SQLSTATE: 42805") {
            continue;
        }
        let place = sql
            .zip(between_text(message, " position ", " is not"))
            .and_then(|(sql, index)| clause_item_position(sql, clause, index));
        return match place {
            Some(place) => spark_status(status.code(), format!("{message}{place}")),
            None => status,
        };
    }
    if message.starts_with("[NESTED_AGGREGATE_FUNCTION]") && message.ends_with("SQLSTATE: 42607") {
        let place = sql
            .and_then(nested_aggregate_position)
            .unwrap_or_else(|| ";".to_owned());
        return spark_status(status.code(), format!("{message}{place}"));
    }
    if has_runtime_context(message) {
        let fragment = sql.and_then(|sql| {
            runtime_error_fragment(message, sql)
                .or_else(|| engine_sql::spark_runtime_fragment(message, sql))
                .map(|span| (sql, span))
        });
        if sql.is_none() {
            if let Some(context) = dataframe_context(message, origins) {
                return spark_status(status.code(), format!("{message}{context}"));
            }
        }
        return match fragment {
            Some((sql, (start, end))) => spark_status(
                status.code(),
                format!(
                    "{message}{}",
                    engine_sql::spark_sql_context(sql, start, end)
                ),
            ),
            None => status,
        };
    }
    if message.starts_with("[DATATYPE_MISMATCH.CAST_") && message.ends_with("SQLSTATE: 42K09") {
        if let Some(suffix) = sql.and_then(|sql| cast_error_position(message, sql)) {
            return spark_status(status.code(), format!("{message}{suffix}"));
        }
        return status;
    }
    if !message.starts_with("[UNRESOLVED_COLUMN.") || !message.ends_with("SQLSTATE: 42703") {
        return status;
    }
    let suffix = match (
        sql,
        between_text(message, "with name ", " cannot be resolved"),
    ) {
        (Some(sql), Some(name)) => {
            let needle = name.replace('`', "").to_ascii_lowercase();
            let lower = sql.to_ascii_lowercase();
            let boundary = |c: Option<char>| c.is_none_or(|c| !(c.is_alphanumeric() || c == '_'));
            lower
                .match_indices(&needle)
                .find(|(at, _)| {
                    let previous = lower[..*at].chars().next_back();
                    // A bare name is not the field of a qualified one (`t.k`).
                    boundary(previous)
                        && (needle.contains('.') || previous != Some('.'))
                        && boundary(lower[at + needle.len()..].chars().next())
                })
                .map(|(at, _)| {
                    let before = &sql[..at];
                    let line = before.matches('\n').count() + 1;
                    let pos = before.rsplit('\n').next().unwrap_or(before).chars().count();
                    format!("; line {line} pos {pos};")
                })
                .unwrap_or_else(|| ";".into())
        }
        (None, Some(name)) => {
            expression_string_position(name, origins).unwrap_or_else(|| ";".into())
        }
        _ => ";".into(),
    };
    spark_status(status.code(), format!("{message}{suffix}"))
}

fn between_text<'a>(text: &'a str, start: &str, end: &str) -> Option<&'a str> {
    let from = text.find(start)? + start.len();
    let to = text[from..].find(end)? + from;
    Some(&text[from..to])
}
