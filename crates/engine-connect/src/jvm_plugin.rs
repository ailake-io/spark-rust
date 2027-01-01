//! JVM bridge client: invokes Java scalar UDFs through the out-of-process
//! gRPC bridge in `plugins/jvm-bridge` (Spark Connect `java_udf` values).
//! The bridge endpoint comes from `SPARK_RUST_PLUGIN_ADDR`
//! (default `http://127.0.0.1:15053`). When the bridge does not answer and
//! `SPARK_RUST_PLUGIN_HOME` names an installed bridge (`bin/jvm-bridge`),
//! the engine starts it once and waits for it; calls time out after
//! `SPARK_RUST_PLUGIN_TIMEOUT_SECONDS` (default 300).

use crate::plugin_proto::external_plugin_client::ExternalPluginClient;
use crate::plugin_proto::{DescribeRequest, InvokeRequest};
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::array::{Array, BinaryArray, new_empty_array};
use datafusion::arrow::compute::concat;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDFImpl, Signature, Volatility, utils::format_state_name,
};
use std::io::Cursor;
use std::sync::Arc;

pub fn bridge_endpoint() -> String {
    std::env::var("SPARK_RUST_PLUGIN_ADDR").unwrap_or_else(|_| "http://127.0.0.1:15053".to_string())
}

async fn connect(
    endpoint: &str,
) -> Result<ExternalPluginClient<tonic::transport::Channel>, String> {
    let timeout = std::env::var("SPARK_RUST_PLUGIN_TIMEOUT_SECONDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(300);
    let channel = tonic::transport::Channel::from_shared(endpoint.to_string())
        .map_err(|e| format!("invalid JVM bridge endpoint {endpoint:?}: {e}"))?
        .connect_timeout(std::time::Duration::from_secs(5))
        .timeout(std::time::Duration::from_secs(timeout))
        .connect()
        .await
        .map_err(|e| format!("connect JVM bridge at {endpoint}: {e}"))?;
    Ok(ExternalPluginClient::new(channel))
}

/// The secret every bridge call carries: SPARK_RUST_PLUGIN_TOKEN when the
/// bridge is run by hand, else one random token per engine process, given
/// to the bridge it starts.
fn bridge_token() -> &'static str {
    static TOKEN: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    TOKEN.get_or_init(|| {
        std::env::var("SPARK_RUST_PLUGIN_TOKEN").ok().filter(|t| !t.is_empty()).unwrap_or_else(|| {
            use rand::RngCore;
            let mut bytes = [0u8; 32];
            rand::rng().fill_bytes(&mut bytes);
            bytes.iter().map(|b| format!("{b:02x}")).collect()
        })
    })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn random_hex() -> String {
    use rand::RngCore;
    let mut bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    hex(&bytes)
}

/// An Invoke with a one-time proof that the caller holds the token, bound
/// to the call: HMAC(token, "engine|" + nonce + "|" + operation + "|" +
/// sha256(arrow_ipc) + "|" + sha256(aux_payload)), the nonce timestamped.
/// The token itself never crosses the wire; the bridge refuses a stale or
/// repeated nonce.
fn authorized(message: InvokeRequest) -> tonic::Request<InvokeRequest> {
    use sha2::{Digest, Sha256};
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis());
    let nonce = format!("{millis}-{}", random_hex());
    let text = format!(
        "engine|{nonce}|{}|{}|{}",
        message.operation,
        hex(&Sha256::digest(&message.arrow_ipc)),
        hex(&Sha256::digest(&message.aux_payload))
    );
    let mac = hex(&hmac_sha256(bridge_token().as_bytes(), text.as_bytes()));
    let mut request = tonic::Request::new(message);
    for (key, value) in [("x-spark-rust-plugin-nonce", nonce), ("x-spark-rust-plugin-mac", mac)] {
        if let Ok(value) = tonic::metadata::MetadataValue::try_from(value.as_str()) {
            request.metadata_mut().insert(key, value);
        }
    }
    request
}

/// The Spark Connect JVM client jar of SPARK_HOME (jars/connect-repl),
/// which Scala streaming functions run on, unless
/// SPARK_RUST_PLUGIN_CONNECT_CLIENT names one.
fn connect_client_classpath() -> String {
    if let Ok(given) = std::env::var("SPARK_RUST_PLUGIN_CONNECT_CLIENT") {
        return given;
    }
    let mut entries: Vec<String> = Vec::new();
    if let Some(home) = std::env::var_os("SPARK_HOME") {
        let repl = std::path::Path::new(&home).join("jars").join("connect-repl");
        if let Ok(files) = std::fs::read_dir(&repl) {
            for file in files.flatten() {
                let name = file.file_name().to_string_lossy().into_owned();
                if name.starts_with("spark-connect-client-jvm") && name.ends_with(".jar") {
                    entries.push(file.path().to_string_lossy().into_owned());
                }
            }
        }
    }
    entries.join(":")
}

/// The bridge process this engine started, if any.
static STARTED_BRIDGE: std::sync::Mutex<Option<std::process::Child>> = std::sync::Mutex::new(None);

/// Start the installed bridge (`$SPARK_RUST_PLUGIN_HOME/bin/jvm-bridge`) on
/// the endpoint's port, once per process; false when there is none.
fn start_bridge(endpoint: &str) -> Result<bool, String> {
    let Some(home) = std::env::var_os("SPARK_RUST_PLUGIN_HOME") else {
        return Ok(false);
    };
    let mut started = STARTED_BRIDGE
        .lock()
        .map_err(|_| "JVM bridge lock poisoned")?;
    if let Some(child) = started.as_mut() {
        if child.try_wait().map_err(|e| e.to_string())?.is_none() {
            return Ok(true);
        }
    }
    let script = std::path::Path::new(&home)
        .join("bin")
        .join(if cfg!(windows) {
            "jvm-bridge.bat"
        } else {
            "jvm-bridge"
        });
    let port = endpoint
        .rsplit(':')
        .next()
        .unwrap_or("15053")
        .trim_end_matches('/');
    let child = std::process::Command::new(&script)
        .env("SPARK_RUST_PLUGIN_PORT", port)
        .env("SPARK_RUST_PLUGIN_TOKEN", bridge_token())
        .env("SPARK_RUST_PLUGIN_PARENT_PID", std::process::id().to_string())
        // Per-session class files live under <artifacts>/sessions/<id>/classes.
        .env(
            "SPARK_RUST_PLUGIN_ARTIFACT_ROOT",
            crate::server::private_artifact_root().map_err(|e| e.message().to_owned())?,
        )
        // The Spark Connect JVM client, for Scala foreachBatch functions.
        .env("SPARK_RUST_PLUGIN_CONNECT_CLIENT", connect_client_classpath())
        // JARs uploaded with spark.addArtifacts / ADD JAR, from the checked
        // private artifact directory.
        .env(
            "SPARK_RUST_PLUGIN_JAR_DIR",
            crate::server::private_artifact_root()
                .map_err(|e| e.message().to_owned())?
                .join("jars"),
        )
        .stdin(std::process::Stdio::null())
        .spawn()
        .map_err(|e| format!("cannot start JVM bridge {}: {e}", script.display()))?;
    *started = Some(child);
    Ok(true)
}

/// What `CREATE FUNCTION ... AS 'class'` can do with a class (Spark's
/// in-memory catalog: only `UserDefinedAggregateFunction`s).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FunctionClass {
    Missing,
    /// A UDAF and its result type in Spark SQL (`BIGINT`).
    Udaf(String),
    Other,
}

/// Kinds already asked, by class: the bridge loads each class once.
static FUNCTION_CLASSES: std::sync::Mutex<Vec<(String, FunctionClass)>> = std::sync::Mutex::new(Vec::new());

/// The kind already known for `class_name`, without asking the bridge.
pub fn known_function_class(class_name: &str) -> Option<FunctionClass> {
    FUNCTION_CLASSES.lock().ok()?.iter().find(|(c, _)| c == class_name).map(|(_, k)| k.clone())
}

/// The kind of `class_name` the bridge (starting it if need be) reports.
pub async fn function_class(endpoint: &str, class_name: &str) -> Result<FunctionClass, String> {
    if let Some(known) = known_function_class(class_name) {
        return Ok(known);
    }
    check_bridge(endpoint).await?;
    let answer = invoke_bridge(endpoint, &format!("function_class:{class_name}"), Vec::new()).await?;
    let answer = String::from_utf8_lossy(&answer).into_owned();
    let kind = match answer.split_once('\t') {
        Some(("udaf", sql)) => FunctionClass::Udaf(sql.to_owned()),
        _ if answer == "missing" => FunctionClass::Missing,
        _ => FunctionClass::Other,
    };
    // A missing class may come with a later jar: ask again then.
    if kind != FunctionClass::Missing {
        if let Ok(mut classes) = FUNCTION_CLASSES.lock() {
            classes.push((class_name.to_owned(), kind.clone()));
        }
    }
    Ok(kind)
}

/// Puts a local jar (`path` or `file:path`) where the bridge loads user
/// classes from (`<artifact dir>/jars`, the bridge's SPARK_RUST_PLUGIN_JAR_DIR).
pub fn stage_jar(path: &str) -> Result<(), String> {
    let local = path.strip_prefix("file:").unwrap_or(path);
    let source = std::path::Path::new(local);
    let name = source
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| format!("not a jar path: {path}"))?;
    // Same gate as uploaded artifacts: a private directory, no symlinks.
    let target = crate::server::artifact_path(&format!("jars/{name}")).map_err(|e| e.message().to_owned())?;
    if target.exists() && std::fs::canonicalize(source).ok() == std::fs::canonicalize(&target).ok() {
        return Ok(());
    }
    // Copy beside it, then rename: the bridge never sees a partial jar.
    let partial = crate::server::artifact_path(&format!("jars/.{name}.{}.partial", std::process::id()))
        .map_err(|e| e.message().to_owned())?;
    std::fs::copy(source, &partial).map_err(|e| format!("cannot stage {path}: {e}"))?;
    std::fs::rename(&partial, &target).map_err(|e| {
        let _ = std::fs::remove_file(&partial);
        format!("cannot stage {path}: {e}")
    })
}

/// `reflect` through the bridge, when a bridge is configured
/// (SPARK_RUST_PLUGIN_HOME or SPARK_RUST_PLUGIN_ADDR); else `unavailable`
/// and the engine's built-in methods answer.
pub fn reflect_call(
    class: &str,
    method: &str,
    try_mode: bool,
    batch: RecordBatch,
) -> std::result::Result<ArrayRef, String> {
    if std::env::var_os("SPARK_RUST_PLUGIN_HOME").is_none() && std::env::var_os("SPARK_RUST_PLUGIN_ADDR").is_none() {
        return Err("unavailable".into());
    }
    let mut ipc = Vec::new();
    {
        let mut writer = datafusion::arrow::ipc::writer::StreamWriter::try_new(&mut ipc, &batch.schema())
            .map_err(|e| e.to_string())?;
        writer.write(&batch).map_err(|e| e.to_string())?;
        writer.finish().map_err(|e| e.to_string())?;
    }
    let config = serde_json::json!({ "class": class, "method": method, "try": try_mode });
    let endpoint = bridge_endpoint();
    let answer = block_on_bridge(async move {
        check_bridge(&endpoint).await?;
        invoke_bridge_aux(&endpoint, "reflect:", ipc, serde_json::to_vec(&config).unwrap_or_default()).await
    })
    .map_err(|e| {
        let text = e.to_string();
        for code in ["class_missing", "method_missing"] {
            if text.ends_with(code) {
                return code.to_owned();
            }
        }
        match text.find(crate::JVM_EXCEPTION_PREFIX) {
            Some(at) => text[at..].to_owned(),
            None => text,
        }
    })?;
    let mut reader = datafusion::arrow::ipc::reader::StreamReader::try_new(Cursor::new(answer), None)
        .map_err(|e| e.to_string())?;
    match reader.next() {
        Some(batch) => Ok(batch.map_err(|e| e.to_string())?.column(0).clone()),
        None => Err("JVM bridge reflect returned no rows".into()),
    }
}

/// Whether `udf` is a JVM aggregate function this module registered.
pub fn is_jvm_aggregate(udf: &datafusion::logical_expr::AggregateUDF) -> bool {
    let inner: &dyn std::any::Any = udf.inner().as_ref();
    inner.downcast_ref::<JvmAggregateUdfFunction>().is_some()
}

/// Describe handshake: fails unless the bridge answers protocol major 1.
pub async fn check_bridge(endpoint: &str) -> Result<(), String> {
    verified_client(endpoint).await.map(|_| ())
}

/// A connection to the bridge after it proved it holds the token (starting
/// the bridge first if none answers). Each call proves it again on its own
/// connection: nothing is sent to a listener that has not.
async fn verified_client(
    endpoint: &str,
) -> Result<ExternalPluginClient<tonic::transport::Channel>, String> {
    let mut client = match connect(endpoint).await {
        Ok(client) => client,
        Err(error) => {
            if !start_bridge(endpoint)? {
                return Err(error);
            }
            // JVM start-up: poll for up to 60 seconds.
            let mut last = error;
            let mut ready = None;
            for _ in 0..120 {
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                match connect(endpoint).await {
                    Ok(client) => {
                        ready = Some(client);
                        break;
                    }
                    Err(error) => last = error,
                }
            }
            ready.ok_or_else(|| format!("JVM bridge did not start: {last}"))?
        }
    };
    // The bridge proves it holds the token (HMAC over our nonce) before
    // any call carries the token or data: a process squatting on the port
    // learns nothing.
    let nonce = random_hex();
    let mut request = tonic::Request::new(DescribeRequest { protocol_major: 1, protocol_minor: 0 });
    if let Ok(value) = tonic::metadata::MetadataValue::try_from(nonce.as_str()) {
        request.metadata_mut().insert("x-spark-rust-plugin-nonce", value);
    }
    let response = client
        .describe(request)
        .await
        .map_err(|e| format!("JVM bridge describe failed: {e}"))?;
    let expected = hex(&hmac_sha256(bridge_token().as_bytes(), format!("bridge|{nonce}").as_bytes()));
    let proof = response
        .metadata()
        .get("x-spark-rust-plugin-proof")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let same = proof.len() == expected.len()
        && proof.bytes().zip(expected.bytes()).fold(0u8, |acc, (a, b)| acc | (a ^ b)) == 0;
    if !same {
        return Err(format!(
            "the JVM bridge at {endpoint} did not prove the plugin token: not our bridge (set the same SPARK_RUST_PLUGIN_TOKEN on both sides)"
        ));
    }
    let response = response.into_inner();
    if response.protocol_major != 1 {
        return Err(format!(
            "JVM bridge protocol major {} is not supported (expected 1)",
            response.protocol_major
        ));
    }
    Ok(client)
}

async fn invoke_bridge(endpoint: &str, operation: &str, ipc: Vec<u8>) -> Result<Vec<u8>, String> {
    invoke_bridge_aux(endpoint, operation, ipc, Vec::new()).await
}

pub(crate) async fn invoke_bridge_aux(
    endpoint: &str,
    operation: &str,
    ipc: Vec<u8>,
    aux_payload: Vec<u8>,
) -> Result<Vec<u8>, String> {
    // Data goes only over a connection whose bridge just proved the token.
    let mut client = verified_client(endpoint).await?;
    let response = client
        .invoke(authorized(InvokeRequest {
            operation: operation.to_string(),
            arrow_ipc: ipc,
            aux_payload,
        }))
        .await
        .map_err(|e| format!("JVM bridge invoke failed: {e}"))?
        .into_inner();
    if !response.error.is_empty() {
        return Err(format!("JVM bridge error: {}", response.error));
    }
    Ok(response.arrow_ipc)
}

/// Run an async bridge call from synchronous UDF execution by dedicating a
/// fresh current-thread runtime on a scoped thread.
fn block_on_bridge<F, T>(future: F) -> Result<T, DataFusionError>
where
    F: std::future::Future<Output = Result<T, String>> + Send + 'static,
    T: Send + 'static,
{
    std::thread::scope(|scope| {
        let handle = scope.spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| format!("create bridge runtime: {e}"))?;
            runtime.block_on(future)
        });
        match handle.join() {
            Ok(result) => result.map_err(DataFusionError::Execution),
            Err(_) => Err(DataFusionError::Execution(
                "JVM bridge invocation thread panicked".to_string(),
            )),
        }
    })
}

/// DataFusion scalar UDF backed by a Java class on the bridge classpath.
/// The bridge operation is `scalar_udf:<fully-qualified-class-name>`; the
/// class must implement Spark's `UDF1`/`UDF2`/`UDF3` (or a no-arg `call`)
/// interface. Input rows and results travel as Arrow IPC batches.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct JvmScalarUdfFunction {
    name: String,
    class_name: String,
    signature: Signature,
    output_type: DataType,
    endpoint: String,
}

impl JvmScalarUdfFunction {
    pub fn new(name: String, class_name: String, output_type: DataType, endpoint: String) -> Self {
        Self {
            name,
            class_name,
            signature: Signature::variadic_any(Volatility::Volatile),
            output_type,
            endpoint,
        }
    }
}

impl ScalarUDFImpl for JvmScalarUdfFunction {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _argument_types: &[DataType]) -> Result<DataType> {
        Ok(self.output_type.clone())
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<Arc<Field>> {
        Ok(Arc::new(Field::new(
            self.name(),
            self.output_type.clone(),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let row_count = args.number_rows;
        let arrays: Vec<ArrayRef> = args
            .args
            .iter()
            .map(|value| value.clone().into_array(row_count))
            .collect::<Result<Vec<_>>>()?;
        let fields: Vec<Field> = arrays
            .iter()
            .enumerate()
            .map(|(index, array)| {
                Field::new(format!("arg{index}"), array.data_type().clone(), true)
            })
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(Arc::clone(&schema), arrays)?;
        let operation = format!("scalar_udf:{}", self.class_name);
        let column = run_bridge_batch(
            &self.endpoint,
            &operation,
            &batch,
            Vec::new(),
            &self.output_type,
        )?;
        Ok(ColumnarValue::Array(column))
    }
}

pub(crate) fn plain_string_types(batch: &RecordBatch) -> Result<RecordBatch> {
    let plain = |t: &DataType| match t {
        DataType::Utf8View | DataType::LargeUtf8 => Some(DataType::Utf8),
        DataType::BinaryView | DataType::LargeBinary => Some(DataType::Binary),
        _ => None,
    };
    if !batch
        .schema()
        .fields()
        .iter()
        .any(|f| plain(f.data_type()).is_some())
    {
        return Ok(batch.clone());
    }
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        match plain(field.data_type()) {
            Some(target) => {
                columns.push(datafusion::arrow::compute::cast(column.as_ref(), &target)?);
                fields.push(Field::new(field.name(), target, field.is_nullable()));
            }
            None => {
                columns.push(column.clone());
                fields.push(field.as_ref().clone());
            }
        }
    }
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns,
    )?)
}

fn run_bridge_batch(
    endpoint: &str,
    operation: &str,
    batch: &RecordBatch,
    aux_payload: Vec<u8>,
    output_type: &DataType,
) -> Result<ArrayRef> {
    // The bridge maps plain Arrow strings/binaries to Java String/byte[]:
    // send view and large variants as the plain types.
    let normalized = plain_string_types(batch)?;
    let batch = &normalized;
    let schema = batch.schema();
    let mut ipc = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut ipc, &schema)?;
        writer.write(batch)?;
        writer.finish()?;
    }
    let endpoint_owned = endpoint.to_string();
    let operation_owned = operation.to_string();
    let rows = batch.num_rows();
    let output_ipc = match block_on_bridge(async move {
        invoke_bridge_aux(&endpoint_owned, &operation_owned, ipc, aux_payload).await
    }) {
        Ok(bytes) => bytes,
        // Every call returned null (or no rows): the bridge cannot infer an
        // Arrow type from values, but the declared return type is known.
        Err(error) if error.to_string().contains("all-null/empty results") => {
            return Ok(datafusion::arrow::array::new_null_array(output_type, rows));
        }
        Err(error) => return Err(error),
    };
    let reader = StreamReader::try_new(Cursor::new(output_ipc), None)?;
    let mut result: Option<ArrayRef> = None;
    for batch in reader {
        let batch = batch?;
        if batch.num_columns() >= 1 {
            result = Some(batch.column(0).clone());
            break;
        }
    }
    let column = result.ok_or_else(|| {
        DataFusionError::Execution("JVM bridge returned no result batch".to_string())
    })?;
    if column.data_type() != output_type {
        datafusion::arrow::compute::cast(column.as_ref(), output_type)
            .map_err(|e| DataFusionError::Execution(e.to_string()))
    } else {
        Ok(column)
    }
}

/// DataFusion scalar UDF backed by a serialized Scala UDF payload
/// (Spark Connect `ScalarScalaUDF`). The payload bytes travel as the
/// bridge `aux_payload` on operation `scala_udf:`; the bridge
/// deserializes the Spark `ScalaUDF` object and evals it per row.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct JvmScalaUdfFunction {
    name: String,
    payload: Vec<u8>,
    signature: Signature,
    output_type: DataType,
    endpoint: String,
}

impl JvmScalaUdfFunction {
    pub fn new(name: String, payload: Vec<u8>, output_type: DataType, endpoint: String) -> Self {
        Self {
            name,
            payload,
            signature: Signature::variadic_any(Volatility::Volatile),
            output_type,
            endpoint,
        }
    }
}

impl ScalarUDFImpl for JvmScalaUdfFunction {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _argument_types: &[DataType]) -> Result<DataType> {
        Ok(self.output_type.clone())
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<Arc<Field>> {
        Ok(Arc::new(Field::new(
            self.name(),
            self.output_type.clone(),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let row_count = args.number_rows;
        let arrays: Vec<ArrayRef> = args
            .args
            .iter()
            .map(|value| value.clone().into_array(row_count))
            .collect::<Result<Vec<_>>>()?;
        let fields: Vec<Field> = arrays
            .iter()
            .enumerate()
            .map(|(index, array)| {
                Field::new(format!("arg{index}"), array.data_type().clone(), true)
            })
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(Arc::clone(&schema), arrays)?;
        let column = run_bridge_batch(
            &self.endpoint,
            "scala_udf:",
            &batch,
            self.payload.clone(),
            &self.output_type,
        )?;
        Ok(ColumnarValue::Array(column))
    }
}

/// DataFusion aggregate UDF backed by a Java Spark `UDAF` class on the
/// bridge classpath (`aggregate_udf:<fully-qualified-class-name>`).
/// The accumulator buffers every input row of a group; at finalize the
/// whole buffered batch is sent to the bridge, which replays
/// `zero`/`reduce` per row and returns the single evaluated value.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct JvmAggregateUdfFunction {
    name: String,
    aliases: Vec<String>,
    class_name: String,
    signature: Signature,
    output_type: DataType,
    endpoint: String,
}

impl JvmAggregateUdfFunction {
    pub fn new(name: String, class_name: String, output_type: DataType, endpoint: String) -> Self {
        Self {
            name,
            aliases: Vec::new(),
            class_name,
            signature: Signature::variadic_any(Volatility::Volatile),
            output_type,
            endpoint,
        }
    }
}

impl JvmAggregateUdfFunction {
    /// Other names the function is called by (`f` for `spark_catalog.default.f`).
    pub fn with_aliases(mut self, aliases: Vec<String>) -> Self {
        self.aliases = aliases;
        self
    }
}

impl AggregateUDFImpl for JvmAggregateUdfFunction {
    fn name(&self) -> &str {
        &self.name
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _argument_types: &[DataType]) -> Result<DataType> {
        Ok(self.output_type.clone())
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<Arc<Field>>> {
        Ok(vec![Arc::new(Field::new(
            format_state_name(args.name, "jvm_agg_state"),
            DataType::Binary,
            false,
        ))])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(JvmAggAccumulator {
            class_name: self.class_name.clone(),
            endpoint: self.endpoint.clone(),
            output_type: self.output_type.clone(),
            argument_types: args
                .expr_fields
                .iter()
                .map(|field| field.data_type().clone())
                .collect(),
            chunks: Vec::new(),
        }))
    }
}

#[derive(Debug)]
struct JvmAggAccumulator {
    class_name: String,
    endpoint: String,
    output_type: DataType,
    argument_types: Vec<DataType>,
    chunks: Vec<Vec<ArrayRef>>,
}

impl JvmAggAccumulator {
    fn schema_and_columns(&self) -> Result<(Arc<Schema>, Vec<ArrayRef>)> {
        let fields: Vec<Field> = self
            .argument_types
            .iter()
            .enumerate()
            .map(|(index, data_type)| Field::new(format!("arg{index}"), data_type.clone(), true))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let mut columns = Vec::with_capacity(self.argument_types.len());
        for (index, data_type) in self.argument_types.iter().enumerate() {
            let per_arg: Vec<&ArrayRef> = self
                .chunks
                .iter()
                .filter_map(|chunk| chunk.get(index))
                .collect();
            if per_arg.is_empty() {
                columns.push(new_empty_array(data_type));
            } else {
                let refs: Vec<&dyn Array> = per_arg.iter().map(|a| a.as_ref()).collect();
                columns.push(concat(&refs)?);
            }
        }
        Ok((schema, columns))
    }

    fn append_batch(&mut self, values: &[ArrayRef]) {
        self.chunks.push(values.to_vec());
    }
}

impl Accumulator for JvmAggAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if values.len() != self.argument_types.len() && !self.argument_types.is_empty() {
            return Err(DataFusionError::Execution(format!(
                "JVM aggregate UDF {} expected {} input arrays, got {}",
                self.class_name,
                self.argument_types.len(),
                values.len()
            )));
        }
        if self.argument_types.is_empty() {
            self.argument_types = values.iter().map(|a| a.data_type().clone()).collect();
        }
        self.append_batch(values);
        Ok(())
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self
                .chunks
                .iter()
                .flat_map(|chunk| chunk.iter())
                .map(|array| array.len() * std::mem::size_of::<ScalarValue>())
                .sum::<usize>()
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let (schema, columns) = self.schema_and_columns()?;
        let batch = RecordBatch::try_new(schema, columns)?;
        let operation = format!("aggregate_udf:{}", self.class_name);
        let column = run_bridge_batch(
            &self.endpoint,
            &operation,
            &batch,
            Vec::new(),
            &self.output_type,
        )?;
        ScalarValue::try_from_array(&column, 0)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let (schema, columns) = self.schema_and_columns()?;
        let batch = RecordBatch::try_new(schema.clone(), columns)?;
        let mut ipc = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut ipc, &schema)?;
            writer.write(&batch)?;
            writer.finish()?;
        }
        Ok(vec![ScalarValue::Binary(Some(ipc))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        if states.len() != 1 {
            return Err(DataFusionError::Execution(format!(
                "JVM aggregate UDF {} state requires one BINARY column, got {}",
                self.class_name,
                states.len()
            )));
        }
        let state = states[0]
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| {
                DataFusionError::Execution("JVM aggregate UDF state must be BINARY".into())
            })?;
        for row in 0..state.len() {
            if state.is_null(row) {
                continue;
            }
            let reader = StreamReader::try_new(Cursor::new(state.value(row).to_vec()), None)?;
            for batch in reader {
                let batch = batch?;
                if batch.num_rows() == 0 {
                    continue;
                }
                if self.argument_types.is_empty() {
                    self.argument_types = batch
                        .schema()
                        .fields()
                        .iter()
                        .map(|f| f.data_type().clone())
                        .collect();
                }
                self.append_batch(&batch.columns().to_vec());
            }
        }
        Ok(())
    }
}

/// Scalar value helper used by tests/mocks to build single-row batches.
#[allow(dead_code)]
pub fn scalar_array(value: &ScalarValue) -> ArrayRef {
    value.to_array_of_size(1).expect("scalar to array")
}

/// Ships Java/Scala UDFs to cluster executors: class name (Java) or the
/// serialized Spark UDF (Scala) plus the declared return type. Executors
/// run them on their own JVM bridge (started on demand), which loads the
/// same uploaded JARs from the shared artifact directory.
struct JvmUdfCodec;

const JAVA_TAG: &[u8] = b"SR-JVM-JAVA1";
const SCALA_TAG: &[u8] = b"SR-JVM-SCALA1";

fn type_bytes(data_type: &DataType) -> Result<Vec<u8>> {
    let schema = Schema::new(vec![Field::new("t", data_type.clone(), true)]);
    let mut out = Vec::new();
    StreamWriter::try_new(&mut out, &schema)?.finish()?;
    Ok(out)
}

fn type_from_bytes(bytes: &[u8]) -> Result<DataType> {
    let reader = StreamReader::try_new(Cursor::new(bytes), None)?;
    Ok(reader.schema().field(0).data_type().clone())
}

/// Cluster secret that signs JVM UDF payloads. The scheduler/executor ports
/// carry no authentication of their own, and these payloads are
/// deserialized by a JVM, so executors only accept payloads signed with the
/// secret every node shares (SPARK_RUST_TOKEN).
fn cluster_secret() -> Option<Vec<u8>> {
    std::env::var("SPARK_RUST_CLUSTER_SECRET")
        .or_else(|_| std::env::var("SPARK_RUST_TOKEN"))
        .ok()
        .filter(|s| !s.is_empty())
        .map(String::into_bytes)
}

fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut block = [0u8; 64];
    if key.len() > 64 {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let pad = |byte: u8| block.map(|b| b ^ byte);
    let inner = Sha256::new()
        .chain_update(pad(0x36))
        .chain_update(message)
        .finalize();
    Sha256::new()
        .chain_update(pad(0x5c))
        .chain_update(inner)
        .finalize()
        .into()
}

/// `mac(32) | tag | len(a) u32 | a | b`; `None` without a cluster secret.
fn pack(tag: &[u8], a: &[u8], b: &[u8]) -> Option<Vec<u8>> {
    let secret = cluster_secret()?;
    let mut body = tag.to_vec();
    body.extend_from_slice(&(a.len() as u32).to_le_bytes());
    body.extend_from_slice(a);
    body.extend_from_slice(b);
    let mut out = hmac_sha256(&secret, &body).to_vec();
    out.extend_from_slice(&body);
    Some(out)
}

/// Payload parts after checking the signature (constant time).
fn verified<'a>(buf: &'a [u8]) -> Result<&'a [u8]> {
    use subtle::ConstantTimeEq;
    let secret = cluster_secret().ok_or_else(|| {
        DataFusionError::Execution(
            "JVM UDFs on the cluster need SPARK_RUST_TOKEN (or SPARK_RUST_CLUSTER_SECRET) set on every node"
                .to_string(),
        )
    })?;
    let (mac, body) = buf
        .split_at_checked(32)
        .ok_or_else(|| DataFusionError::Execution("truncated JVM UDF payload".to_string()))?;
    if !bool::from(hmac_sha256(&secret, body).ct_eq(mac)) {
        return Err(DataFusionError::Execution(
            "JVM UDF payload signature mismatch; refusing to run it".to_string(),
        ));
    }
    Ok(body)
}

fn unpack<'a>(tag: &[u8], buf: &'a [u8]) -> Option<(&'a [u8], &'a [u8])> {
    let rest = buf.strip_prefix(tag)?;
    let len = u32::from_le_bytes(rest.get(..4)?.try_into().ok()?) as usize;
    let rest = &rest[4..];
    Some((rest.get(..len)?, rest.get(len..)?))
}

impl engine_cluster::UdfCodec for JvmUdfCodec {
    fn encode(&self, udf: &datafusion::logical_expr::ScalarUDF) -> Option<Vec<u8>> {
        let any: &dyn std::any::Any = udf.inner().as_ref();
        if let Some(java) = any.downcast_ref::<JvmScalarUdfFunction>() {
            return pack(
                JAVA_TAG,
                java.class_name.as_bytes(),
                &type_bytes(&java.output_type).ok()?,
            );
        }
        if let Some(scala) = any.downcast_ref::<JvmScalaUdfFunction>() {
            return pack(
                SCALA_TAG,
                &type_bytes(&scala.output_type).ok()?,
                &scala.payload,
            );
        }
        None
    }

    fn decode(
        &self,
        name: &str,
        payload: &[u8],
    ) -> Option<Result<Arc<datafusion::logical_expr::ScalarUDF>>> {
        let ours = payload
            .get(32..)
            .is_some_and(|body| body.starts_with(JAVA_TAG) || body.starts_with(SCALA_TAG));
        if !ours {
            return None;
        }
        let payload = match verified(payload) {
            Ok(body) => body,
            Err(e) => return Some(Err(e)),
        };
        let endpoint = bridge_endpoint();
        let build = |udf: Result<datafusion::logical_expr::ScalarUDF>| {
            // Start this node's bridge before the first batch arrives.
            let check = endpoint.clone();
            udf.and_then(|udf| {
                block_on_bridge(async move { check_bridge(&check).await })?;
                Ok(Arc::new(udf))
            })
        };
        if let Some((class, ty)) = unpack(JAVA_TAG, payload) {
            let udf = std::str::from_utf8(class)
                .map_err(|e| DataFusionError::Internal(e.to_string()))
                .and_then(|class| {
                    Ok(datafusion::logical_expr::ScalarUDF::new_from_impl(
                        JvmScalarUdfFunction::new(
                            name.to_string(),
                            class.to_string(),
                            type_from_bytes(ty)?,
                            endpoint.clone(),
                        ),
                    ))
                });
            return Some(build(udf));
        }
        if let Some((ty, scala)) = unpack(SCALA_TAG, payload) {
            let udf = type_from_bytes(ty).map(|output| {
                datafusion::logical_expr::ScalarUDF::new_from_impl(JvmScalaUdfFunction::new(
                    name.to_string(),
                    scala.to_vec(),
                    output,
                    endpoint.clone(),
                ))
            });
            return Some(build(udf));
        }
        None
    }
}

/// Invokes a Java/Scala `ExternalCommandRunner` through the out-of-process JVM
/// bridge (`plugins/jvm-bridge`, operation `external_command:`), returning the
/// Arrow IPC stream of output string lines (column `value`).
pub(crate) async fn execute_external_command(
    runner: &str,
    command: &str,
    options: &std::collections::HashMap<String, String>,
) -> std::result::Result<Vec<u8>, crate::ConnectError> {
    if runner.trim().is_empty() {
        return Err(crate::ConnectError::UnsupportedPlan(format!(
            "{}org.apache.spark.sql.connect.common.InvalidPlanInput] runner cannot be empty",
            crate::JVM_EXCEPTION_PREFIX
        )));
    }
    if command.trim().is_empty() {
        return Err(crate::ConnectError::UnsupportedPlan(format!(
            "{}org.apache.spark.sql.connect.common.InvalidPlanInput] command cannot be empty",
            crate::JVM_EXCEPTION_PREFIX
        )));
    }
    let endpoint = bridge_endpoint();
    check_bridge(&endpoint).await.map_err(|e| {
        crate::ConnectError::UnsupportedPlan(format!(
            "ExecuteExternalCommand requires the JVM bridge at {endpoint}: {e}"
        ))
    })?;
    let payload = serde_json::json!({
        "runner": runner,
        "command": command,
        "options": options,
    });
    let aux = serde_json::to_vec(&payload)
        .map_err(|e| crate::ConnectError::UnsupportedPlan(e.to_string()))?;
    invoke_bridge_aux(&endpoint, "external_command:", Vec::new(), aux)
        .await
        .map_err(|e| crate::ConnectError::UnsupportedPlan(e.to_string()))
}

/// Let cluster plans carry Java/Scala UDFs and distributed Python MapPartitions
/// nodes (call once per process).
pub fn register_cluster_codec() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        engine_cluster::register_udf_codec(Arc::new(JvmUdfCodec));
        crate::python_map_partitions::register_cluster_codec();
    });
}

#[cfg(test)]
mod cluster_codec_tests {
    use super::*;

    #[test]
    fn hmac_matches_rfc4231_case_2() {
        let mac = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        let hex: String = mac.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(
            hex,
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }
}
