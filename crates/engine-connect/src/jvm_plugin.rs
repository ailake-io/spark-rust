//! JVM bridge client: invokes Java scalar UDFs through the out-of-process
//! gRPC bridge in `plugins/jvm-bridge` (Spark Connect `java_udf` values).
//! The bridge endpoint comes from `SPARK_RUST_PLUGIN_ADDR`
//! (default `http://127.0.0.1:15053`); nothing here starts the JVM.

use crate::plugin_proto::external_plugin_client::ExternalPluginClient;
use crate::plugin_proto::{DescribeRequest, InvokeRequest};
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::io::Cursor;
use std::sync::Arc;

pub fn bridge_endpoint() -> String {
    std::env::var("SPARK_RUST_PLUGIN_ADDR").unwrap_or_else(|_| "http://127.0.0.1:15053".to_string())
}

async fn connect(
    endpoint: &str,
) -> Result<ExternalPluginClient<tonic::transport::Channel>, String> {
    let channel = tonic::transport::Channel::from_shared(endpoint.to_string())
        .map_err(|e| format!("invalid JVM bridge endpoint {endpoint:?}: {e}"))?
        .connect()
        .await
        .map_err(|e| format!("connect JVM bridge at {endpoint}: {e}"))?;
    Ok(ExternalPluginClient::new(channel))
}

/// Describe handshake: fails unless the bridge answers protocol major 1.
pub async fn check_bridge(endpoint: &str) -> Result<(), String> {
    let mut client = connect(endpoint).await?;
    let response = client
        .describe(tonic::Request::new(DescribeRequest {
            protocol_major: 1,
            protocol_minor: 0,
        }))
        .await
        .map_err(|e| format!("JVM bridge describe failed: {e}"))?
        .into_inner();
    if response.protocol_major != 1 {
        return Err(format!(
            "JVM bridge protocol major {} is not supported (expected 1)",
            response.protocol_major
        ));
    }
    Ok(())
}

async fn invoke_bridge(endpoint: &str, operation: &str, ipc: Vec<u8>) -> Result<Vec<u8>, String> {
    let mut client = connect(endpoint).await?;
    let response = client
        .invoke(tonic::Request::new(InvokeRequest {
            operation: operation.to_string(),
            arrow_ipc: ipc,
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
        let mut ipc = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut ipc, &schema)?;
            writer.write(&batch)?;
            writer.finish()?;
        }
        let operation = format!("scalar_udf:{}", self.class_name);
        let endpoint = self.endpoint.clone();
        let output_ipc =
            block_on_bridge(async move { invoke_bridge(&endpoint, &operation, ipc).await })?;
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
        let column = if column.data_type() != &self.output_type {
            datafusion::arrow::compute::cast(column.as_ref(), &self.output_type)?
        } else {
            column
        };
        Ok(ColumnarValue::Array(column))
    }
}

/// Scalar value helper used by tests/mocks to build single-row batches.
pub fn scalar_array(value: &ScalarValue) -> ArrayRef {
    value.to_array_of_size(1).expect("scalar to array")
}
