//! Java UDF registration through the JVM bridge contract, exercised
//! against an in-process mock bridge (same gRPC service the Java
//! sidecar in `plugins/jvm-bridge` implements).

use datafusion::arrow::array::{ArrayRef, Int64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::plugin_proto::external_plugin_server::{ExternalPlugin, ExternalPluginServer};
use engine_connect::plugin_proto::{
    DescribeRequest, DescribeResponse, InvokeRequest, InvokeResponse,
};
use engine_connect::{ConnectSession, proto};
use std::io::Cursor;
use std::sync::Arc;

#[derive(Default)]
struct MockBridge;

#[tonic::async_trait]
impl ExternalPlugin for MockBridge {
    async fn describe(
        &self,
        _request: tonic::Request<DescribeRequest>,
    ) -> Result<tonic::Response<DescribeResponse>, tonic::Status> {
        Ok(tonic::Response::new(DescribeResponse {
            name: "mock-bridge".to_string(),
            version: "test".to_string(),
            protocol_major: 1,
            protocol_minor: 0,
            capabilities: vec!["scalar_udf:test.Add".to_string()],
        }))
    }

    async fn invoke(
        &self,
        request: tonic::Request<InvokeRequest>,
    ) -> Result<tonic::Response<InvokeResponse>, tonic::Status> {
        let request = request.into_inner();
        if request.operation != "scalar_udf:test.Add" {
            return Ok(tonic::Response::new(InvokeResponse {
                arrow_ipc: Vec::new(),
                error: format!("unsupported operation: {}", request.operation),
            }));
        }
        let reader = StreamReader::try_new(Cursor::new(request.arrow_ipc), None)
            .map_err(|e| tonic::Status::invalid_argument(e.to_string()))?;
        let mut sums = Vec::new();
        for batch in reader {
            let batch = batch.map_err(|e| tonic::Status::invalid_argument(e.to_string()))?;
            let cast_i64 = |array: &ArrayRef| {
                datafusion::arrow::compute::cast(array.as_ref(), &DataType::Int64)
                    .expect("mock cast to Int64")
            };
            let left_owned = cast_i64(batch.column(0));
            let right_owned = cast_i64(batch.column(1));
            let left = left_owned
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("mock expects Int64 inputs");
            let right = right_owned
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("mock expects Int64 inputs");
            for i in 0..batch.num_rows() {
                sums.push(left.value(i) + right.value(i));
            }
        }
        let schema = Arc::new(Schema::new(vec![Field::new(
            "output",
            DataType::Int64,
            true,
        )]));
        let out_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(sums)) as ArrayRef],
        )
        .map_err(|e| tonic::Status::internal(e.to_string()))?;
        let mut ipc = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut ipc, &schema)
                .map_err(|e| tonic::Status::internal(e.to_string()))?;
            writer
                .write(&out_batch)
                .map_err(|e| tonic::Status::internal(e.to_string()))?;
            writer
                .finish()
                .map_err(|e| tonic::Status::internal(e.to_string()))?;
        }
        Ok(tonic::Response::new(InvokeResponse {
            arrow_ipc: ipc,
            error: String::new(),
        }))
    }
}

#[tokio::test]
async fn java_udf_registration_invokes_bridge() {
    // Bind an ephemeral port for the mock bridge.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let endpoint = format!("http://127.0.0.1:{port}");
    std::env::set_var("SPARK_RUST_PLUGIN_ADDR", &endpoint);
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    // The mock runs on its own runtime/thread: the test future blocks its
    // current-thread runtime while joining the UDF invocation thread.
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("mock bridge runtime");
        let _ = runtime.block_on(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(ExternalPluginServer::new(MockBridge::default()))
                .serve(addr)
                .await;
        });
    });
    // Give the server a moment to accept connections.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let session = ConnectSession::new();
    let long_type = proto::DataType {
        kind: Some(proto::data_type::Kind::Long(
            proto::data_type::Long::default(),
        )),
    };
    let command = proto::Command {
        command_type: Some(proto::command::CommandType::RegisterFunction(
            proto::CommonInlineUserDefinedFunction {
                function_name: "add_jvm".to_string(),
                function: Some(
                    proto::common_inline_user_defined_function::Function::JavaUdf(proto::JavaUdf {
                        class_name: "test.Add".to_string(),
                        output_type: Some(long_type),
                        aggregate: false,
                    }),
                ),
                deterministic: true,
                arguments: Vec::new(),
                is_distinct: false,
            },
        )),
    };
    session.execute_command(&command).await.unwrap();

    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: "SELECT add_jvm(20, 22) AS v".to_string(),
            ..Default::default()
        })),
    };
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    let values = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(values.value(0), 42);
}
