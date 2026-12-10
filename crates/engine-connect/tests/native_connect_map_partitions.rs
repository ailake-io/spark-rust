use engine_connect::{ConnectSession, proto};
use std::process::Command;

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn output_schema() -> proto::DataType {
    proto::DataType {
        kind: Some(proto::data_type::Kind::Struct(proto::data_type::Struct {
            fields: vec![proto::data_type::StructField {
                name: "value".to_owned(),
                data_type: Some(proto::DataType {
                    kind: Some(proto::data_type::Kind::Long(
                        proto::data_type::Long::default(),
                    )),
                }),
                nullable: false,
                metadata: None,
            }],
            type_variation_reference: 0,
        })),
    }
}

fn python_version() -> String {
    let output = Command::new(python_executable())
        .args([
            "-c",
            "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}')",
        ])
        .output()
        .expect("Python executable should be available for this runtime-path test");
    String::from_utf8(output.stdout)
        .expect("Python version should be UTF-8")
        .trim()
        .to_owned()
}

fn python_executable() -> std::ffi::OsString {
    std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|| "python3".into())
}

fn cloudpickled_function(expression: &str) -> Vec<u8> {
    let output = Command::new(python_executable())
        .args([
            "-c",
            "import cloudpickle,sys; sys.stdout.buffer.write(cloudpickle.dumps((eval(sys.argv[1]), None)))",
            expression,
        ])
        .output()
        .expect("Python should be available for serializing the test callback");
    assert!(
        output.status.success(),
        "could not serialize Python test callback; install crates/engine-connect/python-requirements.txt: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

fn cloudpickled_stdout_noisy_function() -> Vec<u8> {
    let output = Command::new(python_executable())
        .args([
            "-c",
            "import cloudpickle,os,sys\ndef build():\n os.write(1,b'unpickle noise')\n def f(batches):\n  os.write(1,b'callback noise')\n  return iter(batches)\n return f\nclass Factory:\n def __reduce__(self): return (build,())\nsys.stdout.buffer.write(cloudpickle.dumps((Factory(),None)))",
        ])
        .output()
        .expect("Python should serialize the noisy test callback");
    assert!(
        output.status.success(),
        "could not serialize noisy Python callback: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

fn map_partitions_plan(eval_type: i32, command: Vec<u8>) -> proto::Plan {
    let map = proto::MapPartitions {
        input: Some(Box::new(sql_relation("SELECT CAST(1 AS BIGINT) AS value"))),
        func: Some(proto::CommonInlineUserDefinedFunction {
            function_name: "map_identity".to_owned(),
            deterministic: true,
            arguments: Vec::new(),
            is_distinct: false,
            function: Some(
                proto::common_inline_user_defined_function::Function::PythonUdf(proto::PythonUdf {
                    output_type: Some(output_schema()),
                    eval_type,
                    command,
                    python_ver: python_version(),
                    additional_includes: Vec::new(),
                }),
            ),
        }),
        is_barrier: Some(false),
        profile_id: None,
    };
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::MapPartitions(Box::new(map))),
        })),
    }
}

#[tokio::test]
async fn map_in_arrow_executes_callback_and_returns_batches() {
    let session = ConnectSession::new();
    let plan = map_partitions_plan(207, cloudpickled_function("lambda batches: iter(batches)"));
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("mapInArrow callback should execute in the local Python worker");
    let values = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("long output column")
                .values()
                .iter()
                .copied()
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(values, [1]);
}

#[tokio::test]
async fn map_in_arrow_routes_native_stdout_to_stderr() {
    let session = ConnectSession::new();
    let plan = map_partitions_plan(207, cloudpickled_stdout_noisy_function());
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("native writes to stdout should not corrupt the Arrow IPC response");
    let values = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("long output column")
                .values()
                .iter()
                .copied()
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(values, [1]);
}

#[tokio::test]
async fn map_in_pandas_executes_callback_and_returns_dataframes() {
    let session = ConnectSession::new();
    let plan = map_partitions_plan(
        205,
        cloudpickled_function(
            "lambda batches: (batch.assign(value=batch['value'] + 10) for batch in batches)",
        ),
    );
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("mapInPandas callback should execute in the local Python worker");
    let values = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("long output column")
                .values()
                .iter()
                .copied()
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(values, [11]);
}
