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

fn attribute(name: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
            proto::expression::UnresolvedAttribute {
                unparsed_identifier: name.to_owned(),
                ..Default::default()
            },
        )),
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

fn cloudpickled_stdout_noisy_group_function() -> Vec<u8> {
    let output = Command::new(python_executable())
        .args([
            "-c",
            "import cloudpickle,os,sys\ndef build():\n os.write(1,b'unpickle noise')\n def f(key,pdf):\n  os.write(1,b'callback noise')\n  return __import__('pandas').DataFrame({'value':[int(pdf['value'].sum())]})\n return f\nclass Factory:\n def __reduce__(self): return (build,())\nsys.stdout.buffer.write(cloudpickle.dumps((Factory(),None)))",
        ])
        .output()
        .expect("Python should serialize the noisy grouped callback");
    assert!(
        output.status.success(),
        "could not serialize grouped callback: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

#[tokio::test]
async fn grouped_apply_in_pandas_executes_callback_for_null_and_non_null_keys() {
    let session = ConnectSession::new();
    let map = proto::GroupMap {
        input: Some(Box::new(sql_relation(
            "SELECT CAST(NULL AS INT) AS k, 1 AS value UNION ALL SELECT 1 AS k, 2 AS value",
        ))),
        grouping_expressions: vec![attribute("k")],
        func: Some(proto::CommonInlineUserDefinedFunction {
            function_name: "group_identity".to_owned(),
            deterministic: true,
            arguments: Vec::new(),
            is_distinct: false,
            function: Some(
                proto::common_inline_user_defined_function::Function::PythonUdf(proto::PythonUdf {
                    output_type: Some(output_schema()),
                    eval_type: 201,
                    command: cloudpickled_function("lambda pdf: pdf[['value']]"),
                    python_ver: python_version(),
                    additional_includes: Vec::new(),
                }),
            ),
        }),
        ..Default::default()
    };
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::GroupMap(Box::new(map))),
        })),
    };
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("applyInPandas callback should execute in the local Python worker");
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
    assert_eq!(values, [1, 2]);
}

#[tokio::test]
async fn grouped_apply_in_pandas_protocol_isolated_from_native_stdout() {
    let map = proto::GroupMap {
        input: Some(Box::new(sql_relation("SELECT 1 AS k, 5 AS value"))),
        grouping_expressions: vec![attribute("k")],
        func: Some(proto::CommonInlineUserDefinedFunction {
            function_name: "stdout_noisy_group_function".into(),
            deterministic: true,
            arguments: Vec::new(),
            is_distinct: false,
            function: Some(
                proto::common_inline_user_defined_function::Function::PythonUdf(proto::PythonUdf {
                    output_type: Some(output_schema()),
                    eval_type: 201,
                    command: cloudpickled_stdout_noisy_group_function(),
                    python_ver: python_version(),
                    additional_includes: Vec::new(),
                }),
            ),
        }),
        ..Default::default()
    };
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::GroupMap(Box::new(map))),
        })),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("native stdout from unpickling/callback should not corrupt grouped Arrow output");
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
    assert_eq!(values, [5]);
}

#[tokio::test]
async fn grouped_apply_in_pandas_passes_numpy_typed_keys() {
    let map = proto::GroupMap {
        input: Some(Box::new(sql_relation(
            "SELECT CAST(4 AS INT) AS k, 10 AS value",
        ))),
        grouping_expressions: vec![attribute("k")],
        func: Some(proto::CommonInlineUserDefinedFunction {
            function_name: "numpy_group_key".into(),
            deterministic: true,
            arguments: Vec::new(),
            is_distinct: false,
            function: Some(
                proto::common_inline_user_defined_function::Function::PythonUdf(proto::PythonUdf {
                    output_type: Some(output_schema()),
                    eval_type: 201,
                    command: cloudpickled_function(
                        "lambda key, pdf: __import__('pandas').DataFrame({'value': [int(isinstance(key[0], __import__('numpy').int32))]})",
                    ),
                    python_ver: python_version(),
                    additional_includes: Vec::new(),
                }),
            ),
        }),
        ..Default::default()
    };
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::GroupMap(Box::new(map))),
        })),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("group key should use Spark's NumPy scalar representation");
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

fn grouped_arrow_plan(eval_type: i32, callback: &str) -> proto::Plan {
    let map = proto::GroupMap {
        input: Some(Box::new(sql_relation(
            "SELECT CAST(NULL AS INT) AS k, 1 AS value UNION ALL SELECT 1 AS k, 2 AS value",
        ))),
        grouping_expressions: vec![attribute("k")],
        func: Some(proto::CommonInlineUserDefinedFunction {
            function_name: "grouped_arrow".to_owned(),
            deterministic: true,
            arguments: Vec::new(),
            is_distinct: false,
            function: Some(
                proto::common_inline_user_defined_function::Function::PythonUdf(proto::PythonUdf {
                    output_type: Some(output_schema()),
                    eval_type,
                    command: cloudpickled_function(callback),
                    python_ver: python_version(),
                    additional_includes: Vec::new(),
                }),
            ),
        }),
        ..Default::default()
    };
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::GroupMap(Box::new(map))),
        })),
    }
}

async fn execute_arrow_group_plan(plan: proto::Plan) -> Vec<i64> {
    let session = ConnectSession::new();
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("applyInArrow callback should execute in the local Python worker");
    batches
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
        .collect()
}

#[tokio::test]
async fn grouped_apply_in_arrow_executes_table_callback_with_arrow_keys() {
    let plan = grouped_arrow_plan(
        209,
        "lambda key, table: __import__('pyarrow').table({'value': [sum(table.column('value').to_pylist()) + (0 if not key[0].is_valid else key[0].as_py())]})",
    );
    assert_eq!(execute_arrow_group_plan(plan).await, [1, 3]);
}

#[tokio::test]
async fn grouped_apply_in_arrow_executes_record_batch_iterator() {
    let plan = grouped_arrow_plan(
        215,
        "lambda batches: iter([__import__('pyarrow').RecordBatch.from_pydict({'value': [sum(batch.column('value').to_pylist())]}) for batch in batches])",
    );
    assert_eq!(execute_arrow_group_plan(plan).await, [1, 2]);
}
