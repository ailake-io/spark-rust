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
                name: "value".into(),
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

fn python_executable() -> std::ffi::OsString {
    std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|| "python3".into())
}

fn python_version() -> String {
    let output = Command::new(python_executable())
        .args([
            "-c",
            "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}')",
        ])
        .output()
        .expect("Python should be available for the worker test");
    String::from_utf8(output.stdout)
        .expect("Python version should be UTF-8")
        .trim()
        .to_owned()
}

fn cloudpickled_function(expression: &str) -> Vec<u8> {
    let output = Command::new(python_executable())
        .args(["-c", "import cloudpickle,sys; sys.stdout.buffer.write(cloudpickle.dumps((eval(sys.argv[1]), None)))", expression])
        .output().expect("Python should serialize the callback");
    assert!(
        output.status.success(),
        "could not serialize callback: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

fn cloudpickled_stdout_noisy_function() -> Vec<u8> {
    let output = Command::new(python_executable())
        .args([
            "-c",
            "import cloudpickle,os,sys\ndef build():\n os.write(1,b'unpickle noise')\n def f(key,left,right):\n  os.write(1,b'callback noise')\n  table=__import__('pyarrow').table\n  return table({'value':[sum(left.column('value').to_pylist())+sum(right.column('value').to_pylist())]})\n return f\nclass Factory:\n def __reduce__(self): return (build,())\nsys.stdout.buffer.write(cloudpickle.dumps((Factory(),None)))",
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

#[tokio::test]
async fn cogroup_apply_in_pandas_handles_null_and_unmatched_keys() {
    let map = proto::CoGroupMap {
        input: Some(Box::new(sql_relation(
            "SELECT CAST(NULL AS INT) AS k1, 5 AS k2, 10 AS value UNION ALL SELECT 1 AS k1, 2 AS k2, 20 AS value",
        ))),
        input_grouping_expressions: vec![attribute("k1"), attribute("k2")],
        other: Some(Box::new(sql_relation(
            "SELECT CAST(NULL AS INT) AS k1, 5 AS k2, 1 AS value UNION ALL SELECT 2 AS k1, 7 AS k2, 30 AS value",
        ))),
        other_grouping_expressions: vec![attribute("k1"), attribute("k2")],
        func: Some(proto::CommonInlineUserDefinedFunction {
            function_name: "cogroup_sum_with_key".into(),
            deterministic: true,
            arguments: Vec::new(),
            is_distinct: false,
            function: Some(
                proto::common_inline_user_defined_function::Function::PythonUdf(proto::PythonUdf {
                    output_type: Some(output_schema()),
                    eval_type: 206,
                    command: cloudpickled_function(
                        "lambda key, left, right: __import__('pandas').DataFrame({'value': [sum(left['value']) + sum(right['value']) + (0 if key[0] is None else int(key[0])) + int(key[1])]})",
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
            rel_type: Some(proto::relation::RelType::CoGroupMap(Box::new(map))),
        })),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("native cogroup worker should run the callback");
    let values = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("long output")
                .values()
                .iter()
                .copied()
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(values, [16, 23, 39]);
}

#[tokio::test]
async fn cogroup_apply_in_arrow_handles_null_and_unmatched_keys() {
    let map = proto::CoGroupMap {
        input: Some(Box::new(sql_relation(
            "SELECT CAST(NULL AS INT) AS k1, 5 AS k2, 10 AS value UNION ALL SELECT 1 AS k1, 2 AS k2, 20 AS value",
        ))),
        input_grouping_expressions: vec![attribute("k1"), attribute("k2")],
        other: Some(Box::new(sql_relation(
            "SELECT CAST(NULL AS INT) AS k1, 5 AS k2, 1 AS value UNION ALL SELECT 2 AS k1, 7 AS k2, 30 AS value",
        ))),
        other_grouping_expressions: vec![attribute("k1"), attribute("k2")],
        func: Some(proto::CommonInlineUserDefinedFunction {
            function_name: "cogroup_sum_arrow_with_key".into(),
            deterministic: true,
            arguments: Vec::new(),
            is_distinct: false,
            function: Some(
                proto::common_inline_user_defined_function::Function::PythonUdf(proto::PythonUdf {
                    output_type: Some(output_schema()),
                    eval_type: 210,
                    command: cloudpickled_function(
                        "lambda key, left, right: __import__('pyarrow').table({'value': [sum(v for v in left.column('value').to_pylist() if v is not None) + sum(v for v in right.column('value').to_pylist() if v is not None) + (0 if not key[0].is_valid else int(key[0].as_py())) + int(key[1].as_py())]})",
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
            rel_type: Some(proto::relation::RelType::CoGroupMap(Box::new(map))),
        })),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("native Arrow cogroup worker should run the callback");
    let values = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("long output")
                .values()
                .iter()
                .copied()
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(values, [16, 23, 39]);
}

#[tokio::test]
async fn cogroup_apply_in_arrow_routes_native_stdout_to_stderr() {
    let map = proto::CoGroupMap {
        input: Some(Box::new(sql_relation("SELECT 1 AS k, 10 AS value"))),
        input_grouping_expressions: vec![attribute("k")],
        other: Some(Box::new(sql_relation("SELECT 1 AS k, 20 AS value"))),
        other_grouping_expressions: vec![attribute("k")],
        func: Some(proto::CommonInlineUserDefinedFunction {
            function_name: "cogroup_arrow_stdout".into(),
            deterministic: true,
            arguments: Vec::new(),
            is_distinct: false,
            function: Some(
                proto::common_inline_user_defined_function::Function::PythonUdf(proto::PythonUdf {
                    output_type: Some(output_schema()),
                    eval_type: 210,
                    command: cloudpickled_stdout_noisy_function(),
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
            rel_type: Some(proto::relation::RelType::CoGroupMap(Box::new(map))),
        })),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("native stdout writes should not corrupt the cogroup Arrow IPC response");
    let values = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("long output")
                .values()
                .iter()
                .copied()
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(values, [30]);
}
