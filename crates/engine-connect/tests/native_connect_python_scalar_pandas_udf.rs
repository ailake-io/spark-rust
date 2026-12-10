use datafusion::arrow::array::{Array, Int64Array};
use engine_connect::{ConnectSession, proto};
use std::process::Command;

fn python_version() -> String {
    let executable =
        std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|| "python3".into());
    let output = Command::new(executable)
        .args([
            "-c",
            "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}')",
        ])
        .output()
        .expect("Python should be available for the scalar Pandas UDF test");
    assert!(
        output.status.success(),
        "could not determine Python version"
    );
    String::from_utf8(output.stdout)
        .expect("Python version output should be UTF-8")
        .trim()
        .to_owned()
}

fn cloudpickled_scalar_pandas_udf() -> Vec<u8> {
    let executable =
        std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|| "python3".into());
    let output = Command::new(executable)
        .args([
            "-c",
            "import cloudpickle,sys\ndef f(values):\n assert str(values.dtype) == 'Int64', f'expected nullable Int64 Series, got {values.dtype}'\n return values.fillna(0) + 10\nsys.stdout.buffer.write(cloudpickle.dumps((f,None)))",
        ])
        .output()
        .expect("Python should serialize the scalar Pandas UDF");
    assert!(
        output.status.success(),
        "could not serialize scalar Pandas UDF: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

fn long_type() -> proto::DataType {
    proto::DataType {
        kind: Some(proto::data_type::Kind::Long(
            proto::data_type::Long::default(),
        )),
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

#[tokio::test]
async fn scalar_pandas_udf_runs_vectorized_nullable_series_with_declared_type() {
    let udf = proto::Expression {
        common: None,
        expr_type: Some(
            proto::expression::ExprType::CommonInlineUserDefinedFunction(
                proto::CommonInlineUserDefinedFunction {
                    function_name: "nullable_vectorized_add".into(),
                    deterministic: true,
                    arguments: vec![attribute("value")],
                    is_distinct: false,
                    function: Some(
                        proto::common_inline_user_defined_function::Function::PythonUdf(
                            proto::PythonUdf {
                                output_type: Some(long_type()),
                                eval_type: 200,
                                command: cloudpickled_scalar_pandas_udf(),
                                python_ver: python_version(),
                                additional_includes: Vec::new(),
                            },
                        ),
                    ),
                },
            ),
        ),
    };
    let input = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: "SELECT * FROM VALUES (CAST(1 AS BIGINT)), (CAST(NULL AS BIGINT)), (CAST(3 AS BIGINT)) AS t(value)".into(),
            ..Default::default()
        })),
    };
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![udf],
                },
            ))),
        })),
    };

    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("SQL_SCALAR_PANDAS_UDF should execute in a vectorized batch");

    let mut values = batches
        .iter()
        .flat_map(|batch| {
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("long Pandas UDF output");
            (0..values.len())
                .map(|index| (!values.is_null(index)).then(|| values.value(index)))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    values.sort();
    assert_eq!(values, [Some(10), Some(11), Some(13)]);
}
