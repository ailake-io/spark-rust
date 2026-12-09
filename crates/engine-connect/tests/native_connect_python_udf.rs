use datafusion::arrow::array::{Array, Decimal128Array};
use engine_connect::{proto, ConnectSession};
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

fn python_version() -> String {
    let executable =
        std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|| "python3".into());
    let output = Command::new(executable)
        .args([
            "-c",
            "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}')",
        ])
        .output()
        .expect("Python should be available for the UDF test");
    assert!(
        output.status.success(),
        "could not determine Python version"
    );
    String::from_utf8(output.stdout)
        .expect("Python version output should be UTF-8")
        .trim()
        .to_owned()
}

fn cloudpickled_identity_decimal() -> Vec<u8> {
    let executable =
        std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|| "python3".into());
    let output = Command::new(executable)
        .args([
            "-c",
            "import cloudpickle,sys; sys.stdout.buffer.write(cloudpickle.dumps((lambda value: value, None)))",
        ])
        .output()
        .expect("Python should serialize the UDF");
    assert!(
        output.status.success(),
        "could not serialize Python UDF: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

fn decimal_type(precision: i32, scale: i32) -> proto::DataType {
    proto::DataType {
        kind: Some(proto::data_type::Kind::Decimal(proto::data_type::Decimal {
            precision: Some(precision),
            scale: Some(scale),
            type_variation_reference: 0,
        })),
    }
}

#[tokio::test]
async fn row_python_udf_rounds_decimal_results_half_up_to_declared_scale() {
    let output_type = decimal_type(5, 2);
    let udf = proto::Expression {
        common: None,
        expr_type: Some(
            proto::expression::ExprType::CommonInlineUserDefinedFunction(
                proto::CommonInlineUserDefinedFunction {
                    function_name: "identity_decimal".into(),
                    deterministic: true,
                    arguments: vec![attribute("value")],
                    is_distinct: false,
                    function: Some(
                        proto::common_inline_user_defined_function::Function::PythonUdf(
                            proto::PythonUdf {
                                output_type: Some(output_type),
                                eval_type: 100,
                                command: cloudpickled_identity_decimal(),
                                python_ver: python_version(),
                                additional_includes: Vec::new(),
                            },
                        ),
                    ),
                },
            ),
        ),
    };
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(sql_relation(
                        "SELECT CAST(1.235 AS DECIMAL(5, 3)) AS value UNION ALL SELECT CAST(-1.235 AS DECIMAL(5, 3)) AS value UNION ALL SELECT CAST(1.234 AS DECIMAL(5, 3)) AS value UNION ALL SELECT CAST(-1.234 AS DECIMAL(5, 3)) AS value",
                    ))),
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
        .expect("decimal Python UDF should execute");

    let mut values = Vec::new();
    for batch in &batches {
        let decimals = batch
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("decimal UDF output");
        assert_eq!(decimals.null_count(), 0);
        values.extend(decimals.values().iter().copied());
    }
    let mut sorted = values;
    sorted.sort_unstable();
    assert_eq!(sorted, [-124, -123, 123, 124]);
}
