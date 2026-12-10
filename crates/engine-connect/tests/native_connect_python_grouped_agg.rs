use datafusion::arrow::array::{Array, Int64Array, StringArray, StringViewArray};
use engine_connect::{ConnectSession, proto};
use std::collections::HashMap;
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
        .expect("Python should be available for the grouped Pandas UDF test");
    assert!(
        output.status.success(),
        "could not determine Python version"
    );
    String::from_utf8(output.stdout)
        .expect("Python version output should be UTF-8")
        .trim()
        .to_owned()
}

fn cloudpickled_grouped_aggregate() -> Vec<u8> {
    let executable =
        std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|| "python3".into());
    let output = Command::new(executable)
        .args([
            "-c",
            "import cloudpickle,sys\nf=lambda left,right: None if left.isna().all() else int((left+right).sum())\nsys.stdout.buffer.write(cloudpickle.dumps((f,None)))",
        ])
        .output()
        .expect("Python should serialize the grouped aggregate UDF");
    assert!(
        output.status.success(),
        "could not serialize grouped Pandas UDF: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

fn cloudpickled_nullable_bigint_check() -> Vec<u8> {
    let executable =
        std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE").unwrap_or_else(|| "python3".into());
    let output = Command::new(executable)
        .args([
            "-c",
            "import cloudpickle,sys\ndef f(values):\n assert str(values.dtype) == 'Int64', f'unexpected input dtype: {values.dtype}'\n value = int(values.iloc[0])\n assert value == 9007199254740993, f'nullable BIGINT lost precision: {value}'\n return value\nsys.stdout.buffer.write(cloudpickle.dumps((f,None)))",
        ])
        .output()
        .expect("Python should serialize the nullable BIGINT check UDF");
    assert!(
        output.status.success(),
        "could not serialize nullable BIGINT UDF: {}",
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

fn grouped_pandas_udf_with_args(
    function_name: &str,
    arguments: Vec<proto::Expression>,
    command: Vec<u8>,
) -> proto::Expression {
    let expression = proto::Expression {
        common: None,
        expr_type: Some(
            proto::expression::ExprType::CommonInlineUserDefinedFunction(
                proto::CommonInlineUserDefinedFunction {
                    function_name: function_name.into(),
                    deterministic: true,
                    arguments,
                    is_distinct: false,
                    function: Some(
                        proto::common_inline_user_defined_function::Function::PythonUdf(
                            proto::PythonUdf {
                                output_type: Some(long_type()),
                                eval_type: 202,
                                command,
                                python_ver: python_version(),
                                additional_includes: Vec::new(),
                            },
                        ),
                    ),
                },
            ),
        ),
    };
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Alias(Box::new(
            proto::expression::Alias {
                expr: Some(Box::new(expression)),
                name: vec!["group_result".into()],
                metadata: None,
            },
        ))),
    }
}

fn grouped_pandas_udf() -> proto::Expression {
    grouped_pandas_udf_with_args(
        "sum_non_null_grouped",
        vec![attribute("left"), attribute("right")],
        cloudpickled_grouped_aggregate(),
    )
}

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn grouped_aggregate_plan() -> proto::Plan {
    let input = sql_relation(
        "SELECT * FROM VALUES ('a', CAST(1 AS BIGINT), CAST(10 AS BIGINT)), ('a', CAST(NULL AS BIGINT), CAST(20 AS BIGINT)), ('a', CAST(3 AS BIGINT), CAST(30 AS BIGINT)), ('b', CAST(NULL AS BIGINT), CAST(5 AS BIGINT)) AS t(group_key, left, right)",
    );
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
                proto::Aggregate {
                    input: Some(Box::new(proto::Relation {
                        common: None,
                        rel_type: Some(proto::relation::RelType::Repartition(Box::new(
                            proto::Repartition {
                                input: Some(Box::new(input)),
                                num_partitions: 2,
                                shuffle: Some(true),
                            },
                        ))),
                    })),
                    group_type: proto::aggregate::GroupType::Groupby as i32,
                    grouping_expressions: vec![attribute("group_key")],
                    aggregate_expressions: vec![grouped_pandas_udf()],
                    ..Default::default()
                },
            ))),
        })),
    }
}

fn string_at(array: &dyn Array, row: usize) -> String {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        values.value(row).to_owned()
    } else {
        array
            .as_any()
            .downcast_ref::<StringViewArray>()
            .expect("group key should remain STRING")
            .value(row)
            .to_owned()
    }
}

#[tokio::test]
async fn connect_grouped_aggregate_pandas_udf_runs_once_per_group_with_nulls_and_declared_schema() {
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(grouped_aggregate_plan()),
            ..Default::default()
        })
        .await
        .expect("eval_type=202 should run as grouped aggregate Pandas UDF");

    let mut groups = HashMap::new();
    for batch in &batches {
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["group_key", "group_result"]
        );
        assert_eq!(
            batch.column(1).data_type(),
            &datafusion::arrow::datatypes::DataType::Int64
        );
        assert!(batch.schema().field(1).is_nullable());
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("grouped aggregate output should follow declared LONG schema");
        for row in 0..batch.num_rows() {
            groups.insert(
                string_at(batch.column(0).as_ref(), row),
                (!values.is_null(row)).then(|| values.value(row)),
            );
        }
    }
    assert_eq!(
        groups,
        HashMap::from([("a".to_owned(), Some(44)), ("b".to_owned(), None)])
    );
}

#[tokio::test]
async fn grouped_pandas_udf_preserves_nullable_bigint_dtype_and_exact_value() {
    let input = sql_relation(
        "SELECT * FROM VALUES ('x', CAST(9007199254740993 AS BIGINT)), ('x', CAST(NULL AS BIGINT)) AS t(group_key, value)",
    );
    let aggregate = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                grouping_expressions: vec![attribute("group_key")],
                aggregate_expressions: vec![grouped_pandas_udf_with_args(
                    "check_nullable_bigint",
                    vec![attribute("value")],
                    cloudpickled_nullable_bigint_check(),
                )],
                ..Default::default()
            },
        ))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(aggregate)),
            }),
            ..Default::default()
        })
        .await
        .expect("nullable BIGINT should reach pandas as Int64 without precision loss");

    let values = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("grouped UDF should use the declared LONG output")
                .values()
                .iter()
                .copied()
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(values, [9_007_199_254_740_993]);
}
