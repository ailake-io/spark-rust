use datafusion::arrow::array::{Array, Float64Array, Int64Array, StringArray, StringViewArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};
use std::sync::Arc;

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn local_bigint_relation(column_name: &str, value: i64) -> proto::Relation {
    let schema = Arc::new(Schema::new(vec![Field::new(
        column_name,
        DataType::Int64,
        false,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![value])) as _],
    )
    .expect("local replacement input should match its schema");
    let mut data = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut data, schema.as_ref())
            .expect("Arrow IPC writer should accept the input schema");
        writer.write(&batch).expect("write local replacement input");
        writer.finish().expect("finish local replacement input");
    }
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::LocalRelation(
            proto::LocalRelation {
                data: Some(data),
                schema: None,
            },
        )),
    }
}

fn double_literal(value: f64) -> proto::expression::Literal {
    proto::expression::Literal {
        data_type: None,
        literal_type: Some(proto::expression::literal::LiteralType::Double(value)),
    }
}

fn long_literal(value: i64) -> proto::expression::Literal {
    proto::expression::Literal {
        data_type: None,
        literal_type: Some(proto::expression::literal::LiteralType::Long(value)),
    }
}

fn string_null_literal() -> proto::expression::Literal {
    let string_type = proto::DataType {
        kind: Some(proto::data_type::Kind::String(proto::data_type::String {
            type_variation_reference: 0,
            collation: String::new(),
        })),
    };
    proto::expression::Literal {
        data_type: Some(string_type.clone()),
        literal_type: Some(proto::expression::literal::LiteralType::Null(string_type)),
    }
}

fn string_value(array: &dyn Array, row: usize) -> &str {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        values.value(row)
    } else {
        array
            .as_any()
            .downcast_ref::<StringViewArray>()
            .expect("label should remain STRING")
            .value(row)
    }
}

#[tokio::test]
async fn dataframe_replace_casts_null_replacement_to_numeric_column_type() {
    let replacement = proto::na_replace::Replacement {
        old_value: Some(double_literal(1.5)),
        new_value: Some(string_null_literal()),
    };
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Replace(Box::new(
            proto::NaReplace {
                input: Some(Box::new(sql_relation(
                    "SELECT 'replace' AS label, CAST(1.5 AS DOUBLE) AS measure \
                     UNION ALL SELECT 'keep', CAST(2.5 AS DOUBLE)",
                ))),
                cols: vec!["measure".to_owned()],
                replacements: vec![replacement],
            },
        ))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("NAReplace should cast None to the selected numeric column type");

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
    let mut observed = Vec::new();
    for batch in &batches {
        assert_eq!(batch.column(1).data_type(), &DataType::Float64);
        let labels = batch.column(0);
        let measures = batch
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("measure should remain DOUBLE");
        for row in 0..batch.num_rows() {
            observed.push((
                string_value(labels.as_ref(), row).to_owned(),
                (!measures.is_null(row)).then(|| measures.value(row)),
            ));
        }
    }
    observed.sort_by(|left, right| left.0.cmp(&right.0));
    assert_eq!(
        observed,
        [("keep".to_owned(), Some(2.5)), ("replace".to_owned(), None)]
    );
}

#[tokio::test]
async fn dataframe_replace_normalizes_numeric_keys_to_double_before_matching() {
    let replacement = proto::na_replace::Replacement {
        old_value: Some(long_literal(9_007_199_254_740_993)),
        new_value: Some(long_literal(7)),
    };
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Replace(Box::new(
            proto::NaReplace {
                input: Some(Box::new(sql_relation(
                    "SELECT CAST(9007199254740992 AS BIGINT) AS measure",
                ))),
                cols: vec!["measure".to_owned()],
                replacements: vec![replacement],
            },
        ))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("numeric NAReplace should normalize keys with Spark DOUBLE semantics");

    let batch = &batches[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Int64);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .expect("measure should remain BIGINT")
            .value(0),
        7
    );
}

#[tokio::test]
async fn dataframe_replace_resolves_exact_case_sensitive_names() {
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Replace(Box::new(
            proto::NaReplace {
                input: Some(Box::new(local_bigint_relation("ID weird-name", 1))),
                cols: vec!["ID weird-name".to_owned()],
                replacements: vec![proto::na_replace::Replacement {
                    old_value: Some(long_literal(1)),
                    new_value: Some(long_literal(7)),
                }],
            },
        ))),
    };
    let session = ConnectSession::new();
    session
        .sql_session()
        .set_spark_config("spark.sql.caseSensitive", "true")
        .expect("case-sensitive mode should be configurable");
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("NAReplace should preserve the exact schema field name");

    let batch = &batches[0];
    assert_eq!(batch.schema().field(0).name(), "ID weird-name");
    assert_eq!(batch.column(0).data_type(), &DataType::Int64);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("replaced field should remain BIGINT")
            .value(0),
        7
    );
}
