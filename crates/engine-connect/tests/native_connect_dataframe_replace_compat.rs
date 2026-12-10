use datafusion::arrow::array::{Array, Float64Array, StringArray, StringViewArray};
use datafusion::arrow::datatypes::DataType;
use engine_connect::{ConnectSession, proto};

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn string_literal(value: &str) -> proto::expression::Literal {
    proto::expression::Literal {
        data_type: None,
        literal_type: Some(proto::expression::literal::LiteralType::String(
            value.to_owned(),
        )),
    }
}

fn double_literal(value: f64) -> proto::expression::Literal {
    proto::expression::Literal {
        data_type: None,
        literal_type: Some(proto::expression::literal::LiteralType::Double(value)),
    }
}

fn null_string_literal() -> proto::expression::Literal {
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

fn replacement(
    old_value: proto::expression::Literal,
    new_value: proto::expression::Literal,
) -> proto::na_replace::Replacement {
    proto::na_replace::Replacement {
        old_value: Some(old_value),
        new_value: Some(new_value),
    }
}

fn string_value(array: &dyn Array, row: usize) -> Option<String> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(row)).then(|| values.value(row).to_owned())
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(row)).then(|| values.value(row).to_owned())
    } else {
        panic!("expected string array, got {}", array.data_type());
    }
}

#[tokio::test]
async fn connect_dataframe_replace_matches_strings_numbers_subset_and_missing_values() {
    let input = sql_relation(
        "SELECT 'old' AS text, 'old' AS untouched, 1.5 AS number \
         UNION ALL SELECT 'erase', 'keep', CAST('NaN' AS DOUBLE) \
         UNION ALL SELECT CAST(NULL AS STRING), 'old', CAST(NULL AS DOUBLE) \
         UNION ALL SELECT 'keep', 'same', 10.0",
    );
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Replace(Box::new(
            proto::NaReplace {
                input: Some(Box::new(input)),
                // The same replacement map is applied only to these selected fields.
                cols: vec!["text".to_owned(), "number".to_owned()],
                replacements: vec![
                    replacement(string_literal("old"), string_literal("new")),
                    replacement(string_literal("erase"), null_string_literal()),
                    // This source value is absent, so it must not add or change rows.
                    replacement(string_literal("ghost"), string_literal("found")),
                    replacement(double_literal(1.5), double_literal(9.5)),
                    replacement(double_literal(f64::NAN), double_literal(-1.0)),
                    replacement(double_literal(99.0), double_literal(100.0)),
                ],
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
        .expect("Connect NAReplace should execute supported string/double mappings");

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        4
    );
    let mut observed_rows = Vec::new();
    for batch in &batches {
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["text", "untouched", "number"]
        );
        assert!(matches!(
            batch.column(0).data_type(),
            DataType::Utf8 | DataType::Utf8View
        ));
        assert!(matches!(
            batch.column(1).data_type(),
            DataType::Utf8 | DataType::Utf8View
        ));
        assert_eq!(batch.column(2).data_type(), &DataType::Float64);
        let number = batch
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("number column should remain DOUBLE");
        for row in 0..batch.num_rows() {
            observed_rows.push((
                string_value(batch.column(0).as_ref(), row),
                string_value(batch.column(1).as_ref(), row),
                (!number.is_null(row)).then(|| number.value(row).to_bits()),
            ));
        }
    }

    // DataFrames have no row order guarantee without orderBy; compare the
    // complete rows after normalization instead of depending on UNION ALL order.
    observed_rows.sort();
    let mut expected_rows = vec![
        (
            Some("new".to_owned()),
            Some("old".to_owned()),
            Some(9.5_f64.to_bits()),
        ),
        (None, Some("keep".to_owned()), Some((-1.0_f64).to_bits())),
        (None, Some("old".to_owned()), None),
        (
            Some("keep".to_owned()),
            Some("same".to_owned()),
            Some(10.0_f64.to_bits()),
        ),
    ];
    expected_rows.sort();
    assert_eq!(observed_rows, expected_rows);
}
