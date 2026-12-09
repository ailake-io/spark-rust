use datafusion::arrow::array::{
    Array, BooleanArray, Float64Array, Int32Array, StringArray, StringViewArray,
};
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

fn fill_literal(
    literal_type: proto::expression::literal::LiteralType,
) -> proto::expression::Literal {
    proto::expression::Literal {
        data_type: None,
        literal_type: Some(literal_type),
    }
}

fn string_at(array: &dyn Array, row: usize) -> Option<&str> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else {
        panic!(
            "expected a Spark STRING representation, got {}",
            array.data_type()
        )
    }
}

async fn fill_na(
    query: &str,
    columns: &[&str],
    values: Vec<proto::expression::Literal>,
) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::FillNa(Box::new(proto::NaFill {
            input: Some(Box::new(sql_relation(query))),
            cols: columns.iter().map(|column| (*column).to_owned()).collect(),
            values,
        }))),
    };
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect NA fill should execute")
}

async fn drop_na(
    query: &str,
    columns: &[&str],
    threshold: i32,
) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::DropNa(Box::new(proto::NaDrop {
            input: Some(Box::new(sql_relation(query))),
            cols: columns.iter().map(|column| (*column).to_owned()).collect(),
            min_non_nulls: Some(threshold),
        }))),
    };
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect NA drop should execute")
}

#[tokio::test]
async fn connect_fillna_handles_numeric_subset_nan_and_compatible_types() {
    let batches = fill_na(
        "SELECT CAST(NULL AS INT) AS integer_value, \
            CAST(NULL AS DOUBLE) AS double_value, \
            CAST('NaN' AS DOUBLE) AS nan_value, \
            CAST(NULL AS STRING) AS text_value, \
            CAST(NULL AS BOOLEAN) AS bool_value",
        &["integer_value", "double_value", "nan_value"],
        vec![fill_literal(proto::expression::literal::LiteralType::Long(
            9,
        ))],
    )
    .await;

    let batch = &batches[0];
    let integer = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT remains INT");
    assert_eq!(integer.value(0), 9);
    for column in [1, 2] {
        let value = batch
            .column(column)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("DOUBLE remains DOUBLE");
        assert_eq!(value.value(0), 9.0);
    }
    assert_eq!(string_at(batch.column(3).as_ref(), 0), None);
    assert!(
        batch
            .column(4)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("BOOLEAN remains BOOLEAN")
            .is_null(0)
    );
}

#[tokio::test]
async fn connect_fillna_ignores_incompatible_columns_and_applies_per_column_values() {
    let all_columns = fill_na(
        "SELECT CAST(NULL AS INT) AS integer_value, CAST(NULL AS STRING) AS text_value, CAST(NULL AS BOOLEAN) AS bool_value",
        &[],
        vec![fill_literal(proto::expression::literal::LiteralType::String(
            "missing".to_owned(),
        ))],
    )
    .await;
    let batch = &all_columns[0];
    assert!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("INT remains INT")
            .is_null(0)
    );
    assert_eq!(string_at(batch.column(1).as_ref(), 0), Some("missing"));
    assert!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("BOOLEAN remains BOOLEAN")
            .is_null(0)
    );

    let per_column = fill_na(
        "SELECT CAST(NULL AS INT) AS integer_value, CAST(NULL AS STRING) AS text_value",
        &["integer_value", "text_value"],
        vec![
            fill_literal(proto::expression::literal::LiteralType::Long(5)),
            fill_literal(proto::expression::literal::LiteralType::String(
                "fallback".to_owned(),
            )),
        ],
    )
    .await;
    let batch = &per_column[0];
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("INT remains INT")
            .value(0),
        5
    );
    assert_eq!(string_at(batch.column(1).as_ref(), 0), Some("fallback"));
}

#[tokio::test]
async fn connect_dropna_counts_non_null_non_nan_values_in_subset() {
    let query = "SELECT 'a' AS id, CAST(NULL AS INT) AS integer_value, CAST('NaN' AS DOUBLE) AS measure \
        UNION ALL SELECT 'b', CAST(1 AS INT), CAST(2.0 AS DOUBLE) \
        UNION ALL SELECT 'c', CAST(NULL AS INT), CAST(3.0 AS DOUBLE) \
        UNION ALL SELECT 'd', CAST(2 AS INT), CAST(NULL AS DOUBLE) \
        UNION ALL SELECT 'e', CAST(2 AS INT), CAST(NULL AS DOUBLE)";

    for (threshold, expected) in [(1, vec!["b", "c", "d", "e"]), (2, vec!["b"])] {
        let batches = drop_na(query, &["integer_value", "measure"], threshold).await;
        let mut ids = batches
            .iter()
            .flat_map(|batch| {
                (0..batch.num_rows())
                    .map(|row| {
                        string_at(batch.column(0).as_ref(), row)
                            .expect("id is non-NULL")
                            .to_owned()
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        ids.sort();
        assert_eq!(ids, expected);
    }
}
