use datafusion::arrow::array::{Array, Float64Array, Int32Array};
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

fn is_empty_probe(query: &str) -> proto::Plan {
    let project = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(
            proto::Project {
                input: Some(Box::new(sql_relation(query))),
                expressions: Vec::new(),
            },
        ))),
    };
    let limit = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Limit(Box::new(proto::Limit {
            input: Some(Box::new(project)),
            limit: 1,
        }))),
    };
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(limit)),
    }
}

async fn row_count(query: &str) -> usize {
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(is_empty_probe(query)),
            ..Default::default()
        })
        .await
        .expect("empty-projection action should execute");
    batches.iter().map(|batch| batch.num_rows()).sum()
}

async fn fill_plan(
    column: &str,
    value: proto::expression::Literal,
) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::FillNa(Box::new(proto::NaFill {
            input: Some(Box::new(sql_relation(
                "SELECT CAST(NULL AS INT) AS number, CAST('NaN' AS DOUBLE) AS value",
            ))),
            cols: vec![column.to_owned()],
            values: vec![value],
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
        .expect("DataFrameNaFunctions.fill should execute")
}

async fn drop_rows(column: &str) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::DropNa(Box::new(proto::NaDrop {
            input: Some(Box::new(sql_relation(
                "SELECT CAST(NULL AS INT) AS number, CAST('NaN' AS DOUBLE) AS value UNION ALL SELECT CAST(1 AS INT) AS number, 2.0 AS value",
            ))),
            cols: vec![column.to_owned()],
            min_non_nulls: Some(1),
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
        .expect("DataFrameNaFunctions.drop should execute")
}

async fn deduplicated_rows() -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Deduplicate(Box::new(
            proto::Deduplicate {
                input: Some(Box::new(sql_relation(
                    "SELECT CAST(NULL AS INT) AS key, 'null' AS label UNION ALL SELECT CAST(NULL AS INT) AS key, 'null' AS label UNION ALL SELECT 1 AS key, 'one' AS label UNION ALL SELECT 1 AS key, 'one' AS label",
                ))),
                column_names: vec!["key".into()],
                all_columns_as_keys: None,
                within_watermark: Some(false),
            },
        ))),
    };
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("DataFrame.dropDuplicates should execute")
}

async fn deduplicate_query(
    query: &str,
    columns: &[&str],
    case_sensitive: bool,
) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>, String> {
    let session = ConnectSession::new();
    session
        .sql_session()
        .set_spark_config(
            "spark.sql.caseSensitive",
            if case_sensitive { "true" } else { "false" },
        )
        .map_err(|error| error.to_string())?;
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Deduplicate(Box::new(
            proto::Deduplicate {
                input: Some(Box::new(sql_relation(query))),
                column_names: columns.iter().map(|name| (*name).to_owned()).collect(),
                all_columns_as_keys: None,
                within_watermark: Some(false),
            },
        ))),
    };
    session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .map_err(|error| error.to_string())
}

async fn drop_na_query(
    query: &str,
    columns: &[&str],
    case_sensitive: bool,
) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>, String> {
    let session = ConnectSession::new();
    session
        .sql_session()
        .set_spark_config(
            "spark.sql.caseSensitive",
            if case_sensitive { "true" } else { "false" },
        )
        .map_err(|error| error.to_string())?;
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::DropNa(Box::new(proto::NaDrop {
            input: Some(Box::new(sql_relation(query))),
            cols: columns.iter().map(|name| (*name).to_owned()).collect(),
            min_non_nulls: Some(1),
        }))),
    };
    session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .map_err(|error| error.to_string())
}

#[tokio::test]
async fn dataframe_is_empty_probe_keeps_rows_without_projected_columns() {
    assert_eq!(row_count("SELECT 1 AS value WHERE false").await, 0);
    assert_eq!(
        row_count("SELECT 1 AS value UNION ALL SELECT 2 AS value").await,
        1
    );
}

#[tokio::test]
async fn dataframe_na_fill_handles_typed_nulls_and_nan_in_selected_columns() {
    let integer_batches = fill_plan(
        "number",
        proto::expression::Literal {
            data_type: None,
            literal_type: Some(proto::expression::literal::LiteralType::Long(9)),
        },
    )
    .await;
    let integer_batch = &integer_batches[0];
    let integer = integer_batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT column remains INT");
    assert_eq!(integer.value(0), 9);
    assert!(
        integer_batch
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("DOUBLE column remains DOUBLE")
            .value(0)
            .is_nan()
    );

    let double_batches = fill_plan(
        "value",
        proto::expression::Literal {
            data_type: None,
            literal_type: Some(proto::expression::literal::LiteralType::Double(0.25)),
        },
    )
    .await;
    let double_batch = &double_batches[0];
    assert!(
        double_batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("unselected INT column remains INT")
            .is_null(0)
    );
    assert_eq!(
        double_batch
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("DOUBLE column remains DOUBLE")
            .value(0),
        0.25
    );
}

#[tokio::test]
async fn dataframe_na_drop_filters_nulls_and_nan_in_selected_columns() {
    for column in ["number", "value"] {
        let batches = drop_rows(column).await;
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            1
        );
    }
}

#[tokio::test]
async fn dataframe_drop_duplicates_keeps_one_row_per_nullable_key() {
    let batches = deduplicated_rows().await;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
}

#[tokio::test]
async fn dataframe_drop_duplicates_resolves_columns_using_spark_case_sensitivity() {
    let insensitive = deduplicate_query(
        "SELECT 1 AS `Value` UNION ALL SELECT 1 AS `Value`",
        &["value"],
        false,
    )
    .await
    .expect("case-insensitive Spark resolution should find Value");
    assert_eq!(
        insensitive
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        1
    );

    let sensitive = deduplicate_query(
        "SELECT 1 AS `Value` UNION ALL SELECT 1 AS `Value`",
        &["value"],
        true,
    )
    .await
    .expect_err("case-sensitive Spark resolution should reject value");
    assert!(sensitive.contains("does not exist"), "{sensitive}");

    let ambiguous = deduplicate_query(
        "SELECT 1 AS `Value`, 2 AS `value` UNION ALL SELECT 1 AS `Value`, 2 AS `value`",
        &["VALUE"],
        false,
    )
    .await
    .expect_err("case-insensitive Spark resolution should detect ambiguity");
    assert!(ambiguous.contains("is ambiguous"), "{ambiguous}");
}

#[tokio::test]
async fn dataframe_dropna_resolves_columns_using_spark_case_sensitivity_and_unicode() {
    let insensitive = drop_na_query(
        "SELECT CAST(NULL AS INT) AS `Value` UNION ALL SELECT 1 AS `Value`",
        &["value"],
        false,
    )
    .await
    .expect("case-insensitive Spark resolution should find Value");
    assert_eq!(
        insensitive
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        1
    );

    let sensitive = drop_na_query(
        "SELECT CAST(NULL AS INT) AS `Value` UNION ALL SELECT 1 AS `Value`",
        &["value"],
        true,
    )
    .await
    .expect_err("case-sensitive Spark resolution should reject value");
    assert!(sensitive.contains("cannot resolve column"), "{sensitive}");

    let ambiguous = drop_na_query("SELECT 1 AS `Value`, 2 AS `value`", &["VALUE"], false)
        .await
        .expect_err("case-insensitive Spark resolution should detect ambiguity");
    assert!(ambiguous.contains("is ambiguous"), "{ambiguous}");

    let unicode = drop_na_query(
        "SELECT CAST(NULL AS INT) AS `Σ` UNION ALL SELECT 1 AS `Σ`",
        &["σ"],
        false,
    )
    .await
    .expect("case-insensitive Unicode Spark resolution should find Greek sigma");
    assert_eq!(
        unicode.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
}
