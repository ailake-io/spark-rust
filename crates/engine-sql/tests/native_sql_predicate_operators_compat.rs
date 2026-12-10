use datafusion::arrow::array::{Array, BooleanArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn predicate_operators_match_spark_null_escape_and_case_semantics() {
    let batches = NativeSession::new()
        .sql(
            r#"SELECT
                'Spark' LIKE 'S%' AS like_prefix,
                'Spark' LIKE 'S____' AS like_single_character_wildcards,
                'Spark' NOT LIKE 'S%' AS not_like_prefix,
                'Spark' LIKE 'spark' AS like_is_case_sensitive,
                'S_park' LIKE 'S#_%' ESCAPE '#' AS escaped_underscore,
                '100%' LIKE '100#%%' ESCAPE '#' AS escaped_percent,
                CAST(NULL AS STRING) LIKE '%' AS null_like,
                CAST(NULL AS STRING) NOT LIKE '%' AS null_not_like,
                2 BETWEEN 1 AND 2 AS between_includes_bounds,
                2 NOT BETWEEN 1 AND 1 AS not_between,
                1 BETWEEN 2 AND 1 AS between_inverted_bounds,
                CAST(NULL AS INT) BETWEEN 1 AND 3 AS null_between,
                2 IN (1, 2, CAST(NULL AS INT)) AS in_match_with_null,
                3 IN (1, 2) AS in_no_match,
                3 IN (1, CAST(NULL AS INT)) AS in_unknown_from_null,
                3 NOT IN (1, CAST(NULL AS INT)) AS not_in_unknown_from_null,
                CAST(NULL AS INT) IN (1, 2) AS null_in,
                2 NOT IN (1, 3) AS not_in_match,
                CAST(NULL AS INT) <=> CAST(NULL AS INT) AS null_safe_both_null,
                CAST(NULL AS INT) <=> 1 AS null_safe_left_null,
                1 <=> CAST(NULL AS INT) AS null_safe_right_null,
                7 <=> 7 AS null_safe_equal,
                7 <=> 8 AS null_safe_different"#,
        )
        .await
        .expect("predicate operator query should plan")
        .collect()
        .await
        .expect("predicate operator query should execute");

    let batch = &batches[0];
    let expected = [
        Some(true),  // LIKE prefix
        Some(true),  // LIKE single-character wildcards
        Some(false), // NOT LIKE
        Some(false), // default Spark collation is case-sensitive
        Some(true),  // escaped underscore is literal
        Some(true),  // escaped percent is literal
        None,        // NULL LIKE
        None,        // NULL NOT LIKE
        Some(true),  // BETWEEN is inclusive
        Some(true),  // NOT BETWEEN
        Some(false), // inverted bounds
        None,        // NULL BETWEEN
        Some(true),  // a match wins even if IN also contains NULL
        Some(false), // no match and no NULL
        None,        // no match with NULL candidate
        None,        // NOT IN with NULL candidate
        None,        // NULL IN
        Some(true),  // ordinary NOT IN match
        Some(true),  // NULL-safe equality: NULL <=> NULL
        Some(false), // NULL-safe equality: NULL <=> value
        Some(false), // NULL-safe equality: value <=> NULL
        Some(true),  // NULL-safe equality: equal values
        Some(false), // NULL-safe equality: different values
    ];
    assert_eq!(batch.num_columns(), expected.len());
    let actual = batch
        .columns()
        .iter()
        .map(|column| {
            assert_eq!(column.data_type(), &DataType::Boolean);
            let values = column
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("predicate operators should return BOOLEAN");
            (!values.is_null(0)).then(|| values.value(0))
        })
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);
}
