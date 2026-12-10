use datafusion::arrow::array::{Array, Int32Array};
use engine_sql::NativeSession;

#[tokio::test]
async fn first_last_value_bool_argument_matches_ignore_nulls_window_modifier() {
    let batches = NativeSession::new()
        .sql(
            "SELECT id, \
                first_value(value, true) OVER ( \
                    ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW \
                ) AS first_bool, \
                first_value(value) IGNORE NULLS OVER ( \
                    ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW \
                ) AS first_modifier, \
                first_value(value, false) OVER ( \
                    ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW \
                ) AS first_respect, \
                last_value(value, true) OVER ( \
                    ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW \
                ) AS last_bool, \
                last_value(value) IGNORE NULLS OVER ( \
                    ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW \
                ) AS last_modifier, \
                last_value(value, false) OVER ( \
                    ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW \
                ) AS last_respect \
             FROM VALUES \
                (1, CAST(NULL AS INT)), \
                (2, CAST(5 AS INT)), \
                (3, CAST(NULL AS INT)) AS t(id, value) \
             ORDER BY id",
        )
        .await
        .expect("first/last window Boolean SQL should plan")
        .collect()
        .await
        .expect("first/last window Boolean SQL should execute");

    let batch = &batches[0];
    let columns = batch
        .columns()
        .iter()
        .skip(1)
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("first/last window values should preserve INT type")
        })
        .collect::<Vec<_>>();

    // Both Boolean and SQL modifier forms skip NULLs when true / IGNORE NULLS.
    assert!(columns[0].is_null(0));
    assert_eq!(columns[0].value(1), 5);
    assert_eq!(columns[0].value(2), 5);
    assert_eq!(columns[0].value(1), columns[1].value(1));
    assert_eq!(columns[0].value(2), columns[1].value(2));

    // False is equivalent to Spark's default RESPECT NULLS behavior.
    for index in 0..3 {
        assert!(columns[2].is_null(index));
    }

    assert!(columns[3].is_null(0));
    assert_eq!(columns[3].value(1), 5);
    assert_eq!(columns[3].value(2), 5);
    assert_eq!(columns[3].value(1), columns[4].value(1));
    assert_eq!(columns[3].value(2), columns[4].value(2));

    assert!(columns[5].is_null(0));
    assert_eq!(columns[5].value(1), 5);
    assert!(columns[5].is_null(2));
}

#[tokio::test]
async fn first_last_value_bool_argument_rejects_null_and_non_boolean_values() {
    let null_argument = NativeSession::new()
        .sql(
            "SELECT first_value(value, CAST(NULL AS BOOLEAN)) OVER (ORDER BY value) \
             FROM VALUES (1) AS t(value)",
        )
        .await
        .err()
        .expect("Spark requires a non-NULL ignoreNulls argument");
    assert!(
        null_argument
            .to_string()
            .contains("non-NULL constant BOOLEAN")
    );

    let non_boolean_argument = NativeSession::new()
        .sql(
            "SELECT last_value(value, 1) OVER (ORDER BY value) \
             FROM VALUES (1) AS t(value)",
        )
        .await
        .err()
        .expect("Spark requires a Boolean ignoreNulls argument");
    assert!(
        non_boolean_argument
            .to_string()
            .contains("constant BOOLEAN")
    );

    let row_dependent_argument = NativeSession::new()
        .sql(
            "SELECT first_value(value, ignore_nulls) OVER (ORDER BY value) \
             FROM VALUES (1, true) AS t(value, ignore_nulls)",
        )
        .await
        .err()
        .expect("Spark requires ignoreNulls to be constant");
    assert!(
        row_dependent_argument
            .to_string()
            .contains("constant BOOLEAN")
    );
}

#[tokio::test]
async fn first_last_value_ignoring_nulls_returns_null_for_all_null_frames() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                first_value(value, true) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS first_value, \
                last_value(value, true) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS last_value \
             FROM VALUES \
                (1, CAST(NULL AS INT)), (2, CAST(NULL AS INT)) AS t(id, value)",
        )
        .await
        .expect("all-NULL first/last window SQL should plan")
        .collect()
        .await
        .expect("all-NULL first/last window SQL should execute");

    for column in batches[0].columns() {
        let values = column
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("first/last window values should preserve INT type");
        assert!(values.is_null(0));
        assert!(values.is_null(1));
    }
}

#[tokio::test]
async fn first_last_value_recomputes_sliding_range_frames() {
    let batches = NativeSession::new()
        .sql(
            "SELECT id, value, \
                first_value(value, true) OVER ( \
                    ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW \
                ) AS first_ignore, \
                last_value(value, true) OVER ( \
                    ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW \
                ) AS last_ignore, \
                first_value(value, false) OVER ( \
                    ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW \
                ) AS first_respect, \
                last_value(value, false) OVER ( \
                    ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW \
                ) AS last_respect \
             FROM VALUES \
                (1, CAST(10 AS INT)), \
                (3, CAST(NULL AS INT)), \
                (3, CAST(30 AS INT)), \
                (5, CAST(50 AS INT)) AS t(id, value) \
             ORDER BY id, value NULLS FIRST",
        )
        .await
        .expect("sliding RANGE first/last SQL should plan")
        .collect()
        .await
        .expect("sliding RANGE first/last SQL should execute");

    let batch = &batches[0];
    let columns = batch
        .columns()
        .iter()
        .skip(2)
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("first/last window values should preserve INT")
        })
        .collect::<Vec<_>>();

    let actual = (0..batch.num_rows())
        .map(|row| {
            columns
                .iter()
                .map(|column| (!column.is_null(row)).then(|| column.value(row)))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        [
            vec![Some(10), Some(10), Some(10), Some(10)],
            vec![Some(30), Some(30), None, Some(30)],
            vec![Some(30), Some(30), None, Some(30)],
            vec![Some(50), Some(50), Some(50), Some(50)],
        ]
    );
}
