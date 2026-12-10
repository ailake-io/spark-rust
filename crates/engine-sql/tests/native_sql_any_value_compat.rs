use datafusion::arrow::array::{Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn any_value_preserves_input_type_and_honors_ignore_null_literal() {
    let batches = NativeSession::new()
        .sql(
            "WITH input(grp, value) AS (VALUES \
                (1, CAST(NULL AS INT)), (1, 7), \
                (2, CAST(NULL AS INT)), (2, 9), \
                (3, CAST(NULL AS INT))) \
             SELECT grp, any_value(value) AS arbitrary, \
                    any_value(value, false) AS respect_nulls, \
                    any_value(value, true) AS ignore_nulls \
             FROM input GROUP BY grp ORDER BY grp",
        )
        .await
        .expect("any_value query should plan")
        .collect()
        .await
        .expect("any_value query should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 3);
    for index in 1..=3 {
        assert_eq!(batch.column(index).data_type(), &DataType::Int32);
    }
    let values = batch
        .columns()
        .iter()
        .skip(1)
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("any_value should preserve INT")
        })
        .collect::<Vec<_>>();

    // The value is intentionally nondeterministic: Spark may choose any
    // member of the group. With ignoreNull=true, NULLs must be skipped.
    for column in values.iter().take(2) {
        if !column.is_null(0) {
            assert_eq!(column.value(0), 7);
        }
        if !column.is_null(1) {
            assert_eq!(column.value(1), 9);
        }
    }
    assert_eq!(values[2].value(0), 7);
    assert_eq!(values[2].value(1), 9);
    assert!(values[0].is_null(2));
    assert!(values[1].is_null(2));
    assert!(values[2].is_null(2));
}

#[tokio::test]
async fn any_value_requires_boolean_constant_ignore_null_option() {
    let session = NativeSession::new();
    let wrong_type = session
        .sql("SELECT any_value(value, 1) FROM VALUES (1) AS t(value)")
        .await;
    assert!(wrong_type.is_err());

    let non_constant = session
        .sql(
            "SELECT any_value(value, ignore_nulls) \
             FROM VALUES (1, TRUE), (2, FALSE) AS t(value, ignore_nulls)",
        )
        .await;
    let non_constant = non_constant.expect("non-constant option should be rejected at analysis");
    assert!(non_constant.collect().await.is_err());
}

#[tokio::test]
async fn any_value_supports_cumulative_window_with_ignore_nulls() {
    let batches = NativeSession::new()
        .sql(
            "SELECT k, any_value(v, true) OVER (ORDER BY k) AS window_value FROM VALUES (1, CAST(NULL AS INT)), (2, 5), (3, CAST(NULL AS INT)), (4, 7) AS t(k, v) ORDER BY k",
        )
        .await
        .expect("any_value cumulative window query should plan")
        .collect()
        .await;
    let batches = batches.expect("any_value should execute in a cumulative window");
    let actual = batches
        .iter()
        .flat_map(|batch| {
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("window any_value should preserve INT");
            (0..values.len())
                .map(|row| (!values.is_null(row)).then(|| values.value(row)))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(&actual[..3], &[None, Some(5), Some(5)]);
    assert!(matches!(actual[3], Some(5 | 7)));
}

#[tokio::test]
async fn any_value_recomputes_sliding_range_frames_with_ignore_nulls() {
    let batches = NativeSession::new()
        .sql(
            "SELECT k, any_value(v, true) OVER ( \
                ORDER BY k RANGE BETWEEN 1 PRECEDING AND CURRENT ROW \
             ) AS ignore_nulls_value, \
             any_value(v, false) OVER ( \
                ORDER BY k RANGE BETWEEN 1 PRECEDING AND CURRENT ROW \
             ) AS respect_nulls_value \
             FROM VALUES \
                (1, CAST(NULL AS INT)), \
                (2, 5), \
                (3, CAST(NULL AS INT)), \
                (4, 7), \
                (5, CAST(NULL AS INT)) AS t(k, v) \
             ORDER BY k",
        )
        .await
        .expect("any_value sliding RANGE query should plan")
        .collect()
        .await
        .expect("any_value sliding RANGE query should execute");

    let actual = batches
        .iter()
        .flat_map(|batch| {
            let ignore_nulls = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("window any_value should preserve INT");
            let respect_nulls = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("window any_value should preserve INT");
            (0..ignore_nulls.len())
                .map(|row| {
                    (
                        (!ignore_nulls.is_null(row)).then(|| ignore_nulls.value(row)),
                        (!respect_nulls.is_null(row)).then(|| respect_nulls.value(row)),
                    )
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        actual.iter().map(|row| row.0).collect::<Vec<_>>(),
        [None, Some(5), Some(5), Some(7), Some(7)]
    );
    assert_eq!(actual[0].1, None);
    assert!(matches!(actual[1].1, None | Some(5)));
    assert!(matches!(actual[2].1, None | Some(5)));
    assert!(matches!(actual[3].1, None | Some(7)));
    assert!(matches!(actual[4].1, None | Some(7)));
}
