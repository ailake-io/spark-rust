use datafusion::arrow::array::{Array, Int32Array};
use engine_sql::NativeSession;

#[tokio::test]
async fn first_last_value_null_treatment_covers_the_complete_ordered_partition() {
    let batches = NativeSession::new()
        .sql(
            "SELECT id, \
                first_value(value, true) OVER ( \
                    ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING \
                ) AS first_ignore, \
                last_value(value, true) OVER ( \
                    ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING \
                ) AS last_ignore, \
                first_value(value, false) OVER ( \
                    ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING \
                ) AS first_respect, \
                last_value(value, false) OVER ( \
                    ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING \
                ) AS last_respect \
             FROM VALUES \
                (1, CAST(NULL AS INT)), \
                (2, CAST(7 AS INT)), \
                (3, CAST(NULL AS INT)), \
                (4, CAST(9 AS INT)) AS t(id, value) \
             ORDER BY id",
        )
        .await
        .expect("full-partition first/last window SQL should plan")
        .collect()
        .await
        .expect("full-partition first/last window SQL should execute");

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

    for row in 0..batch.num_rows() {
        assert_eq!(columns[0].value(row), 7);
        assert_eq!(columns[1].value(row), 9);
        assert!(columns[2].is_null(row));
        assert_eq!(columns[3].value(row), 9);
    }
}
