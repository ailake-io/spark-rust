use datafusion::arrow::array::{Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

fn int_value(array: &dyn Array, row: usize) -> Option<i32> {
    let values = array
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("levenshtein should return INT");
    (!values.is_null(row)).then(|| values.value(row))
}

#[tokio::test]
async fn levenshtein_matches_spark_unicode_threshold_and_null_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                levenshtein('kitten', 'sitting') AS default_threshold, \
                levenshtein('kitten', 'sitting', 3) AS at_threshold, \
                levenshtein('kitten', 'sitting', 2) AS beyond_threshold, \
                levenshtein('😀a', '😀') AS supplementary_unicode, \
                levenshtein('café', 'cafe') AS accented_unicode, \
                levenshtein('same', 'same', CAST(NULL AS INT)) AS null_threshold, \
                levenshtein(CAST(NULL AS STRING), 'a') AS null_left, \
                levenshtein('a', CAST(NULL AS STRING)) AS null_right",
        )
        .await
        .expect("levenshtein query should plan")
        .collect()
        .await
        .expect("levenshtein query should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 8);
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Int32);
    }
    let expected = [
        Some(3),
        Some(3),
        Some(-1),
        Some(1),
        Some(1),
        None,
        None,
        None,
    ];
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(int_value(column.as_ref(), 0), expected);
    }
}
