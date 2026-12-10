use datafusion::arrow::array::{Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use engine_sql::NativeSession;
use std::sync::Arc;

fn string_value(array: &dyn Array, row: usize) -> Option<&str> {
    let values = array
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("regexp_replace should return STRING");
    (!values.is_null(row)).then(|| values.value(row))
}

#[tokio::test]
async fn regexp_replace_replaces_all_matches_from_one_based_position() {
    let batches = NativeSession::new()
        .sql(
            "SELECT regexp_replace('100-200-300', '([0-9]+)', '[$1]', 5) AS replaced, \
                    regexp_replace('100-200-300', '([0-9]+)', '[$1]') AS from_start, \
                    regexp_replace('abc', 'z', 'x', 2) AS absent",
        )
        .await
        .expect("regexp_replace SQL should plan")
        .collect()
        .await
        .expect("regexp_replace SQL should execute");

    let batch = &batches[0];
    assert_eq!(
        string_value(batch.column(0).as_ref(), 0),
        Some("100-[200]-[300]")
    );
    assert_eq!(
        string_value(batch.column(1).as_ref(), 0),
        Some("[100]-[200]-[300]")
    );
    assert_eq!(string_value(batch.column(2).as_ref(), 0), Some("abc"));
}

#[tokio::test]
async fn regexp_replace_position_counts_unicode_code_points_and_propagates_null() {
    // Spark 4.3.0's regexp position is one-based by Unicode code point. This
    // case is covered by SPARK-57932; UTF-16 code-unit counting is incorrect.
    let batches = NativeSession::new()
        .sql(
            "SELECT regexp_replace('😀aXa', 'a', 'Z', 3) AS after_emoji, \
                    regexp_replace(CAST(NULL AS STRING), 'a', 'Z', 1) AS null_input, \
                    regexp_replace('abc', 'a', 'Z', CAST(NULL AS INT)) AS null_position",
        )
        .await
        .expect("regexp_replace SQL should plan")
        .collect()
        .await
        .expect("regexp_replace SQL should execute");

    let batch = &batches[0];
    assert_eq!(string_value(batch.column(0).as_ref(), 0), Some("😀aXZ"));
    assert!(batch.column(1).is_null(0));
    assert!(batch.column(2).is_null(0));
}

#[tokio::test]
async fn regexp_replace_scalar_expression_handles_empty_input_batch() {
    let session = NativeSession::new();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "marker",
        DataType::Int32,
        true,
    )]));
    session
        .register_batch("empty_regexp_replace_input", RecordBatch::new_empty(schema))
        .expect("empty input table should register");

    let batches = session
        .sql("SELECT regexp_replace('abc', 'b', 'X') AS replaced FROM empty_regexp_replace_input")
        .await
        .expect("regexp_replace query should plan")
        .collect()
        .await
        .expect("scalar regexp_replace should evaluate for empty input");

    assert!(batches.iter().all(|batch| batch.num_rows() == 0));
}
