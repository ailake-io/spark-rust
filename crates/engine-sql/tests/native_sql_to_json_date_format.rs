use datafusion::arrow::array::Array;
use datafusion::arrow::array::StringArray;
use engine_sql::NativeSession;

#[tokio::test]
async fn to_json_date_format_uses_spark_numeric_pattern_fields() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT to_json(named_struct('date', DATE '2024-03-05'), map('dateFormat', 'dd/MM/yyyy')) AS json")
        .await
        .expect("to_json dateFormat query should plan")
        .collect()
        .await
        .expect("to_json dateFormat query should execute");

    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("JSON string output");
    assert_eq!(result.value(0), r#"{"date":"05/03/2024"}"#);
}

#[tokio::test]
async fn to_json_date_format_preserves_quoted_literals() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT to_json(named_struct('date', DATE '2024-03-05'), map('dateFormat', 'yyyy ''month'' MM')) AS json")
        .await
        .expect("quoted dateFormat query should plan")
        .collect()
        .await
        .expect("quoted dateFormat query should execute");

    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("JSON string output");
    assert_eq!(result.value(0), r#"{"date":"2024 month 03"}"#);
}

#[tokio::test]
async fn to_json_date_format_supports_textual_months_and_weekdays() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT to_json(named_struct('date', DATE '2024-03-05'), map('dateFormat', 'EEEE, MMMM d, yyyy')) AS json")
        .await
        .expect("textual dateFormat query should plan")
        .collect()
        .await
        .expect("textual dateFormat query should execute");

    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("JSON string output");
    assert_eq!(result.value(0), r#"{"date":"Tuesday, March 5, 2024"}"#);
}

#[tokio::test]
async fn to_json_timestamp_format_supports_numeric_datetime_fields() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT to_json(named_struct('ts', TIMESTAMP '2024-03-05 16:07:08.123'), map('timestampFormat', 'yyyy-MM-dd HH:mm:ss.SSS')) AS json")
        .await
        .expect("timestampFormat query should plan")
        .collect()
        .await
        .expect("timestampFormat query should execute");

    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("JSON string output");
    assert_eq!(result.value(0), r#"{"ts":"2024-03-05 16:07:08.123"}"#);
}

#[tokio::test]
async fn to_json_timestamp_format_applies_to_nested_timestamp_ltz() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT to_json(named_struct('time', to_timestamp('2015-08-26', 'yyyy-MM-dd')), map('timestampFormat', 'dd/MM/yyyy')) AS json")
        .await
        .expect("nested LTZ timestampFormat query should plan")
        .collect()
        .await
        .expect("timestampFormat should format nested LTZ timestamps");

    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("JSON string output");
    assert_eq!(result.value(0), r#"{"time":"26/08/2015"}"#);
}

#[tokio::test]
async fn to_json_date_format_handles_zero_row_batches() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT to_json(named_struct('date', DATE '2024-03-05'), map('dateFormat', 'dd/MM/yyyy')) AS json WHERE false")
        .await
        .expect("zero-row to_json query should plan")
        .collect()
        .await
        .expect("zero-row to_json query should execute");

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        0
    );
}

#[tokio::test]
async fn to_json_sort_keys_sorts_nested_struct_and_map_keys() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT to_json(named_struct('z', CAST(1.00 AS DECIMAL(5, 2)), 'a', named_struct('y', 2, 'b', 3)), map('sortKeys', 'true')) AS json")
        .await
        .expect("sortKeys query should plan")
        .collect()
        .await
        .expect("sortKeys query should execute");

    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("JSON string output");
    assert_eq!(result.value(0), r#"{"a":{"b":3,"y":2},"z":1.00}"#);
}

#[tokio::test]
async fn to_json_sort_keys_sorts_map_entries() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT to_json(map('z', 1, 'a', 2), map('sortKeys', 'TRUE')) AS json")
        .await
        .expect("sortKeys map query should plan")
        .collect()
        .await
        .expect("sortKeys map query should execute");

    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("JSON string output");
    assert_eq!(result.value(0), r#"{"a":2,"z":1}"#);
}

#[tokio::test]
async fn to_json_sort_keys_rejects_invalid_boolean() {
    let session = NativeSession::new();
    let error = session
        .sql("SELECT to_json(map('z', 1, 'a', 2), map('sortKeys', 'sometimes')) AS json")
        .await
        .expect("sortKeys query should plan")
        .collect()
        .await
        .expect_err("invalid sortKeys value should fail");

    assert!(error.to_string().contains("sortKeys expects true or false"));
}

#[tokio::test]
async fn to_json_write_non_ascii_as_codepoints_escapes_bmp_and_supplementary_chars() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT to_json(named_struct('text', 'café 🧡'), map('writeNonAsciiCharacterAsCodePoint', 'true')) AS json")
        .await
        .expect("writeNonAsciiCharacterAsCodePoint query should plan")
        .collect()
        .await
        .expect("writeNonAsciiCharacterAsCodePoint query should execute");

    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("JSON string output");
    assert_eq!(result.value(0), r#"{"text":"caf\u00E9 \uD83E\uDDE1"}"#);
}

#[tokio::test]
async fn to_json_pretty_uses_spark_object_and_array_layout() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT to_json(named_struct('b', array(1, 2), 'a', named_struct('x', true)), map('pretty', 'true')) AS json")
        .await
        .expect("pretty query should plan")
        .collect()
        .await
        .expect("pretty query should execute");

    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("JSON string output");
    assert_eq!(
        result.value(0),
        "{\n  \"b\" : [ 1, 2 ],\n  \"a\" : {\n    \"x\" : true\n  }\n}"
    );
}

#[tokio::test]
async fn to_json_pretty_preserves_jackson_empty_container_and_nested_array_layout() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT to_json(named_struct('items', array(named_struct('x', 1)), 'empty', CAST(array() AS ARRAY<INT>)), map('pretty', 'true')) AS json")
        .await
        .expect("nested pretty query should plan")
        .collect()
        .await
        .expect("nested pretty query should execute");

    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("JSON string output");
    assert_eq!(
        result.value(0),
        "{\n  \"items\" : [ {\n    \"x\" : 1\n  } ],\n  \"empty\" : [ ]\n}"
    );
}
