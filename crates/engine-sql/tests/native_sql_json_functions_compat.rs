use datafusion::arrow::array::{Array, Int32Array, ListArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn get_json_object_supports_nested_paths_arrays_and_wildcards() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                get_json_object('{\"a\":\"b\"}', '$.a') AS simple, \
                get_json_object('[{\"a\":\"b\"},{\"a\":\"c\"}]', '$[0].a') AS indexed, \
                get_json_object('[{\"a\":\"b\"},{\"a\":\"c\"}]', '$[*].a') AS wildcard, \
                get_json_object('{\"a.b\":{\"c\":1}}', '$[''a.b''].c') AS quoted_key",
        )
        .await
        .expect("get_json_object path query should plan")
        .collect()
        .await
        .expect("get_json_object path query should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 4);
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Utf8);
    }
    let values = batch
        .columns()
        .iter()
        .map(|column| column.as_any().downcast_ref::<StringArray>().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(values[0].value(0), "b");
    assert_eq!(values[1].value(0), "b");
    assert_eq!(values[2].value(0), r#"["b","c"]"#);
    assert_eq!(values[3].value(0), "1");
}

#[tokio::test]
async fn get_json_object_returns_null_for_invalid_or_missing_inputs() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                get_json_object('{\"a\":1}', '$.missing') AS missing, \
                get_json_object('{\"a\":1}', 'a') AS invalid_path, \
                get_json_object('{\"a\":1}', '$[\"a\"]') AS double_quoted_key, \
                get_json_object('{\"a\":', '$.a') AS invalid_json, \
                get_json_object(CAST(NULL AS STRING), '$.a') AS null_json, \
                get_json_object('{\"a\":1}', CAST(NULL AS STRING)) AS null_path",
        )
        .await
        .expect("get_json_object NULL query should plan")
        .collect()
        .await
        .expect("get_json_object NULL query should execute");

    let batch = &batches[0];
    for column in batch.columns() {
        let values = column
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("get_json_object returns STRING");
        assert!(values.is_null(0));
    }
}

#[tokio::test]
async fn json_array_length_handles_outer_arrays_and_invalid_containers() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                json_array_length('[1,2,[3]]') AS nested, \
                json_array_length('[]') AS empty, \
                json_array_length('[1,2') AS invalid_json, \
                json_array_length('{\"a\":1}') AS object, \
                json_array_length('1') AS scalar, \
                json_array_length(CAST(NULL AS STRING)) AS null_input",
        )
        .await
        .expect("json_array_length query should plan")
        .collect()
        .await
        .expect("json_array_length query should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 6);
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Int32);
    }
    let values = batch
        .columns()
        .iter()
        .map(|column| column.as_any().downcast_ref::<Int32Array>().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(values[0].value(0), 3);
    assert_eq!(values[1].value(0), 0);
    for column in values.into_iter().skip(2) {
        assert!(column.is_null(0));
    }
}

#[tokio::test]
async fn json_object_keys_returns_only_outer_keys_and_null_for_invalid_inputs() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                json_object_keys('{\"first\":1,\"nested\":{\"inner\":2}}') AS keys, \
                json_object_keys('{}') AS empty, \
                json_object_keys('[1,2]') AS array, \
                json_object_keys('{\"broken\":') AS invalid_json, \
                json_object_keys(CAST(NULL AS STRING)) AS null_input",
        )
        .await
        .expect("json_object_keys query should plan")
        .collect()
        .await
        .expect("json_object_keys query should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 5);
    assert!(
        matches!(batch.column(0).data_type(), DataType::List(field) if field.data_type() == &DataType::Utf8)
    );
    let keys = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("json_object_keys returns an array of strings");
    let key_values = keys
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("key elements are strings");
    assert_eq!(key_values.value(0), "first");
    assert_eq!(key_values.value(1), "nested");
    assert_eq!(keys.value_length(0), 2);

    let empty = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("empty object returns an array");
    assert!(!empty.is_null(0));
    assert_eq!(empty.value_length(0), 0);
    for column in &batch.columns()[2..] {
        assert!(column.is_null(0));
    }
}

#[tokio::test]
async fn json_functions_evaluate_column_inputs_row_by_row() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                get_json_object(doc, '$.value') AS extracted, \
                json_array_length(array_json) AS array_length, \
                json_object_keys(object_json) AS object_keys \
             FROM VALUES \
                ('{\"value\":\"one\"}', '[1,2]', '{\"a\":1,\"b\":2}'), \
                ('{\"value\":\"two\"}', '[]', '{}'), \
                ('{\"value\":', '[1,2', '{\"broken\":'), \
                (CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING)) \
             AS t(doc, array_json, object_json)",
        )
        .await
        .expect("column JSON query should plan")
        .collect()
        .await
        .expect("column JSON query should execute");

    // Rows may come in several batches.
    let batch = &datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches)
        .expect("batches share a schema");
    let extracted = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("get_json_object returns STRING");
    assert_eq!(extracted.value(0), "one");
    assert_eq!(extracted.value(1), "two");
    assert!(extracted.is_null(2));
    assert!(extracted.is_null(3));

    let array_lengths = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("json_array_length returns INT");
    assert_eq!(array_lengths.value(0), 2);
    assert_eq!(array_lengths.value(1), 0);
    assert!(array_lengths.is_null(2));
    assert!(array_lengths.is_null(3));

    let object_keys = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("json_object_keys returns an array of strings");
    assert_eq!(object_keys.value_length(0), 2);
    assert_eq!(object_keys.value_length(1), 0);
    assert!(object_keys.is_null(2));
    assert!(object_keys.is_null(3));
}
