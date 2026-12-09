use datafusion::arrow::array::{Array, MapArray, StringArray, StringViewArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;
use std::collections::HashMap;

fn string_at(array: &dyn Array, index: usize) -> Option<String> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        return (!values.is_null(index)).then(|| values.value(index).to_owned());
    }
    let values = array
        .as_any()
        .downcast_ref::<StringViewArray>()
        .expect("str_to_map values should be STRING");
    (!values.is_null(index)).then(|| values.value(index).to_owned())
}

fn map_row(array: &MapArray, row: usize) -> Option<HashMap<String, Option<String>>> {
    if array.is_null(row) {
        return None;
    }
    let start = array.value_offsets()[row] as usize;
    let end = array.value_offsets()[row + 1] as usize;
    let keys = array.keys();
    let values = array.values();
    Some(
        (start..end)
            .map(|index| {
                (
                    string_at(keys.as_ref(), index).expect("map keys should be non-NULL"),
                    string_at(values.as_ref(), index),
                )
            })
            .collect(),
    )
}

#[tokio::test]
async fn str_to_map_matches_spark_delimiters_components_and_null_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                str_to_map('a:1,b:2,c') AS defaults, \
                str_to_map('a=1;b=2', '[;]', '[=]') AS regex_delimiters, \
                str_to_map('a=1,b=two=three,c=', ',', '=') AS first_key_value_split, \
                str_to_map('a') AS missing_value, \
                str_to_map('') AS empty_input, \
                str_to_map('a:1,') AS trailing_empty_pair, \
                str_to_map(CAST(NULL AS STRING)) AS null_text, \
                str_to_map('a:1', CAST(NULL AS STRING)) AS null_pair_delimiter, \
                str_to_map('a:1', ',', CAST(NULL AS STRING)) AS null_key_value_delimiter",
        )
        .await
        .expect("str_to_map should plan with default and regex delimiters")
        .collect()
        .await
        .expect("str_to_map should execute its common string/null cases");

    let batch = &batches[0];
    for column in batch.columns() {
        let DataType::Map(entries, ordered) = column.data_type() else {
            panic!("str_to_map should return MAP, got {}", column.data_type());
        };
        assert!(!ordered);
        let DataType::Struct(fields) = entries.data_type() else {
            panic!("MAP entries should be STRUCT, got {}", entries.data_type());
        };
        assert_eq!(fields.len(), 2);
        assert_eq!(fields[0].name(), "key");
        assert_eq!(fields[0].data_type(), &DataType::Utf8);
        assert!(!fields[0].is_nullable());
        assert_eq!(fields[1].name(), "value");
        assert_eq!(fields[1].data_type(), &DataType::Utf8);
        assert!(fields[1].is_nullable());
    }

    let maps = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<MapArray>()
                .expect("str_to_map should return an Arrow MapArray")
        })
        .collect::<Vec<_>>();
    assert_eq!(
        map_row(maps[0], 0),
        Some(HashMap::from([
            ("a".into(), Some("1".into())),
            ("b".into(), Some("2".into())),
            ("c".into(), None),
        ]))
    );
    assert_eq!(
        map_row(maps[1], 0),
        Some(HashMap::from([
            ("a".into(), Some("1".into())),
            ("b".into(), Some("2".into())),
        ]))
    );
    assert_eq!(
        map_row(maps[2], 0),
        Some(HashMap::from([
            ("a".into(), Some("1".into())),
            ("b".into(), Some("two=three".into())),
            ("c".into(), Some("".into())),
        ]))
    );
    assert_eq!(
        map_row(maps[3], 0),
        Some(HashMap::from([("a".into(), None)]))
    );
    assert_eq!(
        map_row(maps[4], 0),
        Some(HashMap::from([(String::new(), None)]))
    );
    assert_eq!(
        map_row(maps[5], 0),
        Some(HashMap::from([
            ("a".into(), Some("1".into())),
            (String::new(), None),
        ]))
    );
    for map in &maps[6..] {
        assert!(
            map.is_null(0),
            "NULL text or delimiter should produce NULL map"
        );
    }
}

#[tokio::test]
async fn str_to_map_duplicate_policy_is_separate_from_ansi_mode() {
    for ansi in ["false", "true"] {
        let session = NativeSession::new();
        session
            .set_spark_config("spark.sql.ansi.enabled", ansi)
            .expect("ANSI config should be accepted");
        let error = session
            .sql("SELECT str_to_map('a:1,b:2,a:3')")
            .await
            .expect("duplicate key query should parse")
            .collect()
            .await
            .expect_err("EXCEPTION duplicate-key policy should reject duplicate keys");
        assert!(
            error.to_string().contains("DUPLICATED_MAP_KEY"),
            "duplicate-key error should be stable with ANSI={ansi}: {error}"
        );

        let last_win = NativeSession::new();
        last_win
            .set_spark_config("spark.sql.ansi.enabled", ansi)
            .expect("ANSI config should be accepted");
        last_win
            .set_spark_config("spark.sql.mapKeyDedupPolicy", "LAST_WIN")
            .expect("LAST_WIN map-key policy should be accepted");
        let batches = last_win
            .sql("SELECT str_to_map('a:1,b:2,a:3')")
            .await
            .expect("LAST_WIN duplicate-key query should plan")
            .collect()
            .await
            .expect("LAST_WIN should retain the last value for each key");
        let map = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<MapArray>()
            .expect("str_to_map should return a MAP");
        assert_eq!(
            map_row(map, 0),
            Some(HashMap::from([
                ("a".into(), Some("3".into())),
                ("b".into(), Some("2".into())),
            ])),
            "LAST_WIN should work with ANSI={ansi}"
        );
    }
}
