//! Spark 4.3 VARIANT functions; expected values come from Spark 4.3.0.

use datafusion::arrow::array::Array;
use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Runs `SELECT typeof(c), CAST(c AS STRING)` over each single-column query,
/// like the spark_diff harness does.
async fn typed(sql: &str) -> Vec<(String, Option<String>)> {
    let wrapped = format!("SELECT typeof(c0), CAST(c0 AS STRING) FROM ({sql}) AS t(c0)");
    let batches = NativeSession::new()
        .sql(&wrapped)
        .await
        .unwrap_or_else(|error| panic!("{sql} should plan: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql} should execute: {error}"));
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| {
                let value = batch.column(1);
                (
                    array_value_to_string(batch.column(0), row).unwrap(),
                    (!value.is_null(row)).then(|| array_value_to_string(value, row).unwrap()),
                )
            })
        })
        .collect()
}

async fn one(sql: &str) -> (String, Option<String>) {
    typed(sql).await.remove(0)
}

fn variant(text: &str) -> (String, Option<String>) {
    ("variant".into(), Some(text.into()))
}

#[tokio::test]
async fn parse_json_round_trips_and_types_as_variant() {
    assert_eq!(
        one(r#"SELECT parse_json('{"b":0.8,"a":1}')"#).await,
        variant(r#"{"a":1,"b":0.8}"#)
    );
    assert_eq!(
        one(r#"SELECT try_parse_json('{"a":1,')"#).await,
        ("variant".into(), None)
    );
    assert!(
        NativeSession::new()
            .sql(r#"SELECT parse_json('{"a":1,')"#)
            .await
            .unwrap()
            .collect()
            .await
            .is_err()
    );
    assert_eq!(
        one(r#"SELECT schema_of_variant(parse_json('[{"b":true,"a":0}]'))"#).await,
        (
            "string".into(),
            Some("ARRAY<OBJECT<a: BIGINT, b: BOOLEAN>>".into())
        )
    );
    assert_eq!(
        one(r#"SELECT schema_of_variant_agg(parse_json(j)) FROM VALUES ('{"a": 1}'), ('{"b": true}'), ('{"c": 1.23}') AS tab(j)"#).await,
        ("string".into(), Some("OBJECT<a: BIGINT, b: BOOLEAN, c: DECIMAL(3,2)>".into()))
    );
    assert_eq!(
        one(r#"SELECT is_variant_null(variant_get(parse_json('{"a":null, "b":"spark"}'), '$.a'))"#)
            .await,
        ("boolean".into(), Some("true".into()))
    );
}

#[tokio::test]
async fn variant_get_casts_and_try_variant_get_nulls_failures() {
    assert_eq!(
        one(r#"SELECT variant_get(parse_json('{"a": 1}'), '$.a', 'int')"#).await,
        ("int".into(), Some("1".into()))
    );
    assert_eq!(
        one(r#"SELECT variant_get(parse_json('[1, "hello"]'), '$[1]')"#).await,
        variant("hello")
    );
    assert_eq!(
        one(r#"SELECT try_variant_get(parse_json('[1, "hello"]'), '$[1]', 'int')"#).await,
        ("int".into(), None)
    );
}

#[tokio::test]
async fn variant_edits_follow_spark() {
    assert_eq!(
        one(r#"SELECT variant_set(parse_json('["a","b","c"]'), '$[5]', 'z')"#).await,
        variant(r#"["a","b","c",null,null,"z"]"#)
    );
    assert_eq!(
        one(r#"SELECT variant_set(parse_json('{"a": 1}'), '$.a', null)"#).await,
        ("variant".into(), None)
    );
    assert_eq!(
        one(r#"SELECT try_variant_set(parse_json('{"a": 1}'), '$.a.b', 2)"#).await,
        ("variant".into(), None)
    );
    assert_eq!(
        one(r#"SELECT variant_insert(parse_json('["a","b","c"]'), '$[1]', 'z')"#).await,
        variant(r#"["a","z","b","c"]"#)
    );
    assert_eq!(
        one(r#"SELECT variant_array_append(parse_json('{"a": [1, 2]}'), '$.a', 3)"#).await,
        variant(r#"{"a":[1,2,3]}"#)
    );
    assert_eq!(
        one(r#"SELECT variant_delete(parse_json('{"a": 1, "b": 2, "c": 3, "items": [1, 2, 3]}'), '$.items[0]', '$.items[0]')"#).await,
        variant(r#"{"a":1,"b":2,"c":3,"items":[3]}"#)
    );
    assert_eq!(
        one(r#"SELECT variant_strip_nulls(parse_json('{"a": {"b": null, "c": [1, null]}}'))"#)
            .await,
        variant(r#"{"a":{"c":[1]}}"#)
    );
    assert_eq!(
        one("SELECT to_variant_object(array(map('a', 2)))").await,
        variant(r#"[{"a":2}]"#)
    );
}

#[tokio::test]
async fn variant_explode_yields_position_key_value_rows() {
    let batches = NativeSession::new()
        .sql(r#"SELECT pos, key, CAST(value AS STRING) FROM variant_explode(input => parse_json('{"a": true, "b": 3.14}'))"#)
        .await
        .expect("variant_explode should plan")
        .collect()
        .await
        .expect("variant_explode should execute");
    let rows = (0..batches[0].num_rows())
        .map(|row| {
            (0..3)
                .map(|column| array_value_to_string(batches[0].column(column), row).unwrap())
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(rows, vec![vec!["0", "a", "true"], vec!["1", "b", "3.14"]]);
}

#[tokio::test]
async fn casts_to_and_from_variant_match_spark() {
    // Expected values from Spark 4.3.0 (spark-shell, local[1]).
    assert_eq!(
        one("SELECT CAST(array(1, 2) AS VARIANT)").await,
        variant("[1,2]")
    );
    assert_eq!(
        one("SELECT schema_of_variant(CAST(1.5 AS VARIANT))").await,
        ("string".into(), Some("DECIMAL(2,1)".into()))
    );
    assert_eq!(
        one("SELECT schema_of_variant(CAST(DATE'2020-01-02' AS VARIANT))").await,
        ("string".into(), Some("DATE".into()))
    );
    assert_eq!(
        one("SELECT CAST(CAST(5 AS VARIANT) AS INT)").await,
        ("int".into(), Some("5".into()))
    );
    assert_eq!(
        one("SELECT CAST(parse_json('[1,null]') AS ARRAY<INT>)").await,
        ("array<int>".into(), Some("[1, null]".into()))
    );
    assert_eq!(
        one(r#"SELECT try_cast(parse_json('"a"') AS INT)"#).await,
        ("int".into(), None)
    );
    let error = engine_sql::NativeSession::new()
        .sql("SELECT CAST(map('a', 1) AS VARIANT)")
        .await
        .err()
        .expect("maps cannot be cast to VARIANT");
    assert!(
        error.to_string().contains("CAST_WITHOUT_SUGGESTION"),
        "{error}"
    );
}
