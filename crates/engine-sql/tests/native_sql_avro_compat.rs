use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

async fn first_value(sql: &str) -> String {
    let batches = NativeSession::new()
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    array_value_to_string(batches[0].column(0), 0).unwrap()
}

#[tokio::test]
async fn schema_of_avro_prints_spark_sql_types() {
    // Reference output from Spark 4.3.0 with spark-avro.
    assert_eq!(
        first_value(r#"SELECT schema_of_avro('{"type":"record","name":"r","fields":[{"name":"e","type":{"type":"enum","name":"E","symbols":["A","B"]}},{"name":"f","type":{"type":"fixed","name":"F","size":2}},{"name":"t","type":{"type":"long","logicalType":"timestamp-millis"}},{"name":"n","type":["null","long"]},{"name":"a","type":{"type":"array","items":"string"}},{"name":"m","type":{"type":"map","values":["null","int"]}}]}', map())"#).await,
        "STRUCT<e: STRING NOT NULL, f: BINARY NOT NULL, t: TIMESTAMP NOT NULL, n: BIGINT, a: ARRAY<STRING> NOT NULL, m: MAP<STRING, INT> NOT NULL>"
    );
    assert_eq!(
        first_value(r#"SELECT schema_of_avro('{"type": "record", "name": "struct", "fields": [{"name": "u", "type": ["int", "string"]}]}', map())"#).await,
        "STRUCT<u: STRUCT<member0: INT, member1: STRING> NOT NULL>"
    );
}

#[tokio::test]
async fn to_avro_uses_spark_default_schema() {
    // Spark 4.3.0 gives 020278 (non-null INT and STRING); literal fields are
    // nullable here, so each value carries the ["T","null"] branch index 0.
    // Nullable columns, the usual case, encode as in Spark.
    assert_eq!(first_value("SELECT hex(to_avro(named_struct('a', 1, 'b', 'x')))").await, "0002000278");
    assert_eq!(first_value("SELECT hex(to_avro(a)) FROM VALUES (1), (NULL) t(a)").await, "0002");
    assert_eq!(first_value("SELECT to_avro(s) IS NULL FROM (SELECT NULL AS s)").await, "true");
    // Spark 4.3.0 bytes with an explicit schema (no nullability involved):
    // timestamp-micros, fixed decimal, int array and int map.
    let schema = r#"{"type":"record","name":"r","fields":[{"name":"t","type":{"type":"long","logicalType":"timestamp-micros"}},{"name":"d","type":{"type":"fixed","name":"f","size":3,"logicalType":"decimal","precision":5,"scale":2}},{"name":"arr","type":{"type":"array","items":"int"}},{"name":"m","type":{"type":"map","values":"int"}}]}"#;
    assert_eq!(
        first_value(&format!("SELECT hex(to_avro(named_struct('t', timestamp_micros(1767323045123456), 'd', CAST(1.25 AS DECIMAL(5,2)), 'arr', array(1, 2), 'm', map('k', 1)), '{schema}'))")).await,
        "80D6F6E4DED7A30600007D0402040002026B0200"
    );
}

#[tokio::test]
async fn from_avro_round_trips_spark_types() {
    let schema = r#"{"type":"record","name":"r","fields":[
        {"name":"t","type":{"type":"long","logicalType":"timestamp-micros"}},
        {"name":"d","type":{"type":"fixed","name":"f","size":3,"logicalType":"decimal","precision":5,"scale":2}},
        {"name":"arr","type":{"type":"array","items":"int"}},
        {"name":"m","type":{"type":"map","values":"int"}},
        {"name":"e","type":{"type":"enum","name":"E","symbols":["A","B"]}}]}"#
        .replace('\n', "");
    let sql = format!(
        "SELECT r.t = s.t AND r.d = s.d AND r.arr = s.arr AND r.m['k'] = 1 AND r.e = 'B' FROM (
           SELECT s, from_avro(to_avro(s, '{schema}'), '{schema}') AS r FROM (
             SELECT named_struct('t', TIMESTAMP'2026-01-02 03:04:05.123456', 'd', CAST(1.25 AS DECIMAL(5,2)),
                                 'arr', array(1, 2), 'm', map('k', 1), 'e', 'B') AS s))"
    );
    assert_eq!(first_value(&sql).await, "true");
}

#[tokio::test]
async fn from_avro_modes() {
    let error = NativeSession::new()
        .sql(r#"SELECT from_avro(X'02', '"string"')"#)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("Malformed records are detected in record parsing"), "{error}");
    assert_eq!(
        first_value(r#"SELECT from_avro(X'02', '"string"', map('mode', 'PERMISSIVE')) IS NULL"#).await,
        "true"
    );
}
