use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::{NativeSession, SparkSessionOptions};

async fn first_value(sql: &str) -> String {
    first_value_on(&NativeSession::new(), sql).await
}

async fn first_value_on(session: &NativeSession, sql: &str) -> String {
    let batches = session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    array_value_to_string(batches[0].column(0), 0).unwrap()
}

async fn first_value_in_timezone(sql: &str, timezone: &str) -> String {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some(timezone.to_owned()),
        ..SparkSessionOptions::default()
    });
    first_value_on(&session, sql).await
}

fn avro_long(value: i64) -> Vec<u8> {
    let mut encoded = ((value as u64) << 1) ^ ((value >> 63) as u64);
    let mut bytes = Vec::new();
    loop {
        if encoded & !0x7f == 0 {
            bytes.push(encoded as u8);
            return bytes;
        }
        bytes.push(((encoded as u8) & 0x7f) | 0x80);
        encoded >>= 7;
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02X}")).collect()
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
    assert_eq!(
        first_value("SELECT hex(to_avro(named_struct('a', 1, 'b', 'x')))").await,
        "0002000278"
    );
    assert_eq!(
        first_value("SELECT hex(to_avro(a)) FROM VALUES (1), (NULL) t(a)").await,
        "0002"
    );
    assert_eq!(
        first_value("SELECT to_avro(s) IS NULL FROM (SELECT NULL AS s)").await,
        "true"
    );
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
    assert!(
        error
            .to_string()
            .contains("Malformed records are detected in record parsing"),
        "{error}"
    );
    assert_eq!(
        first_value(r#"SELECT from_avro(X'02', '"string"', map('mode', 'PERMISSIVE')) IS NULL"#)
            .await,
        "true"
    );
}

#[tokio::test]
async fn from_avro_reader_schema_evolves_types_and_applies_defaults() {
    let writer = r#"{"type":"record","name":"r","fields":[{"name":"id","type":"int"}]}"#;
    let reader = r#"{"type":"record","name":"r","fields":[{"name":"id","type":"long"},{"name":"city","type":"string","default":"unknown"}]}"#;
    let query = format!(
        "SELECT concat_ws('|', p.id, p.city, typeof(p.id)) FROM (SELECT from_avro(X'0e', '{writer}', map('avroSchema', '{reader}') ) AS p)"
    );
    assert_eq!(first_value(&query).await, "7|unknown|bigint");

    let invalid =
        r#"{"type":"record","name":"different","fields":[{"name":"id","type":"string"}]}"#;
    let error = match NativeSession::new()
        .sql(&format!(
            "SELECT from_avro(X'0e', '{writer}', map('avroSchema', '{invalid}'))"
        ))
        .await
    {
        Err(error) => error,
        Ok(_) => panic!("incompatible Avro reader schema should be rejected"),
    };
    assert!(error.to_string().contains("INVALID_AVRO_SCHEMA"), "{error}");
}

#[tokio::test]
async fn from_avro_datetime_rebase_modes_match_spark() {
    // The raw values represent 1582-01-01 in the legacy Julian calendar.
    // Spark 4.3.0 maps that day to 1582-01-01 in the proleptic Gregorian calendar.
    let day = -141_704_i64;
    let timestamp_micros = day * 86_400_000_000 + 123_456;
    let timestamp_millis = day * 86_400_000 + 123;
    let mut datum = avro_long(day);
    datum.extend(avro_long(timestamp_micros));
    datum.extend(avro_long(timestamp_millis));
    // Nested record plus a one-element Avro array exercises recursive rebasing.
    datum.extend(avro_long(day));
    datum.extend(avro_long(1));
    datum.extend(avro_long(day));
    datum.extend(avro_long(0));

    let schema = r#"{"type":"record","name":"r","fields":[
        {"name":"d","type":{"type":"int","logicalType":"date"}},
        {"name":"tm","type":{"type":"long","logicalType":"timestamp-micros"}},
        {"name":"tms","type":{"type":"long","logicalType":"timestamp-millis"}},
        {"name":"nested","type":{"type":"record","name":"nested","fields":[
            {"name":"d","type":{"type":"int","logicalType":"date"}},
            {"name":"arr","type":{"type":"array","items":{"type":"int","logicalType":"date"}}}]}}]}"#
        .replace('\n', "");
    let query = |mode: &str| {
        format!(
            // Spark's bracket access is zero-based; array[1] is out of bounds
            // for the single-element Avro array assembled above.
            "SELECT concat_ws('|', CAST(p.d AS STRING), CAST(unix_micros(p.tm) AS STRING), CAST(unix_micros(p.tms) AS STRING), CAST(p.nested.d AS STRING), CAST(p.nested.arr[0] AS STRING)) FROM (SELECT from_avro(X'{}', '{schema}', map('datetimeRebaseMode', '{mode}')) AS p)",
            hex(&datum)
        )
    };

    assert_eq!(
        first_value_in_timezone(&query("LEGACY"), "UTC").await,
        "1582-01-01|-12244089599876544|-12244089599877000|1582-01-01|1582-01-01"
    );
    assert_eq!(
        first_value_in_timezone(&query("CORRECTED"), "UTC").await,
        "1582-01-11|-12243225599876544|-12243225599877000|1582-01-11|1582-01-11"
    );

    let exception = NativeSession::new()
        .sql(&query("EXCEPTION"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err();
    assert!(
        exception.to_string().contains("READ_ANCIENT_DATETIME"),
        "{exception}"
    );

    let timestamp_schema = r#"{"type":"record","name":"ts","fields":[
        {"name":"t","type":{"type":"long","logicalType":"timestamp-micros"}}]}"#;
    let timestamp_error_query = format!(
        "SELECT from_avro(X'{:}', '{timestamp_schema}')",
        hex(&avro_long(timestamp_micros))
    );
    let timestamp_exception = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("UTC".to_owned()),
        ..SparkSessionOptions::default()
    })
    .sql(&timestamp_error_query)
    .await
    .unwrap()
    .collect()
    .await
    .unwrap_err();
    assert!(
        timestamp_exception
            .to_string()
            .contains("READ_ANCIENT_DATETIME"),
        "{timestamp_exception}"
    );
    let timestamp_cutoff = -2_208_988_800_000_000_i64;
    let cutoff_query = format!(
        "SELECT unix_micros(from_avro(X'{:}', '{timestamp_schema}').t)",
        hex(&avro_long(timestamp_cutoff))
    );
    assert_eq!(
        first_value_in_timezone(&cutoff_query, "UTC").await,
        timestamp_cutoff.to_string()
    );

    let invalid = NativeSession::new()
        .sql(&query("NOT_A_MODE"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err();
    assert!(
        invalid.to_string().contains("INVALID_DATETIME_REBASE_MODE"),
        "{invalid}"
    );
}

#[tokio::test]
async fn from_avro_uses_session_rebase_default_and_explicit_option_precedence() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("UTC".to_owned()),
        avro_datetime_rebase_mode_in_read: engine_sql::AvroDatetimeRebaseMode::Legacy,
        ..SparkSessionOptions::default()
    });
    let config_key = "spark.sql.avro.datetimeRebaseModeInRead";
    assert_eq!(
        session.get_spark_config(config_key).as_deref(),
        Some("LEGACY")
    );

    let schema = r#"{"type":"record","name":"r","fields":[
        {"name":"d","type":{"type":"int","logicalType":"date"}}]}"#;
    let day = -141_704_i64;
    let legacy_query = format!(
        "SELECT CAST(p.d AS STRING) FROM (SELECT from_avro(X'{:}', '{schema}') AS p)",
        hex(&avro_long(day))
    );
    assert_eq!(first_value_on(&session, &legacy_query).await, "1582-01-01");

    session
        .set_spark_config(config_key, "CORRECTED")
        .expect("valid Avro read mode should update the session");
    assert_eq!(
        session.get_spark_config(config_key).as_deref(),
        Some("CORRECTED")
    );
    assert_eq!(first_value_on(&session, &legacy_query).await, "1582-01-11");

    let explicit_legacy = format!(
        "SELECT CAST(p.d AS STRING) FROM (SELECT from_avro(X'{:}', '{schema}', map('datetimeRebaseMode', 'LEGACY')) AS p)",
        hex(&avro_long(day))
    );
    assert_eq!(
        first_value_on(&session, &explicit_legacy).await,
        "1582-01-01"
    );

    assert!(session.set_spark_config(config_key, "INVALID").is_err());
    assert_eq!(
        session.get_spark_config(config_key).as_deref(),
        Some("CORRECTED")
    );
}
