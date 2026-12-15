//! Reference bytes come from protoc (`protoc --encode=demo.Person`) on
//! fixtures/protobuf/person.proto (person.desc is its descriptor set) and
//! from Spark 4.3.0 with spark-protobuf, which writes timestamps at
//! millisecond precision (`SPARK_TO_PROTOBUF`).

use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

const REFERENCE: &str = "0a03416e6e10071a036140781a0362407820012a080a046d617468100932050a0352696f3a0b08a5ebdcca06108094ef3a420b03ffffffffffffffffff014800500959000000000000e03f";

const SPARK_TO_PROTOBUF: &str = "0a03416e6e10071a036140781a0362407820012a080a046d617468100932050a0352696f3a0b08a5ebdcca0610c0a9d33a420b03ffffffffffffffffff014800500959000000000000e03f";

fn descriptor() -> String {
    format!("{}/tests/fixtures/protobuf/person.desc", env!("CARGO_MANIFEST_DIR"))
}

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
async fn to_protobuf_matches_protoc_bytes() {
    let sql = format!(
        "SELECT lower(hex(to_protobuf(named_struct(
            'name', 'Ann', 'id', 7, 'emails', array('a@x', 'b@x'), 'kind', 'ADMIN',
            'scores', map('math', CAST(9 AS BIGINT)), 'address', named_struct('city', 'Rio'),
            'created', timestamp_micros(1767323045123456), 'lucky', array(3, -1), 'age', 0,
            'delta', CAST(-5 AS BIGINT), 'ratio', 0.5D), 'Person', '{}')))",
        descriptor()
    );
    assert_eq!(first_value(&sql).await, SPARK_TO_PROTOBUF);
}

#[tokio::test]
async fn from_protobuf_reads_protoc_bytes() {
    let sql = format!(
        "SELECT concat_ws('|', p.name, p.id, array_join(p.emails, ','), p.kind, p.scores['math'],
                p.address.city, unix_micros(p.created), array_join(p.lucky, ','), p.age, p.delta, p.ratio)
         FROM (SELECT from_protobuf(X'{REFERENCE}', 'demo.Person', '{}') AS p)",
        descriptor()
    );
    assert_eq!(first_value(&sql).await, "Ann|7|a@x,b@x|ADMIN|9|Rio|1767323045123456|3,-1|0|-5|0.5");
}

#[tokio::test]
async fn unset_fields_are_null_unless_defaults_are_emitted() {
    let path = descriptor();
    // Spark 4.3.0: {"id":7,"emails":[],"scores":{},"lucky":[]} and, with
    // defaults, {"name":"","id":7,"emails":[],"kind":"UNKNOWN","scores":{},"lucky":[],"delta":0,"ratio":0.0}
    assert_eq!(
        first_value(&format!("SELECT to_json(from_protobuf(X'1007', 'Person', '{path}'))")).await,
        r#"{"id":7,"emails":[],"scores":{},"lucky":[]}"#
    );
    assert_eq!(
        first_value(&format!(
            "SELECT to_json(from_protobuf(X'1007', 'Person', '{path}', map('emit.default.values', 'true')))"
        ))
        .await,
        r#"{"name":"","id":7,"emails":[],"kind":"UNKNOWN","scores":{},"lucky":[],"delta":0,"ratio":0.0}"#
    );
    assert_eq!(
        first_value(&format!(
            "SELECT hex(to_protobuf(named_struct('name', '', 'id', 0, 'emails', array(), 'kind', 'UNKNOWN', 'age', 0), 'Person', '{path}'))"
        ))
        .await,
        "4800"
    );
    assert_eq!(
        first_value(&format!("SELECT from_protobuf(X'1007', 'Person', '{path}').name IS NULL")).await,
        "true"
    );
    assert_eq!(
        first_value(&format!(
            "SELECT from_protobuf(X'1007', 'Person', '{path}', map('emit.default.values', 'true')).kind"
        ))
        .await,
        "UNKNOWN"
    );
}

#[tokio::test]
async fn malformed_messages_fail_fast_or_become_null() {
    let path = descriptor();
    let error = NativeSession::new()
        .sql(&format!("SELECT from_protobuf(X'0a05', 'Person', '{path}')"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("MALFORMED_PROTOBUF_MESSAGE"), "{error}");
    assert_eq!(
        first_value(&format!(
            "SELECT from_protobuf(X'0a05', 'Person', '{path}', map('mode', 'PERMISSIVE')) IS NULL"
        ))
        .await,
        "true"
    );
}

/// Descriptor set with one message `demo.M` whose field `f` points at `target`.
fn descriptor_hex(target: &str) -> String {
    use prost::Message;
    use prost_types::field_descriptor_proto::{Label, Type};
    use prost_types::{DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet};
    let field = FieldDescriptorProto {
        name: Some("f".into()),
        number: Some(1),
        label: Some(Label::Optional as i32),
        r#type: Some(Type::Message as i32),
        type_name: Some(target.into()),
        ..Default::default()
    };
    let set = FileDescriptorSet {
        file: vec![FileDescriptorProto {
            name: Some("m.proto".into()),
            package: Some("demo".into()),
            syntax: Some("proto3".into()),
            message_type: vec![DescriptorProto { name: Some("M".into()), field: vec![field], ..Default::default() }],
            ..Default::default()
        }],
    };
    set.encode_to_vec().iter().map(|b| format!("{b:02x}")).collect()
}

async fn plan_error(sql: &str) -> String {
    match NativeSession::new().sql(sql).await {
        Err(error) => error.to_string(),
        Ok(frame) => frame.collect().await.expect_err("query should fail").to_string(),
    }
}

#[tokio::test]
async fn malformed_and_recursive_descriptors_fail_cleanly() {
    let dangling = descriptor_hex(".demo.Missing");
    let error = plan_error(&format!("SELECT from_protobuf(X'', 'demo.M', X'{dangling}')")).await;
    assert!(error.contains("PROTOBUF_DEPENDENCY_NOT_FOUND"), "{error}");
    let recursive = descriptor_hex(".demo.M");
    let error = plan_error(&format!("SELECT from_protobuf(X'', 'demo.M', X'{recursive}')")).await;
    assert!(error.contains("RECURSIVE_PROTOBUF_SCHEMA"), "{error}");
}
