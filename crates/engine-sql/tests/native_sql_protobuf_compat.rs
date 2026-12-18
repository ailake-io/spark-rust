//! Reference bytes come from protoc (`protoc --encode=demo.Person`) on
//! fixtures/protobuf/person.proto (person.desc is its descriptor set) and
//! from Spark 4.3.0 with spark-protobuf, which writes timestamps at
//! millisecond precision (`SPARK_TO_PROTOBUF`).

use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

const REFERENCE: &str = "0a03416e6e10071a036140781a0362407820012a080a046d617468100932050a0352696f3a0b08a5ebdcca06108094ef3a420b03ffffffffffffffffff014800500959000000000000e03f";

const SPARK_TO_PROTOBUF: &str = "0a03416e6e10071a036140781a0362407820012a080a046d617468100932050a0352696f3a0b08a5ebdcca0610c0a9d33a420b03ffffffffffffffffff014800500959000000000000e03f";

fn descriptor() -> String {
    format!(
        "{}/tests/fixtures/protobuf/person.desc",
        env!("CARGO_MANIFEST_DIR")
    )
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
    assert_eq!(
        first_value(&sql).await,
        "Ann|7|a@x,b@x|ADMIN|9|Rio|1767323045123456|3,-1|0|-5|0.5"
    );
}

#[tokio::test]
async fn unset_fields_are_null_unless_defaults_are_emitted() {
    let path = descriptor();
    // Spark 4.3.0: {"id":7,"emails":[],"scores":{},"lucky":[]} and, with
    // defaults, {"name":"","id":7,"emails":[],"kind":"UNKNOWN","scores":{},"lucky":[],"delta":0,"ratio":0.0}
    assert_eq!(
        first_value(&format!(
            "SELECT to_json(from_protobuf(X'1007', 'Person', '{path}'))"
        ))
        .await,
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
        first_value(&format!(
            "SELECT from_protobuf(X'1007', 'Person', '{path}').name IS NULL"
        ))
        .await,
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
        .sql(&format!(
            "SELECT from_protobuf(X'0a05', 'Person', '{path}')"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("MALFORMED_PROTOBUF_MESSAGE"),
        "{error}"
    );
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
    use prost_types::{
        DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    };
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
            message_type: vec![DescriptorProto {
                name: Some("M".into()),
                field: vec![field],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    set.encode_to_vec()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

async fn plan_error(sql: &str) -> String {
    match NativeSession::new().sql(sql).await {
        Err(error) => error.to_string(),
        Ok(frame) => frame
            .collect()
            .await
            .expect_err("query should fail")
            .to_string(),
    }
}

#[tokio::test]
async fn malformed_and_recursive_descriptors_fail_cleanly() {
    let dangling = descriptor_hex(".demo.Missing");
    let error = plan_error(&format!(
        "SELECT from_protobuf(X'', 'demo.M', X'{dangling}')"
    ))
    .await;
    assert!(error.contains("PROTOBUF_DEPENDENCY_NOT_FOUND"), "{error}");
    let recursive = descriptor_hex(".demo.M");
    let error = plan_error(&format!(
        "SELECT from_protobuf(X'', 'demo.M', X'{recursive}')"
    ))
    .await;
    assert!(error.contains("RECURSIVE_PROTOBUF_SCHEMA"), "{error}");
}

#[tokio::test]
async fn recursive_depth_prunes_schema_without_shifting_following_values() {
    use prost::Message;
    use prost_types::field_descriptor_proto::{Label, Type};
    use prost_types::{
        DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    };
    let fields = [
        ("name", 1, Type::String),
        ("child", 2, Type::Message),
        ("tail", 3, Type::String),
    ]
    .into_iter()
    .map(|(name, number, ty)| FieldDescriptorProto {
        name: Some(name.into()),
        number: Some(number),
        label: Some(Label::Optional as i32),
        r#type: Some(ty as i32),
        type_name: (ty == Type::Message).then(|| ".demo.Node".into()),
        ..Default::default()
    })
    .collect();
    let descriptor = FileDescriptorSet {
        file: vec![FileDescriptorProto {
            name: Some("node.proto".into()),
            package: Some("demo".into()),
            syntax: Some("proto3".into()),
            message_type: vec![DescriptorProto {
                name: Some("Node".into()),
                field: fields,
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
    .iter()
    .map(|b| format!("{b:02x}"))
    .collect::<String>();
    let query = |depth: &str| {
        format!(
            "SELECT to_json(from_protobuf(X'0a017212060a01731a01751a0174', 'demo.Node', X'{descriptor}', map('recursive.fields.max.depth', '{depth}')))"
        )
    };
    assert_eq!(first_value(&query("1")).await, r#"{"name":"r","tail":"t"}"#);
    assert_eq!(
        first_value(&query("2")).await,
        r#"{"name":"r","child":{"name":"s","tail":"u"},"tail":"t"}"#
    );
    // Native API is also the path used by Connect expressions.
    let session = NativeSession::new();
    let descriptor_bytes = descriptor
        .as_bytes()
        .chunks_exact(2)
        .map(|hex| u8::from_str_radix(std::str::from_utf8(hex).unwrap(), 16).unwrap())
        .collect::<Vec<_>>();
    let message = vec![
        0x0a, 1, b'r', 0x12, 6, 0x0a, 1, b's', 0x1a, 1, b'u', 0x1a, 1, b't',
    ];
    let decoded = session
        .call_native_function(
            "from_protobuf",
            vec![
                engine_sql::lit(datafusion::common::ScalarValue::Binary(Some(message))),
                engine_sql::lit("demo.Node"),
                engine_sql::lit(datafusion::common::ScalarValue::Binary(Some(
                    descriptor_bytes,
                ))),
                engine_sql::spark_map(vec![
                    engine_sql::lit("recursive.fields.max.depth"),
                    engine_sql::lit("2"),
                ]),
            ],
        )
        .unwrap();
    let json = session
        .call_native_function("to_json", vec![decoded])
        .unwrap();
    let batches = session
        .sql("SELECT 1")
        .await
        .unwrap()
        .select([json])
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        array_value_to_string(batches[0].column(0), 0).unwrap(),
        r#"{"name":"r","child":{"name":"s","tail":"u"},"tail":"t"}"#
    );
    for invalid in ["0", "11", "oops"] {
        let error = plan_error(&query(invalid)).await;
        assert!(error.contains("recursive.fields.max.depth"), "{error}");
    }
}

#[tokio::test]
async fn enum_integer_option_preserves_known_unknown_and_default_numbers() {
    let path = descriptor();
    for (bytes, expected) in [
        ("2001", "1"),
        ("2063", "99"),
        ("20ffffffffffffffffff01", "-1"),
    ] {
        let sql = format!(
            "SELECT from_protobuf(X'{bytes}', 'Person', '{path}', map('enums.as.ints', 'true')).kind"
        );
        assert_eq!(first_value(&sql).await, expected);
    }
    assert_eq!(first_value(&format!("SELECT typeof(from_protobuf(X'2001', 'Person', '{path}', map('enums.as.ints', 'true')).kind)")).await, "int");
    assert_eq!(first_value(&format!("SELECT from_protobuf(X'', 'Person', '{path}', map('enums.as.ints', 'true', 'emit.default.values', 'true')).kind")).await, "0");
    assert_eq!(
        first_value(&format!(
            "SELECT from_protobuf(X'2001', 'Person', '{path}', map('enums.as.ints', 'false')).kind"
        ))
        .await,
        "ADMIN"
    );
}

#[tokio::test]
async fn unsigned_upcast_preserves_full_width_values() {
    use prost::Message;
    use prost_types::field_descriptor_proto::{Label, Type};
    use prost_types::{
        DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    };
    let fields = [
        ("a", 1, Type::Uint32),
        ("b", 2, Type::Uint64),
        ("c", 3, Type::Fixed32),
        ("d", 4, Type::Fixed64),
    ]
    .into_iter()
    .map(|(name, number, ty)| FieldDescriptorProto {
        name: Some(name.into()),
        number: Some(number),
        label: Some(Label::Optional as i32),
        r#type: Some(ty as i32),
        ..Default::default()
    })
    .collect();
    let descriptor = FileDescriptorSet {
        file: vec![FileDescriptorProto {
            name: Some("unsigned.proto".into()),
            package: Some("demo".into()),
            syntax: Some("proto3".into()),
            message_type: vec![DescriptorProto {
                name: Some("U".into()),
                field: fields,
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
    .iter()
    .map(|b| format!("{b:02x}"))
    .collect::<String>();
    let message = "08ffffffff0f10ffffffffffffffffff011dffffffff21ffffffffffffffff";
    let source = |flag: &str| {
        format!(
            "from_protobuf(X'{message}', 'demo.U', X'{descriptor}', map('upcast.unsigned.ints', '{flag}'))"
        )
    };
    assert_eq!(
        first_value(&format!(
            "SELECT concat_ws('|', p.a, p.b, p.c, p.d) FROM (SELECT {} AS p)",
            source("true")
        ))
        .await,
        "4294967295|18446744073709551615|4294967295|18446744073709551615"
    );
    assert_eq!(
        first_value(&format!(
            "SELECT concat_ws('|', typeof(p.a), typeof(p.b)) FROM (SELECT {} AS p)",
            source("true")
        ))
        .await,
        "bigint|decimal(20,0)"
    );
    assert_eq!(
        first_value(&format!(
            "SELECT concat_ws('|', p.a, p.b, p.c, p.d) FROM (SELECT {} AS p)",
            source("false")
        ))
        .await,
        "-1|-1|-1|-1"
    );
    let bytes = descriptor
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect::<Vec<_>>();
    let mut set = FileDescriptorSet::decode(bytes.as_slice()).unwrap();
    let entry = DescriptorProto {
        name: Some("Entry".into()),
        field: [("key", 1, Type::Uint32), ("value", 2, Type::Uint64)]
            .into_iter()
            .map(|(name, number, ty)| FieldDescriptorProto {
                name: Some(name.into()),
                number: Some(number),
                r#type: Some(ty as i32),
                label: Some(Label::Optional as i32),
                ..Default::default()
            })
            .collect(),
        options: Some(prost_types::MessageOptions {
            map_entry: Some(true),
            ..Default::default()
        }),
        ..Default::default()
    };
    set.file[0].message_type[0].nested_type.push(entry);
    set.file[0].message_type[0]
        .field
        .push(FieldDescriptorProto {
            name: Some("m".into()),
            number: Some(5),
            r#type: Some(Type::Message as i32),
            label: Some(Label::Repeated as i32),
            type_name: Some(".demo.U.Entry".into()),
            ..Default::default()
        });
    let descriptor = set
        .encode_to_vec()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    assert_eq!(first_value(&format!("SELECT CAST(p.m[4294967295L] AS STRING) FROM (SELECT from_protobuf(X'2a1108ffffffff0f10ffffffffffffffffff01', 'demo.U', X'{descriptor}', map('upcast.unsigned.ints', 'true')) AS p)")).await, "18446744073709551615");
}

#[tokio::test]
async fn proto2_groups_round_trip_and_unknown_groups_are_skipped() {
    use prost::Message;
    use prost_types::field_descriptor_proto::{Label, Type};
    use prost_types::{
        DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    };

    let group = DescriptorProto {
        name: Some("Details".into()),
        field: vec![FieldDescriptorProto {
            name: Some("value".into()),
            number: Some(2),
            label: Some(Label::Optional as i32),
            r#type: Some(Type::Int32 as i32),
            ..Default::default()
        }],
        ..Default::default()
    };
    let message = DescriptorProto {
        name: Some("M".into()),
        field: vec![FieldDescriptorProto {
            name: Some("details".into()),
            number: Some(1),
            label: Some(Label::Optional as i32),
            r#type: Some(Type::Group as i32),
            type_name: Some(".demo.M.Details".into()),
            ..Default::default()
        }],
        nested_type: vec![group],
        ..Default::default()
    };
    let descriptor = FileDescriptorSet {
        file: vec![FileDescriptorProto {
            name: Some("group.proto".into()),
            package: Some("demo".into()),
            syntax: Some("proto2".into()),
            message_type: vec![message],
            ..Default::default()
        }],
    }
    .encode_to_vec()
    .iter()
    .map(|byte| format!("{byte:02x}"))
    .collect::<String>();

    assert_eq!(
        first_value(&format!(
            "SELECT lower(hex(to_protobuf(named_struct('details', named_struct('value', 7)), 'demo.M', X'{descriptor}')))"
        ))
        .await,
        "0b10070c"
    );
    assert_eq!(
        first_value(&format!(
            "SELECT from_protobuf(X'4b10074c0b10070c', 'demo.M', X'{descriptor}').details.value"
        ))
        .await,
        "7"
    );
}

#[tokio::test]
async fn empty_protobuf_messages_follow_retain_option() {
    use prost::Message;
    use prost_types::field_descriptor_proto::{Label, Type};
    use prost_types::{
        DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    };

    let message = DescriptorProto {
        name: Some("M".into()),
        field: vec![
            FieldDescriptorProto {
                name: Some("empty".into()),
                number: Some(1),
                label: Some(Label::Optional as i32),
                r#type: Some(Type::Message as i32),
                type_name: Some(".demo.M.Empty".into()),
                ..Default::default()
            },
            FieldDescriptorProto {
                name: Some("tail".into()),
                number: Some(2),
                label: Some(Label::Optional as i32),
                r#type: Some(Type::Int32 as i32),
                ..Default::default()
            },
        ],
        nested_type: vec![DescriptorProto {
            name: Some("Empty".into()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let descriptor = FileDescriptorSet {
        file: vec![FileDescriptorProto {
            name: Some("empty.proto".into()),
            package: Some("demo".into()),
            syntax: Some("proto3".into()),
            message_type: vec![message],
            ..Default::default()
        }],
    }
    .encode_to_vec()
    .iter()
    .map(|byte| format!("{byte:02x}"))
    .collect::<String>();

    assert_eq!(
        first_value(&format!(
            "SELECT to_json(from_protobuf(X'1007', 'demo.M', X'{descriptor}'))"
        ))
        .await,
        r#"{"tail":7}"#
    );
    assert_eq!(
        first_value(&format!(
            "SELECT p.empty.__dummy_field_in_empty_struct IS NULL FROM (SELECT from_protobuf(X'0a001007', 'demo.M', X'{descriptor}', map('retain.empty.message.types', 'true')) AS p)"
        ))
        .await,
        "true"
    );
    for invalid in ["yes", "1"] {
        let error = plan_error(&format!(
            "SELECT from_protobuf(X'', 'demo.M', X'{descriptor}', map('retain.empty.message.types', '{invalid}'))"
        ))
        .await;
        assert!(error.contains("retain.empty.message.types"), "{error}");
    }
}

#[tokio::test]
async fn primitive_protobuf_wrappers_unwrap_only_when_requested() {
    use prost::Message;
    use prost_types::field_descriptor_proto::{Label, Type};
    use prost_types::{
        DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    };

    let wrapper = DescriptorProto {
        name: Some("Int32Value".into()),
        field: vec![FieldDescriptorProto {
            name: Some("value".into()),
            number: Some(1),
            label: Some(Label::Optional as i32),
            r#type: Some(Type::Int32 as i32),
            ..Default::default()
        }],
        ..Default::default()
    };
    let root = DescriptorProto {
        name: Some("M".into()),
        field: vec![FieldDescriptorProto {
            name: Some("count".into()),
            number: Some(1),
            label: Some(Label::Optional as i32),
            r#type: Some(Type::Message as i32),
            type_name: Some(".google.protobuf.Int32Value".into()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let descriptor = FileDescriptorSet {
        file: vec![
            FileDescriptorProto {
                name: Some("wrappers.proto".into()),
                package: Some("google.protobuf".into()),
                syntax: Some("proto3".into()),
                message_type: vec![wrapper],
                ..Default::default()
            },
            FileDescriptorProto {
                name: Some("root.proto".into()),
                package: Some("demo".into()),
                syntax: Some("proto3".into()),
                message_type: vec![root],
                ..Default::default()
            },
        ],
    }
    .encode_to_vec()
    .iter()
    .map(|byte| format!("{byte:02x}"))
    .collect::<String>();

    assert_eq!(
        first_value(&format!(
            "SELECT from_protobuf(X'0a020807', 'demo.M', X'{descriptor}').count.value"
        ))
        .await,
        "7"
    );
    assert_eq!(
        first_value(&format!(
            "SELECT from_protobuf(X'0a020807', 'demo.M', X'{descriptor}', map('unwrap.primitive.wrapper.types', 'true')).count"
        ))
        .await,
        "7"
    );
    assert_eq!(
        first_value(&format!(
            "SELECT from_protobuf(X'0a00', 'demo.M', X'{descriptor}', map('unwrap.primitive.wrapper.types', 'true')).count"
        ))
        .await,
        "0"
    );
}

#[tokio::test]
async fn protobuf_any_can_render_payload_as_json_string() {
    use prost::Message;
    use prost_types::field_descriptor_proto::{Label, Type};
    use prost_types::{
        DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    };

    let any = DescriptorProto {
        name: Some("Any".into()),
        field: vec![
            FieldDescriptorProto {
                name: Some("type_url".into()),
                number: Some(1),
                label: Some(Label::Optional as i32),
                r#type: Some(Type::String as i32),
                ..Default::default()
            },
            FieldDescriptorProto {
                name: Some("value".into()),
                number: Some(2),
                label: Some(Label::Optional as i32),
                r#type: Some(Type::Bytes as i32),
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let payload = DescriptorProto {
        name: Some("Payload".into()),
        field: vec![
            FieldDescriptorProto {
                name: Some("name".into()),
                number: Some(1),
                label: Some(Label::Optional as i32),
                r#type: Some(Type::String as i32),
                ..Default::default()
            },
            FieldDescriptorProto {
                name: Some("id".into()),
                number: Some(2),
                label: Some(Label::Optional as i32),
                r#type: Some(Type::Int32 as i32),
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let event = DescriptorProto {
        name: Some("Event".into()),
        field: vec![FieldDescriptorProto {
            name: Some("details".into()),
            number: Some(1),
            label: Some(Label::Optional as i32),
            r#type: Some(Type::Message as i32),
            type_name: Some(".google.protobuf.Any".into()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let descriptor = FileDescriptorSet {
        file: vec![
            FileDescriptorProto {
                name: Some("any.proto".into()),
                package: Some("google.protobuf".into()),
                syntax: Some("proto3".into()),
                message_type: vec![any],
                ..Default::default()
            },
            FileDescriptorProto {
                name: Some("payload.proto".into()),
                package: Some("demo".into()),
                syntax: Some("proto3".into()),
                message_type: vec![payload, event],
                ..Default::default()
            },
        ],
    }
    .encode_to_vec()
    .iter()
    .map(|byte| format!("{byte:02x}"))
    .collect::<String>();

    let type_url = "type.googleapis.com/demo.Payload";
    let payload = [0x0a, 0x03, b'A', b'n', b'n', 0x10, 0x07];
    let mut any_bytes = vec![0x0a, type_url.len() as u8];
    any_bytes.extend_from_slice(type_url.as_bytes());
    any_bytes.extend_from_slice(&[0x12, payload.len() as u8]);
    any_bytes.extend_from_slice(&payload);
    let mut event_bytes = vec![0x0a, any_bytes.len() as u8];
    event_bytes.extend_from_slice(&any_bytes);
    let any_hex = any_bytes
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let event_hex = event_bytes
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();

    assert_eq!(
        first_value(&format!(
            "SELECT p.details FROM (SELECT from_protobuf(X'{event_hex}', 'demo.Event', X'{descriptor}', map('convert.any.fields.to.json', 'true')) AS p)"
        ))
        .await,
        r#"{"@type":"type.googleapis.com/demo.Payload","name":"Ann","id":7}"#
    );
    assert_eq!(
        first_value(&format!(
            "SELECT p.details.type_url FROM (SELECT from_protobuf(X'{event_hex}', 'demo.Event', X'{descriptor}') AS p)"
        ))
        .await,
        type_url
    );
    assert_eq!(
        first_value(&format!(
            "SELECT from_protobuf(X'{any_hex}', 'google.protobuf.Any', X'{descriptor}', map('convert.any.fields.to.json', 'true'))"
        ))
        .await,
        r#"{"@type":"type.googleapis.com/demo.Payload","name":"Ann","id":7}"#
    );

    let unknown_url = "type.googleapis.com/demo.Missing";
    let mut unknown_any = vec![0x0a, unknown_url.len() as u8];
    unknown_any.extend_from_slice(unknown_url.as_bytes());
    unknown_any.extend_from_slice(&[0x12, payload.len() as u8]);
    unknown_any.extend_from_slice(&payload);
    let mut unknown_event = vec![0x0a, unknown_any.len() as u8];
    unknown_event.extend_from_slice(&unknown_any);
    let unknown_hex = unknown_event
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_eq!(
        first_value(&format!(
            "SELECT from_protobuf(X'{unknown_hex}', 'demo.Event', X'{descriptor}', map('convert.any.fields.to.json', 'true', 'mode', 'PERMISSIVE')).details IS NULL"
        ))
        .await,
        "true"
    );
    let error = plan_error(&format!(
        "SELECT from_protobuf(X'{unknown_hex}', 'demo.Event', X'{descriptor}', map('convert.any.fields.to.json', 'true'))"
    ))
    .await;
    assert!(error.contains("demo.Missing"), "{error}");
}
