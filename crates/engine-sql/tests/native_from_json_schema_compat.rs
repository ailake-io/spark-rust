#[allow(dead_code)]
#[path = "../src/from_json_schema.rs"]
mod from_json_schema;
#[allow(dead_code)]
mod spark_complex_string {
    pub(crate) fn java_double_string(value: f64) -> String {
        java_float_text(value, format!("{value:e}"))
    }
    pub(crate) fn java_float_string(value: f32) -> String {
        java_float_text(f64::from(value), format!("{value:e}"))
    }
    fn java_float_text(value: f64, scientific: String) -> String {
        if value.is_nan() {
            return "NaN".into();
        }
        if value.is_infinite() {
            return if value > 0.0 { "Infinity" } else { "-Infinity" }.into();
        }
        if value == 0.0 {
            return if value.is_sign_negative() { "-0.0" } else { "0.0" }.into();
        }
        let (mantissa, exponent) = scientific.split_once('e').expect("{:e} has an exponent");
        let exponent: i32 = exponent.parse().expect("integer exponent");
        let (sign, mantissa) = match mantissa.strip_prefix('-') {
            Some(rest) => ("-", rest),
            None => ("", mantissa),
        };
        let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
        let magnitude = value.abs();
        if (1e-3..1e7).contains(&magnitude) {
            let point = exponent + 1;
            let (integer, fraction) = if point <= 0 {
                ("0".to_owned(), format!("{}{digits}", "0".repeat((-point) as usize)))
            } else if point as usize >= digits.len() {
                (format!("{digits}{}", "0".repeat(point as usize - digits.len())), String::new())
            } else {
                (digits[..point as usize].to_owned(), digits[point as usize..].to_owned())
            };
            let fraction = if fraction.is_empty() { "0".to_owned() } else { fraction };
            format!("{sign}{integer}.{fraction}")
        } else {
            let fraction = if digits.len() > 1 { &digits[1..] } else { "0" };
            format!("{sign}{}.{fraction}E{exponent}", &digits[..1])
        }
    }
}
#[allow(dead_code)]
#[path = "../src/spark_variant.rs"]
mod spark_variant;
#[path = "../src/to_json.rs"]
#[allow(dead_code)]
mod to_json;

use datafusion::arrow::array::{Array, Int32Array, ListArray, MapArray, StringArray, StructArray};
use datafusion::arrow::datatypes::Field;
use datafusion::common::ScalarValue;
use datafusion::common::config::ConfigOptions;
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl};
use from_json_schema::{
    FromJsonFunction, arrow_data_type, parse_json_array, parse_json_value, parse_spark_json_schema,
};
use serde_json::json;
use std::sync::Arc;

#[test]
fn constant_ddl_schema_parses_nested_json_and_applies_permissive_nulls() {
    let schema = parse_spark_json_schema(
        "struct<id:int, `user name`:string, tags:array<string>, attrs:map<string,int>>",
    )
    .expect("supported Spark DDL should parse");
    let value = parse_json_value(
        Some(r#"{"id":4,"user name":"Ada","tags":["rust",2],"attrs":{"ok":1,"bad":"x"},"extra":true}"#),
        &schema,
    )
    .expect("valid struct JSON should normalize");

    assert_eq!(
        value,
        json!({
            "id": 4,
            "user name": "Ada",
            "tags": ["rust", null],
            "attrs": {"ok": 1, "bad": null}
        })
    );
}

#[test]
fn top_level_null_and_permissive_corrupt_input_follow_schema_shape() {
    let struct_schema = parse_spark_json_schema("struct<a:bigint,b:boolean>").unwrap();
    assert_eq!(parse_json_value(None, &struct_schema), None);
    assert_eq!(
        parse_json_value(Some("{"), &struct_schema),
        Some(json!({"a": null, "b": null}))
    );

    let array_schema = parse_spark_json_schema("array<int>").unwrap();
    assert_eq!(parse_json_value(Some("{"), &array_schema), None);
    assert_eq!(
        parse_json_value(Some("[1,2,3]"), &array_schema),
        Some(json!([1, 2, 3]))
    );
}

#[test]
fn materializes_nested_struct_array_and_map_arrow_values() {
    let schema =
        parse_spark_json_schema("struct<id:int, tags:array<string>, attrs:map<string,int>>")
            .unwrap();
    let array = parse_json_array(
        Some(r#"{"id":7,"tags":["rust",2],"attrs":{"count":3,"bad":"x"}}"#),
        &schema,
    )
    .expect("nested JSON should materialize to Arrow");
    assert_eq!(array.data_type(), &arrow_data_type(&schema));

    let record = array
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("struct DDL should produce StructArray");
    let id = record
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(id.value(0), 7);

    let tags = record
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array field should produce ListArray");
    assert_eq!(tags.value_length(0), 2);
    let tag_values = tags
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(tag_values.value(0), "rust");
    assert!(tag_values.is_null(1));

    let attrs = record
        .column(2)
        .as_any()
        .downcast_ref::<MapArray>()
        .expect("map field should produce MapArray");
    assert_eq!(attrs.value_length(0), 2);
    let map_values = attrs
        .entries()
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(map_values.value(0), 3);
    assert!(map_values.is_null(1));

    let null = parse_json_array(None, &schema).unwrap();
    assert!(null.is_null(0));
    let malformed = parse_json_array(Some("{"), &schema).unwrap();
    let malformed = malformed.as_any().downcast_ref::<StructArray>().unwrap();
    assert!(!malformed.is_null(0));
    assert!(malformed.column(0).is_null(0));
}

#[test]
fn materializes_top_level_array_and_map() {
    let array_schema = parse_spark_json_schema("array<int>").unwrap();
    let array = parse_json_array(Some("[1,2,3]"), &array_schema).unwrap();
    let array = array.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(array.value_length(0), 3);
    assert_eq!(
        array
            .values()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(2),
        3
    );

    let map_schema = parse_spark_json_schema("map<string,bigint>").unwrap();
    let map = parse_json_array(Some(r#"{"a":1,"b":2}"#), &map_schema).unwrap();
    let map = map.as_any().downcast_ref::<MapArray>().unwrap();
    assert_eq!(map.value_length(0), 2);
    assert_eq!(
        map.keys()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(1),
        "b"
    );
}

#[test]
fn scalar_udf_derives_struct_type_from_constant_schema_and_parses_rows() {
    let udf = FromJsonFunction::new();
    let schema_literal = ScalarValue::Utf8(Some("struct<id:int,name:string>".into()));
    let argument_fields = vec![
        Arc::new(Field::new(
            "json",
            datafusion::arrow::datatypes::DataType::Utf8,
            true,
        )),
        Arc::new(Field::new(
            "schema",
            datafusion::arrow::datatypes::DataType::Utf8,
            false,
        )),
    ];
    let scalar_arguments = [None, Some(&schema_literal)];
    let return_field = udf
        .return_field_from_args(ReturnFieldArgs {
            arg_fields: &argument_fields,
            scalar_arguments: &scalar_arguments,
        })
        .expect("constant DDL should determine the function return type");
    assert_eq!(
        return_field.data_type(),
        &arrow_data_type(&parse_spark_json_schema("struct<id:int,name:string>").unwrap())
    );

    let input = StringArray::from(vec![Some(r#"{"id":3,"name":"three"}"#), None, Some("{")]);
    let output = udf
        .invoke_with_args(ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(Arc::new(input)),
                ColumnarValue::Scalar(schema_literal),
            ],
            arg_fields: argument_fields,
            number_rows: 3,
            return_field,
            config_options: Arc::new(ConfigOptions::default()),
        })
        .expect("UDF should parse a batch");
    let ColumnarValue::Array(output) = output else {
        panic!("column input must return a column array");
    };
    let output = output
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("schema DDL should produce a struct output");
    assert_eq!(output.len(), 3);
    assert!(!output.is_null(0));
    assert!(output.is_null(1));
    assert!(!output.is_null(2));
    assert!(output.column(0).is_null(2));
    assert!(output.column(1).is_null(2));
}
