use std::collections::HashMap;

use datafusion::arrow::array::{Array, MapArray, StringArray, StringViewArray};
use datafusion::arrow::datatypes::DataType;
use engine_connect::{ConnectSession, proto};

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn string_literal(value: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: None,
                literal_type: Some(proto::expression::literal::LiteralType::String(
                    value.to_owned(),
                )),
            },
        )),
    }
}

fn attribute(name: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
            proto::expression::UnresolvedAttribute {
                unparsed_identifier: name.to_owned(),
                ..Default::default()
            },
        )),
    }
}

fn function(arguments: Vec<proto::Expression>) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "str_to_map".to_owned(),
                arguments,
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

fn alias(expression: proto::Expression, name: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Alias(Box::new(
            proto::expression::Alias {
                expr: Some(Box::new(expression)),
                name: vec![name.to_owned()],
                metadata: None,
            },
        ))),
    }
}

fn string_at(array: &dyn Array, index: usize) -> Option<String> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        return (!values.is_null(index)).then(|| values.value(index).to_owned());
    }
    let values = array
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap_or_else(|| panic!("expected STRING map field, got {}", array.data_type()));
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
                    string_at(keys.as_ref(), index).expect("map keys must not be NULL"),
                    string_at(values.as_ref(), index),
                )
            })
            .collect(),
    )
}

#[tokio::test]
async fn connect_str_to_map_matches_default_and_custom_delimiters_and_nulls() {
    let input = sql_relation(
        "SELECT CAST(NULL AS STRING) AS null_text, CAST(NULL AS STRING) AS null_delimiter",
    );
    let expressions = vec![
        alias(function(vec![string_literal("a:1,b:2,c")]), "defaults"),
        alias(
            function(vec![
                string_literal("a=1;b=2"),
                string_literal("[;]"),
                string_literal("[=]"),
            ]),
            "regex_delimiters",
        ),
        alias(
            function(vec![
                string_literal("a=1,b=two=three,c="),
                string_literal(","),
                string_literal("="),
            ]),
            "first_key_value_split",
        ),
        alias(function(vec![string_literal("a")]), "missing_value"),
        alias(function(vec![string_literal("")]), "empty_input"),
        alias(
            function(vec![string_literal("a:1,")]),
            "trailing_empty_pair",
        ),
        alias(function(vec![attribute("null_text")]), "null_text"),
        alias(
            function(vec![string_literal("a:1"), attribute("null_delimiter")]),
            "null_pair_delimiter",
        ),
        alias(
            function(vec![
                string_literal("a:1"),
                string_literal(","),
                attribute("null_delimiter"),
            ]),
            "null_key_value_delimiter",
        ),
    ];
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions,
                },
            ))),
        })),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve str_to_map through the native Rust provider");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 9);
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
        assert!(matches!(
            fields[0].data_type(),
            DataType::Utf8 | DataType::Utf8View
        ));
        assert!(!fields[0].is_nullable());
        assert_eq!(fields[1].name(), "value");
        assert!(matches!(
            fields[1].data_type(),
            DataType::Utf8 | DataType::Utf8View
        ));
        assert!(fields[1].is_nullable());
    }
    let maps = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<MapArray>()
                .expect("str_to_map should produce Arrow MapArray")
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
        Some(HashMap::from([("".into(), None)]))
    );
    assert_eq!(
        map_row(maps[5], 0),
        Some(HashMap::from([
            ("a".into(), Some("1".into())),
            ("".into(), None),
        ]))
    );
    assert_eq!(map_row(maps[6], 0), None);
    assert_eq!(map_row(maps[7], 0), None);
    assert_eq!(map_row(maps[8], 0), None);
}
