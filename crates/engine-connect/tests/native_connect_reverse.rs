use datafusion::arrow::array::{
    Array, BinaryArray, Int32Array, ListArray, StringArray, StringViewArray,
};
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

fn function(name: &str, argument: proto::Expression) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![argument],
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

#[tokio::test]
async fn connect_reverse_matches_spark_for_unicode_arrays_binary_and_nulls() {
    let input = sql_relation(
        "SELECT 'A🙂é' AS unicode_text, 'éx' AS combining_text, \
                array(1, CAST(NULL AS INT), 3) AS values, \
                CAST('éa' AS BINARY) AS bytes, CAST(NULL AS STRING) AS missing",
    );
    let expressions = [
        ("unicode_text", "unicode"),
        ("combining_text", "combining"),
        ("values", "array"),
        ("bytes", "binary"),
        ("missing", "null"),
    ]
    .into_iter()
    .map(|(column, output)| alias(function("reverse", attribute(column)), output))
    .collect();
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
        .expect("Connect should resolve reverse to the native Rust SQL provider");
    let batch = &batches[0];

    let unicode = batch.column(0);
    if let Some(values) = unicode.as_any().downcast_ref::<StringArray>() {
        assert_eq!(values.value(0), "é🙂A");
    } else if let Some(values) = unicode.as_any().downcast_ref::<StringViewArray>() {
        assert_eq!(values.value(0), "é🙂A");
    } else {
        panic!(
            "reverse string output should be STRING, got {:?}",
            unicode.data_type()
        );
    }

    // Spark reverses Unicode code points, not whole grapheme clusters.
    let combining = batch.column(1);
    if let Some(values) = combining.as_any().downcast_ref::<StringArray>() {
        assert_eq!(values.value(0), "x́e");
    } else if let Some(values) = combining.as_any().downcast_ref::<StringViewArray>() {
        assert_eq!(values.value(0), "x́e");
    } else {
        panic!(
            "reverse string output should be STRING, got {:?}",
            combining.data_type()
        );
    }

    let array = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("reverse array output should remain ARRAY<INT>")
        .value(0);
    let values = array
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("reverse array elements should remain INT");
    assert_eq!(values.value(0), 3);
    assert!(values.is_null(1));
    assert_eq!(values.value(2), 1);

    let binary = batch
        .column(3)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .expect("reverse binary output should remain BINARY");
    assert_eq!(binary.value(0), &[b'a', 0xa9, 0xc3]);

    assert!(batch.column(4).is_null(0));
}
