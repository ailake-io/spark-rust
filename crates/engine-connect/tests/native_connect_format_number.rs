use datafusion::arrow::array::{Array, StringArray};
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

fn int_literal(value: i32) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                data_type: None,
                literal_type: Some(proto::expression::literal::LiteralType::Integer(value)),
            },
        )),
    }
}

fn function(number: &str, format: proto::Expression) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "format_number".to_owned(),
                arguments: vec![attribute(number), format],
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
async fn connect_format_number_supports_integer_and_string_formats() {
    let input = sql_relation(
        "SELECT \
            CAST('12332.123456' AS DECIMAL(18, 6)) AS grouped_number, \
            CAST('2.5' AS DECIMAL(2, 1)) AS half_even_down, \
            CAST('3.5' AS DECIMAL(2, 1)) AS half_even_up, \
            CAST('12345.6' AS DECIMAL(8, 1)) AS pattern_number, \
            '#,##0.00' AS grouped_pattern, '' AS empty_pattern, \
            CAST(NULL AS DECIMAL(8, 2)) AS null_number, \
            CAST(NULL AS INT) AS null_scale, \
            CAST(NULL AS STRING) AS null_pattern",
    );
    let expressions = vec![
        alias(
            function("grouped_number", int_literal(4)),
            "integer_scale_and_grouping",
        ),
        alias(function("half_even_down", int_literal(0)), "half_even_down"),
        alias(function("half_even_up", int_literal(0)), "half_even_up"),
        alias(
            function("pattern_number", attribute("grouped_pattern")),
            "string_pattern",
        ),
        alias(
            function("pattern_number", attribute("empty_pattern")),
            "empty_string_uses_spark_default",
        ),
        alias(
            function("null_number", int_literal(2)),
            "null_number_result",
        ),
        alias(
            function("pattern_number", attribute("null_pattern")),
            "null_pattern_result",
        ),
        alias(
            function("pattern_number", attribute("null_scale")),
            "null_scale_result",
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
        .expect("Connect should resolve format_number INT and STRING overloads natively");

    let batch = &batches[0];
    let expected = [
        Some("12,332.1235"),
        Some("2"),
        Some("4"),
        Some("12,345.60"),
        Some("12,346"),
        None,
        None,
        None,
    ];
    assert_eq!(batch.num_columns(), expected.len());
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(column.data_type(), &DataType::Utf8);
        let values = column
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("format_number should return STRING");
        assert_eq!((!values.is_null(0)).then(|| values.value(0)), expected);
    }
}

#[tokio::test]
async fn connect_format_number_matches_spark_binary_float_and_special_values() {
    let input = sql_relation(
        "SELECT \
            CAST(2.675 AS DOUBLE) AS binary_below_tie, \
            CAST(2.685 AS DOUBLE) AS binary_above_tie, \
            CAST(1.005 AS DOUBLE) AS binary_tie_below, \
            CAST(-0.001 AS DOUBLE) AS negative_rounds_to_zero, \
            CAST('-0.0' AS DOUBLE) AS negative_zero, \
            CAST('-0.001' AS DECIMAL(5, 3)) AS negative_decimal_zero, \
            CAST('NaN' AS DOUBLE) AS nan, \
            CAST('Infinity' AS DOUBLE) AS positive_infinity, \
            CAST('-Infinity' AS DOUBLE) AS negative_infinity",
    );
    let numbers = [
        "binary_below_tie",
        "binary_above_tie",
        "binary_tie_below",
        "negative_rounds_to_zero",
        "negative_zero",
        "negative_decimal_zero",
        "nan",
        "positive_infinity",
        "negative_infinity",
    ];
    let expressions = numbers
        .iter()
        .map(|number| alias(function(number, int_literal(2)), number))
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
        .expect("Connect should format binary floats like Spark DecimalFormat");

    let batch = &batches[0];
    let expected = [
        Some("2.67"),
        Some("2.69"),
        Some("1.00"),
        Some("-0.00"),
        Some("-0.00"),
        Some("-0.00"),
        Some("NaN"),
        Some("∞"),
        Some("-∞"),
    ];
    assert_eq!(batch.num_columns(), expected.len());
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(column.data_type(), &DataType::Utf8);
        let values = column
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("format_number should return STRING");
        assert_eq!((!values.is_null(0)).then(|| values.value(0)), expected);
    }
}
