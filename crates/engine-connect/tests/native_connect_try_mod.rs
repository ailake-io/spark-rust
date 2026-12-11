use datafusion::arrow::array::{Array, Decimal128Array, Float64Array, Int32Array, Int64Array};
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

fn function(left: &str, right: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "try_mod".to_owned(),
                arguments: vec![attribute(left), attribute(right)],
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
async fn connect_try_mod_returns_remainders_and_nulls() {
    let input = sql_relation(
        "SELECT CAST(-7 AS INT) AS dividend, CAST(3 AS INT) AS divisor, \
                CAST(0 AS INT) AS zero, CAST(NULL AS INT) AS null_value, \
                CAST('-2147483648' AS INT) AS int_min, CAST(-1 AS INT) AS negative_one, \
                CAST(-17 AS BIGINT) AS long_dividend, CAST(5 AS BIGINT) AS long_divisor, \
                CAST(5.5 AS DOUBLE) AS double_dividend, CAST(2.0 AS DOUBLE) AS double_divisor, \
                CAST(5.50 AS DECIMAL(5, 2)) AS decimal_dividend, \
                CAST(2.00 AS DECIMAL(5, 2)) AS decimal_divisor",
    );
    let project = proto::Project {
        input: Some(Box::new(input)),
        expressions: vec![
            alias(function("dividend", "divisor"), "negative_remainder"),
            alias(function("dividend", "zero"), "zero_divisor"),
            alias(function("null_value", "divisor"), "null_dividend"),
            alias(function("dividend", "null_value"), "null_divisor"),
            alias(function("int_min", "negative_one"), "min_remainder"),
            alias(
                function("long_dividend", "long_divisor"),
                "bigint_remainder",
            ),
            alias(
                function("double_dividend", "double_divisor"),
                "double_remainder",
            ),
            alias(
                function("decimal_dividend", "decimal_divisor"),
                "decimal_remainder",
            ),
        ],
    };
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(project))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve try_mod natively");

    let batch = &batches[0];
    for column in batch.columns().iter().take(5) {
        assert_eq!(column.data_type(), &DataType::Int32);
    }
    let remainders = batch
        .columns()
        .iter()
        .take(5)
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("try_mod should preserve INT")
        })
        .collect::<Vec<_>>();
    assert_eq!(remainders[0].value(0), -1);
    assert!(remainders[1].is_null(0));
    assert!(remainders[2].is_null(0));
    assert!(remainders[3].is_null(0));
    assert_eq!(remainders[4].value(0), 0);
    assert_eq!(
        batch
            .column(5)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("BIGINT try_mod should preserve BIGINT")
            .value(0),
        -2
    );
    assert_eq!(
        batch
            .column(6)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("DOUBLE try_mod should preserve DOUBLE")
            .value(0),
        1.5
    );
    let decimal_remainder = batch
        .column(7)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("decimal try_mod should preserve DECIMAL128");
    assert_eq!(decimal_remainder.data_type(), &DataType::Decimal128(5, 2));
    assert_eq!(decimal_remainder.value(0), 150);
}
