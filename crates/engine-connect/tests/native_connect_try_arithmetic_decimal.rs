use datafusion::arrow::array::{Array, Decimal128Array, Float64Array};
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

fn function(name: &str, left: &str, right: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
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
async fn connect_try_arithmetic_preserves_decimal_types_and_nulls() {
    let input = sql_relation(
        "SELECT CAST(1.20 AS DECIMAL(5, 2)) AS lhs, \
                CAST(2.30 AS DECIMAL(5, 2)) AS rhs, \
                CAST(NULL AS DECIMAL(5, 2)) AS null_decimal, \
                CAST('99999999999999999999999999999999999999' AS DECIMAL(38, 0)) AS dec_max",
    );
    let project = proto::Project {
        input: Some(Box::new(input)),
        expressions: vec![
            alias(function("try_add", "lhs", "rhs"), "added"),
            alias(function("try_subtract", "rhs", "lhs"), "subtracted"),
            alias(function("try_multiply", "lhs", "rhs"), "multiplied"),
            alias(function("try_divide", "lhs", "rhs"), "divided"),
            alias(function("try_add", "lhs", "null_decimal"), "null_operand"),
            alias(function("try_add", "dec_max", "dec_max"), "overflowed"),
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
        .expect("Connect should resolve decimal try arithmetic natively");

    let batch = &batches[0];
    for (index, expected_type) in [
        DataType::Decimal128(6, 2),
        DataType::Decimal128(6, 2),
        DataType::Decimal128(11, 4),
        DataType::Float64,
        DataType::Decimal128(6, 2),
        DataType::Decimal128(38, 0),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(batch.column(index).data_type(), &expected_type);
    }

    let decimal = |index: usize| {
        batch
            .column(index)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("decimal try arithmetic should preserve DECIMAL128")
    };
    assert_eq!(decimal(0).value(0), 350);
    assert_eq!(decimal(1).value(0), 110);
    assert_eq!(decimal(2).value(0), 27_600);
    assert!(decimal(4).is_null(0));
    assert!(decimal(5).is_null(0));
    assert!(
        (batch
            .column(3)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("try_divide should return DOUBLE")
            .value(0)
            - (1.2 / 2.3))
            .abs()
            < 1e-12
    );
}
