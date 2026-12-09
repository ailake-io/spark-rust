use datafusion::arrow::array::{Array, Float64Array};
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
async fn connect_try_divide_returns_double_and_nulls_for_zero_or_null() {
    let input = sql_relation(
        "SELECT CAST(3 AS INT) AS dividend, CAST(2 AS INT) AS divisor, \
                CAST(0 AS INT) AS zero, CAST(NULL AS INT) AS null_value",
    );
    let project = proto::Project {
        input: Some(Box::new(input)),
        expressions: vec![
            alias(
                function("try_divide", "dividend", "divisor"),
                "int_division",
            ),
            alias(function("try_divide", "dividend", "zero"), "zero_divisor"),
            alias(
                function("try_divide", "null_value", "divisor"),
                "null_dividend",
            ),
            alias(
                function("try_divide", "dividend", "null_value"),
                "null_divisor",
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
        .expect("Connect should resolve try_divide natively");

    let batch = &batches[0];
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Float64);
    }
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("try_divide should return DOUBLE")
        })
        .collect::<Vec<_>>();
    assert_eq!(values[0].value(0), 1.5);
    assert!(values[1].is_null(0));
    assert!(values[2].is_null(0));
    assert!(values[3].is_null(0));
}
