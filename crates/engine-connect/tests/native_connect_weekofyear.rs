use datafusion::arrow::array::{Array, Int32Array};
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
async fn connect_weekofyear_uses_spark_iso_week_boundaries_and_propagates_null() {
    let input = sql_relation(
        "SELECT CAST('2005-01-02' AS DATE) AS week_53_date, \
                CAST('2012-12-31 12:00:00' AS TIMESTAMP) AS week_1_timestamp, \
                '2008-02-20' AS documented_string, \
                CAST(NULL AS DATE) AS missing_date",
    );
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(
            proto::Project {
                input: Some(Box::new(input)),
                expressions: vec![
                    alias(function("weekofyear", attribute("week_53_date")), "week_53"),
                    alias(
                        function("weekofyear", attribute("week_1_timestamp")),
                        "week_1",
                    ),
                    alias(
                        function("weekofyear", attribute("documented_string")),
                        "week_8",
                    ),
                    alias(
                        function("weekofyear", attribute("missing_date")),
                        "null_week",
                    ),
                ],
            },
        ))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve weekofyear through the native Rust provider");

    let batch = &batches[0];
    for column in batch.columns() {
        assert_eq!(column.data_type(), &DataType::Int32);
    }
    let expected = [Some(53), Some(1), Some(8), None];
    for (column, expected) in batch.columns().iter().zip(expected) {
        let values = column
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("Spark weekofyear should return INT");
        assert_eq!((!values.is_null(0)).then(|| values.value(0)), expected);
    }
}
