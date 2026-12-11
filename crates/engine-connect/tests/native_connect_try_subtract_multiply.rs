use datafusion::arrow::array::{Array, Int32Array, Int64Array};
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

async fn assert_try_arithmetic(ansi_enabled: &str) {
    let session = ConnectSession::new();
    session
        .sql_session()
        .set_spark_config("spark.sql.ansi.enabled", ansi_enabled)
        .expect("ANSI mode should be configurable");
    let input = sql_relation(
        "SELECT CAST(-2147483648 AS INT) AS int_min, CAST(1 AS INT) AS int_one, \
                CAST(7 AS INT) AS int_seven, CAST(3 AS INT) AS int_three, \
                CAST(2147483647 AS INT) AS int_max, CAST(2 AS INT) AS int_two, \
                CAST(6 AS INT) AS int_six, CAST(-7 AS INT) AS int_neg_seven, \
                CAST(NULL AS INT) AS null_int, \
                CAST(-9223372036854775808 AS BIGINT) AS long_min, \
                CAST(9223372036854775807 AS BIGINT) AS long_max, \
                CAST(-1 AS BIGINT) AS long_neg_one, CAST(2 AS BIGINT) AS long_two, \
                CAST(NULL AS BIGINT) AS null_long",
    );
    let project = proto::Project {
        input: Some(Box::new(input)),
        expressions: vec![
            alias(
                function("try_subtract", "int_min", "int_one"),
                "int_underflow",
            ),
            alias(
                function("try_subtract", "int_seven", "int_three"),
                "int_difference",
            ),
            alias(
                function("try_subtract", "null_int", "int_three"),
                "subtract_null",
            ),
            alias(
                function("try_multiply", "int_max", "int_two"),
                "int_overflow",
            ),
            alias(
                function("try_multiply", "int_six", "int_neg_seven"),
                "int_product",
            ),
            alias(
                function("try_multiply", "long_min", "long_neg_one"),
                "long_overflow",
            ),
            alias(
                function("try_subtract", "long_max", "long_neg_one"),
                "long_subtract_overflow",
            ),
            alias(
                function("try_multiply", "null_long", "long_two"),
                "multiply_null",
            ),
        ],
    };
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Project(Box::new(project))),
    };
    let batches = session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should resolve integer try_subtract/try_multiply natively");

    let batch = &batches[0];
    for column in batch.columns().iter().take(5) {
        assert_eq!(column.data_type(), &DataType::Int32);
    }
    let int_results = batch
        .columns()
        .iter()
        .take(5)
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("INT operands should preserve INT result type")
        })
        .collect::<Vec<_>>();
    assert!(int_results[0].is_null(0));
    assert_eq!(int_results[1].value(0), 4);
    assert!(int_results[2].is_null(0));
    assert!(int_results[3].is_null(0));
    assert_eq!(int_results[4].value(0), -42);

    for column in batch.columns().iter().skip(5) {
        assert_eq!(column.data_type(), &DataType::Int64);
        let values = column
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("BIGINT operands should preserve BIGINT result type");
        assert!(values.is_null(0));
    }
}

#[tokio::test]
async fn connect_try_subtract_and_multiply_overflow_are_null_with_ansi_on_or_off() {
    assert_try_arithmetic("false").await;
    assert_try_arithmetic("true").await;
}
