use datafusion::arrow::array::{Array, Int32Array, Int64Array};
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

async fn assert_try_add_for_ansi_mode(ansi_enabled: &str) {
    let session = ConnectSession::new();
    session
        .sql_session()
        .set_spark_config("spark.sql.ansi.enabled", ansi_enabled)
        .expect("ANSI mode should be configurable");
    let input = sql_relation(
        "SELECT \
            CAST(2147483647 AS INT) AS int_max, \
            CAST(1 AS INT) AS int_one, \
            CAST(2 AS INT) AS int_two, \
            CAST(9223372036854775807 AS BIGINT) AS long_max, \
            CAST(1 AS BIGINT) AS long_one, \
            CAST(NULL AS INT) AS null_value",
    );
    let project = proto::Project {
        input: Some(Box::new(input)),
        expressions: vec![
            alias(function("try_add", "int_max", "int_one"), "int_overflow"),
            alias(function("try_add", "int_two", "int_two"), "int_sum"),
            alias(function("try_add", "null_value", "int_two"), "null_operand"),
            alias(
                function("try_add", "long_max", "long_one"),
                "bigint_overflow",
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
        .expect("Connect should resolve try_add natively");

    let batch = &batches[0];
    let int_values = batch
        .columns()
        .iter()
        .take(3)
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("INT inputs should preserve INT result type")
        })
        .collect::<Vec<_>>();
    let bigint_overflow = batch
        .column(3)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("BIGINT inputs should preserve BIGINT result type");
    assert!(int_values[0].is_null(0));
    assert_eq!(int_values[1].value(0), 4);
    assert!(int_values[2].is_null(0));
    assert!(bigint_overflow.is_null(0));
}

#[tokio::test]
async fn connect_try_add_returns_null_on_overflow_with_ansi_on_or_off() {
    assert_try_add_for_ansi_mode("false").await;
    assert_try_add_for_ansi_mode("true").await;
}
