use datafusion::arrow::array::{Array, Date32Array};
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

fn date_from_unix_date(day: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "date_from_unix_date".to_owned(),
                arguments: vec![attribute(day)],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

#[tokio::test]
async fn connect_date_from_unix_date_returns_date32_for_int_bigint_and_null() {
    let input = sql_relation(
        "SELECT CAST(-1 AS INT) AS negative_int, \
                CAST(0 AS INT) AS epoch_int, \
                CAST(1 AS BIGINT) AS positive_bigint, \
                CAST(NULL AS INT) AS null_day",
    );
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![
                        date_from_unix_date("negative_int"),
                        date_from_unix_date("epoch_int"),
                        date_from_unix_date("positive_bigint"),
                        date_from_unix_date("null_day"),
                    ],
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
        .expect("Connect should resolve date_from_unix_date natively");

    let batch = &batches[0];
    let expected = [Some(-1), Some(0), Some(1), None];
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(column.data_type(), &DataType::Date32);
        let dates = column
            .as_any()
            .downcast_ref::<Date32Array>()
            .expect("date_from_unix_date returns DATE");
        assert_eq!((!dates.is_null(0)).then(|| dates.value(0)), expected);
    }
}
