use datafusion::arrow::array::{Array, Int32Array, StringArray};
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

fn function(name: &str, input: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![attribute(input)],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

#[tokio::test]
async fn connect_weekday_uses_monday_zero_and_dayname_returns_abbreviations() {
    let input = sql_relation(
        "SELECT DATE '2024-01-01' AS monday, DATE '2024-01-07' AS sunday, CAST(NULL AS DATE) AS null_date",
    );
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![
                        function("weekday", "monday"),
                        function("weekday", "sunday"),
                        function("dayname", "monday"),
                        function("dayname", "sunday"),
                        function("weekday", "null_date"),
                        function("dayname", "null_date"),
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
        .expect("Connect should execute weekday and dayname");
    let batch = &batches[0];
    let monday = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("weekday should return INT");
    let sunday = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("weekday should return INT");
    assert_eq!(monday.value(0), 0);
    assert_eq!(sunday.value(0), 6);
    let monday_name = batch
        .column(2)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("dayname should return STRING");
    let sunday_name = batch
        .column(3)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("dayname should return STRING");
    assert_eq!(monday_name.value(0), "Mon");
    assert_eq!(sunday_name.value(0), "Sun");
    assert!(batch.column(4).is_null(0));
    assert!(batch.column(5).is_null(0));
}
