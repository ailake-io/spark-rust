use datafusion::arrow::array::{Array, Decimal128Array};
use datafusion::arrow::datatypes::DataType;
use engine_connect::{proto, ConnectSession};

#[tokio::test]
async fn connect_avg_preserves_precision_for_large_decimals() {
    let input = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: "SELECT CAST('1000000000000000000000000000000000' AS DECIMAL(38, 0)) AS value"
                .into(),
            ..Default::default()
        })),
    };
    let attribute = proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
            proto::expression::UnresolvedAttribute {
                unparsed_identifier: "value".into(),
                ..Default::default()
            },
        )),
    };
    let aggregate = |name: &str, alias: &str, is_distinct: bool| {
        let function = proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
                proto::expression::UnresolvedFunction {
                    function_name: name.into(),
                    arguments: vec![attribute.clone()],
                    is_distinct,
                    ..Default::default()
                },
            )),
        };
        proto::Expression {
            common: None,
            expr_type: Some(proto::expression::ExprType::Alias(Box::new(
                proto::expression::Alias {
                    expr: Some(Box::new(function)),
                    name: vec![alias.into()],
                    metadata: None,
                },
            ))),
        }
    };
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Aggregate(Box::new(
            proto::Aggregate {
                input: Some(Box::new(input)),
                group_type: proto::aggregate::GroupType::Groupby as i32,
                aggregate_expressions: vec![
                    aggregate("avg", "average", false),
                    aggregate("mean", "mean", false),
                    aggregate("avg", "average_distinct", true),
                ],
                ..Default::default()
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
        .expect("large decimal avg should execute through Connect");

    for column in batches[0].columns() {
        assert_eq!(column.data_type(), &DataType::Decimal128(38, 4));
        let value = column
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("avg(DECIMAL(38, 0)) returns DECIMAL(38, 4)");
        assert_eq!(
            value.value(0),
            10_000_000_000_000_000_000_000_000_000_000_000_000
        );
    }
}
