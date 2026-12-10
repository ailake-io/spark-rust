//! `DataFrame.rollup`/`cube`/`groupingSets` com os exemplos da documentação do
//! PySpark 4.3 (`Aggregate` com `GroupType` ROLLUP/CUBE/GROUPING_SETS).

use datafusion::arrow::array::StringArray;
use engine_connect::{ConnectSession, proto};
use proto::aggregate::GroupType;
use proto::expression::ExprType;

const PEOPLE: &str =
    "SELECT * FROM VALUES (CAST(2 AS BIGINT), 'Alice'), (5, 'Bob') AS t(age, name)";

fn relation(rel_type: proto::relation::RelType) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(rel_type),
    }
}

fn column(name: &str) -> proto::Expression {
    proto::Expression {
        expr_type: Some(ExprType::UnresolvedAttribute(
            proto::expression::UnresolvedAttribute {
                unparsed_identifier: name.into(),
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

fn function(name: &str, arguments: Vec<proto::Expression>) -> proto::Expression {
    proto::Expression {
        expr_type: Some(ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.into(),
                arguments,
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

fn aggregate(
    group_type: GroupType,
    grouping: &[&str],
    sets: &[&[&str]],
    aggregates: Vec<proto::Expression>,
) -> proto::Relation {
    relation(proto::relation::RelType::Aggregate(Box::new(
        proto::Aggregate {
            input: Some(Box::new(relation(proto::relation::RelType::Sql(
                proto::Sql {
                    query: PEOPLE.into(),
                    ..Default::default()
                },
            )))),
            group_type: group_type as i32,
            grouping_expressions: grouping.iter().map(|name| column(name)).collect(),
            aggregate_expressions: aggregates,
            pivot: None,
            grouping_sets: sets
                .iter()
                .map(|set| proto::aggregate::GroupingSets {
                    grouping_set: set.iter().map(|name| column(name)).collect(),
                })
                .collect(),
        },
    )))
}

fn order_by(input: proto::Relation, columns: &[&str]) -> proto::Relation {
    relation(proto::relation::RelType::Sort(Box::new(proto::Sort {
        input: Some(Box::new(input)),
        order: columns
            .iter()
            .map(|name| proto::expression::SortOrder {
                child: Some(Box::new(column(name))),
                direction: proto::expression::sort_order::SortDirection::Ascending as i32,
                null_ordering: proto::expression::sort_order::NullOrdering::SortNullsFirst as i32,
            })
            .collect(),
        is_global: Some(true),
    })))
}

async fn show(input: proto::Relation) -> String {
    let root = relation(proto::relation::RelType::ShowString(Box::new(
        proto::ShowString {
            input: Some(Box::new(input)),
            num_rows: 20,
            truncate: 20,
            vertical: false,
        },
    )));
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(root)),
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .value(0)
        .to_owned()
}

#[tokio::test]
async fn rollup_matches_pyspark_docstring() {
    // df.rollup("name").agg(count("age")).orderBy("name").show()
    assert_eq!(
        show(order_by(
            aggregate(
                GroupType::Rollup,
                &["name"],
                &[],
                vec![function("count", vec![column("age")])],
            ),
            &["name"],
        ))
        .await,
        "+-----+----------+\n| name|count(age)|\n+-----+----------+\n| NULL|         2|\n|Alice|         1|\n|  Bob|         1|\n+-----+----------+\n"
    );
}

#[tokio::test]
async fn cube_matches_pyspark_docstring() {
    // df.cube("name", df.age).count().orderBy("name", "age").show()
    let count = proto::Expression {
        expr_type: Some(ExprType::Alias(Box::new(proto::expression::Alias {
            expr: Some(Box::new(function(
                "count",
                vec![proto::Expression {
                    expr_type: Some(ExprType::Literal(proto::expression::Literal {
                        literal_type: Some(proto::expression::literal::LiteralType::Integer(1)),
                        ..Default::default()
                    })),
                    ..Default::default()
                }],
            ))),
            name: vec!["count".into()],
            metadata: None,
        }))),
        ..Default::default()
    };
    assert_eq!(
        show(order_by(
            aggregate(GroupType::Cube, &["name", "age"], &[], vec![count]),
            &["name", "age"],
        ))
        .await,
        "+-----+----+-----+\n| name| age|count|\n+-----+----+-----+\n| NULL|NULL|    2|\n| NULL|   2|    1|\n| NULL|   5|    1|\n|Alice|NULL|    1|\n|Alice|   2|    1|\n|  Bob|NULL|    1|\n|  Bob|   5|    1|\n+-----+----+-----+\n"
    );
}

#[tokio::test]
async fn grouping_sets_aggregate_each_set() {
    // df.groupingSets([["name"], []], "name").agg(sum("age")).orderBy("name").show()
    assert_eq!(
        show(order_by(
            aggregate(
                GroupType::GroupingSets,
                &["name"],
                &[&["name"], &[]],
                vec![function("sum", vec![column("age")])],
            ),
            &["name"],
        ))
        .await,
        "+-----+--------+\n| name|sum(age)|\n+-----+--------+\n| NULL|       7|\n|Alice|       2|\n|  Bob|       5|\n+-----+--------+\n"
    );
}
