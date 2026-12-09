use engine_core::{AggregateExpr, DataSet, Expr, JoinType, LogicalPlan, Row, SortOrder, Value};
use engine_rdd::Rdd;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let input = DataSet::new(
        vec!["name".into(), "score".into()],
        vec![
            Row(vec![Value::String("Ada".into()), Value::Int(98)]),
            Row(vec![Value::String("Linus".into()), Value::Int(75)]),
            Row(vec![Value::String("Grace".into()), Value::Int(91)]),
        ],
    )?;

    let plan = LogicalPlan::values(input)
        .filter(Expr::Gt(
            Box::new(Expr::Column("score".into())),
            Box::new(Expr::Literal(Value::Int(80))),
        ))
        .sort_by(vec![SortOrder::desc(Expr::Column("score".into()))])
        .project(vec![
            ("student".into(), Expr::Column("name".into())),
            ("score".into(), Expr::Column("score".into())),
        ]);

    let result = plan.execute()?;
    println!("{:?}", result.columns());
    for row in result.rows() {
        println!("{:?}", row.0);
    }

    let grouped = LogicalPlan::values(DataSet::new(
        vec!["team".into(), "points".into()],
        vec![
            Row(vec![Value::String("Rust".into()), Value::Int(12)]),
            Row(vec![Value::String("Rust".into()), Value::Int(9)]),
            Row(vec![Value::String("Arrow".into()), Value::Int(15)]),
        ],
    )?)
    .aggregate(
        vec![("team".into(), Expr::Column("team".into()))],
        vec![
            ("games".into(), AggregateExpr::count_all()),
            (
                "total_points".into(),
                AggregateExpr::sum(Expr::Column("points".into())),
            ),
        ],
    )
    .execute()?;

    println!("Grouped result:");
    for row in grouped.rows() {
        println!("{:?}", row.0);
    }

    let attendance = DataSet::new(
        vec!["student".into(), "class".into()],
        vec![
            Row(vec![Value::String("Ada".into()), Value::String("A".into())]),
            Row(vec![
                Value::String("Grace".into()),
                Value::String("B".into()),
            ]),
        ],
    )?;
    let joined = LogicalPlan::values(attendance)
        .join(
            LogicalPlan::values(DataSet::new(
                vec!["student".into(), "score".into()],
                vec![
                    Row(vec![Value::String("Ada".into()), Value::Int(98)]),
                    Row(vec![Value::String("Linus".into()), Value::Int(75)]),
                ],
            )?),
            vec![("student".into(), "student".into())],
            JoinType::Left,
        )
        .execute()?;
    println!("Left join result:");
    for row in joined.rows() {
        println!("{:?}", row.0);
    }

    let native_rdd = Rdd::parallelize(vec![1, 2, 3, 4, 5, 6], 3)?
        .map(|value| value * 10)
        .filter(|value| value % 20 == 0);
    println!("Native RDD result: {:?}", native_rdd.collect()?);

    let totals = Rdd::parallelize(vec![("rust", 2), ("spark", 3), ("rust", 5)], 2)?
        .reduce_by_key(|left, right| left + right);
    println!("Native reduceByKey result: {:?}", totals.collect()?);
    Ok(())
}
