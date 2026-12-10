//! Auditoria das APIs de DataFrame com os exemplos da documentação do PySpark
//! 4.3: count/head (Aggregate e Limit enviados pelo cliente), alias, withColumns,
//! withColumnsRenamed, unpivot, to(schema) e freqItems.

use datafusion::arrow::array::{Array, ListArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};
use proto::expression::{ExprType, Literal, literal::LiteralType};

fn relation(rel_type: proto::relation::RelType) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(rel_type),
    }
}

fn sql(query: &str) -> proto::Relation {
    relation(proto::relation::RelType::Sql(proto::Sql {
        query: query.into(),
        ..Default::default()
    }))
}

fn expression(expr_type: ExprType) -> proto::Expression {
    proto::Expression {
        expr_type: Some(expr_type),
        ..Default::default()
    }
}

fn column(name: &str) -> proto::Expression {
    expression(ExprType::UnresolvedAttribute(
        proto::expression::UnresolvedAttribute {
            unparsed_identifier: name.into(),
            ..Default::default()
        },
    ))
}

fn integer(value: i32) -> proto::Expression {
    expression(ExprType::Literal(Literal {
        literal_type: Some(LiteralType::Integer(value)),
        ..Default::default()
    }))
}

fn function(name: &str, arguments: Vec<proto::Expression>) -> proto::Expression {
    expression(ExprType::UnresolvedFunction(
        proto::expression::UnresolvedFunction {
            function_name: name.into(),
            arguments,
            ..Default::default()
        },
    ))
}

fn alias(expr: proto::Expression, name: &str) -> proto::expression::Alias {
    proto::expression::Alias {
        expr: Some(Box::new(expr)),
        name: vec![name.into()],
        metadata: None,
    }
}

async fn batches(root: proto::Relation) -> Vec<RecordBatch> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(root)),
            }),
            ..Default::default()
        })
        .await
        .unwrap()
}

async fn show(input: proto::Relation) -> String {
    let output = batches(relation(proto::relation::RelType::ShowString(Box::new(
        proto::ShowString {
            input: Some(Box::new(input)),
            num_rows: 20,
            truncate: 20,
            vertical: false,
        },
    ))))
    .await;
    output[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .value(0)
        .to_owned()
}

const PEOPLE: &str =
    "SELECT * FROM VALUES (CAST(2 AS BIGINT), 'Alice'), (CAST(5 AS BIGINT), 'Bob') AS t(age, name)";

#[tokio::test]
async fn count_and_head_use_client_plans() {
    // DataFrame.count(): groupBy().agg(count(lit(1))) e lê [0][0].
    let count = batches(relation(proto::relation::RelType::Aggregate(Box::new(
        proto::Aggregate {
            input: Some(Box::new(sql(PEOPLE))),
            group_type: proto::aggregate::GroupType::Groupby as i32,
            aggregate_expressions: vec![function("count", vec![integer(1)])],
            ..Default::default()
        },
    ))))
    .await;
    assert_eq!(count[0].schema().field(0).name(), "count(1)");
    assert_eq!(count[0].schema().field(0).data_type(), &DataType::Int64);
    assert_eq!(
        datafusion::arrow::util::pretty::pretty_format_batches(&count)
            .unwrap()
            .to_string()
            .lines()
            .nth(3)
            .unwrap(),
        "| 2        |"
    );
    // head(n)/take(n)/first(): limit(n).collect().
    let head = batches(relation(proto::relation::RelType::Limit(Box::new(
        proto::Limit {
            input: Some(Box::new(sql(PEOPLE))),
            limit: 1,
        },
    ))))
    .await;
    assert_eq!(head.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
}

#[tokio::test]
async fn alias_with_columns_and_renames_match_docstrings() {
    // df.alias("a").select("a.name")
    let aliased = relation(proto::relation::RelType::SubqueryAlias(Box::new(
        proto::SubqueryAlias {
            input: Some(Box::new(sql(PEOPLE))),
            alias: "a".into(),
            qualifier: vec![],
        },
    )));
    let selected = relation(proto::relation::RelType::Project(Box::new(
        proto::Project {
            input: Some(Box::new(aliased)),
            expressions: vec![column("a.name")],
        },
    )));
    assert_eq!(
        show(selected).await,
        "+-----+\n| name|\n+-----+\n|Alice|\n|  Bob|\n+-----+\n"
    );

    // df.withColumns({'age2': df.age + 2, 'age3': df.age + 3})
    let with_columns = relation(proto::relation::RelType::WithColumns(Box::new(
        proto::WithColumns {
            input: Some(Box::new(sql(PEOPLE))),
            aliases: vec![
                alias(function("+", vec![column("age"), integer(2)]), "age2"),
                alias(function("+", vec![column("age"), integer(3)]), "age3"),
            ],
        },
    )));
    assert_eq!(
        show(with_columns.clone()).await,
        "+---+-----+----+----+\n|age| name|age2|age3|\n+---+-----+----+----+\n|  2|Alice|   4|   5|\n|  5|  Bob|   7|   8|\n+---+-----+----+----+\n"
    );

    // df.withColumnsRenamed({'age2': 'age4', 'age3': 'age5'})
    let renamed = relation(proto::relation::RelType::WithColumnsRenamed(Box::new(
        proto::WithColumnsRenamed {
            input: Some(Box::new(with_columns)),
            rename_columns_map: Default::default(),
            renames: vec![
                proto::with_columns_renamed::Rename {
                    col_name: "age2".into(),
                    new_col_name: "age4".into(),
                },
                proto::with_columns_renamed::Rename {
                    col_name: "age3".into(),
                    new_col_name: "age5".into(),
                },
            ],
        },
    )));
    assert_eq!(
        show(renamed).await,
        "+---+-----+----+----+\n|age| name|age4|age5|\n+---+-----+----+----+\n|  2|Alice|   4|   5|\n|  5|  Bob|   7|   8|\n+---+-----+----+----+\n"
    );
}

#[tokio::test]
async fn unpivot_matches_docstring() {
    // df.unpivot("id", ["int", "double"], "var", "val")
    let unpivot = relation(proto::relation::RelType::Unpivot(Box::new(
        proto::Unpivot {
            input: Some(Box::new(sql(
                "SELECT * FROM VALUES (CAST(1 AS BIGINT), CAST(11 AS BIGINT), CAST(1.1 AS DOUBLE)), \
                 (CAST(2 AS BIGINT), CAST(12 AS BIGINT), CAST(1.2 AS DOUBLE)) AS t(id, int, double)",
            ))),
            ids: vec![column("id")],
            values: Some(proto::unpivot::Values {
                values: vec![column("int"), column("double")],
            }),
            variable_column_name: "var".into(),
            value_column_name: "val".into(),
        },
    )));
    assert_eq!(
        show(unpivot).await,
        "+---+------+----+\n| id|   var| val|\n+---+------+----+\n|  1|   int|11.0|\n|  1|double| 1.1|\n|  2|   int|12.0|\n|  2|double| 1.2|\n+---+------+----+\n"
    );
}

#[tokio::test]
async fn to_schema_reorders_and_casts_like_docstring() {
    use proto::data_type::{Kind, StructField};
    let string = || proto::DataType {
        kind: Some(Kind::String(proto::data_type::String::default())),
    };
    // df = createDataFrame([("a", 1)], ["i", "j"]); df.to(StructType([j string, i string]))
    let to = relation(proto::relation::RelType::ToSchema(Box::new(
        proto::ToSchema {
            input: Some(Box::new(sql(
                "SELECT * FROM VALUES ('a', CAST(1 AS BIGINT)) AS t(i, j)",
            ))),
            schema: Some(proto::DataType {
                kind: Some(Kind::Struct(proto::data_type::Struct {
                    fields: ["j", "i"]
                        .map(|name| StructField {
                            name: name.into(),
                            data_type: Some(string()),
                            nullable: true,
                            metadata: None,
                        })
                        .to_vec(),
                    type_variation_reference: 0,
                })),
            }),
        },
    )));
    let output = batches(to.clone()).await;
    let schema = output[0].schema();
    assert_eq!(
        schema
            .fields()
            .iter()
            .map(|field| (field.name().as_str(), field.data_type().clone()))
            .collect::<Vec<_>>(),
        [("j", DataType::Utf8), ("i", DataType::Utf8)]
    );
    assert_eq!(
        show(to).await,
        "+---+---+\n|  j|  i|\n+---+---+\n|  1|  a|\n+---+---+\n"
    );
}

#[tokio::test]
async fn freq_items_returns_frequent_values_per_column() {
    // df = [(1, 11), (1, 11), (3, 10), (4, 8), (4, 8)]; df.freqItems(["c1", "c2"])
    let output = batches(relation(proto::relation::RelType::FreqItems(Box::new(
        proto::StatFreqItems {
            input: Some(Box::new(sql(
                "SELECT CAST(c1 AS BIGINT) AS c1, CAST(c2 AS BIGINT) AS c2 FROM VALUES \
                 (1, 11), (1, 11), (3, 10), (4, 8), (4, 8) AS t(c1, c2)",
            ))),
            cols: vec!["c1".into(), "c2".into()],
            support: None,
        },
    ))))
    .await;
    let schema = output[0].schema();
    assert_eq!(
        schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["c1_freqItems", "c2_freqItems"]
    );
    // A ordem dentro do array depende do mapa interno do Spark; compara o conjunto.
    let sorted = |index: usize| {
        let list = output[0]
            .column(index)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap()
            .value(0);
        let values = datafusion::arrow::compute::cast(&list, &DataType::Int64).unwrap();
        let values = values
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .unwrap();
        let mut values = (0..values.len())
            .map(|i| values.value(i))
            .collect::<Vec<_>>();
        values.sort();
        values
    };
    assert_eq!(sorted(0), [1, 3, 4]);
    assert_eq!(sorted(1), [8, 10, 11]);
}
