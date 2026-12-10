//! `DataFrame.show` (relação `ShowString`) e `printSchema` (`AnalyzePlan.TreeString`)
//! com o formato de `Dataset.showString`/`StructType.treeString` do Spark 4.3.

use std::sync::Arc;

use datafusion::arrow::array::{Array, Int32Array, Int64Array, ListArray, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};

const PEOPLE: &str = "SELECT * FROM VALUES (14, 'Tom'), (23, 'Alice'), (16, 'Bob') AS t(age, name)";

fn sql(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn plan(root: proto::Relation) -> proto::Plan {
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(root)),
    }
}

async fn show(query: &str, num_rows: i32, truncate: i32, vertical: bool) -> String {
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::ShowString(Box::new(
            proto::ShowString {
                input: Some(Box::new(sql(query))),
                num_rows,
                truncate,
                vertical,
            },
        ))),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan(relation)),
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
async fn show_matches_spark_docstring_examples() {
    assert_eq!(
        show(PEOPLE, 20, 20, false).await,
        "+---+-----+\n|age| name|\n+---+-----+\n| 14|  Tom|\n| 23|Alice|\n| 16|  Bob|\n+---+-----+\n"
    );
    assert_eq!(
        show(PEOPLE, 1, 20, false).await,
        "+---+----+\n|age|name|\n+---+----+\n| 14| Tom|\n+---+----+\nonly showing top 1 row"
    );
    assert_eq!(
        show(PEOPLE, 2, 20, false).await,
        "+---+-----+\n|age| name|\n+---+-----+\n| 14|  Tom|\n| 23|Alice|\n+---+-----+\nonly showing top 2 rows"
    );
    assert_eq!(
        show(PEOPLE, 20, 3, false).await,
        "+---+----+\n|age|name|\n+---+----+\n| 14| Tom|\n| 23| Ali|\n| 16| Bob|\n+---+----+\n"
    );
    assert_eq!(
        show(PEOPLE, 20, 0, false).await,
        "+---+-----+\n|age|name |\n+---+-----+\n|14 |Tom  |\n|23 |Alice|\n|16 |Bob  |\n+---+-----+\n"
    );
    assert_eq!(
        show(PEOPLE, 20, 20, true).await,
        "-RECORD 0-----\n age  | 14    \n name | Tom   \n-RECORD 1-----\n age  | 23    \n name | Alice \n-RECORD 2-----\n age  | 16    \n name | Bob   \n"
    );
    assert_eq!(
        show(&format!("{PEOPLE} WHERE age > 99"), 20, 20, true).await,
        "(0 rows)"
    );
    // truncate >= 4 corta em truncate-3 e acrescenta "...".
    assert_eq!(
        show("SELECT 'abcdefgh' AS s", 20, 5, false).await,
        "+-----+\n|    s|\n+-----+\n|ab...|\n+-----+\n"
    );
}

#[tokio::test]
async fn show_uses_spark_pretty_strings() {
    let output = show(
        "SELECT CAST(NULL AS INT) AS a, array(1, 2) AS b, named_struct('x', 1, 'y', 'a') AS c, \
         map('k', 1) AS d, CAST(1.0 AS DOUBLE) AS e, CAST(1e10 AS DOUBLE) AS f, X'01FF' AS g, DATE'2024-01-02' AS h, \
         CAST(0.1 AS FLOAT) AS i, CAST(1e-4 AS DOUBLE) AS j, CAST(123456789 AS DOUBLE) AS k, CAST(1234567 AS DOUBLE) AS l",
        20,
        20,
        false,
    )
    .await;
    let lines = output.lines().collect::<Vec<_>>();
    assert_eq!(
        lines[3],
        "|NULL|[1, 2]|{1, a}|{k -> 1}|1.0|1.0E10|[01 FF]|2024-01-02|0.1|1.0E-4|1.23456789E8|1234567.0|"
    );
}

/// `LocalRelation` com schema Arrow explícito (nulidade controlada).
fn local_relation(batch: &RecordBatch) -> proto::Relation {
    let mut data = Vec::new();
    {
        let mut writer =
            datafusion::arrow::ipc::writer::StreamWriter::try_new(&mut data, &batch.schema())
                .unwrap();
        writer.write(batch).unwrap();
        writer.finish().unwrap();
    }
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::LocalRelation(
            proto::LocalRelation {
                data: Some(data),
                schema: None,
            },
        )),
    }
}

#[tokio::test]
async fn print_schema_matches_spark_tree_string() {
    let element = Arc::new(Field::new("item", DataType::Int32, true));
    let schema = Arc::new(Schema::new(vec![
        Field::new("age", DataType::Int64, true),
        Field::new("name", DataType::Utf8, false),
        Field::new("arr", DataType::List(element), true),
        Field::new(
            "s",
            DataType::Struct(vec![Field::new("x", DataType::Int32, false)].into()),
            true,
        ),
    ]));
    let structs = datafusion::arrow::array::StructArray::from(vec![(
        Arc::new(Field::new("x", DataType::Int32, false)),
        Arc::new(Int32Array::from(vec![1])) as Arc<dyn Array>,
    )]);
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![14])),
            Arc::new(StringArray::from(vec!["Tom"])),
            Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                Some(vec![Some(1)]),
            ])),
            Arc::new(structs),
        ],
    )
    .unwrap();
    let session = ConnectSession::new();
    let relation = plan(local_relation(&batch));
    assert_eq!(
        session
            .analyze_plan_tree_string(&relation, None)
            .await
            .unwrap(),
        "root\n |-- age: long (nullable = true)\n |-- name: string (nullable = false)\n |-- arr: array (nullable = true)\n |    |-- element: integer (containsNull = true)\n |-- s: struct (nullable = true)\n |    |-- x: integer (nullable = false)\n"
    );
    assert_eq!(
        session
            .analyze_plan_tree_string(&relation, Some(1))
            .await
            .unwrap(),
        "root\n |-- age: long (nullable = true)\n |-- name: string (nullable = false)\n |-- arr: array (nullable = true)\n |-- s: struct (nullable = true)\n"
    );
    let map = session
        .analyze_plan_tree_string(&plan(sql("SELECT map('k', 1) AS m")), None)
        .await
        .unwrap();
    assert!(
        map.starts_with("root\n |-- m: map (nullable = ")
            && map.contains(
                "\n |    |-- key: string\n |    |-- value: integer (valueContainsNull = "
            ),
        "{map}"
    );
}
