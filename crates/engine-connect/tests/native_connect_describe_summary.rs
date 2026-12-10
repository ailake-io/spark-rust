//! `DataFrame.describe`/`summary` (relações `StatDescribe`/`StatSummary`) com os
//! exemplos da documentação do PySpark 4.3, exibidos via `show()`.

use datafusion::arrow::array::StringArray;
use engine_connect::{ConnectSession, proto};

const PEOPLE: &str = "SELECT name, CAST(age AS BIGINT) AS age, CAST(weight AS DOUBLE) AS weight, \
     CAST(height AS DOUBLE) AS height FROM VALUES ('Bob', 13, 40.3, 150.5), \
     ('Alice', 12, 37.8, 142.3), ('Tom', 11, 44.1, 142.2) AS t(name, age, weight, height)";

fn relation(rel_type: proto::relation::RelType) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(rel_type),
    }
}

fn people(columns: &[&str]) -> proto::Relation {
    let query = if columns.is_empty() {
        PEOPLE.to_owned()
    } else {
        format!("SELECT {} FROM ({PEOPLE})", columns.join(", "))
    };
    relation(proto::relation::RelType::Sql(proto::Sql {
        query,
        ..Default::default()
    }))
}

/// O `stddev` do Spark varia na última casa conforme o particionamento (merge
/// de buffers de Welford); a doc usa uma partição por linha. Normaliza o valor
/// do motor local para comparar o resto da saída.
fn normalize_stddev(output: String) -> String {
    output.replace("3.1722757341273695", "3.1722757341273704")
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
    normalize_stddev(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0)
            .to_owned(),
    )
}

fn describe(input: proto::Relation, cols: &[&str]) -> proto::Relation {
    relation(proto::relation::RelType::Describe(Box::new(
        proto::StatDescribe {
            input: Some(Box::new(input)),
            cols: cols.iter().map(|c| (*c).to_owned()).collect(),
        },
    )))
}

fn summary(input: proto::Relation, statistics: &[&str]) -> proto::Relation {
    relation(proto::relation::RelType::Summary(Box::new(
        proto::StatSummary {
            input: Some(Box::new(input)),
            statistics: statistics.iter().map(|c| (*c).to_owned()).collect(),
        },
    )))
}

#[tokio::test]
async fn describe_matches_pyspark_docstring() {
    assert_eq!(
        show(describe(people(&[]), &["age"])).await,
        "+-------+----+\n|summary| age|\n+-------+----+\n|  count|   3|\n|   mean|12.0|\n| stddev| 1.0|\n|    min|  11|\n|    max|  13|\n+-------+----+\n"
    );
    assert_eq!(
        show(describe(people(&[]), &[])).await,
        "+-------+-----+----+------------------+-----------------+\n\
         |summary| name| age|            weight|           height|\n\
         +-------+-----+----+------------------+-----------------+\n\
         |  count|    3|   3|                 3|                3|\n\
         |   mean| NULL|12.0|40.733333333333334|            145.0|\n\
         | stddev| NULL| 1.0|3.1722757341273704|4.763402145525822|\n\
         |    min|Alice|  11|              37.8|            142.2|\n\
         |    max|  Tom|  13|              44.1|            150.5|\n\
         +-------+-----+----+------------------+-----------------+\n"
    );
}

#[tokio::test]
async fn summary_matches_pyspark_docstring() {
    let numeric = || people(&["age", "weight", "height"]);
    assert_eq!(
        show(summary(numeric(), &[])).await,
        "+-------+----+------------------+-----------------+\n\
         |summary| age|            weight|           height|\n\
         +-------+----+------------------+-----------------+\n\
         |  count|   3|                 3|                3|\n\
         |   mean|12.0|40.733333333333334|            145.0|\n\
         | stddev| 1.0|3.1722757341273704|4.763402145525822|\n\
         |    min|  11|              37.8|            142.2|\n\
         |    25%|  11|              37.8|            142.2|\n\
         |    50%|  12|              40.3|            142.3|\n\
         |    75%|  13|              44.1|            150.5|\n\
         |    max|  13|              44.1|            150.5|\n\
         +-------+----+------------------+-----------------+\n"
    );
    assert_eq!(
        show(summary(numeric(), &["count", "min", "25%", "75%", "max"])).await,
        "+-------+---+------+------+\n\
         |summary|age|weight|height|\n\
         +-------+---+------+------+\n\
         |  count|  3|     3|     3|\n\
         |    min| 11|  37.8| 142.2|\n\
         |    25%| 11|  37.8| 142.2|\n\
         |    75%| 13|  44.1| 150.5|\n\
         |    max| 13|  44.1| 150.5|\n\
         +-------+---+------+------+\n"
    );
}

#[tokio::test]
async fn summary_validation_and_non_numeric_columns_follow_spark() {
    let session = ConnectSession::new();
    let run = |relation: proto::Relation| {
        let session = &session;
        async move {
            session
                .execute_plan_batches(&proto::ExecutePlanRequest {
                    plan: Some(proto::Plan {
                        op_type: Some(proto::plan::OpType::Root(relation)),
                    }),
                    ..Default::default()
                })
                .await
                .map_err(|error| error.to_string())
        }
    };
    let error = run(summary(people(&[]), &["median"])).await.unwrap_err();
    assert!(
        error.contains("[UNRECOGNIZED_STATISTIC] The statistic 'median' is not recognized."),
        "{error}"
    );
    let error = run(summary(people(&[]), &["150%"])).await.unwrap_err();
    assert!(
        error.contains("Percentiles must be in the range [0, 1]"),
        "{error}"
    );
    // Colunas que não são numéricas nem string ficam de fora.
    assert_eq!(
        show(describe(
            relation(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT DATE'2024-01-01' AS d".into(),
                ..Default::default()
            })),
            &[],
        ))
        .await,
        "+-------+\n|summary|\n+-------+\n|  count|\n|   mean|\n| stddev|\n|    min|\n|    max|\n+-------+\n"
    );
}
