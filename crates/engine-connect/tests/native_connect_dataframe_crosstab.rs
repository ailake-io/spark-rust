use datafusion::arrow::array::{Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use engine_connect::{ConnectSession, proto};
use std::sync::Arc;

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn crosstab(input: proto::Relation, col1: &str, col2: &str) -> proto::Plan {
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Crosstab(Box::new(
                proto::StatCrosstab {
                    input: Some(Box::new(input)),
                    col1: col1.to_owned(),
                    col2: col2.to_owned(),
                },
            ))),
        })),
    }
}

async fn execute(
    session: &ConnectSession,
    input: proto::Relation,
    col1: &str,
    col2: &str,
) -> Result<Vec<RecordBatch>, engine_connect::ConnectError> {
    session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(crosstab(input, col1, col2)),
            ..Default::default()
        })
        .await
}

#[tokio::test]
async fn crosstab_sorts_values_and_builds_the_spark_frequency_matrix() {
    let session = ConnectSession::new();
    let input = sql_relation(
        "SELECT * FROM (VALUES (1, 11), (1, 11), (3, 10), (4, 8), (4, 8)) AS t(c1, c2)",
    );
    let batches = execute(&session, input, "c1", "c2")
        .await
        .expect("crosstab should compute pair counts");
    let batch = &batches[0];

    assert_eq!(
        batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["c1_c2", "10", "11", "8"]
    );
    let row_values = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("first column contains the distinct c1 values");
    assert_eq!(
        (0..row_values.len())
            .map(|row| row_values.value(row))
            .collect::<Vec<_>>(),
        ["1", "3", "4"]
    );

    let counts = batch
        .columns()
        .iter()
        .skip(1)
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("crosstab counts are BIGINT")
        })
        .collect::<Vec<_>>();
    assert_eq!(counts[0].values(), &[0, 1, 0]);
    assert_eq!(counts[1].values(), &[2, 0, 0]);
    assert_eq!(counts[2].values(), &[0, 0, 2]);
}

#[tokio::test]
async fn crosstab_preserves_null_rows_and_removes_backticks_from_pivot_names() {
    let session = ConnectSession::new();
    let input = sql_relation(
        "SELECT * FROM (VALUES \
            ('r`1', 'c`x'), ('r`1', CAST(NULL AS STRING)), \
            (CAST(NULL AS STRING), 'c`x'), \
            (CAST(NULL AS STRING), CAST(NULL AS STRING)) \
         ) AS t(left_key, right_key)",
    );
    let batches = execute(&session, input, "left_key", "right_key")
        .await
        .expect("NULL values should participate in the crosstab");
    let batch = &batches[0];

    assert_eq!(
        batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["left_key_right_key", "cx", "null"]
    );
    let row_values = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("crosstab row keys are strings");
    assert_eq!(
        (0..row_values.len())
            .map(|row| row_values.value(row))
            .collect::<Vec<_>>(),
        ["null", "r`1"]
    );

    let cx = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("pivot count is BIGINT");
    let null = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("NULL pivot count is BIGINT");
    assert_eq!(cx.values(), &[1, 1]);
    assert_eq!(null.values(), &[1, 1]);
}

#[tokio::test]
async fn crosstab_stringifies_numeric_values_as_spark_column_names() {
    let session = ConnectSession::new();
    let input = sql_relation(
        "SELECT * FROM (VALUES (1, CAST(1.5 AS DOUBLE)), (1, CAST(2.0 AS DOUBLE)), (2, CAST(1.5 AS DOUBLE))) AS t(id, measure)",
    );
    let batches = execute(&session, input, "id", "measure")
        .await
        .expect("numeric columns should be cast to STRING");
    let batch = &batches[0];

    assert_eq!(
        batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["id_measure", "1.5", "2.0"]
    );
    let row_values = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("integer keys should be STRING");
    assert_eq!(
        (0..row_values.len())
            .map(|row| row_values.value(row))
            .collect::<Vec<_>>(),
        ["1", "2"]
    );
}

#[tokio::test]
async fn crosstab_rejects_more_than_spark_default_pivot_values() {
    let session = ConnectSession::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("row_key", DataType::Utf8, false),
        Field::new("column_key", DataType::Utf8, false),
    ]));
    let rows = 10_001;
    let row_values = StringArray::from(vec!["one"; rows]);
    let column_values = (0..rows)
        .map(|index| format!("value_{index:05}"))
        .collect::<Vec<_>>();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(row_values),
            Arc::new(StringArray::from(column_values)),
        ],
    )
    .expect("10,001-row crosstab input should be a valid batch");
    session
        .register_batch("crosstab_limit_input", batch)
        .expect("register compact crosstab input");
    let input = sql_relation("SELECT row_key, column_key FROM crosstab_limit_input");

    let error = execute(&session, input, "row_key", "column_key")
        .await
        .expect_err("Spark's default crosstab pivot limit is 10,000");
    assert!(
        error.to_string().contains("10000 distinct values"),
        "unexpected crosstab limit error: {error}"
    );
}
