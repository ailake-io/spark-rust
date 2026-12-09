use std::collections::BTreeSet;

use datafusion::arrow::array::{Array, Int32Array, Int64Array};
use datafusion::arrow::record_batch::RecordBatch;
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

async fn execute(query: &str) -> Result<Vec<RecordBatch>, String> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(query))),
            }),
            ..Default::default()
        })
        .await
        .map_err(|error| error.to_string())
}

type Row = (Option<i32>, Option<i32>, i64, i64, i64);

fn rows(batches: &[RecordBatch]) -> BTreeSet<Row> {
    let mut output = BTreeSet::new();
    for batch in batches {
        assert_eq!(batch.num_columns(), 5);
        assert_eq!(
            batch.schema().field(0).data_type(),
            &datafusion::arrow::datatypes::DataType::Int32
        );
        assert_eq!(
            batch.schema().field(1).data_type(),
            &datafusion::arrow::datatypes::DataType::Int32
        );
        for column in 2..5 {
            assert_eq!(
                batch.schema().field(column).data_type(),
                &datafusion::arrow::datatypes::DataType::Int64
            );
        }
        let a = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let b = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let implicit_id = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let explicit_id = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let count = batch
            .column(4)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        output.extend((0..batch.num_rows()).map(|index| {
            (
                (!a.is_null(index)).then(|| a.value(index)),
                (!b.is_null(index)).then(|| b.value(index)),
                implicit_id.value(index),
                explicit_id.value(index),
                count.value(index),
            )
        }));
    }
    output
}

#[tokio::test]
async fn connect_grouping_id_matches_spark_grouping_set_bits() {
    let batches = execute(
        "SELECT a, b, grouping_id() AS implicit_id, grouping_id(a, b) AS explicit_id, count(*) AS n \
         FROM VALUES (1, 10), (1, 20), (2, 10) AS t(a, b) \
         GROUP BY GROUPING SETS ((a, b), (a), (b), ())",
    )
    .await
    .expect("Connect SQL relation should execute native grouping_id");

    let actual = rows(&batches);
    let expected = [
        (Some(1), Some(10), 0, 0, 1),
        (Some(1), Some(20), 0, 0, 1),
        (Some(2), Some(10), 0, 0, 1),
        (Some(1), None, 1, 1, 2),
        (Some(2), None, 1, 1, 1),
        (None, Some(10), 2, 2, 2),
        (None, Some(20), 2, 2, 1),
        (None, None, 3, 3, 3),
    ]
    .into_iter()
    .collect::<BTreeSet<_>>();
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn connect_grouping_id_rejects_invalid_columns_and_regular_group_by() {
    for query in [
        "SELECT grouping_id(a) FROM VALUES (1, 2) AS t(a, b) GROUP BY CUBE(a, b)",
        "SELECT grouping_id(b, a) FROM VALUES (1, 2) AS t(a, b) GROUP BY CUBE(a, b)",
        "SELECT grouping_id(a) FROM VALUES (1) AS t(a) GROUP BY a",
    ] {
        let error = execute(query)
            .await
            .expect_err("Spark Connect should reject invalid grouping_id usage");
        assert!(error.contains("grouping_id"), "{error}");
    }
}
