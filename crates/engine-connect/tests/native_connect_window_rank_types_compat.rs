use datafusion::arrow::array::{Float64Array, Int32Array};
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

async fn execute(query: &str) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(sql_relation(query))),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect SQL should execute the ranking windows")
}

#[tokio::test]
async fn connect_ranking_windows_match_spark_types_and_partitioned_ties() {
    let query = "SELECT grp, id, row_number() OVER (PARTITION BY grp ORDER BY value NULLS FIRST, id) AS rn, \
                        rank() OVER (PARTITION BY grp ORDER BY value NULLS FIRST) AS r, \
                        dense_rank() OVER (PARTITION BY grp ORDER BY value NULLS FIRST) AS dr, \
                        percent_rank() OVER (PARTITION BY grp ORDER BY value NULLS FIRST) AS pr \
                 FROM VALUES \
                        ('a', 1, CAST(NULL AS INT)), \
                        ('a', 2, 10), ('a', 3, 10), ('a', 4, 20), \
                        ('b', 5, 10) AS t(grp, id, value) \
                 ORDER BY grp, value NULLS FIRST, id";
    let batches = execute(query).await;
    let batch = &batches[0];

    assert_eq!(batch.num_rows(), 5);
    for index in 2..=4 {
        assert_eq!(batch.column(index).data_type(), &DataType::Int32);
    }
    assert_eq!(batch.column(5).data_type(), &DataType::Float64);

    let ids = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let row_numbers = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let ranks = batch
        .column(3)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let dense_ranks = batch
        .column(4)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let percent_ranks = batch
        .column(5)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();

    assert_eq!(ids.values(), &[1, 2, 3, 4, 5]);
    assert_eq!(row_numbers.values(), &[1, 2, 3, 4, 1]);
    assert_eq!(ranks.values(), &[1, 2, 2, 4, 1]);
    assert_eq!(dense_ranks.values(), &[1, 2, 2, 3, 1]);
    assert_eq!(percent_ranks.value(0), 0.0);
    assert_eq!(percent_ranks.value(1), 1.0 / 3.0);
    assert_eq!(percent_ranks.value(2), 1.0 / 3.0);
    assert_eq!(percent_ranks.value(3), 1.0);
    assert_eq!(percent_ranks.value(4), 0.0);
}

#[tokio::test]
async fn connect_ranking_window_types_are_stable_for_empty_input() {
    let batches = execute(
        "SELECT row_number() OVER (ORDER BY value NULLS FIRST) AS rn, \
                rank() OVER (ORDER BY value NULLS FIRST) AS r, \
                dense_rank() OVER (ORDER BY value NULLS FIRST) AS dr, \
                percent_rank() OVER (ORDER BY value NULLS FIRST) AS pr \
         FROM (SELECT CAST(NULL AS INT) AS value WHERE FALSE) t",
    )
    .await;
    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 0);
    for index in 0..3 {
        assert_eq!(batch.column(index).data_type(), &DataType::Int32);
    }
    assert_eq!(batch.column(3).data_type(), &DataType::Float64);
}
