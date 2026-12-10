use datafusion::arrow::array::{Array, Int64Array, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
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

fn set_operation(left: &str, right: &str, set_op_type: i32, all: bool) -> proto::Plan {
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::SetOp(Box::new(
                proto::SetOperation {
                    left_input: Some(Box::new(sql_relation(left))),
                    right_input: Some(Box::new(sql_relation(right))),
                    set_op_type,
                    is_all: Some(all),
                    by_name: Some(false),
                    allow_missing_columns: Some(false),
                },
            ))),
        })),
    }
}

async fn execute(left: &str, right: &str, set_op_type: i32, all: bool) -> Vec<RecordBatch> {
    let session = ConnectSession::new();
    session
        .sql_session()
        .set_spark_config("spark.sql.session.timeZone", "UTC")
        .expect("UTC session timezone should be configurable");
    session
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(set_operation(left, right, set_op_type, all)),
            ..Default::default()
        })
        .await
        .expect("native Connect set operation should execute with Spark common types")
}

fn timestamps(batches: &[RecordBatch]) -> Vec<i64> {
    let mut values = Vec::new();
    for batch in batches {
        assert_eq!(batch.num_columns(), 1);
        assert_eq!(batch.schema().field(0).name(), "k");
        assert!(
            matches!(
                batch.column(0).data_type(),
                DataType::Timestamp(TimeUnit::Microsecond, _)
            ),
            "DATE/TIMESTAMP set operation returned {:?}; expected Spark TIMESTAMP as microseconds",
            batch.column(0).data_type()
        );
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("DATE/TIMESTAMP set operations should output TIMESTAMP");
        values.extend((0..batch.num_rows()).map(|row| column.value(row)));
    }
    values.sort_unstable();
    values
}

#[tokio::test]
async fn date_and_timestamp_set_operations_widen_to_timestamp_for_all_variants() {
    let union = execute(
        "SELECT CAST('2020-01-01' AS DATE) AS k",
        "SELECT CAST('2020-01-02 00:00:00' AS TIMESTAMP) AS other_key",
        2,
        true,
    )
    .await;
    assert_eq!(
        timestamps(&union),
        [1_577_836_800_000_000, 1_577_923_200_000_000]
    );

    let reverse_union = execute(
        "SELECT CAST('2020-01-02 00:00:00' AS TIMESTAMP) AS k",
        "SELECT CAST('2020-01-01' AS DATE) AS other_key",
        2,
        true,
    )
    .await;
    assert_eq!(
        timestamps(&reverse_union),
        [1_577_836_800_000_000, 1_577_923_200_000_000]
    );

    let intersection = execute(
        "SELECT CAST('2020-01-01' AS DATE) AS k UNION ALL SELECT CAST('2020-01-01' AS DATE) AS k",
        "SELECT CAST('2020-01-01 00:00:00' AS TIMESTAMP) AS other_key",
        1,
        true,
    )
    .await;
    assert_eq!(timestamps(&intersection), [1_577_836_800_000_000]);

    let difference = execute(
        "SELECT CAST('2020-01-01' AS DATE) AS k UNION ALL SELECT CAST('2020-01-01' AS DATE) AS k UNION ALL SELECT CAST('2020-01-02' AS DATE) AS k",
        "SELECT CAST('2020-01-01 00:00:00' AS TIMESTAMP) AS other_key",
        3,
        true,
    )
    .await;
    assert_eq!(
        timestamps(&difference),
        [1_577_836_800_000_000, 1_577_923_200_000_000]
    );
}

#[tokio::test]
async fn untyped_null_coerces_to_numeric_common_type_for_union_and_except_all() {
    let union = execute(
        "SELECT NULL AS k",
        "SELECT CAST(9 AS BIGINT) AS other_key",
        2,
        true,
    )
    .await;
    assert_eq!(union.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    let mut union_values = Vec::new();
    for batch in &union {
        assert_eq!(batch.column(0).data_type(), &DataType::Int64);
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("NULL should be cast to BIGINT for UNION");
        union_values.extend(
            (0..batch.num_rows()).map(|row| (!values.is_null(row)).then(|| values.value(row))),
        );
    }
    union_values.sort_unstable();
    assert_eq!(union_values, [None, Some(9)]);

    let difference = execute(
        "SELECT NULL AS k UNION ALL SELECT CAST(9 AS BIGINT) AS k",
        "SELECT CAST(NULL AS BIGINT) AS other_key",
        3,
        true,
    )
    .await;
    assert_eq!(
        difference.iter().map(RecordBatch::num_rows).sum::<usize>(),
        1
    );
    let batch = &difference[0];
    assert_eq!(batch.column(0).data_type(), &DataType::Int64);
    let values = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("EXCEPT ALL should preserve BIGINT after typed NULL coercion");
    assert_eq!(values.value(0), 9);
}
