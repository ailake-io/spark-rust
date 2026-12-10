use datafusion::arrow::array::{Array, Decimal128Array, Float64Array, Int32Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::ipc::writer::StreamWriter;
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

fn set_op(left: &str, right: &str, set_op_type: i32, all: bool) -> proto::Plan {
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
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(set_op(left, right, set_op_type, all)),
            ..Default::default()
        })
        .await
        .expect("native Connect set operation should execute")
}

fn local_double_relation(values: Vec<f64>) -> proto::Relation {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Float64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Float64Array::from(values)) as _],
    )
    .expect("local float set-op input should match its schema");
    let mut data = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut data, schema.as_ref())
            .expect("Arrow IPC writer should accept the input schema");
        writer.write(&batch).expect("write local set-op input");
        writer.finish().expect("finish local set-op input");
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

fn set_op_relations(
    left: proto::Relation,
    right: proto::Relation,
    set_op_type: i32,
    all: bool,
) -> proto::Plan {
    proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::SetOp(Box::new(
                proto::SetOperation {
                    left_input: Some(Box::new(left)),
                    right_input: Some(Box::new(right)),
                    set_op_type,
                    is_all: Some(all),
                    by_name: Some(false),
                    allow_missing_columns: Some(false),
                },
            ))),
        })),
    }
}

async fn execute_relations(
    left: proto::Relation,
    right: proto::Relation,
    set_op_type: i32,
    all: bool,
) -> Vec<RecordBatch> {
    ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(set_op_relations(left, right, set_op_type, all)),
            ..Default::default()
        })
        .await
        .expect("native Connect set operation should execute")
}

fn values(batches: &[RecordBatch]) -> Vec<Option<i32>> {
    let mut values = Vec::new();
    for batch in batches {
        assert_eq!(batch.num_columns(), 1);
        assert_eq!(batch.schema().field(0).name(), "k");
        assert_eq!(batch.column(0).data_type(), &DataType::Int32);
        assert!(batch.schema().field(0).is_nullable());
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("set operations preserve INT schema");
        values.extend(
            (0..batch.num_rows()).map(|row| (!column.is_null(row)).then(|| column.value(row))),
        );
    }
    values.sort_unstable();
    values
}

fn widened_values(batches: &[RecordBatch]) -> Vec<i64> {
    let mut values = Vec::new();
    for batch in batches {
        assert_eq!(batch.num_columns(), 1);
        assert_eq!(batch.schema().field(0).name(), "k");
        assert_eq!(batch.column(0).data_type(), &DataType::Int64);
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .expect("Spark widens mixed INT/BIGINT set-operation output to BIGINT");
        values.extend((0..batch.num_rows()).map(|row| column.value(row)));
    }
    values.sort_unstable();
    values
}

fn widened_nullable_values(batches: &[RecordBatch]) -> Vec<Option<i64>> {
    let mut values = Vec::new();
    for batch in batches {
        assert_eq!(batch.num_columns(), 1);
        assert_eq!(batch.schema().field(0).name(), "k");
        assert_eq!(batch.column(0).data_type(), &DataType::Int64);
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .expect("Spark widens mixed INT/BIGINT set-operation output to BIGINT");
        values.extend(
            (0..batch.num_rows()).map(|row| (!column.is_null(row)).then(|| column.value(row))),
        );
    }
    values.sort_unstable();
    values
}

fn widened_double_values(batches: &[RecordBatch]) -> Vec<f64> {
    let mut values = Vec::new();
    for batch in batches {
        assert_eq!(batch.num_columns(), 1);
        assert_eq!(batch.schema().field(0).name(), "k");
        assert_eq!(batch.column(0).data_type(), &DataType::Float64);
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("Spark widens mixed INT/DOUBLE set-operation output to DOUBLE");
        values.extend((0..batch.num_rows()).map(|row| column.value(row)));
    }
    values.sort_by(f64::total_cmp);
    values
}

fn widened_decimal_values(batches: &[RecordBatch], precision: u8, scale: i8) -> Vec<i128> {
    let mut values = Vec::new();
    for batch in batches {
        assert_eq!(batch.num_columns(), 1);
        assert_eq!(batch.schema().field(0).name(), "k");
        assert_eq!(
            batch.column(0).data_type(),
            &DataType::Decimal128(precision, scale)
        );
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("Spark widens mixed INT/DECIMAL set-operation output to DECIMAL");
        values.extend((0..batch.num_rows()).map(|row| column.value(row)));
    }
    values.sort_unstable();
    values
}

#[tokio::test]
async fn connect_set_operations_match_spark_duplicate_and_null_semantics() {
    let left =
        "SELECT * FROM VALUES (1), (1), (2), (CAST(NULL AS INT)), (CAST(NULL AS INT)) AS l(k)";
    let right = "SELECT * FROM VALUES (1), (CAST(NULL AS INT)), (CAST(NULL AS INT)), (CAST(NULL AS INT)), (3) AS r(k)";

    // Spark Connect SetOp enum: 1=INTERSECT, 2=UNION, 3=EXCEPT. ALL retains
    // multiplicities; NULL rows compare as equal for the set-operation rules.
    assert_eq!(
        values(&execute(left, right, 2, true).await),
        vec![
            None,
            None,
            None,
            None,
            None,
            Some(1),
            Some(1),
            Some(1),
            Some(2),
            Some(3)
        ]
    );
    assert_eq!(
        values(&execute(left, right, 2, false).await),
        vec![None, Some(1), Some(2), Some(3)]
    );
    assert_eq!(
        values(&execute(left, right, 1, true).await),
        vec![None, None, Some(1)]
    );
    assert_eq!(
        values(&execute(left, right, 1, false).await),
        vec![None, Some(1)]
    );
    assert_eq!(
        values(&execute(left, right, 3, true).await),
        vec![Some(1), Some(2)]
    );
    assert_eq!(values(&execute(left, right, 3, false).await), vec![Some(2)]);
}

#[tokio::test]
async fn connect_set_operations_widen_int_and_bigint_columns_positionally() {
    let int_left = "SELECT CAST(1 AS INT) AS k UNION ALL SELECT CAST(1 AS INT) AS k";
    let bigint_right = "SELECT CAST(7 AS BIGINT) AS other_key";

    assert_eq!(
        widened_values(&execute(int_left, bigint_right, 2, true).await),
        vec![1, 1, 7]
    );

    let intersect_left = "SELECT CAST(1 AS INT) AS k";
    let intersect_right = "SELECT CAST(1 AS BIGINT) AS other_key";
    assert_eq!(
        widened_values(&execute(intersect_left, intersect_right, 1, false).await),
        vec![1]
    );

    let except_left = "SELECT CAST(1 AS INT) AS k UNION ALL SELECT CAST(1 AS INT) AS k UNION ALL SELECT CAST(2 AS INT) AS k";
    let except_right = "SELECT CAST(1 AS BIGINT) AS other_key";
    assert_eq!(
        widened_values(&execute(except_left, except_right, 3, true).await),
        vec![1, 2]
    );

    let intersect_left = "SELECT CAST(1 AS INT) AS k UNION ALL SELECT CAST(1 AS INT) UNION ALL SELECT CAST(NULL AS INT) UNION ALL SELECT CAST(NULL AS INT)";
    let intersect_right = "SELECT CAST(1 AS BIGINT) AS other_key UNION ALL SELECT CAST(NULL AS BIGINT) UNION ALL SELECT CAST(NULL AS BIGINT) UNION ALL SELECT CAST(NULL AS BIGINT)";
    assert_eq!(
        widened_nullable_values(&execute(intersect_left, intersect_right, 1, true).await),
        vec![None, None, Some(1)]
    );

    let except_left = "SELECT CAST(1 AS INT) AS k UNION ALL SELECT CAST(1 AS INT) UNION ALL SELECT CAST(2 AS INT) UNION ALL SELECT CAST(NULL AS INT) UNION ALL SELECT CAST(NULL AS INT)";
    let except_right =
        "SELECT CAST(1 AS BIGINT) AS other_key UNION ALL SELECT CAST(NULL AS BIGINT)";
    assert_eq!(
        widened_nullable_values(&execute(except_left, except_right, 3, true).await),
        vec![None, Some(1), Some(2)]
    );
}

#[tokio::test]
async fn connect_set_operations_widen_int_and_double_columns_positionally() {
    let union_left = "SELECT CAST(1 AS INT) AS k";
    let union_right = "SELECT CAST(2.5 AS DOUBLE) AS other_key";
    assert_eq!(
        widened_double_values(&execute(union_left, union_right, 2, true).await),
        vec![1.0, 2.5]
    );

    let intersect_left = "SELECT CAST(1 AS INT) AS k";
    let intersect_right = "SELECT CAST(1.0 AS DOUBLE) AS other_key";
    assert_eq!(
        widened_double_values(&execute(intersect_left, intersect_right, 1, false).await),
        vec![1.0]
    );

    let except_left = "SELECT CAST(1 AS INT) AS k UNION ALL SELECT CAST(2 AS INT) AS k";
    let except_right = "SELECT CAST(1.0 AS DOUBLE) AS other_key";
    assert_eq!(
        widened_double_values(&execute(except_left, except_right, 3, true).await),
        vec![2.0]
    );
}

#[tokio::test]
async fn connect_set_operations_widen_int_and_decimal_columns_positionally() {
    let union_left = "SELECT CAST(1 AS INT) AS k";
    let union_right = "SELECT CAST(1.25 AS DECIMAL(8, 2)) AS other_key";
    assert_eq!(
        widened_decimal_values(&execute(union_left, union_right, 2, true).await, 12, 2),
        vec![100, 125]
    );

    let intersect_left = "SELECT CAST(1 AS INT) AS k";
    let intersect_right = "SELECT CAST(1.00 AS DECIMAL(8, 2)) AS other_key";
    assert_eq!(
        widened_decimal_values(
            &execute(intersect_left, intersect_right, 1, false).await,
            12,
            2
        ),
        vec![100]
    );

    let except_left = "SELECT CAST(1 AS INT) AS k UNION ALL SELECT CAST(2 AS INT) AS k";
    let except_right = "SELECT CAST(1.00 AS DECIMAL(8, 2)) AS other_key";
    assert_eq!(
        widened_decimal_values(&execute(except_left, except_right, 3, true).await, 12, 2),
        vec![200]
    );
}

#[tokio::test]
async fn connect_set_operations_widen_remaining_spark_numeric_families() {
    let short_left = "SELECT CAST(1 AS SMALLINT) AS k";
    let bigint_right = "SELECT CAST(2 AS BIGINT) AS other_key";
    assert_eq!(
        widened_values(&execute(short_left, bigint_right, 2, true).await),
        vec![1, 2]
    );

    let float_left = "SELECT CAST(1.5 AS FLOAT) AS k";
    let double_right = "SELECT CAST(2.5 AS DOUBLE) AS other_key";
    assert_eq!(
        widened_double_values(&execute(float_left, double_right, 2, true).await),
        vec![1.5, 2.5]
    );

    let bigint_left = "SELECT CAST(1 AS BIGINT) AS k";
    let decimal_right = "SELECT CAST(1.00 AS DECIMAL(8, 2)) AS other_key";
    assert_eq!(
        widened_decimal_values(&execute(bigint_left, decimal_right, 1, true).await, 22, 2),
        vec![100]
    );
}

#[tokio::test]
async fn connect_set_operations_coerce_untyped_null_to_the_other_side_type() {
    let except = execute("SELECT NULL AS k", "SELECT 'x' AS other_key", 3, true).await;
    assert_eq!(except.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let batch = &except[0];
    assert!(matches!(
        batch.column(0).data_type(),
        DataType::Utf8 | DataType::Utf8View
    ));
    assert!(batch.column(0).is_null(0));
}

#[tokio::test]
async fn connect_intersect_except_all_canonicalize_nan_and_signed_zero_keys() {
    let nan_left = f64::from_bits(0x7ff8_0000_0000_0001);
    let nan_right = f64::from_bits(0x7ff8_0000_0000_0002);

    let intersection = execute_relations(
        local_double_relation(vec![nan_left, nan_left, -0.0]),
        local_double_relation(vec![nan_right, 0.0]),
        1,
        true,
    )
    .await;
    let values = intersection
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("INTERSECT ALL should preserve DOUBLE")
                .values()
                .iter()
                .copied()
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(values.len(), 2);
    assert_eq!(values.iter().filter(|value| value.is_nan()).count(), 1);
    assert_eq!(values.iter().filter(|value| **value == 0.0).count(), 1);

    let difference = execute_relations(
        local_double_relation(vec![nan_left, nan_left, -0.0]),
        local_double_relation(vec![nan_right, 0.0]),
        3,
        true,
    )
    .await;
    let values = difference
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("EXCEPT ALL should preserve DOUBLE")
                .values()
                .iter()
                .copied()
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(values.len(), 1);
    assert!(values[0].is_nan());
}

#[tokio::test]
async fn connect_set_operations_widen_decimal_columns_positionally() {
    let union_left = "SELECT CAST(1.23 AS DECIMAL(10, 2)) AS k";
    let union_right = "SELECT CAST(2.5000 AS DECIMAL(8, 4)) AS other_key";
    assert_eq!(
        widened_decimal_values(&execute(union_left, union_right, 2, true).await, 12, 4),
        vec![12_300, 25_000]
    );

    let intersect_left = "SELECT CAST(1.23 AS DECIMAL(10, 2)) AS k";
    let intersect_right = "SELECT CAST(1.2300 AS DECIMAL(8, 4)) AS other_key";
    assert_eq!(
        widened_decimal_values(
            &execute(intersect_left, intersect_right, 1, false).await,
            12,
            4
        ),
        vec![12_300]
    );

    let except_left = "SELECT CAST(1.23 AS DECIMAL(10, 2)) AS k UNION ALL SELECT CAST(2.50 AS DECIMAL(10, 2)) AS k";
    let except_right = "SELECT CAST(1.2300 AS DECIMAL(8, 4)) AS other_key";
    assert_eq!(
        widened_decimal_values(&execute(except_left, except_right, 3, true).await, 12, 4),
        vec![25_000]
    );
}
