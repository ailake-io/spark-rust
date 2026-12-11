use std::collections::BTreeSet;

use datafusion::arrow::array::{Array, Int8Array, Int32Array, Int64Array};
use engine_sql::NativeSession;

type GroupingRow = (Option<i32>, Option<i32>, i8, i8, i64, i64);

async fn grouping_rows(sql: &str) -> BTreeSet<GroupingRow> {
    let batches = NativeSession::new()
        .sql(sql)
        .await
        .expect("grouping SQL should plan")
        .collect()
        .await
        .expect("grouping SQL should execute");
    let mut rows = BTreeSet::new();
    for batch in &batches {
        assert_eq!(batch.num_columns(), 6);
        assert_eq!(
            batch.column(2).data_type(),
            &datafusion::arrow::datatypes::DataType::Int8
        );
        assert_eq!(
            batch.column(3).data_type(),
            &datafusion::arrow::datatypes::DataType::Int8
        );
        assert_eq!(
            batch.column(4).data_type(),
            &datafusion::arrow::datatypes::DataType::Int64
        );
        assert_eq!(
            batch.column(5).data_type(),
            &datafusion::arrow::datatypes::DataType::Int64
        );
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
        let grouping_a = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int8Array>()
            .unwrap();
        let grouping_b = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int8Array>()
            .unwrap();
        let grouping_id = batch
            .column(4)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let explicit_grouping_id = batch
            .column(5)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        rows.extend((0..batch.num_rows()).map(|row| {
            (
                (!a.is_null(row)).then(|| a.value(row)),
                (!b.is_null(row)).then(|| b.value(row)),
                grouping_a.value(row),
                grouping_b.value(row),
                grouping_id.value(row),
                explicit_grouping_id.value(row),
            )
        }));
    }
    rows
}

#[tokio::test]
async fn grouping_matches_spark_bits_and_composes_with_grouping_id() {
    let actual = grouping_rows(
        "SELECT a, b, grouping(a) AS ga, grouping(b) AS gb, grouping_id() AS implicit_id, grouping_id(a, b) AS explicit_id \
         FROM VALUES (1, 10), (1, 20), (2, 10) AS t(a, b) \
         GROUP BY GROUPING SETS ((a, b), (a), (b), ())",
    )
    .await;
    let expected = [
        (Some(1), Some(10), 0, 0, 0, 0),
        (Some(1), Some(20), 0, 0, 0, 0),
        (Some(2), Some(10), 0, 0, 0, 0),
        (Some(1), None, 0, 1, 1, 1),
        (Some(2), None, 0, 1, 1, 1),
        (None, Some(10), 1, 0, 2, 2),
        (None, Some(20), 1, 0, 2, 2),
        (None, None, 1, 1, 3, 3),
    ]
    .into_iter()
    .collect::<BTreeSet<_>>();
    assert_eq!(actual, expected);
}
