use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

// Spark merges partial aggregates in partition order, so order-sensitive
// aggregates over a multi-partition range keep the rows' order.
#[tokio::test]
async fn order_sensitive_aggregates_merge_in_partition_order() {
    let session = NativeSession::new();
    for _ in 0..5 {
        let batches = session
            .sql("SELECT k, collect_list(id), first(id), last(id) FROM (SELECT id, id % 2 AS k FROM range(0, 10, 1, 4)) GROUP BY k ORDER BY k")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let rows = batches
            .iter()
            .flat_map(|batch| {
                (0..batch.num_rows()).map(move |row| {
                    (1..4)
                        .map(|column| array_value_to_string(batch.column(column), row).unwrap())
                        .collect::<Vec<_>>()
                        .join(" ")
                })
            })
            .collect::<Vec<_>>();
        assert_eq!(rows, ["[0, 2, 4, 6, 8] 0 8", "[1, 3, 5, 7, 9] 1 9"]);
    }
}
