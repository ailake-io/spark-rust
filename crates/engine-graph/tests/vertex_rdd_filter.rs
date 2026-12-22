use engine_graph::VertexRDD;
use serde_json::Value;
use std::cell::Cell;
use std::rc::Rc;

fn reference() -> Vec<Value> {
    serde_json::from_str(include_str!("fixtures/vertex_rdd_filter_4_3_0.json")).unwrap()
}

fn pairs(row: &Value, field: &str) -> Vec<(i64, i64)> {
    row[field]
        .as_array()
        .unwrap()
        .iter()
        .map(|pair| (pair[0].as_i64().unwrap(), pair[1].as_i64().unwrap()))
        .collect()
}

#[test]
fn vertex_rdd_filter_matches_spark_and_preserves_partition_metadata() {
    for row in reference() {
        let label = row["case"].as_str().unwrap().to_owned();
        let partitions = row["partitions"].as_u64().unwrap() as usize;
        let source_pairs = pairs(&row, "input");
        let source = VertexRDD::from_pairs(source_pairs.clone(), partitions).unwrap();
        let evaluations = Rc::new(Cell::new(0));
        let seen = evaluations.clone();
        let predicate_label = label.clone();
        let filtered = source.filter(move |id, _value| {
            seen.set(seen.get() + 1);
            match predicate_label.as_str() {
                "even_ids_and_long_extremes" => id % 2 == 0,
                "keep_all" | "empty_four_partitions" => true,
                "keep_none" => false,
                other => panic!("unknown fixture case: {other}"),
            }
        });

        assert_eq!(evaluations.get(), 0, "{label}: filter should be lazy");
        assert_eq!(
            filtered.num_partitions(),
            Some(partitions),
            "{label}: partitions"
        );
        assert_eq!(
            filtered.collect(),
            pairs(&row, "vertices"),
            "{label}: vertices"
        );
        assert_eq!(
            evaluations.get(),
            source_pairs.len(),
            "{label}: predicate calls"
        );
        for (id, _) in pairs(&row, "vertices") {
            assert!(
                filtered.partition_of(id).is_some(),
                "{label}: vertex {id} partition"
            );
        }
    }
}
