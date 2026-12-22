use engine_graph::{Edge, EdgeRDD, Graph};
use serde_json::Value;

fn reference() -> Vec<Value> {
    serde_json::from_str(include_str!("fixtures/edge_rdd_map_values_4_3_0.json")).unwrap()
}

fn edges(row: &Value, field: &str) -> Vec<Edge<String>> {
    row[field]
        .as_array()
        .unwrap()
        .iter()
        .map(|edge| {
            Edge::new(
                edge[0].as_i64().unwrap(),
                edge[1].as_i64().unwrap(),
                edge[2].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

fn rows(mut edges: Vec<Edge<String>>) -> Vec<(i64, i64, String)> {
    let mut values = edges
        .drain(..)
        .map(|edge| (edge.src_id, edge.dst_id, edge.attr))
        .collect::<Vec<_>>();
    values.sort();
    values
}

fn expected(row: &Value) -> Vec<(i64, i64, String)> {
    let mut values = row["edges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|edge| {
            (
                edge[0].as_i64().unwrap(),
                edge[1].as_i64().unwrap(),
                edge[2].as_str().unwrap().to_owned(),
            )
        })
        .collect::<Vec<_>>();
    values.sort();
    values
}

#[test]
fn edge_rdd_map_values_only_changes_attributes() {
    for row in reference() {
        let label = row["case"].as_str().unwrap();
        let partitions = row["partitions"].as_u64().unwrap() as usize;
        let graph = Graph::from_edges(edges(&row, "input"), ());
        let edge_rdd = EdgeRDD::from_graph(&graph, partitions).unwrap();
        let mapped = edge_rdd.map_values(|edge| edge.attr.to_ascii_uppercase());

        assert_eq!(rows(mapped.collect()), expected(&row), "{label}: edges");
        assert_eq!(mapped.num_partitions(), partitions, "{label}: partitions");
        for (partition_id, (before, after)) in edge_rdd
            .partitions()
            .iter()
            .zip(mapped.partitions())
            .enumerate()
        {
            let expected_partition = before
                .iter()
                .map(|edge| (edge.src_id, edge.dst_id, edge.attr.to_ascii_uppercase()))
                .collect::<Vec<_>>();
            let actual_partition = after
                .iter()
                .map(|edge| (edge.src_id, edge.dst_id, edge.attr.clone()))
                .collect::<Vec<_>>();
            assert_eq!(
                actual_partition, expected_partition,
                "{label}: partition {partition_id} must retain endpoints, placement and order"
            );
        }
    }
}
