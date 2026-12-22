use engine_graph::{Edge, EdgeRDD, Graph};
use serde_json::Value;

fn reference() -> Vec<Value> {
    serde_json::from_str(include_str!("fixtures/edge_rdd_reverse_4_3_0.json")).unwrap()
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

fn partition_rows(edges: &[Edge<String>]) -> Vec<(i64, i64, String)> {
    edges
        .iter()
        .map(|edge| (edge.src_id, edge.dst_id, edge.attr.clone()))
        .collect()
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
fn edge_rdd_reverse_preserves_payload_multiplicity_and_partitions() {
    for row in reference() {
        let label = row["case"].as_str().unwrap();
        let partitions = row["partitions"].as_u64().unwrap() as usize;
        let graph = Graph::from_edges(edges(&row, "input"), ());
        let edge_rdd = EdgeRDD::from_graph(&graph, partitions).unwrap();
        let reversed = edge_rdd.reverse();

        assert_eq!(rows(reversed.collect()), expected(&row), "{label}: edges");
        assert_eq!(reversed.num_partitions(), partitions, "{label}: partitions");
        for (partition_id, (before, after)) in edge_rdd
            .partitions()
            .iter()
            .zip(reversed.partitions())
            .enumerate()
        {
            let expected_partition = before
                .iter()
                .map(|edge| (edge.dst_id, edge.src_id, edge.attr.clone()))
                .collect::<Vec<_>>();
            assert_eq!(
                partition_rows(after),
                expected_partition,
                "{label}: partition {partition_id} must retain placement, order and payload"
            );
        }
    }
}
