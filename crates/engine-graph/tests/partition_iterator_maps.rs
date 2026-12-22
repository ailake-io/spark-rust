use engine_graph::{Edge, Graph, GraphError, PartitionStrategy, TripletFields};
use serde_json::Value;

fn edge_rows(row: &Value) -> Vec<(i64, i64, String)> {
    let mut edges: Vec<_> = row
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
        .collect();
    edges.sort();
    edges
}

fn graph() -> Graph<String, String> {
    Graph::try_new(
        [
            (0, "zero".to_owned()),
            (1, "one".to_owned()),
            (2, "two".to_owned()),
            (3, "three".to_owned()),
            (4, "four".to_owned()),
            (9, "isolated".to_owned()),
        ],
        vec![
            Edge::new(0, 1, "a".to_owned()),
            Edge::new(0, 2, "parallel".to_owned()),
            Edge::new(0, 2, "parallel-second".to_owned()),
            Edge::new(1, 2, "b".to_owned()),
            Edge::new(1, 0, "back".to_owned()),
            Edge::new(2, 0, "c".to_owned()),
            Edge::new(2, 2, "self".to_owned()),
        ],
    )
    .unwrap()
}

fn mapped_rows<V>(graph: &engine_graph::PartitionedGraph<V, String>) -> Vec<(i64, i64, String)> {
    let mut edges: Vec<_> = graph
        .partitions()
        .iter()
        .flat_map(|partition| {
            partition
                .edges()
                .iter()
                .map(|edge| (edge.src_id, edge.dst_id, edge.attr.clone()))
        })
        .collect();
    edges.sort();
    edges
}

#[test]
fn partition_iterator_maps_match_spark_order_fields_and_cardinality() {
    let reference: Value =
        serde_json::from_str(include_str!("fixtures/partition_iterator_maps_4_3_0.json")).unwrap();
    let graph = graph();
    let partitioned = graph
        .partition_by(PartitionStrategy::EdgePartition1D, 5)
        .unwrap();

    let mut edge_callback_partitions = Vec::new();
    let mapped_edges = partitioned
        .map_edges_by_partition(|partition_id, edges| {
            edge_callback_partitions.push(partition_id);
            let count = edges.len();
            edges
                .enumerate()
                .map(move |(index, edge)| {
                    format!("p{partition_id}/i{index}/n{count}/{}", edge.attr)
                })
                .collect()
        })
        .unwrap();
    assert_eq!(
        edge_callback_partitions,
        (0..reference["partition_count"].as_u64().unwrap() as usize).collect::<Vec<_>>()
    );
    assert_eq!(
        mapped_rows(&mapped_edges),
        edge_rows(&reference["map_edges"])
    );
    assert_eq!(mapped_edges.num_partitions(), partitioned.num_partitions());
    for (actual, expected) in mapped_edges
        .partitions()
        .iter()
        .zip(partitioned.partitions())
    {
        assert_eq!(actual.vertices(), expected.vertices());
    }

    let mut triplet_callback_partitions = Vec::new();
    let mapped_triplets = partitioned
        .map_triplets_by_partition(TripletFields::SRC, |partition_id, triplets| {
            triplet_callback_partitions.push(partition_id);
            let count = triplets.len();
            triplets
                .enumerate()
                .map(move |(index, triplet)| {
                    format!(
                        "p{partition_id}/i{index}/n{count}/{}->{}/{}|{}|{}",
                        triplet.src_id,
                        triplet.dst_id,
                        triplet.src_attr.map_or("null", String::as_str),
                        triplet.dst_attr.map_or("null", String::as_str),
                        triplet.edge_attr,
                    )
                })
                .collect()
        })
        .unwrap();
    assert_eq!(
        triplet_callback_partitions,
        (0..reference["partition_count"].as_u64().unwrap() as usize).collect::<Vec<_>>()
    );
    assert_eq!(
        mapped_rows(&mapped_triplets),
        edge_rows(&reference["map_triplets"])
    );
    assert_eq!(
        mapped_triplets.num_partitions(),
        partitioned.num_partitions()
    );
    for (actual, expected) in mapped_triplets
        .partitions()
        .iter()
        .zip(partitioned.partitions())
    {
        assert_eq!(actual.vertices(), expected.vertices());
    }

    let edge_error = partitioned.map_edges_by_partition(|_, edges| {
        let output_count = edges.len().saturating_sub(1);
        edges
            .take(output_count)
            .map(|edge| edge.attr.clone())
            .collect()
    });
    assert_eq!(
        edge_error.unwrap_err(),
        GraphError::PartitionMapLengthMismatch {
            partition_id: 0,
            expected: 3,
            actual: 2,
        }
    );

    let triplet_error = partitioned.map_triplets_by_partition(TripletFields::ALL, |_, triplets| {
        let output_count = triplets.len().saturating_sub(1);
        triplets
            .take(output_count)
            .map(|triplet| triplet.edge_attr.clone())
            .collect()
    });
    assert_eq!(
        triplet_error.unwrap_err(),
        GraphError::PartitionMapLengthMismatch {
            partition_id: 0,
            expected: 3,
            actual: 2,
        }
    );
    assert!(
        reference["map_edges_length_error"]
            .as_str()
            .unwrap()
            .contains("java.lang.AssertionError")
    );
    assert!(
        reference["map_triplets_length_error"]
            .as_str()
            .unwrap()
            .contains("java.lang.AssertionError")
    );
}
