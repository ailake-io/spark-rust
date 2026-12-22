use engine_graph::{Edge, EdgeRDD, Graph, VertexRDD};
use serde_json::Value;

fn reference() -> Value {
    serde_json::from_str(include_str!("fixtures/vertex_ship_ids_4_3_0.json")).unwrap()
}

fn expected_partitions(row: &Value, field: &str) -> Vec<(usize, Vec<i64>)> {
    row[field]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            (
                entry[0].as_u64().unwrap() as usize,
                entry[1]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|id| id.as_i64().unwrap())
                    .collect(),
            )
        })
        .collect()
}

#[test]
fn vertex_rdd_ship_vertex_ids_matches_spark_routing() {
    let row = reference();
    let vertex_partitions = row["vertexPartitions"].as_u64().unwrap() as usize;
    let edge_partitions = row["edgePartitions"].as_u64().unwrap() as usize;
    let vertices = row["vertices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| (entry[0].as_i64().unwrap(), entry[1].as_i64().unwrap()))
        .collect::<Vec<_>>();
    let edges = row["edges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| Edge::new(entry[0].as_i64().unwrap(), entry[1].as_i64().unwrap(), 1))
        .collect::<Vec<_>>();
    let graph = Graph::from_edges(edges, -1);
    let edge_rdd = EdgeRDD::from_graph(&graph, edge_partitions).unwrap();
    let vertex_rdd = VertexRDD::from_pairs(vertices, vertex_partitions).unwrap();
    let with_edges = vertex_rdd.with_edges(&edge_rdd).unwrap();

    let actual = (0..edge_partitions)
        .map(|partition_id| {
            (
                partition_id,
                with_edges.ship_vertex_ids(partition_id).unwrap(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(actual, expected_partitions(&row, "forward"));
    for partition_id in 0..edge_partitions {
        let ids_from_attributes = with_edges
            .ship_vertex_attributes(partition_id, true, true)
            .unwrap()
            .into_iter()
            .map(|(id, _)| id)
            .collect::<Vec<_>>();
        assert_eq!(
            with_edges.ship_vertex_ids(partition_id).unwrap(),
            ids_from_attributes
        );
    }

    let reversed = with_edges.reverse_routing_tables();
    let reversed_ids = (0..edge_partitions)
        .map(|partition_id| {
            (
                partition_id,
                reversed.ship_vertex_ids(partition_id).unwrap(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(reversed_ids, expected_partitions(&row, "reverse"));

    let filtered = with_edges.filter(|id, _| id != 2);
    let filtered_ids = (0..edge_partitions)
        .map(|partition_id| {
            (
                partition_id,
                filtered.ship_vertex_ids(partition_id).unwrap(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(filtered_ids, expected_partitions(&row, "filtered"));

    let empty_graph = Graph::from_edges(Vec::<Edge<i32>>::new(), -1);
    let empty_edge_rdd = EdgeRDD::from_graph(&empty_graph, 1).unwrap();
    let empty_routed = VertexRDD::from_pairs(
        row["vertices"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| (entry[0].as_i64().unwrap(), entry[1].as_i64().unwrap())),
        vertex_partitions,
    )
    .unwrap()
    .with_edges(&empty_edge_rdd)
    .unwrap();
    assert_eq!(
        vec![(0, empty_routed.ship_vertex_ids(0).unwrap())],
        expected_partitions(&row, "emptyEdges")
    );
}
