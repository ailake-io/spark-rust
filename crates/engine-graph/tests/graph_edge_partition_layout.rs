use engine_graph::{Edge, EdgeRDD, Graph, PartitionStrategy, VertexRDD};
use serde_json::Value;

const REFERENCE: &str = include_str!("fixtures/graph_vertex_routing_lifecycle_4_3_0.json");

fn edges(fixture: &Value, label: &str) -> Vec<Vec<Edge<i32>>> {
    fixture["edge_partitions"][label]
        .as_array()
        .unwrap()
        .iter()
        .map(|partition| {
            partition
                .as_array()
                .unwrap()
                .iter()
                .map(|edge| {
                    Edge::new(
                        edge[0].as_i64().unwrap(),
                        edge[1].as_i64().unwrap(),
                        edge[2].as_i64().unwrap() as i32,
                    )
                })
                .collect()
        })
        .collect()
}

fn shipped(rdd: &VertexRDD<i32>, include_src: bool, include_dst: bool) -> Vec<(usize, i64, i32)> {
    (0..rdd.routing_table().unwrap().num_edge_partitions())
        .flat_map(|partition_id| {
            rdd.ship_vertex_attributes(partition_id, include_src, include_dst)
                .unwrap()
                .into_iter()
                .map(move |(id, value)| (partition_id, id, value))
        })
        .collect()
}

fn expected_routes(fixture: &Value, key: &str) -> Vec<(usize, i64, i32)> {
    fixture[key]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            (
                entry[0].as_u64().unwrap() as usize,
                entry[1].as_i64().unwrap(),
                entry[2].as_i64().unwrap() as i32,
            )
        })
        .collect()
}

fn graph() -> Graph<i32, i32> {
    Graph::from_edges(
        vec![
            Edge::new(1, 2, 1),
            Edge::new(1, 2, 2),
            Edge::new(2, 2, 3),
            Edge::new(2, 3, 4),
            Edge::new(3, 1, 5),
            Edge::new(4, 1, 6),
        ],
        -1,
    )
}

#[test]
fn graph_edge_partition_layout_and_routing_match_spark() {
    let fixture: Value = serde_json::from_str(REFERENCE).unwrap();
    let partitioned = graph()
        .partition_by(PartitionStrategy::EdgePartition1D, 4)
        .unwrap();
    let source_edges = EdgeRDD::from_partitioned(&partitioned);
    let graph = Graph::from_partitioned(&partitioned);
    let source_vertices = VertexRDD::from_partitioned(&partitioned)
        .with_edges(&source_edges)
        .unwrap();

    assert_eq!(source_edges.partitions(), edges(&fixture, "base"));
    assert_eq!(
        graph.edge_rdd(4).unwrap().partitions(),
        edges(&fixture, "base")
    );
    assert_eq!(
        shipped(&graph.vertex_rdd(), true, false),
        expected_routes(&fixture, "route_source")
    );
    assert_eq!(
        shipped(&graph.vertex_rdd(), false, true),
        expected_routes(&fixture, "route_destination")
    );

    let mapped = graph.map_edges(|edge| edge.attr * 2);
    let expected_mapped = edges(&fixture, "base")
        .into_iter()
        .map(|partition| {
            partition
                .into_iter()
                .map(|edge| Edge::new(edge.src_id, edge.dst_id, edge.attr * 2))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(mapped.edge_rdd(4).unwrap().partitions(), expected_mapped);

    let reversed = graph.reverse();
    assert_eq!(
        reversed.edge_rdd(4).unwrap().partitions(),
        edges(&fixture, "reverse")
    );
    assert_eq!(
        reversed.vertex_rdd().routing_table(),
        Some(
            source_vertices
                .reverse_routing_tables()
                .routing_table()
                .unwrap()
        )
    );

    let subgraph = graph.subgraph(|triplet| *triplet.edge_attr % 2 == 0, |id, _| id != 3);
    assert_eq!(
        subgraph.edge_rdd(4).unwrap().partitions(),
        edges(&fixture, "subgraph")
    );
    assert_eq!(
        subgraph.vertex_rdd().routing_table(),
        source_vertices.routing_table()
    );
    assert_eq!(
        shipped(&subgraph.vertex_rdd(), true, false),
        expected_routes(&fixture, "subgraph_route_source")
    );
    assert_eq!(
        shipped(&subgraph.vertex_rdd(), false, true),
        expected_routes(&fixture, "subgraph_route_destination")
    );

    let other = Graph::from_edges(vec![Edge::new(1, 2, ()), Edge::new(2, 3, ())], -1)
        .partition_by(PartitionStrategy::EdgePartition1D, 4)
        .unwrap();
    let other = Graph::from_partitioned(&other);
    let masked = graph.mask(&other);
    assert_eq!(
        masked.edge_rdd(4).unwrap().partitions(),
        edges(&fixture, "mask")
    );
    assert_eq!(
        masked.vertex_rdd().routing_table(),
        source_vertices.routing_table()
    );
    assert_eq!(
        shipped(&masked.vertex_rdd(), true, false),
        expected_routes(&fixture, "mask_route_source")
    );
    assert_eq!(
        shipped(&masked.vertex_rdd(), false, true),
        expected_routes(&fixture, "mask_route_destination")
    );

    let grouped = graph.group_edges(|left, right| left + right);
    assert_eq!(
        grouped.edge_rdd(4).unwrap().partitions(),
        edges(&fixture, "group")
    );
    assert_eq!(
        grouped.vertex_rdd().routing_table(),
        source_vertices.routing_table()
    );

    assert_eq!(graph.edge_rdd(2).unwrap().num_partitions(), 2);
}
