use engine_graph::{Edge, Graph, GraphError, PartitionStrategy, VertexRDD};
use serde_json::Value;

const REFERENCE: &str = include_str!("fixtures/graph_canonical_edge_routing_4_3_0.json");

fn expected_edges(fixture: &Value) -> Vec<Vec<Edge<i32>>> {
    fixture["edge_partitions"]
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

#[test]
fn canonical_edges_rebuild_spark_partition_layout_and_vertex_routes() {
    let fixture: Value = serde_json::from_str(REFERENCE).unwrap();
    let graph = Graph::from_edges(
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
    .partition_by(PartitionStrategy::EdgePartition1D, 4)
    .unwrap();
    let canonical =
        Graph::from_partitioned(&graph).convert_to_canonical_edges_by(|left, right| left + right);

    assert_eq!(canonical.vertex_rdd().num_partitions(), Some(4));
    assert_eq!(canonical.edge_rdd(4).unwrap().num_partitions(), 4);
    assert_eq!(
        canonical.edge_rdd(4).unwrap().partitions(),
        expected_edges(&fixture)
    );
    assert_eq!(
        shipped(&canonical.vertex_rdd(), true, false),
        expected_routes(&fixture, "route_source")
    );
    assert_eq!(
        shipped(&canonical.vertex_rdd(), false, true),
        expected_routes(&fixture, "route_destination")
    );

    let distinct_counts = Graph::from_partitioned_with_vertex_partitions(&graph, 3)
        .unwrap()
        .convert_to_canonical_edges_by(|left, right| left + right);
    assert_eq!(
        distinct_counts.vertex_rdd().num_partitions(),
        fixture["num_vertex_partitions_distinct"]
            .as_u64()
            .map(|n| n as usize)
    );
    let distinct_routing = distinct_counts.vertex_rdd();
    let distinct_table = distinct_routing.routing_table().unwrap();
    assert_eq!(distinct_table.num_vertex_partitions(), 3);
    assert_eq!(distinct_table.num_edge_partitions(), 4);
    assert_eq!(
        distinct_counts.edge_rdd(4).unwrap().partitions(),
        expected_edges(&fixture)
    );
    assert_eq!(
        shipped(&distinct_routing, true, false),
        expected_routes(&fixture, "route_source")
    );
    assert_eq!(
        shipped(&distinct_routing, false, true),
        expected_routes(&fixture, "route_destination")
    );
    assert!(matches!(
        Graph::from_partitioned_with_vertex_partitions(&graph, 0),
        Err(GraphError::InvalidVertexRddPartitionCount)
    ));
    assert!(matches!(
        Graph::from_partitioned_with_vertex_partitions(&graph, i32::MAX as usize + 1),
        Err(GraphError::InvalidVertexRddPartitionCount)
    ));

    let flat = Graph::from_edges(vec![Edge::new(1, 2, 1), Edge::new(2, 1, 2)], -1)
        .convert_to_canonical_edges_by(|left, right| left + right);
    assert_eq!(flat.vertex_rdd().num_partitions(), None);
    assert!(flat.vertex_rdd().routing_table().is_none());

    let empty = Graph::<i32, i32>::try_new([], vec![])
        .unwrap()
        .partition_by(PartitionStrategy::EdgePartition1D, 4)
        .unwrap();
    let empty_canonical = Graph::from_partitioned(&empty).convert_to_canonical_edges();
    assert_eq!(
        empty_canonical.edge_rdd(4).unwrap().partitions(),
        vec![vec![]; 4]
    );
    let empty_routing = empty_canonical.vertex_rdd();
    assert_eq!(empty_routing.num_partitions(), Some(4));
    assert_eq!(
        empty_routing.routing_table().unwrap().num_edge_partitions(),
        4
    );
    assert_eq!(empty_routing.ship_vertex_ids(0).unwrap(), Vec::<i64>::new());
}
