use engine_graph::{Edge, EdgeRDD, Graph, PartitionStrategy, TripletFields, VertexRDD};
use serde_json::Value;
use std::collections::BTreeMap;

const REFERENCE: &str = include_str!("fixtures/graph_aggregate_vertex_rdd_4_3_0.json");

fn expected(label: &str) -> BTreeMap<i64, i32> {
    let fixture: Value = serde_json::from_str(REFERENCE).unwrap();
    fixture[label]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row[0].as_i64().unwrap(), row[1].as_i64().unwrap() as i32))
        .collect()
}

fn graph() -> Graph<i32, i32> {
    Graph::from_vertices_and_edges(
        [(1, 10), (2, 20), (3, 30), (9, 90)],
        vec![Edge::new(1, 2, 7), Edge::new(2, 3, 8), Edge::new(3, 3, 9)],
        0,
    )
}

fn assert_local_result(rdd: &VertexRDD<i32>, values: BTreeMap<i64, i32>) {
    assert_eq!(
        rdd.collect().into_iter().collect::<BTreeMap<_, _>>(),
        values
    );
    assert_eq!(rdd.num_partitions(), None);
    assert!(rdd.routing_table().is_none());
    assert!(!rdd.is_cached());
}

#[test]
fn aggregate_messages_returns_vertex_rdd_matching_spark_values() {
    let graph = graph();
    let sent = graph.aggregate_messages(
        |_, _, _, _, attr| (Some(*attr), Some(*attr * 10)),
        |left, right| left + right,
    );
    assert_local_result(&sent, expected("sent"));
    assert!(graph.is_vertices_cached());
    let fixture: Value = serde_json::from_str(REFERENCE).unwrap();
    assert_eq!(fixture["spark_num_partitions"].as_u64(), Some(2));
    assert_eq!(
        fixture["spark_partitioner_num_partitions"].as_u64(),
        Some(2)
    );
    assert_eq!(fixture["spark_result_cached"].as_bool(), Some(false));
    assert_eq!(sent.num_partitions(), None);

    let empty = graph
        .aggregate_messages::<i32, _, _>(|_, _, _, _, _| (None, None), |left, right| left + right);
    assert_local_result(&empty, expected("empty"));

    let selected = graph.aggregate_messages_with_fields(
        TripletFields::SRC,
        |triplet| (triplet.src_attr.copied(), None),
        |left, right| left + right,
    );
    assert_local_result(&selected, expected("selected"));
    let selected_map = graph.aggregate_messages_with_fields_map(
        TripletFields::SRC,
        |triplet| (triplet.src_attr.copied(), None),
        |left, right| left + right,
    );
    assert_eq!(selected_map, expected("selected"));

    let map = graph.aggregate_messages_map(
        |_, _, _, _, attr| (Some(*attr), Some(*attr * 10)),
        |left, right| left + right,
    );
    assert_eq!(map, expected("sent"));
}

#[test]
fn graph_from_partitioned_preserves_vertex_partition_count_in_rdd_outputs() {
    let partitioned = graph()
        .partition_by(PartitionStrategy::RandomVertexCut, 2)
        .unwrap();
    let expected_routing = VertexRDD::from_partitioned(&partitioned)
        .with_edges(&EdgeRDD::from_partitioned(&partitioned))
        .unwrap();
    let partitioned_graph = Graph::from_partitioned(&partitioned);
    let graph_vertices = partitioned_graph.vertex_rdd();
    assert_eq!(graph_vertices.num_partitions(), Some(2));
    assert_eq!(
        graph_vertices.routing_table(),
        expected_routing.routing_table()
    );
    for edge_partition_id in 0..2 {
        assert_eq!(
            graph_vertices.ship_vertex_ids(edge_partition_id).unwrap(),
            expected_routing.ship_vertex_ids(edge_partition_id).unwrap()
        );
        assert_eq!(
            graph_vertices
                .ship_vertex_attributes(edge_partition_id, true, false)
                .unwrap(),
            expected_routing
                .ship_vertex_attributes(edge_partition_id, true, false)
                .unwrap()
        );
    }

    let messages = partitioned_graph.aggregate_messages(
        |_, _, _, _, attr| (Some(*attr), Some(*attr * 10)),
        |left, right| left + right,
    );
    assert_eq!(
        messages.collect().into_iter().collect::<BTreeMap<_, _>>(),
        expected("sent")
    );
    assert_eq!(messages.num_partitions(), Some(2));
    assert_eq!(messages.routing_table(), expected_routing.routing_table());
    for edge_partition_id in 0..2 {
        assert_eq!(
            messages.ship_vertex_ids(edge_partition_id).unwrap(),
            expected_routing.ship_vertex_ids(edge_partition_id).unwrap()
        );
        assert_eq!(
            messages
                .ship_vertex_attributes(edge_partition_id, false, true)
                .unwrap(),
            expected_routing
                .ship_vertex_attributes(edge_partition_id, false, true)
                .unwrap()
                .into_iter()
                .filter_map(|(id, _)| messages.get(id).map(|value| (id, value)))
                .collect::<Vec<_>>()
        );
    }

    let selected = partitioned_graph.aggregate_messages_with_fields(
        TripletFields::SRC,
        |triplet| (triplet.src_attr.copied(), None),
        |left, right| left + right,
    );
    assert_eq!(selected.routing_table(), expected_routing.routing_table());

    let reversed = partitioned_graph.reverse().vertex_rdd();
    let reversed_routing = expected_routing.reverse_routing_tables();
    assert_eq!(reversed.routing_table(), reversed_routing.routing_table());
    for edge_partition_id in 0..2 {
        assert_eq!(
            reversed.ship_vertex_ids(edge_partition_id).unwrap(),
            reversed_routing.ship_vertex_ids(edge_partition_id).unwrap()
        );
    }

    let mapped = partitioned_graph.map_vertices(|_, value| value + 1);
    assert_eq!(mapped.vertex_rdd().num_partitions(), Some(2));
    assert_eq!(
        mapped.vertex_rdd().routing_table(),
        expected_routing.routing_table()
    );
    let mapped_edges = partitioned_graph.map_edges(|edge| edge.attr.to_string());
    assert_eq!(mapped_edges.vertex_rdd().num_partitions(), Some(2));
    assert_eq!(
        mapped_edges.vertex_rdd().routing_table(),
        expected_routing.routing_table()
    );
    let filtered = partitioned_graph.subgraph(|triplet| *triplet.edge_attr > 0, |_, _| true);
    assert_eq!(filtered.vertex_rdd().num_partitions(), Some(2));
    assert_eq!(
        filtered.vertex_rdd().routing_table(),
        expected_routing.routing_table()
    );
    let mask_target = Graph::from_edges(vec![Edge::new(1, 2, 0)], 0);
    assert_eq!(
        partitioned_graph
            .mask(&mask_target)
            .vertex_rdd()
            .routing_table(),
        expected_routing.routing_table()
    );
    assert_eq!(
        partitioned_graph
            .group_edges(|left, _| left)
            .vertex_rdd()
            .routing_table(),
        expected_routing.routing_table()
    );
    let canonical = partitioned_graph.convert_to_canonical_edges();
    assert_eq!(canonical.vertex_rdd().num_partitions(), Some(2));
    assert!(canonical.vertex_rdd().routing_table().is_some());
}
