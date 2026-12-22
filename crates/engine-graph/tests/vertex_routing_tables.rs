use engine_graph::{Edge, EdgeRDD, Graph, VertexEndpointFlags, VertexRDD};
use serde_json::Value;
use std::collections::BTreeMap;

fn reference() -> Value {
    serde_json::from_str(include_str!("fixtures/vertex_routing_tables_4_3_0.json")).unwrap()
}

fn expected_rows(row: &Value, field: &str) -> Vec<(usize, i64, i64)> {
    row[field]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            (
                entry[0].as_u64().unwrap() as usize,
                entry[1].as_i64().unwrap(),
                entry[2].as_i64().unwrap(),
            )
        })
        .collect()
}

fn collect_rows(rows: Vec<(i64, i64)>, partition_id: usize) -> Vec<(usize, i64, i64)> {
    rows.into_iter()
        .map(|(id, value)| (partition_id, id, value))
        .collect()
}

#[test]
fn vertex_routing_matches_spark_with_edges_reverse_and_filtered_vertices() {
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
    let vertex_rdd = VertexRDD::from_pairs(vertices.clone(), vertex_partitions).unwrap();
    let with_edges = vertex_rdd.with_edges(&edge_rdd).unwrap();

    let table = with_edges.routing_table().unwrap();
    assert_eq!(table.num_vertex_partitions(), vertex_partitions);
    assert_eq!(table.num_edge_partitions(), edge_partitions);
    let expected_routes = row["routes"].as_array().unwrap();
    for edge_partition in 0..edge_partitions {
        let expected = expected_routes
            .iter()
            .filter(|entry| entry[0].as_u64().unwrap() as usize == edge_partition)
            .map(|entry| {
                (
                    entry[1].as_i64().unwrap(),
                    VertexEndpointFlags {
                        source: entry[2].as_bool().unwrap(),
                        destination: entry[3].as_bool().unwrap(),
                    },
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            table.entries_for_edge_partition(edge_partition).unwrap(),
            expected
        );
    }
    assert!(table.entries_for_edge_partition(edge_partitions).is_none());

    let forward_source = (0..edge_partitions)
        .flat_map(|pid| {
            with_edges
                .ship_vertex_attributes(pid, true, false)
                .unwrap()
                .into_iter()
                .map(move |(id, value)| (pid, id, value))
        })
        .collect::<Vec<_>>();
    let forward_destination = (0..edge_partitions)
        .flat_map(|pid| {
            with_edges
                .ship_vertex_attributes(pid, false, true)
                .unwrap()
                .into_iter()
                .map(move |(id, value)| (pid, id, value))
        })
        .collect::<Vec<_>>();
    let forward_all = (0..edge_partitions)
        .flat_map(|pid| {
            with_edges
                .ship_vertex_attributes(pid, true, true)
                .unwrap()
                .into_iter()
                .map(move |(id, value)| (pid, id, value))
        })
        .collect::<Vec<_>>();
    assert_eq!(forward_source, expected_rows(&row, "forwardSource"));
    assert_eq!(
        forward_destination,
        expected_rows(&row, "forwardDestination")
    );
    assert_eq!(forward_all, expected_rows(&row, "forwardAll"));

    let reversed = with_edges.reverse_routing_tables();
    assert_eq!(
        (0..edge_partitions)
            .flat_map(|pid| collect_rows(
                reversed.ship_vertex_attributes(pid, true, false).unwrap(),
                pid
            ))
            .collect::<Vec<_>>(),
        expected_rows(&row, "reverseSource")
    );
    assert_eq!(
        (0..edge_partitions)
            .flat_map(|pid| collect_rows(
                reversed.ship_vertex_attributes(pid, false, true).unwrap(),
                pid
            ))
            .collect::<Vec<_>>(),
        expected_rows(&row, "reverseDestination")
    );
    assert_eq!(with_edges.collect(), vertices);

    let filtered = with_edges.filter(|id, _| id != 2);
    assert_eq!(filtered.routing_table(), Some(table));
    assert_eq!(
        (0..edge_partitions)
            .flat_map(|pid| collect_rows(
                filtered.ship_vertex_attributes(pid, true, false).unwrap(),
                pid
            ))
            .collect::<Vec<_>>(),
        expected_rows(&row, "filteredSource")
    );
    assert_eq!(
        (0..edge_partitions)
            .flat_map(|pid| collect_rows(
                filtered.ship_vertex_attributes(pid, false, true).unwrap(),
                pid
            ))
            .collect::<Vec<_>>(),
        expected_rows(&row, "filteredDestination")
    );
    assert_eq!(
        (0..edge_partitions)
            .flat_map(|pid| collect_rows(
                filtered.ship_vertex_attributes(pid, true, true).unwrap(),
                pid
            ))
            .collect::<Vec<_>>(),
        expected_rows(&row, "filteredAll")
    );

    let mapped = with_edges.map_values(|_, value| value * 10);
    assert_eq!(mapped.routing_table(), Some(table));
    assert_eq!(
        mapped.ship_vertex_attributes(1, true, false).unwrap(),
        vec![(1, 100)]
    );
}

#[test]
fn vertex_routing_requires_a_partitioner_and_valid_edge_partition() {
    let edge_rdd =
        EdgeRDD::from_graph(&Graph::from_edges(vec![Edge::new(1, 2, 1)], ()), 2).unwrap();
    let plain = VertexRDD::from_map(BTreeMap::from([(1, 10), (2, 20)]));
    assert!(plain.with_edges(&edge_rdd).is_err());
    assert!(plain.ship_vertex_attributes(0, true, true).is_err());

    let partitioned = plain.partitioned_by_hash(2);
    let with_edges = partitioned.with_edges(&edge_rdd).unwrap();
    assert!(with_edges.ship_vertex_attributes(2, true, true).is_err());
    assert_eq!(
        with_edges.ship_vertex_attributes(0, false, false).unwrap(),
        Vec::<(i64, i32)>::new()
    );
}
