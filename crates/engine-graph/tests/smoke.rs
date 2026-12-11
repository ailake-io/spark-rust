//! Smoke tests for core engine-graph APIs (previously zero test coverage).

use engine_graph::generators::{grid_graph, star_graph};
use engine_graph::shortest_paths;
use engine_graph::{Edge, Graph};
use std::collections::BTreeMap;

fn sample_graph() -> Graph<i32, i32> {
    Graph::try_new(
        [(1, 10), (2, 20), (3, 30), (4, 40)],
        vec![
            Edge::new(1, 2, 1),
            Edge::new(2, 3, 1),
            Edge::new(3, 1, 1),
            Edge::new(3, 4, 1),
        ],
    )
    .unwrap()
}

#[test]
fn graph_validates_vertices_and_edges() {
    assert!(Graph::<i32, i32>::try_new([(1, 0), (1, 0)], vec![]).is_err());
    assert!(Graph::<i32, i32>::try_new([(1, 0)], vec![Edge::new(1, 2, 0)]).is_err());
    let graph = sample_graph();
    assert_eq!(graph.vertex_count(), 4);
    assert_eq!(graph.edge_count(), 4);
    assert_eq!(graph.vertices()[&3], 30);
}

#[test]
fn degrees_count_incoming_and_outgoing_edges() {
    let graph = sample_graph();
    assert_eq!(graph.out_degrees()[&3], 2);
    assert_eq!(graph.in_degrees()[&1], 1);
    assert_eq!(graph.degrees()[&3], 3);
}

#[test]
fn connected_components_labels_by_minimum_id() {
    let graph = Graph::<i32, i32>::try_new(
        [(1, 0), (2, 0), (3, 0), (4, 0)],
        vec![Edge::new(1, 2, 0), Edge::new(2, 1, 0)],
    )
    .unwrap();
    let components = graph.connected_components(10).unwrap();
    assert_eq!(components.vertices()[&1], 1);
    assert_eq!(components.vertices()[&2], 1);
    assert_eq!(components.vertices()[&3], 3);
    assert_eq!(components.vertices()[&4], 4);
}

#[test]
fn triangle_count_counts_the_triangle_once_per_vertex() {
    let graph = sample_graph();
    let counts = graph.triangle_count();
    assert_eq!(counts.vertices()[&1], 1);
    assert_eq!(counts.vertices()[&2], 1);
    assert_eq!(counts.vertices()[&3], 1);
    assert_eq!(counts.vertices()[&4], 0);
}

#[test]
fn page_rank_on_mutual_pair_stays_uniform() {
    let graph = Graph::<(), ()>::try_new([(1, ()), (2, ())], vec![Edge::new(1, 2, ()), Edge::new(2, 1, ())])
        .unwrap();
    let ranks = graph.page_rank(3, 0.15).unwrap();
    assert!((ranks.vertices()[&1] - 1.0).abs() < 1e-12);
    assert!((ranks.vertices()[&2] - 1.0).abs() < 1e-12);
}

#[test]
fn shortest_paths_counts_directed_hops() {
    let graph = sample_graph();
    let distances = shortest_paths(&graph, [4]);
    assert_eq!(distances[&4][&4], 0);
    assert_eq!(distances[&3][&4], 1);
    assert_eq!(distances[&2][&4], 2);
    assert_eq!(distances[&1][&4], 3);
    // Unknown landmarks are ignored, as in GraphX.
    let none = shortest_paths(&graph, [99]);
    assert!(none.values().all(|inner| inner.is_empty()));
}

#[test]
fn generators_build_expected_shapes() {
    let grid = grid_graph(2, 3).unwrap();
    assert_eq!(grid.vertex_count(), 6);
    assert_eq!(grid.edge_count(), 7);
    let star = star_graph(4).unwrap();
    assert_eq!(star.vertex_count(), 4);
    assert_eq!(star.edge_count(), 3);
    assert_eq!(star.out_degrees().get(&0).copied().unwrap_or(0), 0);
    assert_eq!(star.in_degrees()[&0], 3);
}

#[test]
fn label_propagation_spreads_minimum_label() {
    let graph = sample_graph();
    let propagated = graph.label_propagation(10).unwrap();
    let labels: Vec<i64> = propagated.vertices().values().copied().collect();
    assert!(labels.iter().all(|label| *label == 1));
}

#[test]
fn map_and_reverse_transform_the_graph() {
    let graph = sample_graph();
    let mapped = graph.map_vertices(|_, vertex| vertex + 1);
    assert_eq!(mapped.vertices()[&2], 21);
    let reversed = graph.reverse();
    assert_eq!(reversed.out_degrees()[&1], 1);
    assert_eq!(reversed.in_degrees()[&1], 1);
    let _ = BTreeMap::<i64, i32>::new();
}
