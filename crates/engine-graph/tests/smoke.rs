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
    let graph = Graph::<(), ()>::try_new(
        [(1, ()), (2, ())],
        vec![Edge::new(1, 2, ()), Edge::new(2, 1, ())],
    )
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

#[test]
fn edge_partition_1d_matches_spark_assignment() {
    use engine_graph::PartitionStrategy;
    let strategy = PartitionStrategy::EdgePartition1D;
    // Verified against Spark 4.3.0 GraphX partitionBy(EdgePartition1D, 3).
    let expected = [
        (0, 0),
        (1, 1),
        (2, 2),
        (3, 0),
        (4, 1),
        (5, 2),
        (-1, 1),
        (10, 1),
        (100, 1),
    ];
    for (src, partition) in expected {
        assert_eq!(strategy.edge_partition(src, 3), partition, "src={src}");
    }

    let graph = Graph::<&str, &str>::try_new(
        [
            (0, "a"),
            (1, "b"),
            (2, "c"),
            (3, "d"),
            (4, "e"),
            (5, "f"),
            (-1, "g"),
            (-2, "h"),
            (10, "i"),
            (100, "j"),
        ],
        vec![
            Edge::new(0, 1, "x"),
            Edge::new(1, 2, "x"),
            Edge::new(2, 3, "x"),
            Edge::new(3, 4, "x"),
            Edge::new(4, 5, "x"),
            Edge::new(5, 0, "x"),
            Edge::new(0, 10, "x"),
            Edge::new(10, 100, "x"),
            Edge::new(100, 0, "x"),
            Edge::new(-1, 0, "x"),
            Edge::new(0, -2, "x"),
        ],
    )
    .unwrap();
    let partitioned = graph.partition_by(strategy, 3).unwrap();
    assert_eq!(partitioned.num_partitions(), 3);
    let edges_of = |index: usize| {
        let mut pairs: Vec<(i64, i64)> = partitioned
            .partition(index)
            .edges()
            .iter()
            .map(|e| (e.src_id, e.dst_id))
            .collect();
        pairs.sort();
        pairs
    };
    assert_eq!(edges_of(0), [(0, -2), (0, 1), (0, 10), (3, 4)]);
    assert_eq!(edges_of(1), [(-1, 0), (1, 2), (4, 5), (10, 100), (100, 0)]);
    assert_eq!(edges_of(2), [(2, 3), (5, 0)]);
    // Every vertex is replicated into at least one partition and every
    // edge appears exactly once across partitions.
    assert_eq!(
        partitioned
            .partitions()
            .iter()
            .map(|p| p.edge_count())
            .sum::<usize>(),
        graph.edge_count()
    );
    for vertex in graph.vertices().keys() {
        assert!(!partitioned.vertex_replicas(*vertex).is_empty());
    }
    assert!(graph.partition_by(strategy, 0).is_err());
}

#[test]
fn graph_checkpoint_round_trip() {
    let oracle: serde_json::Value = serde_json::from_str(include_str!(
        "fixtures/graph_checkpoint_lifecycle_4_3_0.json"
    ))
    .unwrap();
    let graph = Graph::from_vertices_and_edges(
        [(1, 10), (2, 20), (3, 30), (99, 990)],
        vec![Edge::new(1, 2, 7), Edge::new(2, 3, 8)],
        -1,
    );
    let clone = graph.clone();
    assert!(!graph.is_checkpointed());
    assert!(graph.get_checkpoint_files().is_empty());
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_graph_checkpoint_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    graph
        .checkpoint_to_dir(&dir, |attr| attr.to_string(), |attr| attr.to_string())
        .unwrap();
    assert!(graph.is_checkpointed());
    assert!(clone.is_checkpointed());
    assert!(!graph.reverse().is_checkpointed());
    let checkpoint_files = graph.get_checkpoint_files();
    let spark_completed = oracle["spark"]["stages"]
        .as_array()
        .unwrap()
        .last()
        .unwrap();
    assert_eq!(
        graph.is_checkpointed(),
        spark_completed["isCheckpointed"].as_bool().unwrap()
    );
    assert_eq!(
        checkpoint_files.len(),
        spark_completed["checkpointFiles"].as_u64().unwrap() as usize
    );
    assert_eq!(
        checkpoint_files
            .iter()
            .map(|path| path.file_name().unwrap().to_str().unwrap())
            .collect::<Vec<_>>(),
        oracle["localRust"]["checkpointFiles"]
            .as_array()
            .unwrap()
            .iter()
            .map(|name| name.as_str().unwrap())
            .collect::<Vec<_>>()
    );
    assert_eq!(
        checkpoint_files,
        vec![dir.join("vertices.jsonl"), dir.join("edges.jsonl")]
    );
    let restored = Graph::<i32, i32>::from_checkpoint_dir(
        &dir,
        |text| text.parse::<i32>().map_err(|e| e.to_string()),
        |text| text.parse::<i32>().map_err(|e| e.to_string()),
    )
    .unwrap();
    assert!(!restored.is_checkpointed());
    assert!(restored.get_checkpoint_files().is_empty());
    assert_eq!(restored.vertices(), graph.vertices());
    assert_eq!(restored.edges(), graph.edges());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn graph_checkpoint_status_requires_both_local_files() {
    let graph = Graph::<i32, i32>::try_new(Vec::new(), Vec::new()).unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_empty_graph_checkpoint_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    assert!(!graph.is_checkpointed());
    graph
        .checkpoint_to_dir(&dir, |attr| attr.to_string(), |attr| attr.to_string())
        .unwrap();
    assert!(graph.is_checkpointed());
    assert_eq!(
        std::fs::metadata(&graph.get_checkpoint_files()[0])
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        std::fs::metadata(&graph.get_checkpoint_files()[1])
            .unwrap()
            .len(),
        0
    );
    let _ = std::fs::remove_dir_all(&dir);

    let partial = std::env::temp_dir().join(format!(
        "spark_rust_checkpoint_partial_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&partial);
    std::fs::create_dir_all(partial.join("_SUCCESS")).unwrap();
    let uncheckpointed = sample_graph();
    assert!(
        uncheckpointed
            .checkpoint_to_dir(&partial, |attr| attr.to_string(), |attr| attr.to_string())
            .is_err()
    );
    assert!(!uncheckpointed.is_checkpointed());
    assert!(uncheckpointed.get_checkpoint_files().is_empty());
    assert!(partial.join("vertices.jsonl").exists());
    assert!(partial.join("edges.jsonl").exists());
    let _ = std::fs::remove_dir_all(partial);
}

#[test]
fn pregel_with_checkpoint_matches_plain_pregel() {
    let graph = sample_graph();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_pregel_checkpoint_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let plain = graph
        .pregel(
            0,
            10,
            engine_graph::ActiveDirection::Out,
            |id, attr, message| (*attr).max(*message + id as i32),
            |triplet| vec![(triplet.dst_id, *triplet.src_attr)],
            |a, b| a.max(b),
        )
        .unwrap();
    let checkpointed = graph
        .pregel_with_checkpoint(
            0,
            10,
            engine_graph::ActiveDirection::Out,
            |id, attr, message| (*attr).max(*message + id as i32),
            |triplet| vec![(triplet.dst_id, *triplet.src_attr)],
            |a, b| a.max(b),
            &dir,
            1,
            |attr| attr.to_string(),
        )
        .unwrap();
    assert_eq!(checkpointed, plain);
    assert!(dir.join("checkpoint-1").join("vertices.jsonl").exists());
    assert!(dir.join("checkpoint-1").join("_SUCCESS").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn vertex_and_edge_rdds_and_cache_state() {
    let mut graph = sample_graph();
    assert!(!graph.is_cached());
    graph.cache();
    assert!(graph.is_cached());
    graph.unpersist();
    assert!(!graph.is_cached());
    graph.persist();
    assert!(graph.is_cached());

    let vertex_rdd = graph.vertex_rdd();
    assert_eq!(vertex_rdd.count(), 4);
    assert_eq!(vertex_rdd.get(3), Some(30));
    let mapped = vertex_rdd.map_values(|_id, value| value * 2);
    assert_eq!(mapped.get(2), Some(40));
    let filtered = vertex_rdd.filter(|id, _| id % 2 == 0);
    assert_eq!(filtered.count(), 2);

    // Inner join on overlapping ids.
    let other = engine_graph::VertexRDD::from_map(BTreeMap::from([(2, "b"), (9, "z")]));
    let joined = vertex_rdd.join(&other);
    assert_eq!(joined, [(2, (20, "b"))]);

    // EdgeRDD partitioning must agree with Graph::partition_by.
    let edge_rdd = graph.edge_rdd(2).unwrap();
    assert_eq!(edge_rdd.count(), 4);
    assert_eq!(edge_rdd.num_partitions(), 2);
    let partitioned = graph
        .partition_by(engine_graph::PartitionStrategy::EdgePartition1D, 2)
        .unwrap();
    let from_partitioned = engine_graph::EdgeRDD::from_partitioned(&partitioned);
    assert_eq!(from_partitioned.partitions(), edge_rdd.partitions());
    let remapped = edge_rdd.map_edges(|edge| Edge::new(edge.src_id, edge.dst_id, edge.attr * 10));
    assert_eq!(remapped.collect().iter().map(|e| e.attr).sum::<i32>(), 40);

    let vertices_back = engine_graph::VertexRDD::from_partitioned(&partitioned);
    assert_eq!(vertices_back.count(), 4);
    assert_eq!(vertices_back.get(4), Some(40));
}

#[test]
fn vertex_rdd_diff_entries_reports_changed_added_removed() {
    let a = engine_graph::VertexRDD::from_map(BTreeMap::from([(1, 10), (2, 20), (3, 30)]));
    let b = engine_graph::VertexRDD::from_map(BTreeMap::from([(1, 10), (2, 99), (4, 40)]));
    let diff = a.diff_entries(&b);
    let rendered: Vec<(i64, (Option<i32>, Option<i32>))> =
        diff.iter().map(|(id, (x, y))| (*id, (*x, *y))).collect();
    assert_eq!(
        rendered,
        [
            (2, (Some(20), Some(99))),
            (3, (Some(30), None)),
            (4, (None, Some(40))),
        ]
    );
    assert!(a.diff_entries(&a).is_empty());
}

#[test]
fn vertex_rdd_partitioner_and_lineage() {
    let graph = sample_graph();
    // Spark HashPartitioner: non-negative remainder of Long.hashCode(id).
    let expected_id_3 = 1;
    assert_eq!(
        engine_graph::VertexRDD::<i32>::partition_id(3, 2),
        expected_id_3
    );
    let rdd = graph.vertex_rdd().partitioned_by_hash(2);
    assert_eq!(rdd.num_partitions(), Some(2));
    assert_eq!(rdd.partition_of(3), Some(expected_id_3));
    let parts = rdd.repartition(2);
    assert_eq!(parts.iter().map(|p| p.len()).sum::<usize>(), 4);
    assert_eq!(rdd.lineage(), ["Graph.vertexRDD", "partitionByHash"]);
    let mapped = rdd.map_values(|_id, value| value + 1);
    assert_eq!(
        mapped.lineage(),
        ["Graph.vertexRDD", "partitionByHash", "mapValues"]
    );
}

#[test]
fn vertex_rdd_lazy_lineage_recomputes_after_unpersist() {
    use std::cell::Cell;
    use std::rc::Rc;
    let counter = Rc::new(Cell::new(0_usize));
    let source = engine_graph::VertexRDD::from_map(BTreeMap::from([(1, 10), (2, 20)]));
    let cloned_counter = counter.clone();
    let mapped = source.map_values(move |_id, value| {
        cloned_counter.set(cloned_counter.get() + 1);
        value * 2
    });
    // Lazy: no evaluation yet.
    assert_eq!(counter.get(), 0);
    assert_eq!(mapped.collect(), [(1, 20), (2, 40)]);
    assert_eq!(counter.get(), 2);
    // Not cached: a second action recomputes through the lineage.
    assert_eq!(mapped.count(), 2);
    assert_eq!(counter.get(), 4);
    // Cached: memoization stops recomputation.
    mapped.cache();
    assert!(mapped.is_cached());
    assert_eq!(mapped.collect(), [(1, 20), (2, 40)]);
    let after_cache = counter.get();
    assert_eq!(mapped.collect(), [(1, 20), (2, 40)]);
    assert_eq!(counter.get(), after_cache);
    // Unpersist drops the memo: next action recomputes.
    mapped.unpersist();
    assert!(!mapped.is_cached());
    assert_eq!(mapped.collect(), [(1, 20), (2, 40)]);
    assert!(counter.get() > after_cache);
    assert_eq!(mapped.lineage(), ["VertexRDD", "mapValues"]);
}

#[test]
fn vertex_rdd_diff_with_cross_type_and_recompute() {
    let a = engine_graph::VertexRDD::from_map(BTreeMap::from([(1, 10_i64), (2, 20), (3, 30)]));
    let b = engine_graph::VertexRDD::from_map(BTreeMap::from([
        (1, "10".to_string()),
        (2, "99".to_string()),
        (4, "40".to_string()),
    ]));
    let diff = a.diff_with(&b, |x, y| x.to_string() == *y);
    let rendered: Vec<(i64, (Option<i64>, Option<String>))> = diff
        .iter()
        .map(|(id, (x, y))| (*id, (x.clone(), y.clone())))
        .collect();
    assert_eq!(
        rendered,
        [
            (2, (Some(20), Some("99".to_string()))),
            (3, (Some(30), None)),
            (4, (None, Some("40".to_string()))),
        ]
    );

    // recompute() forces lineage re-evaluation even when cached.
    use std::cell::Cell;
    use std::rc::Rc;
    let counter = Rc::new(Cell::new(0_usize));
    let cloned = counter.clone();
    let mapped = a.map_values(move |_id, value| {
        cloned.set(cloned.get() + 1);
        *value
    });
    mapped.cache();
    assert_eq!(mapped.count(), 3);
    let after_first = counter.get();
    assert_eq!(mapped.count(), 3);
    assert_eq!(counter.get(), after_first);
    mapped.recompute();
    assert!(counter.get() > after_first);
}

#[test]
fn weighted_shortest_paths_from_landmarks_preserves_local_extension() {
    use engine_graph::{Edge, Graph};
    use std::collections::BTreeMap;
    let graph = Graph::try_new(
        [(0, ()), (1, ()), (2, ()), (3, ())],
        vec![
            Edge::new(0, 1, 1.0),
            Edge::new(1, 2, 2.0),
            Edge::new(0, 2, 5.0),
            Edge::new(2, 3, 1.0),
            Edge::new(3, 1, 0.5),
        ],
    )
    .unwrap();
    let result = graph.weighted_shortest_paths_from_landmarks(&[0, 3, 99]);
    let expected: BTreeMap<i64, BTreeMap<i64, f64>> = BTreeMap::from([
        (0, BTreeMap::from([(0, 0.0)])),
        (1, BTreeMap::from([(0, 1.0), (3, 0.5)])),
        (2, BTreeMap::from([(0, 3.0), (3, 2.5)])),
        (3, BTreeMap::from([(0, 4.0), (3, 0.0)])),
    ]);
    assert_eq!(result.vertices(), &expected);
    assert_eq!(result.edge_count(), graph.edge_count());
}
