use engine_graph::{Edge, EdgeRDD, Graph, GraphError, PartitionStrategy};
use std::collections::BTreeMap;

const REFERENCE: &str = include_str!("fixtures/graphx_partitions_4_3_0.csv");

fn strategy(name: &str) -> PartitionStrategy {
    match name {
        "EdgePartition1D" => PartitionStrategy::EdgePartition1D,
        "EdgePartition2D" => PartitionStrategy::EdgePartition2D,
        "RandomVertexCut" => PartitionStrategy::RandomVertexCut,
        "CanonicalRandomVertexCut" => PartitionStrategy::CanonicalRandomVertexCut,
        _ => panic!("unknown reference strategy {name}"),
    }
}

fn reference_rows() -> impl Iterator<Item = (&'static str, i64, i64, usize, i32)> {
    REFERENCE.lines().skip(1).map(|line| {
        let columns = line.split(',').collect::<Vec<_>>();
        assert_eq!(columns.len(), 5);
        (
            columns[0],
            columns[1].parse().unwrap(),
            columns[2].parse().unwrap(),
            columns[3].parse().unwrap(),
            columns[4].parse().unwrap(),
        )
    })
}

#[test]
fn all_four_strategies_match_spark_4_3_reference() {
    let mut count = 0;
    let mut negative = 0;
    for (name, src, dst, partitions, expected) in reference_rows() {
        assert_eq!(
            strategy(name).get_partition(src, dst, partitions),
            expected,
            "{name} src={src} dst={dst} partitions={partitions}"
        );
        negative += usize::from(expected < 0);
        count += 1;
    }
    assert_eq!(count, 12_672);
    assert!(
        negative > 0,
        "retain Java's signed-absolute-value edge cases"
    );
}

#[test]
fn graph_and_edge_rdd_move_each_edge_to_the_reference_partition() {
    let vertices = [-100, 0, 1, 2, 3, 10, 100, 999].map(|id| (id, id));
    let edges = [
        (0, 1),
        (1, 0),
        (2, 3),
        (3, 2),
        (-100, 100),
        (100, -100),
        (10, 0),
        (0, 10),
        (1, 1),
        (0, 1),
    ]
    .into_iter()
    .enumerate()
    .map(|(id, (src, dst))| Edge::new(src, dst, id))
    .collect::<Vec<_>>();
    let graph = Graph::try_new(vertices, edges.clone()).unwrap();
    let oracle = reference_rows()
        .filter(|row| row.3 == 7)
        .map(|(name, src, dst, _, expected)| ((name, src, dst), expected))
        .collect::<BTreeMap<_, _>>();
    for name in [
        "EdgePartition1D",
        "EdgePartition2D",
        "RandomVertexCut",
        "CanonicalRandomVertexCut",
    ] {
        let partitioned = graph.partition_by(strategy(name), 7).unwrap();
        let edge_rdd = EdgeRDD::from_partitioned(&partitioned);
        let mut observed = Vec::new();
        for (partition_id, partition) in partitioned.partitions().iter().enumerate() {
            assert_eq!(edge_rdd.partitions()[partition_id], partition.edges());
            for edge in partition.edges() {
                assert_eq!(
                    partition_id as i32,
                    oracle[&(name, edge.src_id, edge.dst_id)]
                );
                assert!(partition.vertices().contains_key(&edge.src_id));
                assert!(partition.vertices().contains_key(&edge.dst_id));
                observed.push(edge.attr);
            }
        }
        observed.sort();
        assert_eq!(
            observed,
            (0..edges.len()).collect::<Vec<_>>(),
            "each occurrence preserved for {name}"
        );
        assert!(
            !partitioned.vertex_replicas(999).is_empty(),
            "isolated vertex preserved"
        );
    }
}

#[test]
fn corrected_1d_formula_and_hash_partition_bucket_are_explicit() {
    // The previous 48271/mod-Int.MaxValue formula returned 1 here; Spark returns 2.
    assert_eq!(PartitionStrategy::EdgePartition1D.edge_partition(1, 5), 2);
    let graph =
        Graph::try_new([(i64::MIN, ()), (0, ())], vec![Edge::new(i64::MIN, 0, ())]).unwrap();
    assert_eq!(
        PartitionStrategy::EdgePartition1D.get_partition(i64::MIN, 0, 3),
        -2
    );
    let partitioned = graph
        .partition_by(PartitionStrategy::EdgePartition1D, 3)
        .unwrap();
    assert_eq!(partitioned.partition(1).edges().len(), 1);
    let edge_rdd = EdgeRDD::from_partitioned(&partitioned);
    let from_graph = EdgeRDD::from_graph(&graph, 3).unwrap();
    assert_eq!(from_graph.partitions(), edge_rdd.partitions());
    assert!(matches!(
        graph.partition_by(PartitionStrategy::EdgePartition1D, 0),
        Err(GraphError::InvalidPartitionCount)
    ));
    assert!(matches!(
        graph.partition_by(PartitionStrategy::EdgePartition1D, i32::MAX as usize + 1),
        Err(GraphError::InvalidPartitionCount)
    ));
}

#[test]
fn signed_strategy_indices_are_normalized_like_spark_hash_partitioner() {
    let reference: serde_json::Value = serde_json::from_str(include_str!(
        "fixtures/partition_strategy_hash_buckets_4_3_0.json"
    ))
    .unwrap();
    let pairs = [
        (i64::MIN, 0),
        (i64::MIN, 1),
        (0, i64::MIN),
        (i64::MIN, i64::MAX),
        (i64::MAX, i64::MIN),
        (-1, i64::MIN),
        (i64::MIN, -1),
        (1, i64::MAX),
        (i64::MAX, 1),
        (0, 1),
        (1, 0),
    ];
    let graph = Graph::from_edges(
        pairs
            .into_iter()
            .enumerate()
            .map(|(tag, (src_id, dst_id))| Edge::new(src_id, dst_id, tag))
            .collect(),
        (),
    );

    for name in [
        "EdgePartition1D",
        "EdgePartition2D",
        "RandomVertexCut",
        "CanonicalRandomVertexCut",
    ] {
        for row in reference[name].as_array().unwrap() {
            let num_partitions = row["partitions"].as_u64().unwrap() as usize;
            let mut expected: Vec<_> = row["edges"]
                .as_array()
                .unwrap()
                .iter()
                .map(|edge| {
                    (
                        edge[0].as_i64().unwrap() as usize,
                        edge[1].as_i64().unwrap(),
                        edge[2].as_i64().unwrap(),
                        edge[3].as_u64().unwrap() as usize,
                    )
                })
                .collect();
            expected.sort();

            let partitioned = graph.partition_by(strategy(name), num_partitions).unwrap();
            let mut actual: Vec<_> = partitioned
                .partitions()
                .iter()
                .enumerate()
                .flat_map(|(partition_id, partition)| {
                    partition
                        .edges()
                        .iter()
                        .map(move |edge| (partition_id, edge.src_id, edge.dst_id, edge.attr))
                })
                .collect();
            actual.sort();
            assert_eq!(actual, expected, "{name}, n={num_partitions}");

            let edge_rdd = EdgeRDD::from_partitioned(&partitioned);
            for (partition_id, partition) in partitioned.partitions().iter().enumerate() {
                assert_eq!(edge_rdd.partitions()[partition_id], partition.edges());
            }
            if name == "EdgePartition1D" {
                let rebuilt = EdgeRDD::from_graph(&graph, num_partitions).unwrap();
                let mut rebuilt_rows: Vec<_> = rebuilt
                    .partitions()
                    .iter()
                    .enumerate()
                    .flat_map(|(partition_id, edges)| {
                        edges
                            .iter()
                            .map(move |edge| (partition_id, edge.src_id, edge.dst_id, edge.attr))
                    })
                    .collect();
                rebuilt_rows.sort();
                assert_eq!(
                    rebuilt_rows, expected,
                    "EdgeRDD::from_graph {name}, n={num_partitions}"
                );
            }
        }
    }
}
