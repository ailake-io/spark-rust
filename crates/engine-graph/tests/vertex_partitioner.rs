use engine_graph::{Graph, PartitionStrategy, VertexRDD};
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};

const REFERENCE: &str = include_str!("fixtures/vertex_hash_partitions_4_3_0.csv");

fn reference() -> impl Iterator<Item = (i64, usize, usize)> {
    REFERENCE.lines().skip(1).map(|line| {
        let columns = line.split(',').collect::<Vec<_>>();
        assert_eq!(columns.len(), 3);
        (
            columns[0].parse().unwrap(),
            columns[1].parse().unwrap(),
            columns[2].parse().unwrap(),
        )
    })
}

#[test]
fn vertex_hash_matches_spark_hash_partitioner_for_long_ids() {
    let mut count = 0;
    for (id, partitions, expected) in reference() {
        assert_eq!(
            VertexRDD::<()>::partition_id(id, partitions),
            expected,
            "vertex={id} partitions={partitions}"
        );
        count += 1;
    }
    assert_eq!(count, 1450);
    // Negative Long.hashCode: clearing its sign bit used to return 0, Spark returns 1.
    assert_eq!(VertexRDD::<()>::partition_id(1_i64 << 31, 3), 1);
}

#[test]
fn partition_metadata_and_vertex_buckets_agree_with_spark_reference() {
    let vertices = [i64::MIN, i64::MAX, 1_i64 << 31, -1, 0, 10];
    let graph =
        Graph::<String, ()>::try_new(vertices.map(|id| (id, id.to_string())), vec![]).unwrap();
    let partitioned = graph.vertex_rdd().partitioned_by_hash(7);
    let oracle = reference()
        .filter(|row| row.1 == 7)
        .map(|(id, _, p)| (id, p))
        .collect::<BTreeMap<_, _>>();
    let buckets = partitioned.repartition(7);
    assert_eq!(buckets.iter().map(Vec::len).sum::<usize>(), vertices.len());
    for (bucket, items) in buckets.iter().enumerate() {
        for (id, value) in items {
            assert_eq!(bucket, oracle[id]);
            assert_eq!(partitioned.partition_of(*id), Some(oracle[id]));
            assert_eq!(*value, id.to_string());
        }
    }
    let mapped = partitioned.map_values(|_, value| value.len());
    assert_eq!(mapped.num_partitions(), Some(7));
    for id in vertices {
        assert_eq!(mapped.partition_of(id), Some(oracle[&id]));
    }
    for strategy in [
        PartitionStrategy::EdgePartition1D,
        PartitionStrategy::EdgePartition2D,
        PartitionStrategy::RandomVertexCut,
        PartitionStrategy::CanonicalRandomVertexCut,
    ] {
        let isolated = graph.partition_by(strategy, 7).unwrap();
        for id in vertices {
            assert_eq!(
                isolated.vertex_replicas(id),
                vec![oracle[&id]],
                "isolated vertex {id}"
            );
        }
    }
}

#[test]
fn invalid_counts_are_not_silently_coerced_to_one_partition() {
    let graph = Graph::<(), ()>::try_new([(0, ())], vec![]).unwrap();
    let vertices = graph.vertex_rdd();
    assert!(catch_unwind(|| VertexRDD::<()>::partition_id(0, 0)).is_err());
    assert!(catch_unwind(|| VertexRDD::<()>::partition_id(0, i32::MAX as usize + 1)).is_err());
    assert!(catch_unwind(AssertUnwindSafe(|| vertices.repartition(0))).is_err());
    assert!(catch_unwind(AssertUnwindSafe(|| vertices.partitioned_by_hash(0))).is_err());
}
