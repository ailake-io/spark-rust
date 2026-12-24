use engine_rdd::{HashPartitioner, Rdd};
use std::collections::HashMap;

#[test]
fn explicit_hash_partitioner_uses_scala_tuple2_product_hash_for_scalar_pairs() {
    let assignments = Rdd::parallelize(
        vec![
            (("Aa".to_owned(), 1_i32), 0),
            (("BB".to_owned(), 2_i32), 1),
            (("CC".to_owned(), 3_i32), 2),
            (("Aa".to_owned(), 1_i32), 3),
        ],
        3,
    )
    .expect("source pair RDD")
    .partition_by_partitioner(HashPartitioner::new(13).expect("JVM hash partitioner"))
    .expect("tuple keys should partition with Scala hashCode")
    .map_partitions_with_index(|partition, rows| {
        rows.into_iter().map(|(key, _)| (partition, key)).collect()
    })
    .collect()
    .expect("partition IDs should collect");

    let observed: HashMap<_, _> = assignments
        .into_iter()
        .map(|(partition, key)| (key, partition))
        .collect();
    // Tuple2.hashCode uses Scala 2.13 MurmurHash3.productHash with the
    // productSeed and "Tuple2" prefix before hashing its two elements.
    assert_eq!(observed[&("Aa".to_owned(), 1_i32)], 11);
    assert_eq!(observed[&("BB".to_owned(), 2_i32)], 7);
    assert_eq!(observed[&("CC".to_owned(), 3_i32)], 2);
}
