use engine_rdd::{Rdd, RddStorageLevel};

#[test]
fn get_storage_level_matches_none_memory_only_persist_and_unpersist_states() {
    let source = Rdd::parallelize(vec![1_i32, 2, 3], 2).expect("source RDD");
    assert_eq!(source.get_storage_level(), RddStorageLevel::None);

    let cached = source.cache();
    assert_eq!(cached.get_storage_level(), RddStorageLevel::MemoryOnly);
    assert_eq!(source.get_storage_level(), RddStorageLevel::MemoryOnly);
    assert_eq!(cached.collect().expect("materialize cache"), [1, 2, 3]);
    assert_eq!(cached.get_storage_level(), RddStorageLevel::MemoryOnly);
    cached.unpersist().expect("unpersist cache");
    assert_eq!(cached.get_storage_level(), RddStorageLevel::None);

    let persisted = Rdd::parallelize(vec![4_i32, 5], 2)
        .expect("persist source")
        .persist();
    assert_eq!(persisted.get_storage_level(), RddStorageLevel::MemoryOnly);
    assert_eq!(persisted.collect().expect("materialize persist"), [4, 5]);
    persisted.unpersist().expect("unpersist persisted RDD");
    assert_eq!(persisted.get_storage_level(), RddStorageLevel::None);
}
