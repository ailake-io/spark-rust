use engine_rdd::{Rdd, RddError};

#[test]
fn tree_aggregate_handles_empty_partitions_and_cloned_mutable_zero_values() {
    let source = Rdd::parallelize(vec![1, 2, 3, 4, 5], 8).expect("source RDD");
    let caller_zero = Vec::<i32>::new();
    let result = source
        .tree_aggregate(
            caller_zero.clone(),
            |mut values, value| {
                values.push(value);
                values
            },
            |mut left, right| {
                left.extend(right);
                left
            },
            2,
        )
        .expect("tree aggregate");

    assert_eq!(result, vec![1, 2, 3, 4, 5]);
    assert!(
        caller_zero.is_empty(),
        "caller zero value must not be mutated"
    );

    let empty = Rdd::parallelize(Vec::<i32>::new(), 5).expect("empty RDD");
    assert_eq!(
        empty
            .tree_aggregate(
                Vec::<i32>::new(),
                |mut values, value| {
                    values.push(value);
                    values
                },
                |mut left, right| {
                    left.extend(right);
                    left
                },
                3,
            )
            .expect("empty tree aggregate returns zero"),
        Vec::<i32>::new()
    );
}

#[test]
fn tree_aggregate_and_tree_reduce_validate_depth_and_reduce_empty_partitions() {
    let source = Rdd::parallelize(vec![1, 2, 3], 7).expect("source RDD");
    assert_eq!(
        source
            .tree_aggregate(0_i64, |sum, value| sum + i64::from(value), |a, b| a + b, 1)
            .expect("depth one tree aggregate"),
        6
    );
    assert_eq!(
        source
            .tree_aggregate(0_i64, |sum, value| sum + i64::from(value), |a, b| a + b, 4)
            .expect("depth four tree aggregate"),
        6
    );
    assert_eq!(source.tree_reduce(|left, right| left + right, 3), Ok(6));
    assert_eq!(
        source.tree_aggregate(0_i64, |sum, value| sum + i64::from(value), |a, b| a + b, 0,),
        Err(RddError::InvalidTreeDepth)
    );
    assert_eq!(
        source.tree_reduce(|left, right| left + right, 0),
        Err(RddError::InvalidTreeDepth)
    );
    let empty = Rdd::parallelize(Vec::<i32>::new(), 4).expect("empty RDD");
    assert_eq!(
        empty.tree_reduce(|left, right| left + right, 2),
        Err(RddError::EmptyReduce)
    );
}
