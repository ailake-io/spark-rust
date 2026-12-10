use engine_rdd::{Rdd, RddError};

#[test]
fn combine_by_key_uses_the_three_callbacks_across_multiple_partitions() {
    // parallelize places these rows into three contiguous source partitions:
    // [k:1, k:2], [only_left:4, only_middle:8], [k:3, only_right:16].
    let source = Rdd::parallelize(
        vec![
            ("k", 1),
            ("k", 2),
            ("only_left", 4),
            ("only_middle", 8),
            ("k", 3),
            ("only_right", 16),
        ],
        3,
    )
    .expect("source RDD");

    // Distinct callback markers make createCombiner, mergeValue and
    // mergeCombiners observable without assuming distributed callback order.
    let combined = source
        .combine_by_key_with_partitions(
            5,
            |value| format!("C{value}"),
            |combiner, value| format!("{combiner}+V{value}"),
            |left, right| format!("M({left},{right})"),
        )
        .expect("combineByKey with five output partitions");

    assert_eq!(combined.num_partitions(), 5);
    let mut rows = combined.collect().expect("combined rows");
    rows.sort_unstable();
    assert_eq!(
        rows,
        vec![
            ("k", "M(C1+V2,C3)".to_owned()),
            ("only_left", "C4".to_owned()),
            ("only_middle", "C8".to_owned()),
            ("only_right", "C16".to_owned()),
        ]
    );
}

#[test]
fn combine_by_key_does_not_synthesize_missing_keys_and_rejects_zero_partitions() {
    let empty = Rdd::parallelize(Vec::<(&str, i32)>::new(), 4).expect("empty source RDD");
    let result = empty
        .combine_by_key_with_partitions(2, |value| value, |sum, value| sum + value, |a, b| a + b)
        .expect("combine empty input");

    assert_eq!(result.num_partitions(), 2);
    assert!(result.collect().expect("empty combined output").is_empty());

    assert!(matches!(
        empty.combine_by_key_with_partitions(
            0,
            |value| value,
            |sum, value| sum + value,
            |a, b| a + b,
        ),
        Err(RddError::InvalidPartitionCount)
    ));
}
