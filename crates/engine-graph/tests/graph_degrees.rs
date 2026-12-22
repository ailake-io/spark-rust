use engine_graph::{Edge, Graph};
use serde_json::Value;
use std::collections::BTreeMap;

fn expected_degrees(row: &Value) -> BTreeMap<i64, u64> {
    row["degrees"]
        .as_array()
        .unwrap()
        .iter()
        .map(|vertex| (vertex[0].as_i64().unwrap(), vertex[1].as_u64().unwrap()))
        .collect()
}

#[test]
fn graph_degree_views_match_spark_and_omit_zero_degree_vertices() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/degrees_4_3_0.json")).unwrap();
    assert_eq!(rows.len(), 6);
    let graph = Graph::try_new(
        [
            (-1, "negative"),
            (0, "zero"),
            (1, "one"),
            (2, "two"),
            (9, "isolated"),
            (i64::MIN, "minimum"),
        ],
        vec![
            Edge::new(-1, 0, 1),
            Edge::new(0, 1, 2),
            Edge::new(0, 1, 3),
            Edge::new(1, -1, 4),
            Edge::new(1, 1, 5),
            Edge::new(1, 2, 6),
            Edge::new(i64::MIN, 1, 7),
        ],
    )
    .unwrap();
    assert_eq!(graph.in_degrees(), expected_degrees(&rows[0]));
    assert_eq!(graph.out_degrees(), expected_degrees(&rows[1]));
    assert_eq!(graph.degrees(), expected_degrees(&rows[2]));

    let empty = Graph::<String, i32>::try_new([], Vec::new()).unwrap();
    assert!(expected_degrees(&rows[3]).is_empty());
    assert!(expected_degrees(&rows[4]).is_empty());
    assert!(expected_degrees(&rows[5]).is_empty());
    assert!(empty.in_degrees().is_empty());
    assert!(empty.out_degrees().is_empty());
    assert!(empty.degrees().is_empty());
}
