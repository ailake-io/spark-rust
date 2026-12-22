use engine_graph::{Graph, PartitionStrategy};
use serde_json::Value;
use std::collections::BTreeMap;

fn expected_vertices(row: &Value) -> BTreeMap<i64, String> {
    row["vertices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|vertex| {
            (
                vertex[0].as_i64().unwrap(),
                vertex[1].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

fn edge_rows(row: &Value) -> Vec<(i64, i64, i32)> {
    row["edges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|edge| {
            (
                edge[0].as_i64().unwrap(),
                edge[1].as_i64().unwrap(),
                i32::try_from(edge[2].as_i64().unwrap()).unwrap(),
            )
        })
        .collect()
}

fn assert_graph_matches(graph: &Graph<String, i32>, expected: &Value) {
    assert_eq!(graph.vertices(), &expected_vertices(expected));
    let mut actual: Vec<_> = graph
        .edges()
        .iter()
        .map(|edge| (edge.src_id, edge.dst_id, edge.attr))
        .collect();
    actual.sort();
    assert_eq!(actual, edge_rows(expected));
}

#[test]
fn from_edge_tuples_matches_spark_duplicate_and_partition_strategy_semantics() {
    let reference: Value =
        serde_json::from_str(include_str!("fixtures/graph_edge_tuples_4_3_0.json")).unwrap();
    let raw_edges = vec![
        (1, 2),
        (1, 2),
        (2, 1),
        (2, 2),
        (2, 2),
        (i64::MIN, 9),
        (9, -1),
        (9, -1),
    ];
    assert_graph_matches(
        &Graph::from_edge_tuples(raw_edges.clone(), "default".to_owned(), None),
        &reference["none"],
    );

    for (strategy, name) in [
        (PartitionStrategy::EdgePartition1D, "EdgePartition1D"),
        (PartitionStrategy::EdgePartition2D, "EdgePartition2D"),
        (PartitionStrategy::RandomVertexCut, "RandomVertexCut"),
        (
            PartitionStrategy::CanonicalRandomVertexCut,
            "CanonicalRandomVertexCut",
        ),
    ] {
        assert_graph_matches(
            &Graph::from_edge_tuples(raw_edges.clone(), "default".to_owned(), Some(strategy)),
            &reference["unique"][name],
        );
    }

    assert_graph_matches(
        &Graph::from_edge_tuples(Vec::new(), "default".to_owned(), None),
        &reference["empty_none"],
    );
    assert_graph_matches(
        &Graph::from_edge_tuples(
            Vec::new(),
            "default".to_owned(),
            Some(PartitionStrategy::EdgePartition1D),
        ),
        &reference["empty_unique"],
    );
}
