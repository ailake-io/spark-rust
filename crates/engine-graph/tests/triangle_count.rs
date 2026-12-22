use engine_graph::{Edge, Graph};
use serde_json::Value;
use std::collections::BTreeMap;

fn cases() -> Vec<Value> {
    serde_json::from_str(include_str!("fixtures/triangle_count_4_3_0.json")).unwrap()
}

fn graph(row: &Value) -> Graph<(), i32> {
    Graph::try_new(
        row["vertices"]
            .as_array()
            .unwrap()
            .iter()
            .map(|id| (id.as_i64().unwrap(), ())),
        row["edges"]
            .as_array()
            .unwrap()
            .iter()
            .map(|edge| {
                Edge::new(
                    edge[0].as_i64().unwrap(),
                    edge[1].as_i64().unwrap(),
                    edge[2].as_i64().unwrap() as i32,
                )
            })
            .collect(),
    )
    .unwrap()
}

fn expected(row: &Value) -> BTreeMap<i64, u64> {
    row["counts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|pair| (pair[0].as_i64().unwrap(), pair[1].as_u64().unwrap()))
        .collect()
}

#[test]
fn per_vertex_triangle_counts_match_graphx_on_oriented_and_duplicate_edges() {
    let rows = cases();
    assert_eq!(rows.len(), 11);
    for row in rows {
        let input = graph(&row);
        let output = input.triangle_count();
        assert_eq!(output.vertices(), &expected(&row), "{}", row["graph"]);
        assert_eq!(
            output.edges(),
            input.edges(),
            "GraphX keeps original oriented edges: {}",
            row["graph"]
        );
    }
}
