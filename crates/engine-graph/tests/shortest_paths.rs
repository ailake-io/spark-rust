use engine_graph::{Edge, Graph, shortest_paths};
use serde_json::Value;
use std::collections::BTreeMap;

fn number(value: &Value) -> f64 {
    value
        .as_f64()
        .unwrap_or_else(|| match value.as_str().unwrap() {
            "NaN" => f64::NAN,
            "Infinity" => f64::INFINITY,
            "-Infinity" => f64::NEG_INFINITY,
            other => panic!("invalid reference number {other}"),
        })
}

fn cases() -> Vec<Value> {
    serde_json::from_str(include_str!("fixtures/shortest_paths_4_3_0.json")).unwrap()
}

fn input(row: &Value) -> Graph<(), f64> {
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
                    number(&edge[2]),
                )
            })
            .collect(),
    )
    .unwrap()
}

fn landmarks(row: &Value) -> Vec<i64> {
    row["landmarks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|id| id.as_i64().unwrap())
        .collect()
}

fn expected(row: &Value) -> BTreeMap<i64, BTreeMap<i64, i32>> {
    row["distances"]
        .as_array()
        .unwrap()
        .iter()
        .map(|vertex| {
            let distances = vertex[1]
                .as_array()
                .unwrap()
                .iter()
                .map(|pair| (pair[0].as_i64().unwrap(), pair[1].as_i64().unwrap() as i32))
                .collect();
            (vertex[0].as_i64().unwrap(), distances)
        })
        .collect()
}

#[test]
fn free_function_matches_graphx_directed_hop_distances() {
    let rows = cases();
    assert_eq!(rows.len(), 35);
    for row in rows {
        assert_eq!(
            shortest_paths(&input(&row), landmarks(&row)),
            expected(&row),
            "{} {}",
            row["graph"],
            row["case"]
        );
    }
}

#[test]
fn graph_method_matches_graphx_and_preserves_edge_attributes() {
    let rows = cases();
    assert_eq!(rows.len(), 35);
    for row in rows {
        let graph = input(&row);
        let output = graph.shortest_paths(&landmarks(&row));
        let actual: BTreeMap<_, BTreeMap<_, _>> = output
            .vertices()
            .iter()
            .map(|(&id, distances)| {
                (
                    id,
                    distances
                        .iter()
                        .map(|(&target, &d)| (target, d as f64))
                        .collect(),
                )
            })
            .collect();
        let expected: BTreeMap<_, BTreeMap<_, _>> = expected(&row)
            .into_iter()
            .map(|(id, distances)| {
                (
                    id,
                    distances
                        .into_iter()
                        .map(|(target, d)| (target, f64::from(d)))
                        .collect(),
                )
            })
            .collect();
        assert_eq!(actual, expected, "{} {}", row["graph"], row["case"]);
        // Rust retains the input edge order; GraphX iteration order is not a contract.
        assert_eq!(output.edges().len(), graph.edges().len());
        for (actual, original) in output.edges().iter().zip(graph.edges()) {
            assert_eq!(
                (actual.src_id, actual.dst_id),
                (original.src_id, original.dst_id)
            );
            assert_eq!(actual.attr.to_bits(), original.attr.to_bits());
        }
        let mut actual = output
            .edges()
            .iter()
            .map(|e| (e.src_id, e.dst_id, e.attr.to_bits()))
            .collect::<Vec<_>>();
        let mut reference = row["result_edges"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| {
                (
                    e[0].as_i64().unwrap(),
                    e[1].as_i64().unwrap(),
                    number(&e[2]).to_bits(),
                )
            })
            .collect::<Vec<_>>();
        actual.sort_unstable();
        reference.sort_unstable();
        assert_eq!(actual, reference);
    }
}

#[test]
fn graph_method_accepts_generic_edges_and_returns_integer_hops() {
    struct Vertex;
    let graph = Graph::try_new(
        [(1, Vertex), (2, Vertex), (3, Vertex)],
        vec![Edge::new(1, 2, "original"), Edge::new(2, 3, "payload")],
    )
    .unwrap();
    let result: Graph<BTreeMap<i64, i32>, &str> = graph.shortest_paths(&[3, 3, 99]);
    assert_eq!(
        result.vertices(),
        &BTreeMap::from([
            (1, BTreeMap::from([(3, 2)])),
            (2, BTreeMap::from([(3, 1)])),
            (3, BTreeMap::from([(3, 0)])),
        ])
    );
    assert_eq!(result.edges(), graph.edges());
}
