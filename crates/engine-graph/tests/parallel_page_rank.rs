use engine_graph::{Edge, Graph, GraphError};
use serde_json::Value;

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

fn same_number(actual: f64, expected: f64, label: &str) {
    if expected.is_nan() {
        assert!(actual.is_nan(), "{label}: expected NaN, got {actual}");
    } else if expected.is_infinite() {
        assert_eq!(actual, expected, "{label}");
    } else {
        assert!(
            (actual - expected).abs() <= 1e-10 * expected.abs().max(1.0),
            "{label}: expected {expected}, got {actual}"
        );
    }
}

fn compare_cases(duplicate: bool) {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/parallel_pagerank_4_3_0.json")).unwrap();
    let mut count = 0;
    for row in rows
        .into_iter()
        .filter(|row| (row["graph"] == "duplicate_sources") == duplicate)
    {
        let vertices = row["vertices"]
            .as_array()
            .unwrap()
            .iter()
            .map(|id| (id.as_i64().unwrap(), ()));
        let edges = row["edges"]
            .as_array()
            .unwrap()
            .iter()
            .map(|edge| {
                Edge::new(
                    edge[0].as_i64().unwrap(),
                    edge[1].as_i64().unwrap(),
                    "discarded attribute",
                )
            })
            .collect();
        let sources = row["sources"]
            .as_array()
            .unwrap()
            .iter()
            .map(|id| id.as_i64().unwrap())
            .collect::<Vec<_>>();
        let graph = Graph::try_new(vertices, edges).unwrap();
        let result = graph
            .page_rank_parallel_personalized(
                row["iterations"].as_u64().unwrap() as usize,
                number(&row["reset"]),
                &sources,
            )
            .unwrap();
        let label = format!(
            "{} n={} reset={}",
            row["graph"], row["iterations"], row["reset"]
        );
        assert_eq!(
            result.vertex_count(),
            row["ranks"].as_array().unwrap().len()
        );
        for rank in row["ranks"].as_array().unwrap() {
            let actual = &result.vertices()[&rank[0].as_i64().unwrap()];
            assert_eq!(actual.len(), sources.len());
            for (index, expected) in rank[1].as_array().unwrap().iter().enumerate() {
                same_number(
                    actual[index],
                    number(expected),
                    &format!("{label} id={} column={index}", rank[0]),
                );
            }
        }
        let mut edges = result.edges().iter().collect::<Vec<_>>();
        edges.sort_by_key(|edge| (edge.src_id, edge.dst_id));
        let expected = row["weights"].as_array().unwrap();
        assert_eq!(edges.len(), expected.len());
        for (actual, expected) in edges.iter().zip(expected) {
            assert_eq!(
                (actual.src_id, actual.dst_id),
                (expected[0].as_i64().unwrap(), expected[1].as_i64().unwrap())
            );
            same_number(actual.attr, number(&expected[2]), &label);
        }
        count += 1;
    }
    assert_eq!(count, if duplicate { 15 } else { 120 });
}

#[test]
fn parallel_personalized_ranks_and_weights_match_graphx() {
    compare_cases(false);
}

#[test]
fn duplicate_sources_match_graphx_coordinate_semantics() {
    compare_cases(true);
}

#[test]
fn invalid_parallel_personalized_parameters_are_rejected() {
    let graph = Graph::try_new([(1, ())], Vec::<Edge<()>>::new()).unwrap();
    assert!(matches!(
        graph.page_rank_parallel_personalized(0, 0.15, &[1]),
        Err(GraphError::InvalidIterationCount)
    ));
    assert!(matches!(
        graph.page_rank_parallel_personalized(1, 0.15, &[]),
        Err(GraphError::EmptyPageRankSources)
    ));
    for reset in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.1, 1.1] {
        assert!(matches!(
            graph.page_rank_parallel_personalized(1, reset, &[1]),
            Err(GraphError::InvalidResetProbability)
        ));
    }
}
