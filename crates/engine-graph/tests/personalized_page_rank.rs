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

fn compare_cases(mode: &str) {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/personalized_pagerank_4_3_0.json")).unwrap();
    let mut count = 0;
    for row in rows.into_iter().filter(|row| row["mode"] == mode) {
        let vertices = row["vertices"]
            .as_array()
            .unwrap()
            .iter()
            .map(|id| (id.as_i64().unwrap(), ()));
        let edges = row["edges"].as_array().unwrap().iter().map(|edge| {
            Edge::new(
                edge[0].as_i64().unwrap(),
                edge[1].as_i64().unwrap(),
                "original attribute",
            )
        });
        let graph = Graph::try_new(vertices, edges.collect()).unwrap();
        let source = row["source"].as_i64().unwrap();
        let iterations = row["iterations"].as_u64().unwrap() as usize;
        let reset = number(&row["reset"]);
        let result = if mode == "static" {
            graph
                .page_rank_personalized(iterations, reset, source)
                .unwrap()
        } else {
            graph
                .page_rank_personalized_until_convergence(
                    number(&row["tolerance"]),
                    reset,
                    iterations,
                    source,
                )
                .unwrap()
        };
        let label = format!(
            "{} {mode} source={source} iterations={iterations} reset={reset} tol={}",
            row["graph"], row["tolerance"]
        );
        assert_eq!(
            result.vertex_count(),
            row["ranks"].as_array().unwrap().len()
        );
        for rank in row["ranks"].as_array().unwrap() {
            same_number(
                result.vertices()[&rank[0].as_i64().unwrap()],
                number(&rank[1]),
                &label,
            );
        }
        let mut actual = result.edges().iter().collect::<Vec<_>>();
        actual.sort_by_key(|edge| (edge.src_id, edge.dst_id));
        let expected = row["weights"].as_array().unwrap();
        assert_eq!(actual.len(), expected.len());
        for (actual, expected) in actual.iter().zip(expected) {
            assert_eq!(
                (actual.src_id, actual.dst_id),
                (expected[0].as_i64().unwrap(), expected[1].as_i64().unwrap())
            );
            same_number(actual.attr, number(&expected[2]), &label);
        }
        count += 1;
    }
    assert_eq!(count, if mode == "static" { 28 } else { 25 });
}

#[test]
fn fixed_personalized_ranks_and_weights_match_graphx() {
    compare_cases("static");
}

#[test]
fn personalized_delta_convergence_matches_graphx() {
    compare_cases("convergence");
}

#[test]
fn personalized_validation_and_local_nonconvergence_bound() {
    let graph = Graph::try_new(
        [(1, ()), (2, ())],
        vec![Edge::new(1, 2, ()), Edge::new(2, 1, ())],
    )
    .unwrap();
    assert!(matches!(
        graph.page_rank_personalized(0, 0.15, 1),
        Err(GraphError::InvalidIterationCount)
    ));
    for probability in [f64::NAN, f64::INFINITY, -0.1, 1.1] {
        assert!(matches!(
            graph.page_rank_personalized(1, probability, 1),
            Err(GraphError::InvalidResetProbability)
        ));
        assert!(matches!(
            graph.page_rank_personalized_until_convergence(0.001, probability, 10, 1),
            Err(GraphError::InvalidResetProbability)
        ));
    }
    for tolerance in [f64::NAN, -1.0] {
        assert!(matches!(
            graph.page_rank_personalized_until_convergence(tolerance, 0.15, 10, 1),
            Err(GraphError::InvalidTolerance)
        ));
    }
    for bound in [0, engine_graph::MAX_LOCAL_PAGERANK_ITERATIONS + 1] {
        assert!(matches!(
            graph.page_rank_personalized_until_convergence(0.001, 0.15, bound, 1),
            Err(GraphError::InvalidIterationCount)
        ));
    }
    // With reset=0 a cyclic personalized graph can keep sending forever in
    // unbounded GraphX. The explicit Rust bound returns a finite partial rank.
    let partial = graph
        .page_rank_personalized_until_convergence(0.0, 0.0, 5, 1)
        .unwrap();
    assert!(partial.vertices().values().all(|rank| rank.is_finite()));
    same_number(
        partial.vertices().values().sum(),
        1.0,
        "local bounded result mass",
    );
}
