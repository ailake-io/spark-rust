use engine_graph::{Graph, GraphError};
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

fn compare_cases(boundary: bool) {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/pagerank_4_3_0.json")).unwrap();
    let mut checked = 0;
    for row in rows {
        let reset = number(&row["reset"]);
        let is_boundary = reset == 0.0
            || row["graph"] == "empty"
            || number(&row["tolerance"]).is_infinite()
            || (reset == 1.0 && row["mode"] == "convergence");
        if is_boundary != boundary {
            continue;
        }
        let vertices = row["vertices"]
            .as_array()
            .unwrap()
            .iter()
            .map(|id| (id.as_i64().unwrap(), 123));
        let edges = row["edges"].as_array().unwrap().iter().map(|edge| {
            engine_graph::Edge::new(edge[0].as_i64().unwrap(), edge[1].as_i64().unwrap(), 999)
        });
        let graph = Graph::try_new(vertices, edges.collect()).unwrap();
        let output: Graph<f64, f64> = if row["mode"] == "static" {
            graph
                .page_rank(row["iterations"].as_u64().unwrap() as usize, reset)
                .unwrap()
        } else {
            graph
                .page_rank_until_convergence(
                    number(&row["tolerance"]),
                    reset,
                    row["iterations"].as_u64().unwrap() as usize,
                )
                .unwrap()
        };
        let label = format!(
            "{} {} reset={reset} tol={}",
            row["graph"], row["mode"], row["tolerance"]
        );
        assert_eq!(
            output.vertices().len(),
            row["ranks"].as_array().unwrap().len()
        );
        for rank in row["ranks"].as_array().unwrap() {
            same_number(
                output.vertices()[&rank[0].as_i64().unwrap()],
                number(&rank[1]),
                &label,
            );
        }
        let mut edges = output.edges().iter().collect::<Vec<_>>();
        edges.sort_by_key(|edge| (edge.src_id, edge.dst_id));
        let expected = row["weights"].as_array().unwrap();
        assert_eq!(edges.len(), expected.len());
        for (edge, expected) in edges.iter().zip(expected) {
            assert_eq!(
                (edge.src_id, edge.dst_id),
                (expected[0].as_i64().unwrap(), expected[1].as_i64().unwrap())
            );
            same_number(edge.attr, number(&expected[2]), &label);
        }
        checked += 1;
    }
    assert_eq!(checked, if boundary { 30 } else { 25 });
}

#[test]
fn ranks_and_edge_weights_match_spark_static_and_delta_convergence() {
    compare_cases(false);
}

#[test]
fn reset_boundaries_empty_graphs_and_infinite_tolerance_match_spark() {
    compare_cases(true);
}

#[test]
fn invalid_parameters_and_local_iteration_bound_are_rejected() {
    let graph =
        Graph::<(), ()>::try_new([(1, ()), (2, ())], vec![engine_graph::Edge::new(1, 2, ())])
            .unwrap();
    assert!(matches!(
        graph.page_rank(0, 0.15),
        Err(GraphError::InvalidIterationCount)
    ));
    for reset in [f64::NAN, f64::INFINITY, -0.1, 1.1] {
        assert!(matches!(
            graph.page_rank(1, reset),
            Err(GraphError::InvalidResetProbability)
        ));
        assert!(matches!(
            graph.page_rank_until_convergence(0.001, reset, 100),
            Err(GraphError::InvalidResetProbability)
        ));
    }
    for tolerance in [f64::NAN, -0.1] {
        assert!(matches!(
            graph.page_rank_until_convergence(tolerance, 0.15, 100),
            Err(GraphError::InvalidTolerance)
        ));
    }
    for iterations in [0, engine_graph::MAX_LOCAL_PAGERANK_ITERATIONS + 1] {
        assert!(matches!(
            graph.page_rank_until_convergence(0.001, 0.15, iterations),
            Err(GraphError::InvalidIterationCount)
        ));
    }
}
