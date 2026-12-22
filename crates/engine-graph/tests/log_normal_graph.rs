use engine_graph::generators::log_normal_graph;
use serde_json::Value;
use std::collections::BTreeMap;

#[test]
fn log_normal_graph_matches_seeded_spark_outputs() {
    let rows: Vec<Value> = serde_json::from_str(include_str!(
        "fixtures/graph_generators_lognormal_4_3_0.json"
    ))
    .unwrap();
    assert_eq!(rows.len(), 11);

    let mut prior_outputs =
        BTreeMap::<(i64, u64, u64, i64), (BTreeMap<i64, i64>, Vec<(i64, i64, i32)>)>::new();
    for row in rows {
        let n = row["n"].as_i64().unwrap();
        let mu = row["mu"].as_f64().unwrap();
        let sigma = row["sigma"].as_f64().unwrap();
        let seed_i64 = row["seed"].as_i64().unwrap();
        let parts = row["parts"].as_u64().unwrap();
        let label = format!("n={n}, mu={mu}, sigma={sigma}, seed={seed_i64}, parts={parts}");

        let expected_vertices: BTreeMap<_, _> = row["vertices"]
            .as_array()
            .unwrap()
            .iter()
            .map(|vertex| (vertex[0].as_i64().unwrap(), vertex[1].as_i64().unwrap()))
            .collect();
        let mut expected_edges: Vec<_> = row["edges"]
            .as_array()
            .unwrap()
            .iter()
            .map(|edge| {
                (
                    edge[0].as_i64().unwrap(),
                    edge[1].as_i64().unwrap(),
                    edge[2].as_i64().unwrap() as i32,
                )
            })
            .collect();
        expected_edges.sort_unstable();

        let graph = log_normal_graph(n, mu, sigma, seed_i64).unwrap();
        let actual_edges: Vec<_> = graph
            .edges()
            .iter()
            .map(|edge| (edge.src_id, edge.dst_id, edge.attr))
            .collect();
        let mut actual_edges = actual_edges;
        actual_edges.sort_unstable();
        assert_eq!(
            *graph.vertices(),
            expected_vertices,
            "{label}: vertices/degrees"
        );
        assert_eq!(actual_edges, expected_edges, "{label}: edges");

        let legacy_u64_seed = log_normal_graph(n, mu, sigma, seed_i64 as u64).unwrap();
        let mut legacy_u64_edges: Vec<_> = legacy_u64_seed
            .edges()
            .iter()
            .map(|edge| (edge.src_id, edge.dst_id, edge.attr))
            .collect();
        legacy_u64_edges.sort_unstable();
        assert_eq!(
            legacy_u64_seed.vertices(),
            graph.vertices(),
            "{label}: existing u64 seed callers"
        );
        assert_eq!(
            legacy_u64_edges, actual_edges,
            "{label}: existing u64 seed callers"
        );

        let key = (n, mu.to_bits(), sigma.to_bits(), seed_i64);
        if let Some((prior_vertices, prior_edges)) = prior_outputs.get(&key) {
            assert_eq!(
                prior_vertices,
                graph.vertices(),
                "{label}: partition-invariant vertices"
            );
            assert_eq!(
                prior_edges, &actual_edges,
                "{label}: partition-invariant edges"
            );
        } else {
            prior_outputs.insert(key, (graph.vertices().clone(), actual_edges));
        }
    }
}

#[test]
fn log_normal_minus_one_seed_uses_a_fresh_random_stream() {
    let first = log_normal_graph(64, 1.5, 0.6, -1_i64).unwrap();
    let second = log_normal_graph(64, 1.5, 0.6, -1_i64).unwrap();

    assert_eq!(first.vertices().len(), 64);
    assert_eq!(second.vertices().len(), 64);
    let first_edges: Vec<_> = first
        .edges()
        .iter()
        .map(|edge| (edge.src_id, edge.dst_id, edge.attr))
        .collect();
    let second_edges: Vec<_> = second
        .edges()
        .iter()
        .map(|edge| (edge.src_id, edge.dst_id, edge.attr))
        .collect();
    assert_ne!(first_edges, second_edges);
}
