use engine_graph::{GraphError, GraphLoader};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

fn test_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "spark-rust-graph-loader-{}-{label}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn write_input(dir: &Path, row: &Value) -> PathBuf {
    let label = row["case"].as_str().unwrap();
    let path = dir.join(format!("{label}.txt"));
    let lines: Vec<_> = row["lines"]
        .as_array()
        .unwrap()
        .iter()
        .map(|line| line.as_str().unwrap())
        .collect();
    let contents = if lines.is_empty() {
        String::new()
    } else {
        format!("{}\n", lines.join("\n"))
    };
    std::fs::write(&path, contents).unwrap();
    path
}

fn load_rows() -> Vec<Value> {
    serde_json::from_str(include_str!("fixtures/graph_loader_edge_list_4_3_0.json")).unwrap()
}

#[test]
fn graph_loader_edge_list_matches_spark_outputs_and_storage_defaults() {
    let dir = test_dir("outputs");
    for row in load_rows()
        .into_iter()
        .filter(|row| row.get("edges").is_some())
    {
        let label = row["case"].as_str().unwrap();
        let path = write_input(&dir, &row);
        let graph = if row["canonicalOrientation"].as_bool().unwrap() {
            GraphLoader::edge_list_file_with_canonical_orientation(&path, true).unwrap()
        } else {
            GraphLoader::edge_list_file(&path).unwrap()
        };

        let expected_vertices: BTreeMap<_, _> = row["vertices"]
            .as_array()
            .unwrap()
            .iter()
            .map(|vertex| {
                (
                    vertex[0].as_i64().unwrap(),
                    vertex[1].as_i64().unwrap() as i32,
                )
            })
            .collect();
        assert_eq!(*graph.vertices(), expected_vertices, "{label}: vertices");

        let mut actual_edges: Vec<_> = graph
            .edges()
            .iter()
            .map(|edge| (edge.src_id, edge.dst_id, edge.attr))
            .collect();
        actual_edges.sort_unstable();
        let expected_edges: Vec<_> = row["edges"]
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
        assert_eq!(actual_edges, expected_edges, "{label}: edges");
        assert_eq!(
            graph.is_vertices_cached(),
            row["verticesCached"].as_bool().unwrap(),
            "{label}: vertex storage flag"
        );
        assert_eq!(
            graph.is_edges_cached(),
            row["edgesCached"].as_bool().unwrap(),
            "{label}: edge storage flag"
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn graph_loader_edge_list_matches_spark_invalid_line_messages() {
    let dir = test_dir("errors");
    for row in load_rows()
        .into_iter()
        .filter(|row| row.get("exceptionClass").is_some())
    {
        let label = row["case"].as_str().unwrap();
        let path = write_input(&dir, &row);
        let error = if row["canonicalOrientation"].as_bool().unwrap() {
            GraphLoader::edge_list_file_with_canonical_orientation(&path, true).unwrap_err()
        } else {
            GraphLoader::edge_list_file(&path).unwrap_err()
        };
        assert_eq!(
            error.to_string(),
            row["message"].as_str().unwrap(),
            "{label}"
        );
        match row["exceptionClass"].as_str().unwrap() {
            "IllegalArgumentException" => {
                assert!(
                    matches!(error, GraphError::InvalidEdgeListLine(_)),
                    "{label}"
                );
            }
            "NumberFormatException" => {
                assert!(
                    matches!(error, GraphError::InvalidEdgeListVertexId(_)),
                    "{label}"
                );
            }
            class => panic!("unhandled Spark exception class {class}"),
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn graph_loader_edge_list_reports_local_file_errors() {
    let path = test_dir("missing").join("missing.txt");
    assert!(matches!(
        GraphLoader::edge_list_file(&path),
        Err(GraphError::EdgeListRead(_))
    ));
    std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
}
