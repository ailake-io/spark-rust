//! Local filesystem loaders for GraphX-compatible graph inputs.

use crate::{Edge, Graph, GraphError};
use std::io::{BufRead, BufReader};
use std::path::Path;

/// Native local counterpart to Spark GraphX's `GraphLoader` object.
///
/// The API reads local files only. It does not use Hadoop filesystems, Spark
/// contexts, or distributed edge partitions.
pub struct GraphLoader;

impl GraphLoader {
    /// Reads a GraphX edge-list file from the local filesystem.
    ///
    /// Every non-comment line must begin with source and destination `i64`
    /// identifiers. Empty lines and lines beginning with `#` are skipped;
    /// extra whitespace-separated fields are ignored. Vertex and edge
    /// attributes are `1`, and directed parallel edges are retained.
    pub fn edge_list_file(path: impl AsRef<Path>) -> Result<Graph<i32, i32>, GraphError> {
        Self::edge_list_file_with_canonical_orientation(path, false)
    }

    /// Reads an edge-list file, optionally orienting each edge so its source
    /// ID is no larger than its destination ID.
    pub fn edge_list_file_with_canonical_orientation(
        path: impl AsRef<Path>,
        canonical_orientation: bool,
    ) -> Result<Graph<i32, i32>, GraphError> {
        let path = path.as_ref();
        let file = std::fs::File::open(path)
            .map_err(|error| GraphError::EdgeListRead(error.to_string()))?;
        let mut edges = Vec::new();

        for line in BufReader::new(file).lines() {
            let line = line.map_err(|error| GraphError::EdgeListRead(error.to_string()))?;
            if line.is_empty() || line.starts_with('#') {
                continue;
            }

            let mut fields = line.split_ascii_whitespace();
            let Some(src_text) = fields.next() else {
                return Err(GraphError::InvalidEdgeListLine(line));
            };
            // Spark's `String.split("\\s+")` retains an empty first token
            // for a leading ASCII separator and then fails parsing that ID.
            if line.as_bytes()[0].is_ascii_whitespace() {
                return Err(GraphError::InvalidEdgeListVertexId(String::new()));
            }
            let Some(dst_text) = fields.next() else {
                return Err(GraphError::InvalidEdgeListLine(line));
            };
            let mut src_id = src_text
                .parse::<i64>()
                .map_err(|_| GraphError::InvalidEdgeListVertexId(src_text.to_owned()))?;
            let mut dst_id = dst_text
                .parse::<i64>()
                .map_err(|_| GraphError::InvalidEdgeListVertexId(dst_text.to_owned()))?;
            if canonical_orientation && src_id > dst_id {
                std::mem::swap(&mut src_id, &mut dst_id);
            }
            edges.push(Edge::new(src_id, dst_id, 1));
        }

        Ok(Graph::from_edges(edges, 1))
    }
}
