//! Local GraphX-compatible landmark shortest paths.
//!
//! Distances count directed edges (hop count); edge attributes are ignored.
//! The result contains every graph vertex, with only reachable landmarks in
//! each inner map, matching GraphX's `ShortestPaths.SPMap` shape.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::{Graph, VertexId};

/// Computes shortest directed paths from every vertex to each landmark.
///
/// For an edge `u -> v`, a path from `u` to landmark `t` extends a path from
/// `v` to `t`; the traversal therefore walks incoming edges from each landmark.
/// Unknown landmark ids are ignored, as in GraphX `ShortestPaths.run`.
///
/// This local implementation runs one reverse breadth-first search per unique
/// landmark in `O(L * (V + E))` time. It does not use GraphX's distributed
/// Pregel/RDD execution or reproduce Spark partitioning, checkpointing, or
/// runtime behavior.
pub fn shortest_paths<V, E>(
    graph: &Graph<V, E>,
    landmarks: impl IntoIterator<Item = VertexId>,
) -> BTreeMap<VertexId, BTreeMap<VertexId, i32>> {
    let landmarks: BTreeSet<_> = landmarks
        .into_iter()
        .filter(|landmark| graph.vertices().contains_key(landmark))
        .collect();
    let mut incoming: BTreeMap<VertexId, Vec<VertexId>> = graph
        .vertices()
        .keys()
        .map(|&vertex| (vertex, Vec::new()))
        .collect();
    for edge in graph.edges() {
        incoming
            .get_mut(&edge.dst_id)
            .expect("validated graph edge destination")
            .push(edge.src_id);
    }

    let mut result: BTreeMap<_, BTreeMap<_, _>> = graph
        .vertices()
        .keys()
        .map(|&vertex| (vertex, BTreeMap::new()))
        .collect();
    for landmark in landmarks {
        let mut queue = VecDeque::from([landmark]);
        let mut distances = BTreeMap::from([(landmark, 0_i32)]);
        while let Some(vertex) = queue.pop_front() {
            let next_distance = distances[&vertex] + 1;
            for &predecessor in &incoming[&vertex] {
                if let std::collections::btree_map::Entry::Vacant(entry) =
                    distances.entry(predecessor)
                {
                    entry.insert(next_distance);
                    queue.push_back(predecessor);
                }
            }
        }
        for (vertex, distance) in distances {
            result
                .get_mut(&vertex)
                .expect("distance vertex exists in graph")
                .insert(landmark, distance);
        }
    }
    result
}
