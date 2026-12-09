//! Local Rust graph operations inspired by Apache Spark GraphX.
//!
//! This crate provides deterministic, single-process graph construction and
//! common graph operators without JNI or a JVM. It does not implement GraphX's
//! distributed RDD execution, partition strategies, checkpointing, serializers,
//! GraphX message scheduling, or Spark persistence and error compatibility.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

pub mod generators;
mod shortest_paths;
pub use shortest_paths::shortest_paths;

/// GraphX-compatible signed 64-bit vertex identifier.
pub type VertexId = i64;
/// Hard ceiling for a single local convergence run.
pub const MAX_LOCAL_PAGERANK_ITERATIONS: usize = 10_000;

/// Direction used by local neighbor collection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EdgeDirection {
    Out,
    In,
    Either,
}

/// Active-edge selection used by Pregel message rounds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActiveDirection {
    Out,
    In,
    Either,
    Both,
}

/// A directed edge from `src_id` to `dst_id` with an arbitrary payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Edge<E> {
    pub src_id: VertexId,
    pub dst_id: VertexId,
    pub attr: E,
}

/// A read-only local view of an edge and its endpoint attributes.
#[derive(Clone, Copy, Debug)]
pub struct EdgeTriplet<'a, V, E> {
    pub src_id: VertexId,
    pub src_attr: &'a V,
    pub dst_id: VertexId,
    pub dst_attr: &'a V,
    pub edge_attr: &'a E,
}

impl<E> Edge<E> {
    pub fn new(src_id: VertexId, dst_id: VertexId, attr: E) -> Self {
        Self {
            src_id,
            dst_id,
            attr,
        }
    }
}

/// A locally-held property graph with deterministic vertex and edge traversal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Graph<V, E> {
    vertices: BTreeMap<VertexId, V>,
    edges: Vec<Edge<E>>,
}

/// Errors produced by local graph construction and iterative algorithms.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GraphError {
    DuplicateVertex(VertexId),
    MissingVertex { vertex_id: VertexId },
    InvalidResetProbability,
    InvalidIterationCount,
    InvalidTolerance,
    InvalidGeneratorSize,
}

impl fmt::Display for GraphError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateVertex(id) => write!(f, "duplicate vertex id {id}"),
            Self::MissingVertex { vertex_id } => {
                write!(f, "edge references missing vertex {vertex_id}")
            }
            Self::InvalidResetProbability => {
                write!(f, "reset probability must be finite and in [0, 1]")
            }
            Self::InvalidIterationCount => write!(f, "iteration count must be greater than zero"),
            Self::InvalidTolerance => write!(f, "tolerance must be finite and non-negative"),
            Self::InvalidGeneratorSize => write!(f, "graph generator dimensions are invalid"),
        }
    }
}

impl std::error::Error for GraphError {}

impl<V, E> Graph<V, E> {
    /// Constructs a graph. Vertex identifiers must be unique, and every edge
    /// endpoint must be present in `vertices`.
    pub fn try_new(
        vertices: impl IntoIterator<Item = (VertexId, V)>,
        edges: Vec<Edge<E>>,
    ) -> Result<Self, GraphError> {
        let mut vertex_map = BTreeMap::new();
        for (id, attr) in vertices {
            if vertex_map.insert(id, attr).is_some() {
                return Err(GraphError::DuplicateVertex(id));
            }
        }
        for edge in &edges {
            for vertex_id in [edge.src_id, edge.dst_id] {
                if !vertex_map.contains_key(&vertex_id) {
                    return Err(GraphError::MissingVertex { vertex_id });
                }
            }
        }
        Ok(Self {
            vertices: vertex_map,
            edges,
        })
    }

    pub fn vertices(&self) -> &BTreeMap<VertexId, V> {
        &self.vertices
    }

    pub fn edges(&self) -> &[Edge<E>] {
        &self.edges
    }

    pub fn vertex_count(&self) -> usize {
        self.vertices.len()
    }

    pub fn edge_count(&self) -> usize {
        self.edges.len()
    }

    /// Produces edge triplets in the graph's stored edge order.
    pub fn triplets(&self) -> Vec<EdgeTriplet<'_, V, E>> {
        self.edges
            .iter()
            .map(|edge| EdgeTriplet {
                src_id: edge.src_id,
                src_attr: &self.vertices[&edge.src_id],
                dst_id: edge.dst_id,
                dst_attr: &self.vertices[&edge.dst_id],
                edge_attr: &edge.attr,
            })
            .collect()
    }

    /// Maps vertex attributes while retaining ids and edge attributes.
    pub fn map_vertices<W, F>(&self, mut map: F) -> Graph<W, E>
    where
        E: Clone,
        F: FnMut(VertexId, &V) -> W,
    {
        Graph {
            vertices: self
                .vertices
                .iter()
                .map(|(&id, value)| (id, map(id, value)))
                .collect(),
            edges: self.edges.clone(),
        }
    }

    /// Maps edge attributes while retaining endpoint ids and vertex attributes.
    pub fn map_edges<F, M>(&self, mut map: M) -> Graph<V, F>
    where
        V: Clone,
        M: FnMut(&Edge<E>) -> F,
    {
        Graph {
            vertices: self.vertices.clone(),
            edges: self
                .edges
                .iter()
                .map(|edge| Edge::new(edge.src_id, edge.dst_id, map(edge)))
                .collect(),
        }
    }

    /// Maps edge attributes from a triplet view with both endpoint attributes.
    pub fn map_triplets<F, M>(&self, mut map: M) -> Graph<V, F>
    where
        V: Clone,
        M: FnMut(EdgeTriplet<'_, V, E>) -> F,
    {
        Graph {
            vertices: self.vertices.clone(),
            edges: self
                .triplets()
                .into_iter()
                .map(|triplet| Edge::new(triplet.src_id, triplet.dst_id, map(triplet)))
                .collect(),
        }
    }

    /// Collects adjacent vertex ids and attributes for each vertex.
    /// Parallel edges remain separate entries, and isolated vertices map to
    /// an empty list.
    pub fn collect_neighbors(
        &self,
        direction: EdgeDirection,
    ) -> BTreeMap<VertexId, Vec<(VertexId, &V)>> {
        let mut result: BTreeMap<_, _> = self.vertices.keys().map(|&id| (id, Vec::new())).collect();
        for edge in &self.edges {
            if matches!(direction, EdgeDirection::Out | EdgeDirection::Either) {
                result
                    .get_mut(&edge.src_id)
                    .expect("validated graph edge source")
                    .push((edge.dst_id, &self.vertices[&edge.dst_id]));
            }
            if matches!(direction, EdgeDirection::In | EdgeDirection::Either) {
                result
                    .get_mut(&edge.dst_id)
                    .expect("validated graph edge destination")
                    .push((edge.src_id, &self.vertices[&edge.src_id]));
            }
        }
        result
    }

    /// Combines parallel directed edges with the same endpoints.
    pub fn group_edges<M>(&self, mut merge: M) -> Graph<V, E>
    where
        V: Clone,
        E: Clone,
        M: FnMut(E, E) -> E,
    {
        let mut grouped = BTreeMap::<(VertexId, VertexId), E>::new();
        for edge in &self.edges {
            grouped
                .entry((edge.src_id, edge.dst_id))
                .and_modify(|current| *current = merge(current.clone(), edge.attr.clone()))
                .or_insert_with(|| edge.attr.clone());
        }
        Graph {
            vertices: self.vertices.clone(),
            edges: grouped
                .into_iter()
                .map(|((src, dst), attr)| Edge::new(src, dst, attr))
                .collect(),
        }
    }

    /// Joins values keyed by vertex id into existing vertex attributes.
    pub fn join_vertices<M, F>(&self, updates: &BTreeMap<VertexId, M>, mut join: F) -> Graph<V, E>
    where
        V: Clone,
        E: Clone,
        F: FnMut(VertexId, &V, &M) -> V,
    {
        self.outer_join_vertices(updates, |id, attr, update| match update {
            Some(update) => join(id, attr, update),
            None => attr.clone(),
        })
    }

    /// Left outer join of values keyed by vertex id into vertex attributes.
    pub fn outer_join_vertices<M, W, F>(
        &self,
        updates: &BTreeMap<VertexId, M>,
        mut join: F,
    ) -> Graph<W, E>
    where
        E: Clone,
        F: FnMut(VertexId, &V, Option<&M>) -> W,
    {
        Graph {
            vertices: self
                .vertices
                .iter()
                .map(|(&id, attr)| (id, join(id, attr, updates.get(&id))))
                .collect(),
            edges: self.edges.clone(),
        }
    }

    /// Reverses each edge while retaining all vertex and edge attributes.
    pub fn reverse(&self) -> Self
    where
        V: Clone,
        E: Clone,
    {
        Self {
            vertices: self.vertices.clone(),
            edges: self
                .edges
                .iter()
                .map(|edge| Edge::new(edge.dst_id, edge.src_id, edge.attr.clone()))
                .collect(),
        }
    }

    /// Retains vertices accepted by `vertex_predicate`, then retains accepted
    /// edges whose two endpoints survived.
    pub fn subgraph<VF, EF>(&self, mut vertex_predicate: VF, mut edge_predicate: EF) -> Self
    where
        V: Clone,
        E: Clone,
        VF: FnMut(VertexId, &V) -> bool,
        EF: FnMut(&Edge<E>) -> bool,
    {
        let vertices: BTreeMap<_, _> = self
            .vertices
            .iter()
            .filter(|(id, attr)| vertex_predicate(**id, attr))
            .map(|(&id, attr)| (id, attr.clone()))
            .collect();
        let edges = self
            .edges
            .iter()
            .filter(|edge| {
                vertices.contains_key(&edge.src_id)
                    && vertices.contains_key(&edge.dst_id)
                    && edge_predicate(edge)
            })
            .cloned()
            .collect();
        Self { vertices, edges }
    }

    /// Keeps this graph's vertices and edges also present in `other`, matching
    /// edges by directed `(src_id, dst_id)` endpoints.
    pub fn mask<W, F>(&self, other: &Graph<W, F>) -> Self
    where
        V: Clone,
        E: Clone,
    {
        let other_vertices: BTreeSet<_> = other.vertices.keys().copied().collect();
        let other_edges: BTreeSet<_> = other
            .edges
            .iter()
            .map(|edge| (edge.src_id, edge.dst_id))
            .collect();
        let vertices: BTreeMap<_, _> = self
            .vertices
            .iter()
            .filter(|(id, _)| other_vertices.contains(*id))
            .map(|(&id, attr)| (id, attr.clone()))
            .collect();
        let edges = self
            .edges
            .iter()
            .filter(|edge| other_edges.contains(&(edge.src_id, edge.dst_id)))
            .cloned()
            .collect();
        Self { vertices, edges }
    }

    /// Returns nonzero incoming edge counts, matching GraphX's degree view.
    pub fn in_degrees(&self) -> BTreeMap<VertexId, u64> {
        let mut counts = BTreeMap::new();
        for edge in &self.edges {
            *counts.entry(edge.dst_id).or_insert(0) += 1;
        }
        counts
    }

    /// Returns nonzero outgoing edge counts, matching GraphX's degree view.
    pub fn out_degrees(&self) -> BTreeMap<VertexId, u64> {
        let mut counts = BTreeMap::new();
        for edge in &self.edges {
            *counts.entry(edge.src_id).or_insert(0) += 1;
        }
        counts
    }

    /// Returns nonzero total incident edge counts. Self-loops count twice, as
    /// they contribute one incoming and one outgoing edge.
    pub fn degrees(&self) -> BTreeMap<VertexId, u64> {
        let mut counts = self.in_degrees();
        for edge in &self.edges {
            *counts.entry(edge.src_id).or_insert(0) += 1;
        }
        counts
    }

    /// Aggregates optional messages sent to each edge endpoint. The callback
    /// returns `(message_for_source, message_for_destination)` per directed
    /// edge; messages for a vertex are folded in edge input order.
    pub fn aggregate_messages<M, Send, Merge>(
        &self,
        mut send: Send,
        mut merge: Merge,
    ) -> BTreeMap<VertexId, M>
    where
        Send: FnMut(VertexId, &V, VertexId, &V, &E) -> (Option<M>, Option<M>),
        M: Clone,
        Merge: FnMut(M, M) -> M,
    {
        let mut messages = BTreeMap::<VertexId, M>::new();
        for edge in &self.edges {
            let src = &self.vertices[&edge.src_id];
            let dst = &self.vertices[&edge.dst_id];
            let (to_src, to_dst) = send(edge.src_id, src, edge.dst_id, dst, &edge.attr);
            for (id, message) in [(edge.src_id, to_src), (edge.dst_id, to_dst)] {
                if let Some(message) = message {
                    messages
                        .entry(id)
                        .and_modify(|current| *current = merge((*current).clone(), message.clone()))
                        .or_insert(message);
                }
            }
        }
        messages
    }

    /// Runs local fixed-iteration PageRank. Vertices start with rank 1.0;
    /// dangling rank is not redistributed, matching GraphX's basic model.
    pub fn page_rank(
        &self,
        iterations: usize,
        reset_probability: f64,
    ) -> Result<Graph<f64, E>, GraphError>
    where
        E: Clone,
    {
        if iterations == 0 {
            return Err(GraphError::InvalidIterationCount);
        }
        if !reset_probability.is_finite() || !(0.0..=1.0).contains(&reset_probability) {
            return Err(GraphError::InvalidResetProbability);
        }
        let out_degrees = self.out_degrees();
        let mut ranks: BTreeMap<_, _> = self.vertices.keys().map(|&id| (id, 1.0)).collect();
        for _ in 0..iterations {
            let mut incoming = BTreeMap::<VertexId, f64>::new();
            for edge in &self.edges {
                let degree = out_degrees[&edge.src_id] as f64;
                *incoming.entry(edge.dst_id).or_default() += ranks[&edge.src_id] / degree;
            }
            for id in self.vertices.keys() {
                ranks.insert(
                    *id,
                    reset_probability
                        + (1.0 - reset_probability) * incoming.get(id).copied().unwrap_or_default(),
                );
            }
        }
        Ok(Graph {
            vertices: ranks,
            edges: self.edges.clone(),
        })
    }

    /// Runs local PageRank until the largest per-vertex rank change is at most
    /// `tolerance`, or `max_iterations` is reached. The result is normalized
    /// to sum to the vertex count, matching GraphX's non-personalized
    /// convergence API when dangling vertices are present. This synchronous
    /// implementation is bounded and does not reproduce GraphX Pregel's
    /// delta-only message scheduling or distributed reduction order.
    pub fn page_rank_until_convergence(
        &self,
        tolerance: f64,
        reset_probability: f64,
        max_iterations: usize,
    ) -> Result<Graph<f64, E>, GraphError>
    where
        E: Clone,
    {
        if !tolerance.is_finite() || tolerance < 0.0 {
            return Err(GraphError::InvalidTolerance);
        }
        if max_iterations == 0 || max_iterations > MAX_LOCAL_PAGERANK_ITERATIONS {
            return Err(GraphError::InvalidIterationCount);
        }
        if !reset_probability.is_finite() || !(0.0..=1.0).contains(&reset_probability) {
            return Err(GraphError::InvalidResetProbability);
        }
        let out_degrees = self.out_degrees();
        let mut ranks: BTreeMap<_, _> = self.vertices.keys().map(|&id| (id, 0.0)).collect();
        for _ in 0..max_iterations {
            let mut incoming = BTreeMap::<VertexId, f64>::new();
            for edge in &self.edges {
                let degree = out_degrees[&edge.src_id] as f64;
                *incoming.entry(edge.dst_id).or_default() += ranks[&edge.src_id] / degree;
            }
            let mut delta = 0.0_f64;
            for id in self.vertices.keys() {
                let updated = reset_probability
                    + (1.0 - reset_probability) * incoming.get(id).copied().unwrap_or_default();
                delta = delta.max((updated - ranks[id]).abs());
                ranks.insert(*id, updated);
            }
            if delta <= tolerance {
                break;
            }
        }
        let rank_sum: f64 = ranks.values().sum();
        if rank_sum > 0.0 && rank_sum.is_finite() {
            let scale = self.vertices.len() as f64 / rank_sum;
            for rank in ranks.values_mut() {
                *rank *= scale;
            }
        }
        Ok(Graph {
            vertices: ranks,
            edges: self.edges.clone(),
        })
    }

    /// Computes weakly connected components by propagating the minimum vertex
    /// id across each edge for at most `max_iterations` rounds.
    pub fn connected_components(
        &self,
        max_iterations: usize,
    ) -> Result<Graph<VertexId, E>, GraphError>
    where
        E: Clone,
    {
        if max_iterations == 0 {
            return Err(GraphError::InvalidIterationCount);
        }
        let mut labels: BTreeMap<_, _> = self.vertices.keys().map(|&id| (id, id)).collect();
        for _ in 0..max_iterations {
            let mut next = labels.clone();
            for edge in &self.edges {
                let label = labels[&edge.src_id].min(labels[&edge.dst_id]);
                for id in [edge.src_id, edge.dst_id] {
                    next.entry(id)
                        .and_modify(|current| *current = (*current).min(label));
                }
            }
            let changed = next != labels;
            labels = next;
            if !changed {
                break;
            }
        }
        Ok(Graph {
            vertices: labels,
            edges: self.edges.clone(),
        })
    }

    /// Runs local static GraphX label propagation for exactly `max_steps` rounds.
    ///
    /// Vertices start with their own ids as labels. Every directed edge sends
    /// the source label to its destination and the destination label to its
    /// source, so direction and edge attributes do not affect propagation.
    /// Parallel edges contribute repeated votes. When multiple labels have the
    /// same count, this local implementation selects the smallest id for stable
    /// output; Spark's map iteration makes tie resolution unspecified.
    pub fn label_propagation(&self, max_steps: usize) -> Result<Graph<VertexId, E>, GraphError>
    where
        E: Clone,
    {
        if max_steps == 0 {
            return Err(GraphError::InvalidIterationCount);
        }

        let mut labels: BTreeMap<_, _> = self.vertices.keys().map(|&id| (id, id)).collect();
        for _ in 0..max_steps {
            let mut votes = BTreeMap::<VertexId, BTreeMap<VertexId, u64>>::new();
            for edge in &self.edges {
                let source_label = labels[&edge.src_id];
                let destination_label = labels[&edge.dst_id];
                *votes
                    .entry(edge.src_id)
                    .or_default()
                    .entry(destination_label)
                    .or_default() += 1;
                *votes
                    .entry(edge.dst_id)
                    .or_default()
                    .entry(source_label)
                    .or_default() += 1;
            }

            for (vertex_id, label_counts) in votes {
                let mut best: Option<(VertexId, u64)> = None;
                for (label, count) in label_counts {
                    if best.is_none_or(|(best_label, best_count)| {
                        count > best_count || (count == best_count && label < best_label)
                    }) {
                        best = Some((label, count));
                    }
                }
                if let Some((label, _)) = best {
                    labels.insert(vertex_id, label);
                }
            }
        }

        Ok(Graph {
            vertices: labels,
            edges: self.edges.clone(),
        })
    }

    /// Counts undirected triangles incident to each vertex. Directed edges are
    /// normalized as undirected adjacency, while self-loops are ignored.
    pub fn triangle_count(&self) -> Graph<u64, E>
    where
        E: Clone,
    {
        let mut neighbors: BTreeMap<VertexId, BTreeSet<VertexId>> = self
            .vertices
            .keys()
            .map(|&id| (id, BTreeSet::new()))
            .collect();
        for edge in &self.edges {
            if edge.src_id != edge.dst_id {
                neighbors
                    .get_mut(&edge.src_id)
                    .expect("validated source")
                    .insert(edge.dst_id);
                neighbors
                    .get_mut(&edge.dst_id)
                    .expect("validated destination")
                    .insert(edge.src_id);
            }
        }
        let mut counts: BTreeMap<VertexId, u64> = self.vertices.keys().map(|&id| (id, 0)).collect();
        for (&left, left_neighbors) in &neighbors {
            for &middle in
                left_neighbors.range((std::ops::Bound::Excluded(left), std::ops::Bound::Unbounded))
            {
                let middle_neighbors = &neighbors[&middle];
                for &right in left_neighbors.intersection(middle_neighbors) {
                    if right > middle {
                        *counts.get_mut(&left).expect("known vertex") += 1;
                        *counts.get_mut(&middle).expect("known vertex") += 1;
                        *counts.get_mut(&right).expect("known vertex") += 1;
                    }
                }
            }
        }
        Graph {
            vertices: counts,
            edges: self.edges.clone(),
        }
    }

    /// Runs a local bulk synchronous Pregel computation. The vertex program
    /// receives `initial_message` once for every vertex, then receives merged
    /// messages in later rounds. Message destinations outside the graph are
    /// ignored like GraphX's vertex join.
    pub fn pregel<M, VProg, SendMsg, MergeMsg>(
        &self,
        initial_message: M,
        max_iterations: usize,
        active_direction: ActiveDirection,
        mut vertex_program: VProg,
        mut send_message: SendMsg,
        mut merge_message: MergeMsg,
    ) -> Result<Graph<V, E>, GraphError>
    where
        V: Clone,
        E: Clone,
        M: Clone,
        VProg: FnMut(VertexId, &V, &M) -> V,
        SendMsg: FnMut(EdgeTriplet<'_, V, E>) -> Vec<(VertexId, M)>,
        MergeMsg: FnMut(M, M) -> M,
    {
        if max_iterations == 0 {
            return Err(GraphError::InvalidIterationCount);
        }
        let mut graph = self.map_vertices(|id, attr| vertex_program(id, attr, &initial_message));
        let mut active: BTreeSet<_> = graph.vertices.keys().copied().collect();
        let mut messages = graph.collect_pregel_messages(
            &active,
            active_direction,
            &mut send_message,
            &mut merge_message,
        );
        let mut iteration = 0;
        while !messages.is_empty() && iteration < max_iterations {
            graph = graph.outer_join_vertices(&messages, |id, attr, message| match message {
                Some(message) => vertex_program(id, attr, message),
                None => attr.clone(),
            });
            active = messages.keys().copied().collect();
            messages = graph.collect_pregel_messages(
                &active,
                active_direction,
                &mut send_message,
                &mut merge_message,
            );
            iteration += 1;
        }
        Ok(graph)
    }

    fn collect_pregel_messages<M, SendMsg, MergeMsg>(
        &self,
        active: &BTreeSet<VertexId>,
        direction: ActiveDirection,
        send_message: &mut SendMsg,
        merge_message: &mut MergeMsg,
    ) -> BTreeMap<VertexId, M>
    where
        M: Clone,
        SendMsg: FnMut(EdgeTriplet<'_, V, E>) -> Vec<(VertexId, M)>,
        MergeMsg: FnMut(M, M) -> M,
    {
        let mut messages = BTreeMap::<VertexId, M>::new();
        for triplet in self.triplets() {
            let src_active = active.contains(&triplet.src_id);
            let dst_active = active.contains(&triplet.dst_id);
            let should_send = match direction {
                ActiveDirection::Out => src_active,
                ActiveDirection::In => dst_active,
                ActiveDirection::Either => src_active || dst_active,
                ActiveDirection::Both => src_active && dst_active,
            };
            if !should_send {
                continue;
            }
            for (id, message) in send_message(triplet) {
                if !self.vertices.contains_key(&id) {
                    continue;
                }
                messages
                    .entry(id)
                    .and_modify(|current| {
                        *current = merge_message(current.clone(), message.clone())
                    })
                    .or_insert(message);
            }
        }
        messages
    }
}
