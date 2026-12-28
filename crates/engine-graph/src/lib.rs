//! Local Rust graph operations inspired by Apache Spark GraphX.
//!
//! This crate provides deterministic, single-process graph construction and
//! common graph operators without JNI or a JVM. It does not implement GraphX's
//! distributed RDD execution or data placement, Spark checkpointing/serializers,
//! GraphX message scheduling, or Spark persistence and error compatibility.
//! The four edge-assignment strategies are implemented natively and checked
//! against Spark 4.3.0; partition contents and replicas remain local.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

pub mod distributed;
pub mod generators;
pub mod graph_loader;
pub use distributed::{
    BspClusterPlacement, BspExchangeStats, BspTransport, BspWorkerEndpoint,
    FaultTolerantPregelConfig, FaultTolerantPregelReport, InProcessBspTransport, MessageCodec,
    SuperstepCheckpoint, TcpBspCluster, TcpBspTransport, plan_cluster_placement,
};
pub use graph_loader::GraphLoader;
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
    Both,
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

/// Fields requested by GraphX edge-triplet and message callbacks.
///
/// Spark uses these flags to avoid joining vertex attributes that callbacks do
/// not need. The local graph is already materialized, but the flags still
/// control which endpoint attributes appear in [`EdgeTripletView`]. The edge
/// payload remains available for every selection, matching Spark 4.3.0's
/// observed callbacks even when `use_edge` is false.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TripletFields {
    pub use_src: bool,
    pub use_dst: bool,
    pub use_edge: bool,
}

impl TripletFields {
    pub const NONE: Self = Self::new(false, false, false);
    pub const EDGE_ONLY: Self = Self::new(false, false, true);
    pub const SRC: Self = Self::new(true, false, true);
    pub const DST: Self = Self::new(false, true, true);
    pub const ALL: Self = Self::new(true, true, true);

    pub const fn new(use_src: bool, use_dst: bool, use_edge: bool) -> Self {
        Self {
            use_src,
            use_dst,
            use_edge,
        }
    }
}

/// A local triplet callback view with explicit availability for endpoint data.
/// The edge payload is always present, as it is in measured Spark callbacks.
#[derive(Clone, Copy, Debug)]
pub struct EdgeTripletView<'a, V, E> {
    pub src_id: VertexId,
    pub src_attr: Option<&'a V>,
    pub dst_id: VertexId,
    pub dst_attr: Option<&'a V>,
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

type CacheFlag = std::sync::Arc<std::sync::atomic::AtomicBool>;

fn cache_flag(value: bool) -> CacheFlag {
    std::sync::Arc::new(std::sync::atomic::AtomicBool::new(value))
}

fn cache_flag_value(flag: &CacheFlag) -> bool {
    flag.load(std::sync::atomic::Ordering::Relaxed)
}

fn set_cache_flag(flag: &CacheFlag, value: bool) {
    flag.store(value, std::sync::atomic::Ordering::Relaxed);
}

/// A locally-held property graph with deterministic vertex and edge traversal.
#[derive(Clone, Debug)]
pub struct Graph<V, E> {
    vertices: BTreeMap<VertexId, V>,
    edges: Vec<Edge<E>>,
    /// Local VertexRDD and EdgeRDD persistence intent. Clones and transforms
    /// that retain an RDD share its atomic flag, as GraphX handles share
    /// StorageLevel state; storage and materialization remain local metadata.
    vertices_cached: CacheFlag,
    edges_cached: CacheFlag,
    /// Local checkpoint file paths shared by clones, matching the fact that
    /// Spark Graph clones can share checkpointed vertex and edge RDDs.
    checkpoint_files: std::sync::Arc<std::sync::Mutex<Option<Vec<std::path::PathBuf>>>>,
    /// Vertex HashPartitioner count when the graph was built from an
    /// explicitly partitioned local graph. Ordinary flat constructors do not
    /// infer an RDD partitioner from their in-memory collections.
    vertex_num_partitions: Option<usize>,
    /// GraphX-style endpoint routes for the partitioned local edge layout.
    /// Flat constructors and structural transforms that alter edge placement
    /// leave this unset.
    vertex_routing_table: Option<std::sync::Arc<VertexRoutingTable>>,
    /// Edge partition ID for each entry in `edges`, in matching iteration
    /// order. This preserves the local EdgeRDD layout without storing a
    /// second copy of edge payloads.
    edge_partition_ids: Option<std::sync::Arc<Vec<usize>>>,
    /// Number of edge partitions, independent of the vertex HashPartitioner
    /// count. The counts can differ after GraphX operations such as edge
    /// canonicalization.
    edge_num_partitions: Option<usize>,
}

impl<V: PartialEq, E: PartialEq> PartialEq for Graph<V, E> {
    fn eq(&self, other: &Self) -> bool {
        self.vertices == other.vertices
            && self.edges == other.edges
            && cache_flag_value(&self.vertices_cached) == cache_flag_value(&other.vertices_cached)
            && cache_flag_value(&self.edges_cached) == cache_flag_value(&other.edges_cached)
            && self.vertex_num_partitions == other.vertex_num_partitions
            && self.vertex_routing_table == other.vertex_routing_table
            && self.edge_partition_ids == other.edge_partition_ids
            && self.edge_num_partitions == other.edge_num_partitions
    }
}

impl<V: Eq, E: Eq> Eq for Graph<V, E> {}

/// Spark 4.3.0 GraphX edge partition strategies, implemented in Rust.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionStrategy {
    EdgePartition1D,
    EdgePartition2D,
    RandomVertexCut,
    CanonicalRandomVertexCut,
}

impl PartitionStrategy {
    /// Source-only convenience retained for the original EdgePartition1D API.
    /// Other strategies need both endpoints; use `get_partition` for them.
    pub fn edge_partition(&self, src_id: VertexId, num_partitions: usize) -> usize {
        assert_eq!(
            *self,
            Self::EdgePartition1D,
            "use get_partition with both endpoints"
        );
        usize::try_from(self.get_partition(src_id, 0, num_partitions))
            .expect("Spark's partition strategy returned a negative index")
    }

    /// The signed result of Spark GraphX `getPartition(src, dst, numParts)`.
    /// Java's wrapping multiplication/absolute value and Scala tuple hashing
    /// are preserved, including negative results for Long.MIN_VALUE edges.
    /// Graph::partition_by rejects invalid assignments rather than indexing
    /// a vector with a negative partition id.
    pub fn get_partition(&self, src_id: VertexId, dst_id: VertexId, num_partitions: usize) -> i32 {
        assert!(
            num_partitions > 0 && num_partitions <= i32::MAX as usize,
            "partition count must fit a positive Spark Int"
        );
        const MIXING_PRIME: i64 = 1_125_899_906_842_597;
        let n = num_partitions as i32;
        let source = src_id.wrapping_mul(MIXING_PRIME).wrapping_abs();
        let destination = dst_id.wrapping_mul(MIXING_PRIME).wrapping_abs();
        match self {
            Self::EdgePartition1D => (source % i64::from(n)) as i32,
            Self::EdgePartition2D => {
                let columns = f64::from(n).sqrt().ceil() as i32;
                if columns.wrapping_mul(columns) == n {
                    let col = (source % i64::from(columns)) as i32;
                    let row = (destination % i64::from(columns)) as i32;
                    col.wrapping_mul(columns).wrapping_add(row) % n
                } else {
                    let rows = n.wrapping_add(columns).wrapping_sub(1) / columns;
                    let final_column_rows = n.wrapping_sub(rows.wrapping_mul(columns - 1));
                    let col = ((source % i64::from(n)) / i64::from(rows)) as i32;
                    let height = if col < columns - 1 {
                        rows
                    } else {
                        final_column_rows
                    };
                    let row = (destination % i64::from(height)) as i32;
                    col.wrapping_mul(rows).wrapping_add(row)
                }
            }
            Self::RandomVertexCut => scala_long_pair_hash(src_id, dst_id).wrapping_abs() % n,
            Self::CanonicalRandomVertexCut => {
                let (low, high) = if src_id < dst_id {
                    (src_id, dst_id)
                } else {
                    (dst_id, src_id)
                };
                scala_long_pair_hash(low, high).wrapping_abs() % n
            }
        }
    }
}

// Scala 2.13 Tuple2[Long, Long].hashCode, using its universal numeric
// hashing and product seed. This is a non-cryptographic partitioning hash.
fn scala_long_pair_hash(left: i64, right: i64) -> i32 {
    fn long_hash(value: i64) -> u32 {
        if i64::from(value as i32) == value {
            value as u32
        } else {
            (value as u64 ^ (value as u64 >> 32)) as u32
        }
    }
    fn mix(hash: u32, value: u32) -> u32 {
        let value = value
            .wrapping_mul(0xcc9e2d51)
            .rotate_left(15)
            .wrapping_mul(0x1b873593);
        (hash ^ value)
            .rotate_left(13)
            .wrapping_mul(5)
            .wrapping_add(0xe6546b64)
    }
    let mut hash = mix(
        mix((-116_390_334_i32) as u32, long_hash(left)),
        long_hash(right),
    ) ^ 2;
    hash ^= hash >> 16;
    hash = hash.wrapping_mul(0x85ebca6b);
    hash ^= hash >> 13;
    hash = hash.wrapping_mul(0xc2b2ae35);
    (hash ^ (hash >> 16)) as i32
}

fn checked_edge_partition(
    strategy: PartitionStrategy,
    src: VertexId,
    dst: VertexId,
    partitions: usize,
) -> Result<usize, GraphError> {
    if partitions == 0 || partitions > i32::MAX as usize {
        return Err(GraphError::InvalidPartitionCount);
    }
    let index = strategy.get_partition(src, dst, partitions);
    // GraphImpl.partitionBy routes this signed strategy result through a
    // Spark HashPartitioner, which applies Utils.nonNegativeMod to its Int
    // key. Long overflow can make getPartition negative, but it still maps to
    // a valid bucket instead of being rejected.
    Ok(index.rem_euclid(partitions as i32) as usize)
}

/// One edge partition of a vertex-cut graph: edges assigned to this
/// partition plus every endpoint vertex replicated into it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphPartition<V, E> {
    vertices: BTreeMap<VertexId, V>,
    edges: Vec<Edge<E>>,
}

impl<V, E> GraphPartition<V, E> {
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
}

/// A graph split into edge partitions whose union is the original graph.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionedGraph<V, E> {
    partitions: Vec<GraphPartition<V, E>>,
}

impl<V, E> PartitionedGraph<V, E> {
    pub fn num_partitions(&self) -> usize {
        self.partitions.len()
    }
    pub fn partition(&self, index: usize) -> &GraphPartition<V, E> {
        &self.partitions[index]
    }
    pub fn partitions(&self) -> &[GraphPartition<V, E>] {
        &self.partitions
    }
    /// Partitions containing a replica of the vertex.
    pub fn vertex_replicas(&self, vertex_id: VertexId) -> Vec<usize> {
        self.partitions
            .iter()
            .enumerate()
            .filter(|(_, partition)| partition.vertices.contains_key(&vertex_id))
            .map(|(index, _)| index)
            .collect()
    }

    /// Maps each edge partition with its partition ID, preserving partition
    /// boundaries and vertex replicas. Edges are presented in GraphX's
    /// lexicographic `(src_id, dst_id)` order. Parallel edges with the same
    /// endpoints retain their local input order. The callback runs once for
    /// every partition, including empty partitions, and must produce exactly
    /// one attribute for each input edge.
    pub fn map_edges_by_partition<F, M>(
        &self,
        mut map: M,
    ) -> Result<PartitionedGraph<V, F>, GraphError>
    where
        V: Clone,
        M: for<'a> FnMut(usize, std::vec::IntoIter<&'a Edge<E>>) -> Vec<F>,
    {
        let mut mapped_partitions = Vec::with_capacity(self.partitions.len());
        for (partition_id, partition) in self.partitions.iter().enumerate() {
            let mut edges: Vec<_> = partition.edges.iter().collect();
            edges.sort_by_key(|edge| (edge.src_id, edge.dst_id));
            let endpoints: Vec<_> = edges
                .iter()
                .map(|edge| (edge.src_id, edge.dst_id))
                .collect();
            let attributes = map(partition_id, edges.into_iter());
            if attributes.len() != endpoints.len() {
                return Err(GraphError::PartitionMapLengthMismatch {
                    partition_id,
                    expected: endpoints.len(),
                    actual: attributes.len(),
                });
            }
            let edges = endpoints
                .into_iter()
                .zip(attributes)
                .map(|((src_id, dst_id), attr)| Edge::new(src_id, dst_id, attr))
                .collect();
            mapped_partitions.push(GraphPartition {
                vertices: partition.vertices.clone(),
                edges,
            });
        }
        Ok(PartitionedGraph {
            partitions: mapped_partitions,
        })
    }

    /// Maps edge triplets in each partition, using only endpoint attributes
    /// selected by `fields`. Partition IDs, vertices, and edge placement are
    /// retained. Callback order is lexicographic by endpoint IDs, with local
    /// input order retained for parallel edges with equal endpoints. The
    /// callback runs for empty partitions too and must return one value per
    /// input triplet.
    pub fn map_triplets_by_partition<F, M>(
        &self,
        fields: TripletFields,
        mut map: M,
    ) -> Result<PartitionedGraph<V, F>, GraphError>
    where
        V: Clone,
        M: for<'a> FnMut(usize, std::vec::IntoIter<EdgeTripletView<'a, V, E>>) -> Vec<F>,
    {
        let mut mapped_partitions = Vec::with_capacity(self.partitions.len());
        for (partition_id, partition) in self.partitions.iter().enumerate() {
            let mut edge_indices: Vec<_> = (0..partition.edges.len()).collect();
            edge_indices.sort_by_key(|&index| {
                let edge = &partition.edges[index];
                (edge.src_id, edge.dst_id)
            });
            let endpoints: Vec<_> = edge_indices
                .iter()
                .map(|&index| {
                    let edge = &partition.edges[index];
                    (edge.src_id, edge.dst_id)
                })
                .collect();
            let triplets: Vec<_> = edge_indices
                .iter()
                .map(|&index| {
                    let edge = &partition.edges[index];
                    EdgeTripletView {
                        src_id: edge.src_id,
                        src_attr: fields.use_src.then(|| {
                            partition
                                .vertices
                                .get(&edge.src_id)
                                .expect("source replica")
                        }),
                        dst_id: edge.dst_id,
                        dst_attr: fields.use_dst.then(|| {
                            partition
                                .vertices
                                .get(&edge.dst_id)
                                .expect("destination replica")
                        }),
                        edge_attr: &edge.attr,
                    }
                })
                .collect();
            let attributes = map(partition_id, triplets.into_iter());
            if attributes.len() != endpoints.len() {
                return Err(GraphError::PartitionMapLengthMismatch {
                    partition_id,
                    expected: endpoints.len(),
                    actual: attributes.len(),
                });
            }
            let edges = endpoints
                .into_iter()
                .zip(attributes)
                .map(|((src_id, dst_id), attr)| Edge::new(src_id, dst_id, attr))
                .collect();
            mapped_partitions.push(GraphPartition {
                vertices: partition.vertices.clone(),
                edges,
            });
        }
        Ok(PartitionedGraph {
            partitions: mapped_partitions,
        })
    }
}

/// Errors produced by local graph operations, construction, and algorithms.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GraphError {
    DuplicateVertex(VertexId),
    MissingVertex {
        vertex_id: VertexId,
    },
    InvalidResetProbability,
    InvalidIterationCount,
    PageRankVertexCountMismatch {
        graph_vertices: usize,
        previous_graph_vertices: usize,
    },
    InvalidPregelIterationCount(i32),
    InvalidStronglyConnectedIterationCount(i32),
    EmptyGraph,
    InvalidTolerance,
    EmptyPageRankSources,
    InvalidGeneratorSize,
    InvalidRandomEdgeVertexBound,
    InvalidEdgeListLine(String),
    InvalidEdgeListVertexId(String),
    EdgeListRead(String),
    UnsupportedEdgeDirection,
    UnsupportedNeighborIdDirection,
    InvalidPartitionCount,
    InvalidPartitionAssignment {
        index: i32,
    },
    PartitionMapLengthMismatch {
        partition_id: usize,
        expected: usize,
        actual: usize,
    },
    VertexRddPartitionCountMismatch {
        left_partitions: usize,
        right_partitions: usize,
    },
    EdgeRddPartitionCountMismatch {
        left_partitions: usize,
        right_partitions: usize,
    },
    InvalidVertexRddPartitionCount,
    VertexRddPartitionerRequired,
    VertexRddReindexFailed,
    InvalidEdgePartitionIndex {
        index: usize,
        partitions: usize,
    },
    VertexRoutingTableUnavailable,
    Persistence(String),
    DistributedTransport(String),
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
            Self::PageRankVertexCountMismatch {
                graph_vertices,
                previous_graph_vertices,
            } => write!(
                f,
                "requirement failed: Graph and previous pageRankGraph must have the same number of vertices but got {graph_vertices} and {previous_graph_vertices}"
            ),
            Self::InvalidPregelIterationCount(iterations) => write!(
                f,
                "requirement failed: Maximum number of iterations must be greater than 0, but got {iterations}"
            ),
            Self::InvalidStronglyConnectedIterationCount(iterations) => write!(
                f,
                "requirement failed: Number of iterations must be greater than 0, but got {iterations}"
            ),
            Self::EmptyGraph => write!(f, "cannot pick a random vertex from an empty graph"),
            Self::InvalidTolerance => write!(f, "tolerance must be finite and non-negative"),
            Self::EmptyPageRankSources => {
                write!(f, "personalized PageRank sources must not be empty")
            }
            Self::InvalidGeneratorSize => write!(f, "graph generator dimensions are invalid"),
            Self::InvalidRandomEdgeVertexBound => write!(f, "bound must be positive"),
            Self::InvalidEdgeListLine(line) => write!(f, "Invalid line: {line}"),
            Self::InvalidEdgeListVertexId(value) => {
                write!(f, "For input string: \"{value}\"")
            }
            Self::EdgeListRead(detail) => write!(f, "edge list read failed: {detail}"),
            Self::UnsupportedEdgeDirection => write!(
                f,
                "collectEdges does not support EdgeDirection.Both. UseEdgeDirection.Either instead."
            ),
            Self::UnsupportedNeighborIdDirection => write!(
                f,
                "It doesn't make sense to collect neighbor ids without a direction. (EdgeDirection.Both is not supported; use EdgeDirection.Either instead.)"
            ),
            Self::InvalidPartitionCount => {
                write!(f, "graph partition count must be in 1..=Int.MaxValue")
            }
            Self::InvalidPartitionAssignment { index } => write!(
                f,
                "Spark partition strategy produced invalid partition index {index}"
            ),
            Self::PartitionMapLengthMismatch {
                partition_id,
                expected,
                actual,
            } => write!(
                f,
                "partition {partition_id} map returned {actual} attributes for {expected} edges"
            ),
            Self::VertexRddPartitionCountMismatch {
                left_partitions,
                right_partitions,
            } => write!(
                f,
                "Can't zip RDDs with unequal numbers of partitions: List({left_partitions}, {right_partitions})"
            ),
            Self::EdgeRddPartitionCountMismatch {
                left_partitions,
                right_partitions,
            } => write!(
                f,
                "Can't zip RDDs with unequal numbers of partitions: List({left_partitions}, {right_partitions})"
            ),
            Self::InvalidVertexRddPartitionCount => {
                write!(f, "Positive number of partitions required")
            }
            Self::VertexRddPartitionerRequired => {
                write!(f, "VertexRDD must have a partitioner")
            }
            Self::VertexRddReindexFailed => write!(f, "requirement failed"),
            Self::InvalidEdgePartitionIndex { index, partitions } => write!(
                f,
                "edge partition index {index} is out of bounds for {partitions} partitions"
            ),
            Self::VertexRoutingTableUnavailable => {
                write!(f, "VertexRDD has no routing table; call with_edges first")
            }
            Self::Persistence(detail) => write!(f, "graph checkpoint failed: {detail}"),
            Self::DistributedTransport(detail) => {
                write!(f, "distributed graph transport failed: {detail}")
            }
        }
    }
}

impl std::error::Error for GraphError {}

impl<V> Graph<V, i32> {
    /// Constructs an edge graph from `(src_id, dst_id)` pairs. Each edge gets
    /// attribute `1`, and every referenced vertex gets `default_vertex_attr`.
    /// With `unique_edges_by = None`, duplicate directed edges remain
    /// separate. With a strategy, duplicates for the same directed endpoint
    /// pair are combined into their count, matching GraphX `fromEdgeTuples`.
    /// The local graph has no RDD partition metadata, so the strategy selects
    /// whether duplicates are combined; the resulting edge values do not
    /// depend on which strategy is supplied.
    pub fn from_edge_tuples(
        raw_edges: impl IntoIterator<Item = (VertexId, VertexId)>,
        default_vertex_attr: V,
        unique_edges_by: Option<PartitionStrategy>,
    ) -> Self
    where
        V: Clone,
    {
        let raw_edges: Vec<_> = raw_edges.into_iter().collect();
        let edges: Vec<Edge<i32>> = if unique_edges_by.is_some() {
            let mut counts = BTreeMap::<(VertexId, VertexId), i32>::new();
            for (src_id, dst_id) in raw_edges {
                counts
                    .entry((src_id, dst_id))
                    .and_modify(|count| *count = count.wrapping_add(1))
                    .or_insert(1);
            }
            counts
                .into_iter()
                .map(|((src_id, dst_id), count)| Edge::new(src_id, dst_id, count))
                .collect()
        } else {
            raw_edges
                .into_iter()
                .map(|(src_id, dst_id)| Edge::new(src_id, dst_id, 1))
                .collect()
        };
        Self::from_edges(edges, default_vertex_attr)
    }
}

impl<V, E> Graph<V, E> {
    /// Constructs a graph from edges, assigning `default_vertex_attr` to each
    /// distinct endpoint. Parallel edges and their input order are retained.
    /// An empty edge list produces a graph without vertices.
    pub fn from_edges(edges: Vec<Edge<E>>, default_vertex_attr: V) -> Self
    where
        V: Clone,
    {
        let graph = Self::from_vertices_and_edges([], edges, default_vertex_attr);
        // GraphX Graph.fromEdges caches the EdgeRDD but only sets the target
        // storage level on its generated VertexRDD.
        set_cache_flag(&graph.vertices_cached, false);
        set_cache_flag(&graph.edges_cached, true);
        graph
    }

    /// Constructs a graph from explicit vertices and edges. Explicit isolated
    /// vertices are retained, and missing edge endpoints receive the default
    /// attribute. If an ID occurs more than once in `vertices`, the first
    /// value is kept deterministically; Spark documents duplicate selection
    /// as arbitrary.
    pub fn from_vertices_and_edges(
        vertices: impl IntoIterator<Item = (VertexId, V)>,
        edges: Vec<Edge<E>>,
        default_vertex_attr: V,
    ) -> Self
    where
        V: Clone,
    {
        let mut vertex_map = BTreeMap::new();
        for (id, attr) in vertices {
            vertex_map.entry(id).or_insert(attr);
        }
        for edge in &edges {
            vertex_map
                .entry(edge.src_id)
                .or_insert_with(|| default_vertex_attr.clone());
            vertex_map
                .entry(edge.dst_id)
                .or_insert_with(|| default_vertex_attr.clone());
        }
        Self {
            vertices: vertex_map,
            edges,
            vertices_cached: cache_flag(true),
            edges_cached: cache_flag(true),
            checkpoint_files: Default::default(),
            vertex_num_partitions: None,
            vertex_routing_table: None,
            edge_partition_ids: None,
            edge_num_partitions: None,
        }
    }

    pub(crate) fn from_raw_parts(vertices: BTreeMap<VertexId, V>, edges: Vec<Edge<E>>) -> Self {
        Self {
            vertices,
            edges,
            vertices_cached: cache_flag(true),
            edges_cached: cache_flag(true),
            checkpoint_files: Default::default(),
            vertex_num_partitions: None,
            vertex_routing_table: None,
            edge_partition_ids: None,
            edge_num_partitions: None,
        }
    }

    /// Constructs a graph from explicit vertices and edges, combining
    /// duplicate explicit vertex attributes with `merge`. Missing edge
    /// endpoints receive `default_vertex_attr`, and explicit isolated
    /// vertices are retained. As in Spark's `VertexRDD(vertices, edges,
    /// default, mergeFunc)`, callers should provide an associative and
    /// commutative merge function.
    pub fn from_vertices_and_edges_with_merge<F>(
        vertices: impl IntoIterator<Item = (VertexId, V)>,
        edges: Vec<Edge<E>>,
        default_vertex_attr: V,
        merge: F,
    ) -> Self
    where
        V: Clone,
        F: Fn(V, V) -> V,
    {
        let mut vertex_map = BTreeMap::new();
        for (id, attr) in vertices {
            match vertex_map.entry(id) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(attr);
                }
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    let merged = merge(entry.get().clone(), attr);
                    entry.insert(merged);
                }
            }
        }
        for edge in &edges {
            vertex_map
                .entry(edge.src_id)
                .or_insert_with(|| default_vertex_attr.clone());
            vertex_map
                .entry(edge.dst_id)
                .or_insert_with(|| default_vertex_attr.clone());
        }
        Self {
            vertices: vertex_map,
            edges,
            vertices_cached: cache_flag(true),
            edges_cached: cache_flag(true),
            checkpoint_files: Default::default(),
            vertex_num_partitions: None,
            vertex_routing_table: None,
            edge_partition_ids: None,
            edge_num_partitions: None,
        }
    }

    /// Reassembles a flat graph from an explicitly partitioned local graph.
    /// The local edge-partition count becomes the known vertex partition
    /// count, and endpoint routing is rebuilt from those partitions. This does
    /// not recreate a Spark RDD partitioner or distributed routing execution.
    pub fn from_partitioned(partitioned: &PartitionedGraph<V, E>) -> Self
    where
        V: Clone + 'static,
        E: Clone,
    {
        Self::from_partitioned_with_vertex_partitions(partitioned, partitioned.num_partitions())
            .expect("PartitionedGraph always has a positive Spark partition count")
    }

    /// Reassembles a locally partitioned graph while retaining an explicit
    /// vertex partition count independent from its edge partition count.
    /// This models GraphX graphs whose existing VertexRDD and newly partitioned
    /// EdgeRDD have different layouts; it does not create a Spark partitioner
    /// or perform distributed routing.
    pub fn from_partitioned_with_vertex_partitions(
        partitioned: &PartitionedGraph<V, E>,
        num_vertex_partitions: usize,
    ) -> Result<Self, GraphError>
    where
        V: Clone + 'static,
        E: Clone,
    {
        if num_vertex_partitions == 0 || num_vertex_partitions > i32::MAX as usize {
            return Err(GraphError::InvalidVertexRddPartitionCount);
        }
        let vertices: BTreeMap<VertexId, V> = VertexRDD::from_partitioned(partitioned)
            .collect()
            .into_iter()
            .collect();
        let edges = partitioned
            .partitions()
            .iter()
            .flat_map(|partition| partition.edges().iter().cloned())
            .collect();
        let edge_partition_ids = partitioned
            .partitions()
            .iter()
            .enumerate()
            .flat_map(|(partition_id, partition)| {
                std::iter::repeat(partition_id).take(partition.edges().len())
            })
            .collect();
        let edge_rdd = EdgeRDD::from_partitioned(partitioned);
        let indexed_vertices = VertexRDD::from_pairs(vertices.clone(), num_vertex_partitions)?
            .with_edges(&edge_rdd)?;
        Ok(Self {
            vertices,
            edges,
            vertices_cached: cache_flag(false),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: Some(num_vertex_partitions),
            vertex_routing_table: indexed_vertices
                .routing_table
                .map(|table| std::sync::Arc::new((*table).clone())),
            edge_partition_ids: Some(std::sync::Arc::new(edge_partition_ids)),
            edge_num_partitions: Some(partitioned.num_partitions()),
        })
    }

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
            vertices_cached: cache_flag(false),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: None,
            vertex_routing_table: None,
            edge_partition_ids: None,
            edge_num_partitions: None,
        })
    }

    pub fn vertices(&self) -> &BTreeMap<VertexId, V> {
        &self.vertices
    }

    pub fn edges(&self) -> &[Edge<E>] {
        &self.edges
    }

    pub fn vertex_count(&self) -> usize {
        self.num_vertices()
    }

    pub fn edge_count(&self) -> usize {
        self.num_edges()
    }

    /// Returns the number of vertices, including isolated vertices.
    /// This is the local equivalent of GraphX `GraphOps.numVertices`.
    pub fn num_vertices(&self) -> usize {
        self.vertices.len()
    }

    /// Returns the number of edges, including parallel edges and self-loops.
    /// This is the local equivalent of GraphX `GraphOps.numEdges`.
    pub fn num_edges(&self) -> usize {
        self.edges.len()
    }

    /// Returns a uniformly selected vertex ID.
    ///
    /// GraphX samples its vertex RDD until it obtains a nonempty sample. For
    /// an empty graph that loop never ends; this local API reports an error so
    /// callers cannot accidentally block forever.
    pub fn pick_random_vertex(&self) -> Result<VertexId, GraphError> {
        static RANDOM_STATE: OnceLock<std::collections::hash_map::RandomState> = OnceLock::new();
        static NEXT_SAMPLE: AtomicU64 = AtomicU64::new(0);

        let vertex_count = u64::try_from(self.vertices.len()).expect("vertex count fits in u64");
        if vertex_count == 0 {
            return Err(GraphError::EmptyGraph);
        }

        let random_state = RANDOM_STATE.get_or_init(std::collections::hash_map::RandomState::new);
        let rejection_threshold = vertex_count.wrapping_neg() % vertex_count;
        loop {
            let sample_id = NEXT_SAMPLE.fetch_add(1, Ordering::Relaxed);
            let mut hasher = random_state.build_hasher();
            sample_id.hash(&mut hasher);
            let sample = hasher.finish();
            if sample >= rejection_threshold {
                let index =
                    usize::try_from(sample % vertex_count).expect("a sampled index fits in usize");
                return Ok(*self.vertices.keys().nth(index).expect("index is in range"));
            }
        }
    }

    /// Split into edge partitions under `strategy`. Edges are assigned
    /// by the Spark GraphX strategy applied to both endpoints. Each partition
    /// replicates endpoint vertices. Isolated vertices use Spark HashPartitioner
    /// assignment by ID; the resulting buckets are still local data structures.
    pub fn partition_by(
        &self,
        strategy: PartitionStrategy,
        num_partitions: usize,
    ) -> Result<PartitionedGraph<V, E>, GraphError>
    where
        V: Clone,
        E: Clone,
    {
        if num_partitions == 0 || num_partitions > i32::MAX as usize {
            return Err(GraphError::InvalidPartitionCount);
        }
        let mut partitions: Vec<GraphPartition<V, E>> = (0..num_partitions)
            .map(|_| GraphPartition {
                vertices: BTreeMap::new(),
                edges: Vec::new(),
            })
            .collect();
        for edge in &self.edges {
            let index = checked_edge_partition(strategy, edge.src_id, edge.dst_id, num_partitions)?;
            partitions[index].edges.push(edge.clone());
            for vertex_id in [edge.src_id, edge.dst_id] {
                partitions[index]
                    .vertices
                    .insert(vertex_id, self.vertices[&vertex_id].clone());
            }
        }
        for (vertex_id, attr) in &self.vertices {
            let replicated = partitions
                .iter()
                .any(|partition| partition.vertices.contains_key(vertex_id));
            if !replicated {
                let index = VertexRDD::<V>::partition_id(*vertex_id, num_partitions);
                partitions[index].vertices.insert(*vertex_id, attr.clone());
            }
        }
        Ok(PartitionedGraph { partitions })
    }

    /// Checkpoint this graph to a local directory (local JSON-lines
    /// format, not Spark's JVM-serialized RDD checkpoint): one
    /// `{"id": .., "value": ..}` line per vertex in `vertices.jsonl`
    /// and one `{"src": .., "dst": .., "attr": ..}` line per edge in
    /// `edges.jsonl`, where values are the caller-encoded strings.
    pub fn checkpoint_to_dir(
        &self,
        dir: &std::path::Path,
        encode_vertex: impl Fn(&V) -> String,
        encode_edge: impl Fn(&E) -> String,
    ) -> Result<(), GraphError> {
        std::fs::create_dir_all(dir)
            .map_err(|e| GraphError::Persistence(format!("create checkpoint dir: {e}")))?;
        let mut vertex_lines = String::new();
        for (id, attr) in &self.vertices {
            let line = serde_json::json!({"id": id, "value": encode_vertex(attr)});
            vertex_lines.push_str(&line.to_string());
            vertex_lines.push('\n');
        }
        std::fs::write(dir.join("vertices.jsonl"), vertex_lines)
            .map_err(|e| GraphError::Persistence(format!("write vertices checkpoint: {e}")))?;
        let mut edge_lines = String::new();
        for edge in &self.edges {
            let line = serde_json::json!({
                "src": edge.src_id,
                "dst": edge.dst_id,
                "attr": encode_edge(&edge.attr),
            });
            edge_lines.push_str(&line.to_string());
            edge_lines.push('\n');
        }
        std::fs::write(dir.join("edges.jsonl"), edge_lines)
            .map_err(|e| GraphError::Persistence(format!("write edges checkpoint: {e}")))?;
        std::fs::write(dir.join("_SUCCESS"), [])
            .map_err(|e| GraphError::Persistence(format!("write checkpoint marker: {e}")))?;
        *self
            .checkpoint_files
            .lock()
            .expect("checkpoint state mutex poisoned") =
            Some(vec![dir.join("vertices.jsonl"), dir.join("edges.jsonl")]);
        Ok(())
    }

    /// Whether both local graph components have been written by
    /// `checkpoint_to_dir`, matching Spark Graph's requirement that both
    /// vertices and edges are checkpointed. This local checkpoint is
    /// synchronous and file-based; Spark's checkpoint is marked lazily and
    /// materialized by RDD actions.
    pub fn is_checkpointed(&self) -> bool {
        self.checkpoint_files
            .lock()
            .expect("checkpoint state mutex poisoned")
            .is_some()
    }

    /// Local paths for the vertex and edge checkpoint files, in that order.
    /// The list is empty until `checkpoint_to_dir` succeeds.
    pub fn get_checkpoint_files(&self) -> Vec<std::path::PathBuf> {
        self.checkpoint_files
            .lock()
            .expect("checkpoint state mutex poisoned")
            .as_ref()
            .cloned()
            .unwrap_or_default()
    }

    /// Restore a graph written by [`Self::checkpoint_to_dir`].
    pub fn from_checkpoint_dir(
        dir: &std::path::Path,
        decode_vertex: impl Fn(&str) -> Result<V, String>,
        decode_edge: impl Fn(&str) -> Result<E, String>,
    ) -> Result<Self, GraphError> {
        let vertices_text = std::fs::read_to_string(dir.join("vertices.jsonl"))
            .map_err(|e| GraphError::Persistence(format!("read vertices checkpoint: {e}")))?;
        let mut vertices: Vec<(VertexId, V)> = Vec::new();
        for line in vertices_text.lines().filter(|line| !line.trim().is_empty()) {
            let parsed: serde_json::Value = serde_json::from_str(line).map_err(|e| {
                GraphError::Persistence(format!("parse vertex checkpoint line: {e}"))
            })?;
            let id = parsed.get("id").and_then(|v| v.as_i64()).ok_or_else(|| {
                GraphError::Persistence("vertex checkpoint line has no id".into())
            })?;
            let encoded = parsed
                .get("value")
                .and_then(|v| v.as_str())
                .ok_or_else(|| {
                    GraphError::Persistence("vertex checkpoint line has no value".into())
                })?;
            let attr = decode_vertex(encoded)
                .map_err(|e| GraphError::Persistence(format!("decode vertex {id}: {e}")))?;
            vertices.push((id, attr));
        }
        let edges_text = std::fs::read_to_string(dir.join("edges.jsonl"))
            .map_err(|e| GraphError::Persistence(format!("read edges checkpoint: {e}")))?;
        let mut edges: Vec<Edge<E>> = Vec::new();
        for line in edges_text.lines().filter(|line| !line.trim().is_empty()) {
            let parsed: serde_json::Value = serde_json::from_str(line)
                .map_err(|e| GraphError::Persistence(format!("parse edge checkpoint line: {e}")))?;
            let src = parsed
                .get("src")
                .and_then(|v| v.as_i64())
                .ok_or_else(|| GraphError::Persistence("edge checkpoint line has no src".into()))?;
            let dst = parsed
                .get("dst")
                .and_then(|v| v.as_i64())
                .ok_or_else(|| GraphError::Persistence("edge checkpoint line has no dst".into()))?;
            let encoded = parsed.get("attr").and_then(|v| v.as_str()).ok_or_else(|| {
                GraphError::Persistence("edge checkpoint line has no attr".into())
            })?;
            let attr = decode_edge(encoded)
                .map_err(|e| GraphError::Persistence(format!("decode edge {src}->{dst}: {e}")))?;
            edges.push(Edge::new(src, dst, attr));
        }
        Self::try_new(vertices, edges)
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

    /// Maps vertex attributes without changing their type. GraphX caches the
    /// new VertexRDD and rebuilds the replicated edge view, so the local
    /// metadata marks vertices persisted and edges unpersisted.
    pub fn map_vertices<F>(&self, mut map: F) -> Graph<V, E>
    where
        V: Clone,
        E: Clone,
        F: FnMut(VertexId, &V) -> V,
    {
        set_cache_flag(&self.vertices_cached, true);
        Graph {
            vertices: self
                .vertices
                .iter()
                .map(|(&id, value)| (id, map(id, value)))
                .collect(),
            edges: self.edges.clone(),
            vertices_cached: cache_flag(true),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self.vertex_routing_table.clone(),
            edge_partition_ids: self.edge_partition_ids.clone(),
            edge_num_partitions: self.edge_num_partitions,
        }
    }

    /// Maps vertex attributes to a different type while retaining IDs and
    /// edge attributes. GraphX's type-changing path rebuilds and persists both
    /// collections. The explicit name distinguishes this from [`Self::map_vertices`]
    /// because Rust does not overload methods based on closure return type.
    pub fn map_vertices_to<W, F>(&self, mut map: F) -> Graph<W, E>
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
            vertices_cached: cache_flag(true),
            edges_cached: cache_flag(true),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self.vertex_routing_table.clone(),
            edge_partition_ids: self.edge_partition_ids.clone(),
            edge_num_partitions: self.edge_num_partitions,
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
            vertices_cached: std::sync::Arc::clone(&self.vertices_cached),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self.vertex_routing_table.clone(),
            edge_partition_ids: self.edge_partition_ids.clone(),
            edge_num_partitions: self.edge_num_partitions,
        }
    }

    /// Maps edge attributes from a triplet view with both endpoint attributes.
    pub fn map_triplets<F, M>(&self, mut map: M) -> Graph<V, F>
    where
        V: Clone,
        M: FnMut(EdgeTriplet<'_, V, E>) -> F,
    {
        set_cache_flag(&self.vertices_cached, true);
        Graph {
            vertices: self.vertices.clone(),
            edges: self
                .triplets()
                .into_iter()
                .map(|triplet| Edge::new(triplet.src_id, triplet.dst_id, map(triplet)))
                .collect(),
            vertices_cached: std::sync::Arc::clone(&self.vertices_cached),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self.vertex_routing_table.clone(),
            edge_partition_ids: self.edge_partition_ids.clone(),
            edge_num_partitions: self.edge_num_partitions,
        }
    }

    /// Maps edges using the fields selected by `fields`.
    ///
    /// Unselected endpoint attributes are represented as `None`, so safe Rust
    /// callers cannot accidentally read data that Spark omits from a triplet.
    /// The edge payload stays available for all flag combinations.
    pub fn map_triplets_with_fields<F, M>(&self, fields: TripletFields, mut map: M) -> Graph<V, F>
    where
        V: Clone,
        M: FnMut(EdgeTripletView<'_, V, E>) -> F,
    {
        set_cache_flag(&self.vertices_cached, true);
        Graph {
            vertices: self.vertices.clone(),
            edges: self
                .edges
                .iter()
                .map(|edge| {
                    let triplet = EdgeTripletView {
                        src_id: edge.src_id,
                        src_attr: fields
                            .use_src
                            .then(|| self.vertices.get(&edge.src_id).expect("validated source")),
                        dst_id: edge.dst_id,
                        dst_attr: fields.use_dst.then(|| {
                            self.vertices
                                .get(&edge.dst_id)
                                .expect("validated destination")
                        }),
                        edge_attr: &edge.attr,
                    };
                    Edge::new(edge.src_id, edge.dst_id, map(triplet))
                })
                .collect(),
            vertices_cached: std::sync::Arc::clone(&self.vertices_cached),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self.vertex_routing_table.clone(),
            edge_partition_ids: self.edge_partition_ids.clone(),
            edge_num_partitions: self.edge_num_partitions,
        }
    }

    /// Collects adjacent vertex ids and attributes for each vertex, marking
    /// source vertices cached like GraphX's aggregateMessages path.
    /// Parallel edges remain separate entries, and isolated vertices map to
    /// an empty list. `EdgeDirection::Both` returns an error, as in GraphX.
    pub fn collect_neighbors(
        &self,
        direction: EdgeDirection,
    ) -> Result<BTreeMap<VertexId, Vec<(VertexId, &V)>>, GraphError> {
        if direction == EdgeDirection::Both {
            return Err(GraphError::UnsupportedEdgeDirection);
        }
        set_cache_flag(&self.vertices_cached, true);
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
        Ok(result)
    }

    /// Collects adjacent vertex IDs for every vertex in the selected
    /// direction. Parallel edges remain duplicated; `Both` is unsupported by
    /// GraphX and returns its neighbor-ID-specific error. Successful calls
    /// mark source vertices cached like GraphX.
    pub fn collect_neighbor_ids(
        &self,
        direction: EdgeDirection,
    ) -> Result<BTreeMap<VertexId, Vec<VertexId>>, GraphError> {
        if direction == EdgeDirection::Both {
            return Err(GraphError::UnsupportedNeighborIdDirection);
        }
        Ok(self
            .collect_neighbors(direction)?
            .into_iter()
            .map(|(id, neighbors)| {
                (
                    id,
                    neighbors
                        .into_iter()
                        .map(|(neighbor_id, _)| neighbor_id)
                        .collect(),
                )
            })
            .collect())
    }

    /// Collects original incident edges for vertices with at least one edge
    /// in the selected direction. Isolated vertices are omitted; `Either`
    /// contributes each edge to both endpoints, including two copies to a
    /// self-loop vertex, as in GraphX. Successful calls mark source vertices
    /// cached like GraphX's aggregateMessages path.
    pub fn collect_edges(
        &self,
        direction: EdgeDirection,
    ) -> Result<BTreeMap<VertexId, Vec<Edge<E>>>, GraphError>
    where
        E: Clone,
    {
        if direction == EdgeDirection::Both {
            return Err(GraphError::UnsupportedEdgeDirection);
        }
        set_cache_flag(&self.vertices_cached, true);
        let mut result = BTreeMap::new();
        for edge in &self.edges {
            if matches!(direction, EdgeDirection::Out | EdgeDirection::Either) {
                result
                    .entry(edge.src_id)
                    .or_insert_with(Vec::new)
                    .push(edge.clone());
            }
            if matches!(direction, EdgeDirection::In | EdgeDirection::Either) {
                result
                    .entry(edge.dst_id)
                    .or_insert_with(Vec::new)
                    .push(edge.clone());
            }
        }
        Ok(result)
    }

    /// Combines parallel directed edges with the same endpoints.
    pub fn group_edges<M>(&self, mut merge: M) -> Graph<V, E>
    where
        V: Clone,
        E: Clone,
        M: FnMut(E, E) -> E,
    {
        let (edges, edge_partition_ids) = if let Some(partition_ids) = &self.edge_partition_ids {
            let mut grouped = BTreeMap::<(usize, VertexId, VertexId), E>::new();
            for (edge, &partition_id) in self.edges.iter().zip(partition_ids.iter()) {
                grouped
                    .entry((partition_id, edge.src_id, edge.dst_id))
                    .and_modify(|current| *current = merge(current.clone(), edge.attr.clone()))
                    .or_insert_with(|| edge.attr.clone());
            }
            let mut output_partition_ids = Vec::with_capacity(grouped.len());
            let edges = grouped
                .into_iter()
                .map(|((partition_id, src_id, dst_id), attr)| {
                    output_partition_ids.push(partition_id);
                    Edge::new(src_id, dst_id, attr)
                })
                .collect();
            (edges, Some(std::sync::Arc::new(output_partition_ids)))
        } else {
            let mut grouped = BTreeMap::<(VertexId, VertexId), E>::new();
            for edge in &self.edges {
                grouped
                    .entry((edge.src_id, edge.dst_id))
                    .and_modify(|current| *current = merge(current.clone(), edge.attr.clone()))
                    .or_insert_with(|| edge.attr.clone());
            }
            (
                grouped
                    .into_iter()
                    .map(|((src_id, dst_id), attr)| Edge::new(src_id, dst_id, attr))
                    .collect(),
                None,
            )
        };
        Graph {
            vertices: self.vertices.clone(),
            edges,
            vertices_cached: std::sync::Arc::clone(&self.vertices_cached),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self.vertex_routing_table.clone(),
            edge_partition_ids,
            edge_num_partitions: self.edge_num_partitions,
        }
    }

    /// Rewrites each edge to `(min(src_id, dst_id), max(src_id, dst_id))`
    /// and combines collisions by keeping the first local edge attribute.
    /// Spark's default merge has unspecified selection order across partitions.
    pub fn convert_to_canonical_edges(&self) -> Graph<V, E>
    where
        V: Clone,
        E: Clone,
    {
        self.convert_to_canonical_edges_by(|first, _| first)
    }

    /// Canonicalizes edge direction and merges same-direction and reverse
    /// pairs with `merge`, matching GraphX's `convertToCanonicalEdges`.
    /// GraphX callers should supply a commutative associative merge function.
    pub fn convert_to_canonical_edges_by<M>(&self, mut merge: M) -> Graph<V, E>
    where
        V: Clone,
        E: Clone,
        M: FnMut(E, E) -> E,
    {
        let mut grouped = BTreeMap::<(VertexId, VertexId), E>::new();
        for edge in &self.edges {
            let endpoints = if edge.src_id < edge.dst_id {
                (edge.src_id, edge.dst_id)
            } else {
                (edge.dst_id, edge.src_id)
            };
            grouped
                .entry(endpoints)
                .and_modify(|current| *current = merge(current.clone(), edge.attr.clone()))
                .or_insert_with(|| edge.attr.clone());
        }
        let edges: Vec<_> = grouped
            .into_iter()
            .map(|((src, dst), attr)| Edge::new(src, dst, attr))
            .collect();
        let edge_partition_ids = self.edge_num_partitions.map(|num_partitions| {
            std::sync::Arc::new(
                edges
                    .iter()
                    .map(|edge| {
                        scala_long_pair_hash(edge.src_id, edge.dst_id)
                            .rem_euclid(num_partitions as i32) as usize
                    })
                    .collect::<Vec<_>>(),
            )
        });
        let vertex_routing_table = match (
            self.vertex_num_partitions,
            self.edge_num_partitions,
            edge_partition_ids.as_deref(),
        ) {
            (Some(num_vertex_partitions), Some(num_edge_partitions), Some(partition_ids)) => {
                let mut partitions = vec![Vec::new(); num_edge_partitions];
                for (edge, &partition_id) in edges.iter().zip(partition_ids.iter()) {
                    partitions[partition_id].push(edge.clone());
                }
                let edge_rdd = EdgeRDD {
                    partitions,
                    lineage: vec!["Graph.convertToCanonicalEdges".to_string()],
                };
                Some(std::sync::Arc::new(VertexRoutingTable::from_edges(
                    &edge_rdd,
                    num_vertex_partitions,
                )))
            }
            _ => None,
        };
        Graph {
            vertices: self.vertices.clone(),
            edges,
            vertices_cached: cache_flag(true),
            edges_cached: cache_flag(true),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table,
            edge_partition_ids,
            edge_num_partitions: self.edge_num_partitions,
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

    /// Left outer join that preserves the vertex attribute type. Spark caches
    /// the input VertexRDD and the newly mapped VertexRDD; the new edge view
    /// starts unpersisted. The source and result share the input cache flag.
    pub fn outer_join_vertices<M, F>(
        &self,
        updates: &BTreeMap<VertexId, M>,
        mut join: F,
    ) -> Graph<V, E>
    where
        V: Clone,
        E: Clone,
        F: FnMut(VertexId, &V, Option<&M>) -> V,
    {
        set_cache_flag(&self.vertices_cached, true);
        Graph {
            vertices: self
                .vertices
                .iter()
                .map(|(&id, attr)| (id, join(id, attr, updates.get(&id))))
                .collect(),
            edges: self.edges.clone(),
            vertices_cached: std::sync::Arc::clone(&self.vertices_cached),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self.vertex_routing_table.clone(),
            edge_partition_ids: self.edge_partition_ids.clone(),
            edge_num_partitions: self.edge_num_partitions,
        }
    }

    /// Left outer join that changes the vertex attribute type. Spark's
    /// type-changing GraphX path rebuilds and persists both output collections.
    pub fn outer_join_vertices_to<M, W, F>(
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
            vertices_cached: cache_flag(true),
            edges_cached: cache_flag(true),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self.vertex_routing_table.clone(),
            edge_partition_ids: self.edge_partition_ids.clone(),
            edge_num_partitions: self.edge_num_partitions,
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
            vertices_cached: cache_flag(false),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self
                .vertex_routing_table
                .as_ref()
                .map(|table| std::sync::Arc::new(table.reversed())),
            edge_partition_ids: self.edge_partition_ids.clone(),
            edge_num_partitions: self.edge_num_partitions,
        }
    }

    /// Retains edges accepted by `edge_predicate` and vertices accepted by
    /// `vertex_predicate`, matching GraphX's `subgraph(edgePredicate, vertexPredicate)`.
    /// The edge predicate receives both endpoint attributes in an `EdgeTriplet`.
    pub fn subgraph<EF, VF>(&self, mut edge_predicate: EF, mut vertex_predicate: VF) -> Self
    where
        V: Clone,
        E: Clone,
        EF: for<'a> FnMut(EdgeTriplet<'a, V, E>) -> bool,
        VF: FnMut(VertexId, &V) -> bool,
    {
        set_cache_flag(&self.vertices_cached, true);
        let vertices: BTreeMap<_, _> = self
            .vertices
            .iter()
            .filter(|(id, attr)| vertex_predicate(**id, attr))
            .map(|(&id, attr)| (id, attr.clone()))
            .collect();
        let selected_edges: Vec<_> = self
            .edges
            .iter()
            .enumerate()
            .filter_map(|(edge_index, edge)| {
                let (Some(src_attr), Some(dst_attr)) =
                    (vertices.get(&edge.src_id), vertices.get(&edge.dst_id))
                else {
                    return None;
                };
                edge_predicate(EdgeTriplet {
                    src_id: edge.src_id,
                    src_attr,
                    dst_id: edge.dst_id,
                    dst_attr,
                    edge_attr: &edge.attr,
                })
                .then(|| (edge_index, edge.clone()))
            })
            .collect();
        let edge_partition_ids = self.edge_partition_ids.as_ref().map(|partition_ids| {
            std::sync::Arc::new(
                selected_edges
                    .iter()
                    .map(|(edge_index, _)| partition_ids[*edge_index])
                    .collect(),
            )
        });
        let edges = selected_edges.into_iter().map(|(_, edge)| edge).collect();
        Self {
            vertices,
            edges,
            vertices_cached: cache_flag(false),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self.vertex_routing_table.clone(),
            edge_partition_ids,
            edge_num_partitions: self.edge_num_partitions,
        }
    }

    /// Local compatibility helper for the former `subgraph(vertex_predicate,
    /// edge_predicate)` API. Prefer [`Graph::subgraph`] for GraphX semantics.
    pub fn subgraph_by_edge<VF, EF>(&self, mut vertex_predicate: VF, mut edge_predicate: EF) -> Self
    where
        V: Clone,
        E: Clone,
        VF: FnMut(VertexId, &V) -> bool,
        EF: FnMut(&Edge<E>) -> bool,
    {
        self.subgraph(
            |triplet| {
                edge_predicate(&Edge::new(
                    triplet.src_id,
                    triplet.dst_id,
                    triplet.edge_attr.clone(),
                ))
            },
            |id, attr| vertex_predicate(id, attr),
        )
    }

    /// Preprocesses this graph, filters the resulting vertices and edge
    /// triplets, then projects the selected structure back onto this graph.
    /// Attributes in the returned graph therefore come from `self`, matching
    /// GraphX's `GraphOps.filter` behavior.
    pub fn filter<P, W, F, EF, VF>(
        &self,
        preprocess: P,
        edge_predicate: EF,
        vertex_predicate: VF,
    ) -> Self
    where
        V: Clone,
        E: Clone,
        W: Clone,
        F: Clone,
        P: FnOnce(&Graph<V, E>) -> Graph<W, F>,
        EF: for<'a> FnMut(EdgeTriplet<'a, W, F>) -> bool,
        VF: FnMut(VertexId, &W) -> bool,
    {
        let transformed = preprocess(self);
        let selected = transformed.subgraph(edge_predicate, vertex_predicate);
        self.mask(&selected)
    }

    /// Removes self-loop edges while preserving every vertex and all other
    /// directed edges, matching GraphX's `GraphOps.removeSelfEdges`.
    pub fn remove_self_edges(&self) -> Self
    where
        V: Clone,
        E: Clone,
    {
        self.subgraph(|triplet| triplet.src_id != triplet.dst_id, |_, _| true)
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
        let selected_edges: Vec<_> = self
            .edges
            .iter()
            .enumerate()
            .filter(|(_, edge)| other_edges.contains(&(edge.src_id, edge.dst_id)))
            .map(|(edge_index, edge)| (edge_index, edge.clone()))
            .collect();
        let edge_partition_ids = self.edge_partition_ids.as_ref().map(|partition_ids| {
            std::sync::Arc::new(
                selected_edges
                    .iter()
                    .map(|(edge_index, _)| partition_ids[*edge_index])
                    .collect(),
            )
        });
        let edges = selected_edges.into_iter().map(|(_, edge)| edge).collect();
        Self {
            vertices,
            edges,
            vertices_cached: cache_flag(false),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self.vertex_routing_table.clone(),
            edge_partition_ids,
            edge_num_partitions: self.edge_num_partitions,
        }
    }

    /// Returns nonzero incoming edge counts and marks source vertices cached,
    /// matching GraphX's aggregateMessages-backed degree view.
    pub fn in_degrees(&self) -> BTreeMap<VertexId, u64> {
        set_cache_flag(&self.vertices_cached, true);
        let mut counts = BTreeMap::new();
        for edge in &self.edges {
            *counts.entry(edge.dst_id).or_insert(0) += 1;
        }
        counts
    }

    /// Returns nonzero outgoing edge counts and marks source vertices cached,
    /// matching GraphX's aggregateMessages-backed degree view.
    pub fn out_degrees(&self) -> BTreeMap<VertexId, u64> {
        set_cache_flag(&self.vertices_cached, true);
        let mut counts = BTreeMap::new();
        for edge in &self.edges {
            *counts.entry(edge.src_id).or_insert(0) += 1;
        }
        counts
    }

    /// Returns nonzero total incident edge counts. Self-loops count twice, as
    /// they contribute one incoming and one outgoing edge. Source vertices
    /// are marked cached, as in GraphX.
    pub fn degrees(&self) -> BTreeMap<VertexId, u64> {
        set_cache_flag(&self.vertices_cached, true);
        let mut counts = self.in_degrees();
        for edge in &self.edges {
            *counts.entry(edge.src_id).or_insert(0) += 1;
        }
        counts
    }

    /// Aggregates optional messages sent to each edge endpoint and returns a
    /// local `VertexRDD` containing only vertices that received messages. The
    /// callback returns `(message_for_source, message_for_destination)` per
    /// directed edge; messages for a vertex are folded in edge input order.
    /// Calling this marks source vertices cached, matching GraphX.
    pub fn aggregate_messages<M, Send, Merge>(&self, send: Send, merge: Merge) -> VertexRDD<M>
    where
        M: Clone + 'static,
        Send: FnMut(VertexId, &V, VertexId, &V, &E) -> (Option<M>, Option<M>),
        Merge: FnMut(M, M) -> M,
    {
        let mut result = VertexRDD::from_map(self.aggregate_messages_map(send, merge));
        result.num_partitions = self.vertex_num_partitions;
        result.routing_table = self
            .vertex_routing_table
            .as_ref()
            .map(|table| std::rc::Rc::new((**table).clone()));
        result
    }

    /// Eager map convenience for [`Graph::aggregate_messages`].
    pub fn aggregate_messages_map<M, Send, Merge>(
        &self,
        mut send: Send,
        mut merge: Merge,
    ) -> BTreeMap<VertexId, M>
    where
        Send: FnMut(VertexId, &V, VertexId, &V, &E) -> (Option<M>, Option<M>),
        M: Clone,
        Merge: FnMut(M, M) -> M,
    {
        set_cache_flag(&self.vertices_cached, true);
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

    /// Aggregates endpoint messages with Spark-style selected triplet fields
    /// and returns a local `VertexRDD` containing only vertices that received
    /// messages. Source vertices are marked cached, matching GraphX.
    ///
    /// The callback returns an optional message for the source and destination
    /// respectively. Endpoint attributes omitted by `fields` are `None`; edge
    /// payloads remain available for all field selections.
    pub fn aggregate_messages_with_fields<M, Send, Merge>(
        &self,
        fields: TripletFields,
        send: Send,
        merge: Merge,
    ) -> VertexRDD<M>
    where
        M: Clone + 'static,
        Send: FnMut(EdgeTripletView<'_, V, E>) -> (Option<M>, Option<M>),
        Merge: FnMut(M, M) -> M,
    {
        let mut result =
            VertexRDD::from_map(self.aggregate_messages_with_fields_map(fields, send, merge));
        result.num_partitions = self.vertex_num_partitions;
        result.routing_table = self
            .vertex_routing_table
            .as_ref()
            .map(|table| std::rc::Rc::new((**table).clone()));
        result
    }

    /// Eager map convenience for [`Graph::aggregate_messages_with_fields`].
    pub fn aggregate_messages_with_fields_map<M, Send, Merge>(
        &self,
        fields: TripletFields,
        mut send: Send,
        mut merge: Merge,
    ) -> BTreeMap<VertexId, M>
    where
        Send: FnMut(EdgeTripletView<'_, V, E>) -> (Option<M>, Option<M>),
        M: Clone,
        Merge: FnMut(M, M) -> M,
    {
        set_cache_flag(&self.vertices_cached, true);
        let mut messages = BTreeMap::<VertexId, M>::new();
        for edge in &self.edges {
            let triplet = EdgeTripletView {
                src_id: edge.src_id,
                src_attr: fields
                    .use_src
                    .then(|| self.vertices.get(&edge.src_id).expect("validated source")),
                dst_id: edge.dst_id,
                dst_attr: fields.use_dst.then(|| {
                    self.vertices
                        .get(&edge.dst_id)
                        .expect("validated destination")
                }),
                edge_attr: &edge.attr,
            };
            let (to_src, to_dst) = send(triplet);
            for (id, message) in [(edge.src_id, to_src), (edge.dst_id, to_dst)] {
                if let Some(message) = message {
                    messages
                        .entry(id)
                        .and_modify(|current| *current = merge(current.clone(), message.clone()))
                        .or_insert(message);
                }
            }
        }
        messages
    }

    /// Runs local fixed-iteration PageRank. Vertices start with rank 1.0;
    /// dangling rank is not redistributed during iteration. Final ranks are
    /// normalized to vertex count and edges carry 1/outDegree, as in GraphX.
    pub fn page_rank(
        &self,
        iterations: usize,
        reset_probability: f64,
    ) -> Result<Graph<f64, f64>, GraphError> {
        self.page_rank_with_source(iterations, reset_probability, None)
    }

    /// Continues fixed-iteration GraphX PageRank from a previous rank graph.
    /// Spark checks only that both graphs have the same number of vertices,
    /// then continues with the previous graph's vertex ranks and weighted edges.
    pub fn page_rank_with_previous(
        &self,
        iterations: usize,
        reset_probability: f64,
        previous_page_rank: &Graph<f64, f64>,
    ) -> Result<Graph<f64, f64>, GraphError> {
        if iterations == 0 {
            return Err(GraphError::InvalidIterationCount);
        }
        if !reset_probability.is_finite() || !(0.0..=1.0).contains(&reset_probability) {
            return Err(GraphError::InvalidResetProbability);
        }
        if self.vertices.len() != previous_page_rank.vertices.len() {
            return Err(GraphError::PageRankVertexCountMismatch {
                graph_vertices: self.vertices.len(),
                previous_graph_vertices: previous_page_rank.vertices.len(),
            });
        }

        let edges = previous_page_rank.edges.clone();
        let mut ranks = previous_page_rank.vertices.clone();
        for _ in 0..iterations {
            let mut incoming = BTreeMap::<VertexId, f64>::new();
            for edge in &edges {
                *incoming.entry(edge.dst_id).or_default() += ranks[&edge.src_id] * edge.attr;
            }
            ranks = ranks
                .keys()
                .map(|&id| {
                    let received = incoming.get(&id).copied().unwrap_or_default();
                    (id, reset_probability + (1.0 - reset_probability) * received)
                })
                .collect();
        }
        normalize_page_ranks(&mut ranks, false);

        Ok(Graph {
            vertices: ranks,
            edges,
            vertices_cached: cache_flag(false),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self.vertex_routing_table.clone(),
            edge_partition_ids: self.edge_partition_ids.clone(),
            edge_num_partitions: self.edge_num_partitions,
        })
    }

    /// GraphX PageRank.runWithOptions(..., Some(source_id)): teleport only to
    /// the selected source and normalize total rank to one.
    pub fn page_rank_personalized(
        &self,
        iterations: usize,
        reset_probability: f64,
        source_id: VertexId,
    ) -> Result<Graph<f64, f64>, GraphError> {
        self.page_rank_with_source(iterations, reset_probability, Some(source_id))
    }

    /// GraphX runParallelPersonalizedPageRank: each vertex has one rank per
    /// requested source, in input order. Duplicate source IDs use their last
    /// coordinate, leaving earlier columns with zero mass (normalized to NaN).
    /// Columns normalize independently; edges carry 1/outDegree weights.
    /// This is a fused local vector computation, not distributed execution.
    pub fn page_rank_parallel_personalized(
        &self,
        iterations: usize,
        reset_probability: f64,
        sources: &[VertexId],
    ) -> Result<Graph<Vec<f64>, f64>, GraphError> {
        if iterations == 0 {
            return Err(GraphError::InvalidIterationCount);
        }
        if !reset_probability.is_finite() || !(0.0..=1.0).contains(&reset_probability) {
            return Err(GraphError::InvalidResetProbability);
        }
        if sources.is_empty() {
            return Err(GraphError::EmptyPageRankSources);
        }
        // GraphX builds sources.zipWithIndex.toMap: the last duplicate wins.
        let coordinates: BTreeMap<_, _> = sources
            .iter()
            .enumerate()
            .map(|(index, &source)| (source, index))
            .collect();
        let edges = self.page_rank_edges();
        let mut ranks: BTreeMap<_, _> = self
            .vertices
            .keys()
            .map(|&id| {
                let mut rank = BTreeMap::<usize, f64>::new();
                if let Some(&index) = coordinates.get(&id) {
                    rank.insert(index, 1.0);
                }
                (id, rank)
            })
            .collect();
        // GraphX updates edge-side replicas through VertexRDD.diff. Breeze
        // 2.1 SparseArray equality stops when either active iterator ends;
        // an empty vector can therefore compare equal to a nonempty vector.
        // Keep this compatibility rule local to this API, not Vec equality.
        let mut replicated = ranks.clone();
        for _ in 0..iterations {
            let mut incoming: BTreeMap<_, _> = self
                .vertices
                .keys()
                .map(|&id| (id, BTreeMap::<usize, f64>::new()))
                .collect();
            for edge in &edges {
                let source = &replicated[&edge.src_id];
                let destination = incoming.get_mut(&edge.dst_id).unwrap();
                for (&index, rank) in source {
                    *destination.entry(index).or_default() += rank * edge.attr;
                }
            }
            for (&id, rank) in &mut incoming {
                for value in rank.values_mut() {
                    *value *= 1.0 - reset_probability;
                }
                if let Some(&index) = coordinates.get(&id) {
                    *rank.entry(index).or_default() += reset_probability;
                }
                if !graphx_sparse_rank_equal(&ranks[&id], rank) {
                    replicated.insert(id, rank.clone());
                }
            }
            ranks = incoming;
        }
        let mut totals = vec![0.0; sources.len()];
        for rank in ranks.values() {
            for (&index, value) in rank {
                totals[index] += value;
            }
        }
        let ranks = ranks
            .into_iter()
            .map(|(id, rank)| {
                let values = totals
                    .iter()
                    .enumerate()
                    .map(|(index, total)| rank.get(&index).copied().unwrap_or_default() / total)
                    .collect();
                (id, values)
            })
            .collect();
        Ok(Graph {
            vertices: ranks,
            edges,
            vertices_cached: cache_flag(false),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self.vertex_routing_table.clone(),
            edge_partition_ids: self.edge_partition_ids.clone(),
            edge_num_partitions: self.edge_num_partitions,
        })
    }

    fn page_rank_with_source(
        &self,
        iterations: usize,
        reset_probability: f64,
        source_id: Option<VertexId>,
    ) -> Result<Graph<f64, f64>, GraphError> {
        if iterations == 0 {
            return Err(GraphError::InvalidIterationCount);
        }
        if !reset_probability.is_finite() || !(0.0..=1.0).contains(&reset_probability) {
            return Err(GraphError::InvalidResetProbability);
        }
        let edges = self.page_rank_edges();
        let mut ranks: BTreeMap<_, _> = self
            .vertices
            .keys()
            .map(|&id| {
                (
                    id,
                    if source_id.is_none_or(|source| source == id) {
                        1.0
                    } else {
                        0.0
                    },
                )
            })
            .collect();
        for _ in 0..iterations {
            let mut incoming = BTreeMap::<VertexId, f64>::new();
            for edge in &edges {
                *incoming.entry(edge.dst_id).or_default() += ranks[&edge.src_id] * edge.attr;
            }
            for id in self.vertices.keys() {
                ranks.insert(
                    *id,
                    (if source_id.is_none_or(|source| source == *id) {
                        reset_probability
                    } else {
                        0.0
                    }) + (1.0 - reset_probability) * incoming.get(id).copied().unwrap_or_default(),
                );
            }
        }
        normalize_page_ranks(&mut ranks, source_id.is_some());
        Ok(Graph {
            vertices: ranks,
            edges,
            vertices_cached: cache_flag(false),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self.vertex_routing_table.clone(),
            edge_partition_ids: self.edge_partition_ids.clone(),
            edge_num_partitions: self.edge_num_partitions,
        })
    }

    /// Local GraphX delta-message PageRank convergence. Only sources with a
    /// delta strictly above tolerance send messages, and only vertices that
    /// received a message become active in the next round (EdgeDirection::Out).
    /// Ranks normalize to vertex count; edges carry 1/outDegree weights.
    /// max_iterations is an explicit local safety bound, not distributed HA.
    pub fn page_rank_until_convergence(
        &self,
        tolerance: f64,
        reset_probability: f64,
        max_iterations: usize,
    ) -> Result<Graph<f64, f64>, GraphError> {
        self.page_rank_converged_with_source(tolerance, reset_probability, max_iterations, None)
    }

    /// Personalized GraphX delta-message convergence, with the same explicit
    /// local iteration bound as ordinary convergence.
    pub fn page_rank_personalized_until_convergence(
        &self,
        tolerance: f64,
        reset_probability: f64,
        max_iterations: usize,
        source_id: VertexId,
    ) -> Result<Graph<f64, f64>, GraphError> {
        self.page_rank_converged_with_source(
            tolerance,
            reset_probability,
            max_iterations,
            Some(source_id),
        )
    }

    fn page_rank_converged_with_source(
        &self,
        tolerance: f64,
        reset_probability: f64,
        max_iterations: usize,
        source_id: Option<VertexId>,
    ) -> Result<Graph<f64, f64>, GraphError> {
        if tolerance.is_nan() || tolerance < 0.0 {
            return Err(GraphError::InvalidTolerance);
        }
        if max_iterations == 0 || max_iterations > MAX_LOCAL_PAGERANK_ITERATIONS {
            return Err(GraphError::InvalidIterationCount);
        }
        if !reset_probability.is_finite() || !(0.0..=1.0).contains(&reset_probability) {
            return Err(GraphError::InvalidResetProbability);
        }
        let edges = self.page_rank_edges();
        // GraphX's initial vertex program receives reset/(1-reset), including
        // its IEEE NaN behavior at reset=1. Do not replace this by reset itself.
        let initial = (1.0 - reset_probability) * (reset_probability / (1.0 - reset_probability));
        // Personalized GraphX marks the source's initial delta specially: its
        // first vertex program returns rank=1, while other vertices start at 0.
        let mut ranks: BTreeMap<_, _> = self
            .vertices
            .keys()
            .map(|&id| {
                (
                    id,
                    match source_id {
                        Some(source) => {
                            if source == id {
                                1.0
                            } else {
                                0.0
                            }
                        }
                        None => initial,
                    },
                )
            })
            .collect();
        let mut deltas = ranks.clone();
        let mut active: BTreeSet<_> = self.vertices.keys().copied().collect();
        for _ in 0..max_iterations {
            let mut messages = BTreeMap::<VertexId, f64>::new();
            for edge in &edges {
                if active.contains(&edge.src_id) && deltas[&edge.src_id] > tolerance {
                    *messages.entry(edge.dst_id).or_default() += deltas[&edge.src_id] * edge.attr;
                }
            }
            if messages.is_empty() {
                break;
            }
            active.clear();
            for (id, message) in messages {
                let previous = ranks[&id];
                let updated = previous + (1.0 - reset_probability) * message;
                ranks.insert(id, updated);
                deltas.insert(id, updated - previous);
                active.insert(id);
            }
        }
        normalize_page_ranks(&mut ranks, source_id.is_some());
        Ok(Graph {
            vertices: ranks,
            edges,
            vertices_cached: cache_flag(false),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self.vertex_routing_table.clone(),
            edge_partition_ids: self.edge_partition_ids.clone(),
            edge_num_partitions: self.edge_num_partitions,
        })
    }

    fn page_rank_edges(&self) -> Vec<Edge<f64>> {
        let out_degrees = self.out_degrees();
        self.edges
            .iter()
            .map(|edge| {
                Edge::new(
                    edge.src_id,
                    edge.dst_id,
                    1.0 / out_degrees[&edge.src_id] as f64,
                )
            })
            .collect()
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
            vertices_cached: cache_flag(false),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self.vertex_routing_table.clone(),
            edge_partition_ids: self.edge_partition_ids.clone(),
            edge_num_partitions: self.edge_num_partitions,
        })
    }

    /// Computes GraphX strongly connected components for at most `num_iter`
    /// outer rounds. Each finalized vertex receives the smallest id in its
    /// strongly connected component; components not finalized by the limit
    /// retain their current id, as in GraphX. The algorithm is evaluated over
    /// the local edge list and does not use a distributed Pregel scheduler.
    pub fn strongly_connected_components(
        &self,
        num_iter: i32,
    ) -> Result<Graph<VertexId, E>, GraphError>
    where
        E: Clone,
    {
        if num_iter <= 0 {
            return Err(GraphError::InvalidStronglyConnectedIterationCount(num_iter));
        }

        #[derive(Clone, Copy)]
        struct WorkVertex {
            color: VertexId,
            finalized: bool,
        }

        let mut labels: BTreeMap<_, _> = self.vertices.keys().map(|&id| (id, id)).collect();
        let mut work: BTreeMap<_, _> = self
            .vertices
            .keys()
            .map(|&id| {
                (
                    id,
                    WorkVertex {
                        color: id,
                        finalized: false,
                    },
                )
            })
            .collect();

        for iteration in 1..=num_iter {
            // GraphX repeatedly removes finalized vertices and current sources
            // or sinks before running its two Pregel passes.
            loop {
                let mut in_degree: BTreeMap<_, usize> = work.keys().map(|&id| (id, 0)).collect();
                let mut out_degree = in_degree.clone();
                for edge in &self.edges {
                    if work.contains_key(&edge.src_id) && work.contains_key(&edge.dst_id) {
                        *out_degree.get_mut(&edge.src_id).unwrap() += 1;
                        *in_degree.get_mut(&edge.dst_id).unwrap() += 1;
                    }
                }
                let to_finalize: Vec<_> = work
                    .iter()
                    .filter_map(|(&id, vertex)| {
                        (vertex.finalized || in_degree[&id] == 0 || out_degree[&id] == 0)
                            .then_some(id)
                    })
                    .collect();
                if to_finalize.is_empty() {
                    break;
                }
                for id in to_finalize {
                    if let Some(vertex) = work.remove(&id) {
                        let has_in_edges = in_degree[&id] > 0;
                        let has_out_edges = out_degree[&id] > 0;
                        let label = if has_in_edges && has_out_edges {
                            vertex.color
                        } else {
                            id
                        };
                        labels.insert(id, label);
                    }
                }
            }

            if work.is_empty() {
                break;
            }

            if iteration < num_iter {
                // The first Pregel pass starts each remaining vertex with its
                // own color and propagates the minimum color along outgoing
                // paths until the local fixed point is reached.
                let mut colors: BTreeMap<_, _> = work.keys().map(|&id| (id, id)).collect();
                loop {
                    let mut next = colors.clone();
                    for edge in &self.edges {
                        if let (Some(&source), Some(&destination)) =
                            (colors.get(&edge.src_id), colors.get(&edge.dst_id))
                        {
                            if source < destination {
                                next.entry(edge.dst_id)
                                    .and_modify(|current| *current = (*current).min(source));
                            }
                        }
                    }
                    if next == colors {
                        break;
                    }
                    colors = next;
                }

                // The second Pregel pass walks backward over edges whose
                // endpoints have the same color, marking vertices that can
                // reach that color's root. Those vertices form a finalized SCC.
                let mut finalized: BTreeSet<_> = colors
                    .iter()
                    .filter_map(|(&id, &color)| (id == color).then_some(id))
                    .collect();
                loop {
                    let mut next = finalized.clone();
                    for edge in &self.edges {
                        if colors.get(&edge.src_id) == colors.get(&edge.dst_id)
                            && colors.contains_key(&edge.src_id)
                            && finalized.contains(&edge.dst_id)
                        {
                            next.insert(edge.src_id);
                        }
                    }
                    if next == finalized {
                        break;
                    }
                    finalized = next;
                }

                for (&id, vertex) in &mut work {
                    vertex.color = colors[&id];
                    vertex.finalized = finalized.contains(&id);
                }
            }
        }

        Ok(Graph {
            vertices: labels,
            edges: self.edges.clone(),
            vertices_cached: cache_flag(false),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self.vertex_routing_table.clone(),
            edge_partition_ids: self.edge_partition_ids.clone(),
            edge_num_partitions: self.edge_num_partitions,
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
            vertices_cached: cache_flag(false),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self.vertex_routing_table.clone(),
            edge_partition_ids: self.edge_partition_ids.clone(),
            edge_num_partitions: self.edge_num_partitions,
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
            vertices_cached: cache_flag(false),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self.vertex_routing_table.clone(),
            edge_partition_ids: self.edge_partition_ids.clone(),
            edge_num_partitions: self.edge_num_partitions,
        }
    }

    /// Runs a local bulk synchronous Pregel computation. The vertex program
    /// receives `initial_message` once for every vertex, then receives merged
    /// messages in later rounds. Message destinations outside the graph are
    /// ignored like GraphX's vertex join.
    pub fn pregel<M, VProg, SendMsg, MergeMsg>(
        &self,
        initial_message: M,
        max_iterations: i32,
        active_direction: ActiveDirection,
        vertex_program: VProg,
        send_message: SendMsg,
        merge_message: MergeMsg,
    ) -> Result<Graph<V, E>, GraphError>
    where
        V: Clone,
        E: Clone,
        M: Clone,
        VProg: FnMut(VertexId, &V, &M) -> V,
        SendMsg: FnMut(EdgeTriplet<'_, V, E>) -> Vec<(VertexId, M)>,
        MergeMsg: FnMut(M, M) -> M,
    {
        self.pregel_impl(
            initial_message,
            max_iterations,
            active_direction,
            vertex_program,
            send_message,
            merge_message,
            None,
        )
    }

    /// Pregel with periodic local checkpointing of vertex state:
    /// every `checkpoint_interval` iterations the current vertex
    /// values are written to `<dir>/checkpoint-<iteration>/vertices.jsonl`
    /// (same JSON-lines encoding as [`Self::checkpoint_to_dir`]),
    /// mirroring GraphX Pregel's periodic vertex-RDD checkpointing
    /// that bounds lineage growth. The returned graph is identical to
    /// [`Self::pregel`]'s.
    pub fn pregel_with_checkpoint<M, VProg, SendMsg, MergeMsg>(
        &self,
        initial_message: M,
        max_iterations: i32,
        active_direction: ActiveDirection,
        vertex_program: VProg,
        send_message: SendMsg,
        merge_message: MergeMsg,
        checkpoint_dir: &std::path::Path,
        checkpoint_interval: usize,
        encode_vertex: impl Fn(&V) -> String,
    ) -> Result<Graph<V, E>, GraphError>
    where
        V: Clone,
        E: Clone,
        M: Clone,
        VProg: FnMut(VertexId, &V, &M) -> V,
        SendMsg: FnMut(EdgeTriplet<'_, V, E>) -> Vec<(VertexId, M)>,
        MergeMsg: FnMut(M, M) -> M,
    {
        if checkpoint_interval == 0 {
            return Err(GraphError::InvalidIterationCount);
        }
        self.pregel_impl(
            initial_message,
            max_iterations,
            active_direction,
            vertex_program,
            send_message,
            merge_message,
            Some((checkpoint_dir, checkpoint_interval, &encode_vertex)),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn pregel_impl<M, VProg, SendMsg, MergeMsg>(
        &self,
        initial_message: M,
        max_iterations: i32,
        active_direction: ActiveDirection,
        mut vertex_program: VProg,
        mut send_message: SendMsg,
        mut merge_message: MergeMsg,
        checkpoint: Option<(&std::path::Path, usize, &dyn Fn(&V) -> String)>,
    ) -> Result<Graph<V, E>, GraphError>
    where
        V: Clone,
        E: Clone,
        M: Clone,
        VProg: FnMut(VertexId, &V, &M) -> V,
        SendMsg: FnMut(EdgeTriplet<'_, V, E>) -> Vec<(VertexId, M)>,
        MergeMsg: FnMut(M, M) -> M,
    {
        if max_iterations <= 0 {
            return Err(GraphError::InvalidPregelIterationCount(max_iterations));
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
        while !messages.is_empty() && iteration < max_iterations as usize {
            graph = graph.outer_join_vertices(&messages, |id, attr, message| match message {
                Some(message) => vertex_program(id, attr, message),
                None => attr.clone(),
            });
            iteration += 1;
            if let Some((dir, interval, encode_vertex)) = checkpoint {
                if iteration % interval == 0 {
                    write_vertex_checkpoint(&graph, dir, iteration, encode_vertex)?;
                }
            }
            active = messages.keys().copied().collect();
            messages = graph.collect_pregel_messages(
                &active,
                active_direction,
                &mut send_message,
                &mut merge_message,
            );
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

fn write_vertex_checkpoint<V>(
    graph: &Graph<V, impl Sized>,
    dir: &std::path::Path,
    iteration: usize,
    encode_vertex: &dyn Fn(&V) -> String,
) -> Result<(), GraphError> {
    let checkpoint_dir = dir.join(format!("checkpoint-{iteration}"));
    std::fs::create_dir_all(&checkpoint_dir)
        .map_err(|e| GraphError::Persistence(format!("create pregel checkpoint dir: {e}")))?;
    let mut lines = String::new();
    for (id, attr) in graph.vertices() {
        let line = serde_json::json!({"id": id, "value": encode_vertex(attr)});
        lines.push_str(&line.to_string());
        lines.push('\n');
    }
    std::fs::write(checkpoint_dir.join("vertices.jsonl"), lines)
        .map_err(|e| GraphError::Persistence(format!("write pregel checkpoint: {e}")))?;
    std::fs::write(checkpoint_dir.join("_SUCCESS"), [])
        .map_err(|e| GraphError::Persistence(format!("write pregel checkpoint marker: {e}")))?;
    Ok(())
}

impl<V, E: Clone> Graph<V, E> {
    /// GraphX `ShortestPaths.run`: directed hop counts from each vertex TO
    /// reachable landmarks. Edge attributes are ignored and preserved in
    /// the result. Missing landmarks are ignored; duplicates are deduplicated.
    /// This local implementation shares the reverse-BFS core with the free
    /// `shortest_paths` function; it does not provide distributed Pregel.
    pub fn shortest_paths(&self, landmarks: &[VertexId]) -> Graph<BTreeMap<VertexId, i32>, E> {
        Graph {
            vertices: shortest_paths(self, landmarks.iter().copied()),
            edges: self.edges.clone(),
            vertices_cached: cache_flag(false),
            edges_cached: cache_flag(false),
            checkpoint_files: Default::default(),
            vertex_num_partitions: self.vertex_num_partitions,
            vertex_routing_table: self.vertex_routing_table.clone(),
            edge_partition_ids: self.edge_partition_ids.clone(),
            edge_num_partitions: self.edge_num_partitions,
        }
    }
}

impl<V: Clone> Graph<V, f64> {
    /// Local weighted extension: distances FROM each landmark, following edge
    /// direction. Weights are assumed non-negative. This preserves the former
    /// `Graph::shortest_paths` behavior under an explicit name; GraphX's API
    /// ignores weights and computes directed distances TO landmarks instead.
    pub fn weighted_shortest_paths_from_landmarks(
        &self,
        landmarks: &[VertexId],
    ) -> Graph<BTreeMap<VertexId, f64>, f64> {
        let mut distances: BTreeMap<VertexId, BTreeMap<VertexId, f64>> = self
            .vertices
            .keys()
            .map(|&id| (id, BTreeMap::new()))
            .collect();
        for &landmark in landmarks {
            if !self.vertices.contains_key(&landmark) {
                continue;
            }
            let mut dist: BTreeMap<VertexId, f64> = self
                .vertices
                .keys()
                .map(|&id| (id, f64::INFINITY))
                .collect();
            dist.insert(landmark, 0.0);
            // Bellman-Ford style relaxation to fixpoint, mirroring the
            // Pregel computation GraphX runs.
            for _ in 0..self.vertices.len() {
                let mut changed = false;
                for edge in &self.edges {
                    let du = dist[&edge.src_id];
                    if du.is_finite() {
                        let candidate = du + edge.attr;
                        let entry = dist.get_mut(&edge.dst_id).expect("validated destination");
                        if candidate < *entry {
                            *entry = candidate;
                            changed = true;
                        }
                    }
                }
                if !changed {
                    break;
                }
            }
            for (&vertex, &d) in &dist {
                if d.is_finite() {
                    distances
                        .get_mut(&vertex)
                        .expect("known vertex")
                        .insert(landmark, d);
                }
            }
        }
        self.map_vertices_to(|id, _attr| distances.get(&id).cloned().unwrap_or_default())
    }
}

// GraphX normalizes ordinary PageRank to vertex count. Preserve IEEE values
// when rank_sum is zero/NaN, as the reference does for boundary reset values.
// Mirrors Breeze 2.1 SparseArray.equals, including its early termination
// when either active iterator ends. Explicit stored zeros matter here.
// Used only for GraphX parallel-personalized edge-replica updates.
fn graphx_sparse_rank_equal(left: &BTreeMap<usize, f64>, right: &BTreeMap<usize, f64>) -> bool {
    let mut left = left.iter().peekable();
    let mut right = right.iter().peekable();
    while let (Some(&(&li, &lv)), Some(&(&ri, &rv))) = (left.peek(), right.peek()) {
        match li.cmp(&ri) {
            std::cmp::Ordering::Less => {
                if lv != 0.0 {
                    return false;
                }
                left.next();
            }
            std::cmp::Ordering::Greater => {
                if rv != 0.0 {
                    return false;
                }
                right.next();
            }
            std::cmp::Ordering::Equal => {
                if lv != rv {
                    return false;
                }
                left.next();
                right.next();
            }
        }
    }
    true
}

fn normalize_page_ranks(ranks: &mut BTreeMap<VertexId, f64>, personalized: bool) {
    let rank_sum: f64 = ranks.values().sum();
    if personalized {
        for rank in ranks.values_mut() {
            *rank /= rank_sum;
        }
    } else {
        let scale = ranks.len() as f64 / rank_sum;
        for rank in ranks.values_mut() {
            *rank *= scale;
        }
    }
}

/// Whether a vertex occurs as an edge source, destination, or both inside a
/// particular edge partition. Routing tables collapse parallel edges to one
/// entry per vertex and edge partition, as GraphX does.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VertexEndpointFlags {
    pub source: bool,
    pub destination: bool,
}

impl VertexEndpointFlags {
    fn include(self, include_src: bool, include_dst: bool) -> bool {
        (include_src && self.source) || (include_dst && self.destination)
    }
}

/// Local representation of GraphX routing metadata. Each vertex partition
/// stores the endpoints that must be shipped to each edge partition. The
/// structure models routing decisions; it does not perform remote transfer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VertexRoutingTable {
    num_edge_partitions: usize,
    routes_by_vertex_partition: Vec<BTreeMap<(usize, VertexId), VertexEndpointFlags>>,
}

impl VertexRoutingTable {
    fn from_edges<E>(edges: &EdgeRDD<E>, num_vertex_partitions: usize) -> Self {
        let mut routes_by_vertex_partition =
            vec![BTreeMap::<(usize, VertexId), VertexEndpointFlags>::new(); num_vertex_partitions];
        for (edge_partition_id, partition) in edges.partitions().iter().enumerate() {
            for edge in partition {
                let src_partition =
                    VertexRDD::<()>::partition_id(edge.src_id, num_vertex_partitions);
                routes_by_vertex_partition[src_partition]
                    .entry((edge_partition_id, edge.src_id))
                    .or_default()
                    .source = true;

                let dst_partition =
                    VertexRDD::<()>::partition_id(edge.dst_id, num_vertex_partitions);
                routes_by_vertex_partition[dst_partition]
                    .entry((edge_partition_id, edge.dst_id))
                    .or_default()
                    .destination = true;
            }
        }
        Self {
            num_edge_partitions: edges.num_partitions(),
            routes_by_vertex_partition,
        }
    }

    /// Number of vertex partitions that own the routing entries.
    pub fn num_vertex_partitions(&self) -> usize {
        self.routes_by_vertex_partition.len()
    }

    /// Number of edge partitions represented by this table.
    pub fn num_edge_partitions(&self) -> usize {
        self.num_edge_partitions
    }

    /// Return the unique vertex IDs and endpoint flags routed to one edge
    /// partition, in vertex-ID order. `None` means the partition index is out
    /// of range.
    pub fn entries_for_edge_partition(
        &self,
        edge_partition_id: usize,
    ) -> Option<Vec<(VertexId, VertexEndpointFlags)>> {
        if edge_partition_id >= self.num_edge_partitions {
            return None;
        }
        let mut entries = BTreeMap::new();
        for vertex_partition in &self.routes_by_vertex_partition {
            for (&(partition_id, vertex_id), &flags) in vertex_partition {
                if partition_id == edge_partition_id {
                    entries.insert(vertex_id, flags);
                }
            }
        }
        Some(entries.into_iter().collect())
    }

    fn reversed(&self) -> Self {
        Self {
            num_edge_partitions: self.num_edge_partitions,
            routes_by_vertex_partition: self
                .routes_by_vertex_partition
                .iter()
                .map(|partition| {
                    partition
                        .iter()
                        .map(|(&(edge_partition_id, vertex_id), flags)| {
                            (
                                (edge_partition_id, vertex_id),
                                VertexEndpointFlags {
                                    source: flags.destination,
                                    destination: flags.source,
                                },
                            )
                        })
                        .collect()
                })
                .collect(),
        }
    }
}

/// Local `VertexRDD` representation: the graph's vertex attributes as a
/// partitioned-by-id collection (Spark GraphX `VertexRDD` analogue).
/// Values use local lazy thunk lineage and cache memoization; there is no
/// distributed Spark RDD scheduler or task-level recovery.
pub struct VertexRDD<V> {
    compute: std::rc::Rc<dyn Fn() -> BTreeMap<VertexId, V>>,
    memo: std::rc::Rc<std::cell::RefCell<Option<BTreeMap<VertexId, V>>>>,
    cached: std::rc::Rc<std::cell::RefCell<bool>>,
    /// Number of partitions when a HashPartitioner has been applied.
    num_partitions: Option<usize>,
    /// Routing metadata installed by `with_edges`; independent of vertex
    /// attributes so filtering can retain index structure like GraphX.
    routing_table: Option<std::rc::Rc<VertexRoutingTable>>,
    /// Lineage trail (operation names), mirroring Spark RDD dependencies:
    /// transformations build lazy nodes over their parents and actions
    /// recompute through the lineage unless the RDD is cached.
    lineage: Vec<String>,
}

impl<V> std::fmt::Debug for VertexRDD<V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VertexRDD")
            .field("num_partitions", &self.num_partitions)
            .field("lineage", &self.lineage)
            .field("cached", &self.is_cached())
            .finish_non_exhaustive()
    }
}

impl<V> Clone for VertexRDD<V> {
    fn clone(&self) -> Self {
        Self {
            compute: self.compute.clone(),
            memo: self.memo.clone(),
            cached: self.cached.clone(),
            num_partitions: self.num_partitions,
            routing_table: self.routing_table.clone(),
            lineage: self.lineage.clone(),
        }
    }
}

impl<V: Clone + PartialEq> PartialEq for VertexRDD<V> {
    fn eq(&self, other: &Self) -> bool {
        self.materialize_owned() == other.materialize_owned()
    }
}

impl<V: Clone + Eq> Eq for VertexRDD<V> {}

impl<V> VertexRDD<V> {
    fn from_thunk(
        compute: std::rc::Rc<dyn Fn() -> BTreeMap<VertexId, V>>,
        num_partitions: Option<usize>,
        lineage: Vec<String>,
    ) -> Self {
        Self {
            compute,
            memo: std::rc::Rc::new(std::cell::RefCell::new(None)),
            cached: std::rc::Rc::new(std::cell::RefCell::new(false)),
            num_partitions,
            routing_table: None,
            lineage,
        }
    }

    pub fn from_map(vertices: BTreeMap<VertexId, V>) -> Self
    where
        V: Clone + 'static,
    {
        let shared = std::rc::Rc::new(vertices);
        Self::from_thunk(
            std::rc::Rc::new(move || (*shared).clone()),
            None,
            vec!["VertexRDD".to_string()],
        )
    }

    /// Construct a local VertexRDD from key-value pairs using Spark's
    /// `HashPartitioner` count. Duplicate IDs keep the first occurrence in
    /// iterator order; Spark's duplicate winner is unspecified. `num_partitions`
    /// must be a positive Spark Int.
    pub fn from_pairs<I>(vertices: I, num_partitions: usize) -> Result<Self, GraphError>
    where
        V: Clone + 'static,
        I: IntoIterator<Item = (VertexId, V)>,
    {
        if num_partitions == 0 || num_partitions > i32::MAX as usize {
            return Err(GraphError::InvalidVertexRddPartitionCount);
        }
        let mut indexed = BTreeMap::new();
        for (id, value) in vertices {
            indexed.entry(id).or_insert(value);
        }
        let shared = std::rc::Rc::new(indexed);
        Ok(Self::from_thunk(
            std::rc::Rc::new(move || (*shared).clone()),
            Some(num_partitions),
            vec!["VertexRDD".to_string()],
        ))
    }

    /// Merge a partitioned graph's vertex replicas (first replica wins;
    /// replicas of a vertex carry identical values by construction).
    pub fn from_partitioned<E>(partitioned: &PartitionedGraph<V, E>) -> Self
    where
        V: Clone + 'static,
    {
        let mut merged: BTreeMap<VertexId, V> = BTreeMap::new();
        for partition in partitioned.partitions() {
            for (id, value) in partition.vertices() {
                merged.entry(*id).or_insert_with(|| value.clone());
            }
        }
        Self::from_thunk(
            std::rc::Rc::new(move || merged.clone()),
            Some(partitioned.num_partitions()),
            vec!["VertexRDD.fromPartitioned".to_string()],
        )
    }

    /// Spark `HashPartitioner` assignment for long vertex ids: non-negative
    /// remainder of Java Long.hashCode, `(int)(id ^ (id >>> 32))`.
    /// Requires a positive partition count representable as a Spark Int.
    pub fn partition_id(vertex_id: VertexId, num_partitions: usize) -> usize {
        assert!(
            num_partitions > 0 && num_partitions <= i32::MAX as usize,
            "partition count must fit a positive Spark Int"
        );
        let hash = (vertex_id as i64 ^ (vertex_id as u64 >> 32) as i64) as i32;
        hash.rem_euclid(num_partitions as i32) as usize
    }

    /// Number of partitions when a partitioner has been applied.
    pub fn num_partitions(&self) -> Option<usize> {
        self.num_partitions
    }

    /// Local routing table installed by `with_edges`, if one is available.
    pub fn routing_table(&self) -> Option<&VertexRoutingTable> {
        self.routing_table.as_deref()
    }

    /// Prepare this VertexRDD for joins with an EdgeRDD, matching GraphX
    /// `VertexRDD.withEdges`. Endpoint IDs are assigned to their current
    /// HashPartitioner partition and deduplicated per edge partition. A
    /// VertexRDD without known partition metadata cannot build the routing
    /// index.
    pub fn with_edges<E>(&self, edges: &EdgeRDD<E>) -> Result<Self, GraphError> {
        let num_vertex_partitions = self
            .num_partitions
            .ok_or(GraphError::VertexRddPartitionerRequired)?;
        Ok(Self {
            routing_table: Some(std::rc::Rc::new(VertexRoutingTable::from_edges(
                edges,
                num_vertex_partitions,
            ))),
            ..self.clone()
        })
    }

    /// Return a VertexRDD whose routing flags have source and destination
    /// swapped, matching GraphX `reverseRoutingTables`.
    pub fn reverse_routing_tables(&self) -> Self {
        let mut reversed = self.clone();
        reversed.routing_table = self
            .routing_table
            .as_ref()
            .map(|table| std::rc::Rc::new(table.reversed()));
        reversed
    }

    /// Return the attributes routed to one edge partition, optionally
    /// selecting source and/or destination occurrences. Routing entries for
    /// filtered-out or absent local vertices are skipped, matching
    /// `ShippableVertexPartition.shipVertexAttributes`.
    pub fn ship_vertex_attributes(
        &self,
        edge_partition_id: usize,
        include_src: bool,
        include_dst: bool,
    ) -> Result<Vec<(VertexId, V)>, GraphError>
    where
        V: Clone,
    {
        let table = self
            .routing_table
            .as_deref()
            .ok_or(GraphError::VertexRoutingTableUnavailable)?;
        if edge_partition_id >= table.num_edge_partitions {
            return Err(GraphError::InvalidEdgePartitionIndex {
                index: edge_partition_id,
                partitions: table.num_edge_partitions,
            });
        }
        if !include_src && !include_dst {
            return Ok(Vec::new());
        }
        let vertices = self.materialize_owned();
        let mut shipped = BTreeMap::new();
        for partition in &table.routes_by_vertex_partition {
            for (&(partition_id, vertex_id), &flags) in partition {
                if partition_id == edge_partition_id && flags.include(include_src, include_dst) {
                    if let Some(value) = vertices.get(&vertex_id) {
                        shipped.insert(vertex_id, value.clone());
                    }
                }
            }
        }
        Ok(shipped.into_iter().collect())
    }

    /// Return the visible vertex IDs routed to one edge partition, matching
    /// GraphX `shipVertexIds`. IDs are unique within the edge partition, and
    /// entries for absent or filtered vertices are omitted.
    pub fn ship_vertex_ids(&self, edge_partition_id: usize) -> Result<Vec<VertexId>, GraphError>
    where
        V: Clone,
    {
        let table = self
            .routing_table
            .as_deref()
            .ok_or(GraphError::VertexRoutingTableUnavailable)?;
        if edge_partition_id >= table.num_edge_partitions {
            return Err(GraphError::InvalidEdgePartitionIndex {
                index: edge_partition_id,
                partitions: table.num_edge_partitions,
            });
        }
        let vertices = self.materialize_owned();
        Ok(table
            .entries_for_edge_partition(edge_partition_id)
            .expect("edge partition index was validated")
            .into_iter()
            .map(|(vertex_id, _)| vertex_id)
            .filter(|vertex_id| vertices.contains_key(vertex_id))
            .collect())
    }

    /// Partition index of a vertex under the applied partitioner.
    pub fn partition_of(&self, vertex_id: VertexId) -> Option<usize> {
        self.num_partitions
            .map(|num| Self::partition_id(vertex_id, num))
    }

    /// Local lineage trail of operations applied to this VertexRDD.
    pub fn lineage(&self) -> &[String] {
        &self.lineage
    }

    /// Mark cached (Spark `cache()`/`persist()`): actions memoize the
    /// materialized map until `unpersist()`.
    pub fn cache(&self) -> &Self {
        *self.cached.borrow_mut() = true;
        self
    }

    pub fn persist(&self) -> &Self {
        *self.cached.borrow_mut() = true;
        self
    }

    /// Drop the memoized materialization (Spark `unpersist()`); the next
    /// action recomputes through the lineage.
    pub fn unpersist(&self) -> &Self {
        *self.cached.borrow_mut() = false;
        *self.memo.borrow_mut() = None;
        self
    }

    pub fn is_cached(&self) -> bool {
        *self.cached.borrow()
    }

    fn child_lineage(&self, op: &str) -> Vec<String> {
        self.lineage
            .iter()
            .cloned()
            .chain(std::iter::once(op.to_string()))
            .collect()
    }

    fn with_routing_from<W>(&self, mut child: VertexRDD<W>) -> VertexRDD<W> {
        child.routing_table = self.routing_table.clone();
        child
    }
}

impl<V: Clone> VertexRDD<V> {
    fn materialize_owned(&self) -> BTreeMap<VertexId, V> {
        if let Some(map) = self.memo.borrow().as_ref() {
            return map.clone();
        }
        let map = (self.compute)();
        if *self.cached.borrow() {
            *self.memo.borrow_mut() = Some(map.clone());
        }
        map
    }

    pub fn vertices(&self) -> BTreeMap<VertexId, V> {
        self.materialize_owned()
    }

    pub fn count(&self) -> usize {
        self.materialize_owned().len()
    }

    pub fn get(&self, id: VertexId) -> Option<V> {
        self.materialize_owned().get(&id).cloned()
    }

    pub fn collect(&self) -> Vec<(VertexId, V)> {
        self.materialize_owned().into_iter().collect()
    }

    pub fn map_values<W, F>(&self, map: F) -> VertexRDD<W>
    where
        V: 'static,
        W: Clone + 'static,
        F: Fn(VertexId, &V) -> W + 'static,
    {
        let parent = self.clone_shallow();
        let compute: std::rc::Rc<dyn Fn() -> BTreeMap<VertexId, W>> = std::rc::Rc::new(move || {
            parent
                .materialize_owned()
                .iter()
                .map(|(&id, value)| (id, map(id, value)))
                .collect()
        });
        self.with_routing_from(VertexRDD::from_thunk(
            compute,
            self.num_partitions,
            self.child_lineage("mapValues"),
        ))
    }

    pub fn filter<F>(&self, predicate: F) -> VertexRDD<V>
    where
        V: 'static,
        F: Fn(VertexId, &V) -> bool + 'static,
    {
        let parent = self.clone_shallow();
        let compute: std::rc::Rc<dyn Fn() -> BTreeMap<VertexId, V>> = std::rc::Rc::new(move || {
            parent
                .materialize_owned()
                .into_iter()
                .filter(|(id, value)| predicate(*id, value))
                .collect()
        });
        self.with_routing_from(VertexRDD::from_thunk(
            compute,
            self.num_partitions,
            self.child_lineage("filter"),
        ))
    }

    /// Matches the Spark 4.3.0 `VertexRDD.reindex()` failure. Spark maps its
    /// partition RDD without preserving the partitioner, then rejects the new
    /// VertexRDD because a partitioner is required.
    pub fn reindex(&self) -> Result<VertexRDD<V>, GraphError> {
        Err(GraphError::VertexRddReindexFailed)
    }

    /// Inner join on vertex id (Spark `VertexRDD.join`).
    pub fn join<W: Clone>(&self, other: &VertexRDD<W>) -> Vec<(VertexId, (V, W))> {
        let mine = self.materialize_owned();
        let theirs = other.materialize_owned();
        mine.into_iter()
            .filter_map(|(id, value)| {
                theirs
                    .get(&id)
                    .map(|other_value| (id, (value, other_value.clone())))
            })
            .collect()
    }

    /// Local counterpart to Spark `VertexRDD.leftJoin(RDD[(VertexId, W)])`.
    /// Every vertex on the left is passed to `map`; missing right values are
    /// `None`, and right-only IDs are discarded. The input iterator is
    /// consumed when this method is called. Duplicate right IDs keep the last
    /// value in iterator order; Spark leaves that choice unspecified, making
    /// this deterministic policy one valid Spark outcome.
    /// The result itself stays lazy and keeps this RDD's partition metadata.
    pub fn left_join<I, W, R, F>(&self, other: I, map: F) -> VertexRDD<R>
    where
        V: 'static,
        W: Clone + 'static,
        R: Clone + 'static,
        I: IntoIterator<Item = (VertexId, W)>,
        F: Fn(VertexId, &V, Option<&W>) -> R + 'static,
    {
        let mut updates = BTreeMap::new();
        for (id, value) in other {
            updates.insert(id, value);
        }
        let updates = std::rc::Rc::new(updates);
        let left = self.clone_shallow();
        let compute = std::rc::Rc::new(move || {
            left.materialize_owned()
                .into_iter()
                .map(|(id, value)| (id, map(id, &value, updates.get(&id))))
                .collect()
        });
        self.with_routing_from(VertexRDD::from_thunk(
            compute,
            self.num_partitions,
            self.child_lineage("leftJoin"),
        ))
    }

    /// Local counterpart to Spark `VertexRDD.leftZipJoin`. The callback runs
    /// for every left vertex and receives `None` when its ID is absent on the
    /// right. Right-only IDs are ignored. Both inputs are evaluated lazily by
    /// the result, which keeps this RDD's local partition metadata. Spark
    /// 4.3.0 accepts independently built inputs with equal partition counts in
    /// measured cases; this method matches by ID and rejects known count mismatches.
    pub fn left_zip_join<W, R, F>(
        &self,
        other: &VertexRDD<W>,
        map: F,
    ) -> Result<VertexRDD<R>, GraphError>
    where
        V: 'static,
        W: Clone + 'static,
        R: Clone + 'static,
        F: Fn(VertexId, &V, Option<&W>) -> R + 'static,
    {
        if let (Some(left_partitions), Some(right_partitions)) =
            (self.num_partitions, other.num_partitions)
        {
            if left_partitions != right_partitions {
                return Err(GraphError::VertexRddPartitionCountMismatch {
                    left_partitions,
                    right_partitions,
                });
            }
        }
        let left = self.clone_shallow();
        let right = other.clone_shallow();
        let compute = std::rc::Rc::new(move || {
            let left = left.materialize_owned();
            let right = right.materialize_owned();
            left.into_iter()
                .map(|(id, value)| (id, map(id, &value, right.get(&id))))
                .collect()
        });
        Ok(self.with_routing_from(VertexRDD::from_thunk(
            compute,
            self.num_partitions,
            self.child_lineage("leftZipJoin"),
        )))
    }

    /// Local counterpart to Spark `VertexRDD.innerJoin(RDD[(VertexId, W)])`.
    /// Only IDs present on both sides reach `map` and appear in the result.
    /// The input iterator is consumed when this method is called. Duplicate
    /// right IDs keep the last value in iterator order; Spark leaves that
    /// choice unspecified. The result is lazy and keeps this RDD's partition
    /// metadata.
    pub fn inner_join<I, W, R, F>(&self, other: I, map: F) -> VertexRDD<R>
    where
        V: 'static,
        W: Clone + 'static,
        R: Clone + 'static,
        I: IntoIterator<Item = (VertexId, W)>,
        F: Fn(VertexId, &V, &W) -> R + 'static,
    {
        let mut updates = BTreeMap::new();
        for (id, value) in other {
            updates.insert(id, value);
        }
        let updates = std::rc::Rc::new(updates);
        let left = self.clone_shallow();
        let compute = std::rc::Rc::new(move || {
            left.materialize_owned()
                .into_iter()
                .filter_map(|(id, value)| {
                    updates.get(&id).map(|update| (id, map(id, &value, update)))
                })
                .collect()
        });
        self.with_routing_from(VertexRDD::from_thunk(
            compute,
            self.num_partitions,
            self.child_lineage("innerJoin"),
        ))
    }

    /// Local counterpart to Spark `VertexRDD.innerZipJoin`. Only IDs present
    /// in both inputs reach `map` and appear in the result. Both inputs are
    /// evaluated lazily and the result keeps this RDD's partition metadata.
    /// Spark 4.3.0 accepts independently built inputs with equal partition
    /// counts in measured cases; this method matches by ID and rejects known count mismatches.
    pub fn inner_zip_join<W, R, F>(
        &self,
        other: &VertexRDD<W>,
        map: F,
    ) -> Result<VertexRDD<R>, GraphError>
    where
        V: 'static,
        W: Clone + 'static,
        R: Clone + 'static,
        F: Fn(VertexId, &V, &W) -> R + 'static,
    {
        if let (Some(left_partitions), Some(right_partitions)) =
            (self.num_partitions, other.num_partitions)
        {
            if left_partitions != right_partitions {
                return Err(GraphError::VertexRddPartitionCountMismatch {
                    left_partitions,
                    right_partitions,
                });
            }
        }
        let left = self.clone_shallow();
        let right = other.clone_shallow();
        let compute = std::rc::Rc::new(move || {
            let left = left.materialize_owned();
            let right = right.materialize_owned();
            left.into_iter()
                .filter_map(|(id, value)| {
                    right.get(&id).map(|update| (id, map(id, &value, update)))
                })
                .collect()
        });
        Ok(self.with_routing_from(VertexRDD::from_thunk(
            compute,
            self.num_partitions,
            self.child_lineage("innerZipJoin"),
        )))
    }

    /// Spark `VertexRDD.minus(VertexRDD)`: retain values from this RDD whose
    /// vertex IDs do not occur in `other`. The child stays lazy and keeps this
    /// RDD's local partition metadata.
    pub fn minus<W: Clone + 'static>(&self, other: &VertexRDD<W>) -> VertexRDD<V>
    where
        V: 'static,
    {
        let left = self.clone_shallow();
        let right = other.clone_shallow();
        let compute = std::rc::Rc::new(move || {
            let mine = left.materialize_owned();
            let theirs = right.materialize_owned();
            mine.into_iter()
                .filter(|(id, _)| !theirs.contains_key(id))
                .collect()
        });
        self.with_routing_from(VertexRDD::from_thunk(
            compute,
            self.num_partitions,
            self.child_lineage("minus"),
        ))
    }

    /// Local counterpart to Spark `VertexRDD.minus(RDD[(VertexId, VD)])`.
    /// Duplicate IDs in the input are treated as one set member.
    pub fn minus_ids<I>(&self, other_vertex_ids: I) -> VertexRDD<V>
    where
        V: 'static,
        I: IntoIterator<Item = VertexId>,
    {
        let excluded: BTreeSet<_> = other_vertex_ids.into_iter().collect();
        let parent = self.clone_shallow();
        let compute = std::rc::Rc::new(move || {
            parent
                .materialize_owned()
                .into_iter()
                .filter(|(id, _)| !excluded.contains(id))
                .collect()
        });
        self.with_routing_from(VertexRDD::from_thunk(
            compute,
            self.num_partitions,
            self.child_lineage("minus"),
        ))
    }

    /// Spark `VertexRDD.aggregateUsingIndex`: reduce messages for IDs present
    /// in this VertexRDD and return only IDs that received a message. The
    /// output keeps this VertexRDD's local partition metadata.
    pub fn aggregate_using_index<W, I, F>(&self, messages: I, merge: F) -> VertexRDD<W>
    where
        V: 'static,
        W: Clone + 'static,
        I: IntoIterator<Item = (VertexId, W)>,
        F: Fn(W, W) -> W + 'static,
    {
        let messages = std::rc::Rc::new(messages.into_iter().collect::<Vec<_>>());
        let merge = std::rc::Rc::new(merge);
        let indexed_vertices = self.clone_shallow();
        let compute = std::rc::Rc::new(move || {
            let indexed_vertices = indexed_vertices.materialize_owned();
            let mut aggregated = BTreeMap::<VertexId, W>::new();
            for (vertex_id, message) in messages.iter() {
                if !indexed_vertices.contains_key(vertex_id) {
                    continue;
                }
                match aggregated.get_mut(vertex_id) {
                    Some(current) => *current = merge(current.clone(), message.clone()),
                    None => {
                        aggregated.insert(*vertex_id, message.clone());
                    }
                }
            }
            aggregated
        });
        self.with_routing_from(VertexRDD::from_thunk(
            compute,
            self.num_partitions,
            self.child_lineage("aggregateUsingIndex"),
        ))
    }

    /// Repartition vertices with Spark HashPartitioner semantics,
    /// returning the vertex groups per partition in partition order.
    pub fn repartition(&self, num_partitions: usize) -> Vec<Vec<(VertexId, V)>> {
        assert!(
            num_partitions > 0 && num_partitions <= i32::MAX as usize,
            "partition count must fit a positive Spark Int"
        );
        let n = num_partitions;
        let mut parts: Vec<Vec<(VertexId, V)>> = vec![Vec::new(); n];
        for (id, value) in self.materialize_owned() {
            parts[Self::partition_id(id, n)].push((id, value));
        }
        parts
    }

    /// Apply a HashPartitioner (lazy: records the partition count and
    /// appends to the lineage without changing values).
    pub fn partitioned_by_hash(&self, num_partitions: usize) -> VertexRDD<V>
    where
        V: 'static,
    {
        assert!(
            num_partitions > 0 && num_partitions <= i32::MAX as usize,
            "partition count must fit a positive Spark Int"
        );
        let parent = self.clone_shallow();
        let compute: std::rc::Rc<dyn Fn() -> BTreeMap<VertexId, V>> =
            std::rc::Rc::new(move || parent.materialize_owned());
        VertexRDD::from_thunk(
            compute,
            Some(num_partitions),
            self.child_lineage("partitionByHash"),
        )
    }

    fn clone_shallow(&self) -> VertexRDD<V> {
        self.clone()
    }
}

impl<V> VertexRDD<V>
where
    V: PartialEq + Clone,
{
    /// Spark VertexRDD.diff: lazily retain changed keys present on both sides,
    /// carrying the OTHER RDD's values and this RDD's partitioner.
    pub fn diff(&self, other: &VertexRDD<V>) -> VertexRDD<V>
    where
        V: 'static,
    {
        let left = self.clone_shallow();
        let right = other.clone_shallow();
        let compute = std::rc::Rc::new(move || {
            let mine = left.materialize_owned();
            let theirs = right.materialize_owned();
            mine.iter()
                .filter_map(|(id, old)| {
                    theirs
                        .get(id)
                        .filter(|new| *new != old)
                        .map(|new| (*id, new.clone()))
                })
                .collect()
        });
        self.with_routing_from(VertexRDD::from_thunk(
            compute,
            self.num_partitions,
            self.child_lineage("diff"),
        ))
    }

    /// Local diagnostic full diff, including added/removed keys and both values.
    /// This preserves the former native diff API; it is not Spark VertexRDD.diff.
    pub fn diff_entries(&self, other: &VertexRDD<V>) -> Vec<(VertexId, (Option<V>, Option<V>))> {
        let mine = self.materialize_owned();
        let theirs = other.materialize_owned();
        let mut ids: std::collections::BTreeSet<VertexId> = std::collections::BTreeSet::new();
        ids.extend(mine.keys().copied());
        ids.extend(theirs.keys().copied());
        let mut out = Vec::new();
        for id in ids {
            let a = mine.get(&id).cloned();
            let b = theirs.get(&id).cloned();
            let differs = match (&a, &b) {
                (Some(x), Some(y)) => x != y,
                _ => true,
            };
            if differs {
                out.push((id, (a, b)));
            }
        }
        out
    }
}

pub struct EdgeRDD<E> {
    partitions: Vec<Vec<Edge<E>>>,
    lineage: Vec<String>,
}

impl<E> EdgeRDD<E> {
    /// Partition edges of a graph with `EdgePartition1D`.
    pub fn from_graph<V>(graph: &Graph<V, E>, num_partitions: usize) -> Result<Self, GraphError>
    where
        E: Clone,
    {
        if num_partitions == 0 || num_partitions > i32::MAX as usize {
            return Err(GraphError::InvalidPartitionCount);
        }
        let strategy = PartitionStrategy::EdgePartition1D;
        let mut partitions: Vec<Vec<Edge<E>>> = vec![Vec::new(); num_partitions];
        for edge in graph.edges() {
            let index = checked_edge_partition(strategy, edge.src_id, edge.dst_id, num_partitions)?;
            partitions[index].push(edge.clone());
        }
        Ok(Self {
            partitions,
            lineage: vec!["Graph.edgeRDD".to_string()],
        })
    }

    pub fn from_partitioned<V>(partitioned: &PartitionedGraph<V, E>) -> Self
    where
        E: Clone,
    {
        Self {
            partitions: partitioned
                .partitions()
                .iter()
                .map(|partition| partition.edges().to_vec())
                .collect(),
            lineage: vec!["EdgeRDD.fromPartitioned".to_string()],
        }
    }

    pub fn num_partitions(&self) -> usize {
        self.partitions.len()
    }

    pub fn partition(&self, index: usize) -> &[Edge<E>] {
        &self.partitions[index]
    }

    pub fn partitions(&self) -> &[Vec<Edge<E>>] {
        &self.partitions
    }

    pub fn count(&self) -> usize {
        self.partitions.iter().map(Vec::len).sum()
    }

    pub fn collect(&self) -> Vec<Edge<E>>
    where
        E: Clone,
    {
        self.partitions.iter().flatten().cloned().collect()
    }

    pub fn map_edges<F, M>(&self, mut map: F) -> EdgeRDD<M>
    where
        F: FnMut(&Edge<E>) -> Edge<M>,
    {
        EdgeRDD {
            partitions: self
                .partitions
                .iter()
                .map(|partition| partition.iter().map(&mut map).collect())
                .collect(),
            lineage: self
                .lineage
                .iter()
                .cloned()
                .chain(std::iter::once("mapEdges".to_string()))
                .collect(),
        }
    }

    /// Transform edge attributes while preserving endpoint IDs and local
    /// partition placement, matching Spark `EdgeRDD.mapValues`.
    pub fn map_values<F, M>(&self, mut map: F) -> EdgeRDD<M>
    where
        F: FnMut(&Edge<E>) -> M,
    {
        EdgeRDD {
            partitions: self
                .partitions
                .iter()
                .map(|partition| {
                    partition
                        .iter()
                        .map(|edge| Edge::new(edge.src_id, edge.dst_id, map(edge)))
                        .collect()
                })
                .collect(),
            lineage: self
                .lineage
                .iter()
                .cloned()
                .chain(std::iter::once("mapValues".to_string()))
                .collect(),
        }
    }

    /// Reverse the direction of every edge while retaining attributes and
    /// local partition placement, matching Spark `EdgeRDD.reverse`.
    pub fn reverse(&self) -> EdgeRDD<E>
    where
        E: Clone,
    {
        EdgeRDD {
            partitions: self
                .partitions
                .iter()
                .map(|partition| {
                    partition
                        .iter()
                        .map(|edge| Edge::new(edge.dst_id, edge.src_id, edge.attr.clone()))
                        .collect()
                })
                .collect(),
            lineage: self
                .lineage
                .iter()
                .cloned()
                .chain(std::iter::once("reverse".to_string()))
                .collect(),
        }
    }

    /// Inner-join edges on the directed `(src_id, dst_id)` key, matching
    /// Spark `EdgeRDD.innerJoin`. Each left edge is retained when the right
    /// side has the same key; duplicate left edges remain separate and the
    /// first right attribute for a duplicate key is used. The inputs must use
    /// aligned edge partitioning, and known partition-count mismatches fail.
    pub fn inner_join<W, M, F>(&self, other: &EdgeRDD<W>, map: F) -> Result<EdgeRDD<M>, GraphError>
    where
        F: Fn(VertexId, VertexId, &E, &W) -> M,
    {
        let left_partitions = self.partitions.len();
        let right_partitions = other.partitions.len();
        if left_partitions != right_partitions {
            return Err(GraphError::EdgeRddPartitionCountMismatch {
                left_partitions,
                right_partitions,
            });
        }
        let partitions = self
            .partitions
            .iter()
            .zip(&other.partitions)
            .map(|(left, right)| {
                let mut right_by_key = BTreeMap::new();
                for edge in right {
                    right_by_key
                        .entry((edge.src_id, edge.dst_id))
                        .or_insert(&edge.attr);
                }
                left.iter()
                    .filter_map(|edge| {
                        right_by_key
                            .get(&(edge.src_id, edge.dst_id))
                            .map(|right_attr| {
                                Edge::new(
                                    edge.src_id,
                                    edge.dst_id,
                                    map(edge.src_id, edge.dst_id, &edge.attr, *right_attr),
                                )
                            })
                    })
                    .collect()
            })
            .collect();
        Ok(EdgeRDD {
            partitions,
            lineage: self
                .lineage
                .iter()
                .cloned()
                .chain(std::iter::once("innerJoin".to_string()))
                .collect(),
        })
    }
}

impl<V, E> Graph<V, E> {
    /// Mark the local VertexRDD and EdgeRDD persisted (Spark `cache()`).
    pub fn cache(&mut self) -> &mut Self {
        set_cache_flag(&self.vertices_cached, true);
        set_cache_flag(&self.edges_cached, true);
        self
    }

    /// Mark both graph collections persisted at the local default level.
    pub fn persist(&mut self) -> &mut Self {
        set_cache_flag(&self.vertices_cached, true);
        set_cache_flag(&self.edges_cached, true);
        self
    }

    /// Drop the cached VertexRDD only (Spark `unpersistVertices()`).
    pub fn unpersist_vertices(&mut self) -> &mut Self {
        set_cache_flag(&self.vertices_cached, false);
        self
    }

    /// Drop both cached graph collections (Spark `unpersist()`).
    pub fn unpersist(&mut self) -> &mut Self {
        set_cache_flag(&self.vertices_cached, false);
        set_cache_flag(&self.edges_cached, false);
        self
    }

    /// True when both local graph collections are marked as persisted.
    pub fn is_cached(&self) -> bool {
        cache_flag_value(&self.vertices_cached) && cache_flag_value(&self.edges_cached)
    }

    /// Local persistence state for graph vertices.
    pub fn is_vertices_cached(&self) -> bool {
        cache_flag_value(&self.vertices_cached)
    }

    /// Local persistence state for graph edges.
    pub fn is_edges_cached(&self) -> bool {
        cache_flag_value(&self.edges_cached)
    }

    /// The graph's vertices as a local `VertexRDD`.
    pub fn vertex_rdd(&self) -> VertexRDD<V>
    where
        V: Clone + 'static,
    {
        let mut rdd = VertexRDD::from_map(self.vertices.clone());
        rdd.num_partitions = self.vertex_num_partitions;
        rdd.routing_table = self
            .vertex_routing_table
            .as_ref()
            .map(|table| std::rc::Rc::new((**table).clone()));
        rdd.lineage = vec!["Graph.vertexRDD".to_string()];
        rdd
    }

    /// The graph's edges as a local `EdgeRDD` under `EdgePartition1D`.
    pub fn edge_rdd(&self, num_partitions: usize) -> Result<EdgeRDD<E>, GraphError>
    where
        E: Clone,
    {
        if self.edge_num_partitions == Some(num_partitions) {
            if let Some(partition_ids) = &self.edge_partition_ids {
                if partition_ids.len() == self.edges.len()
                    && partition_ids.iter().all(|&pid| pid < num_partitions)
                {
                    let mut partitions = vec![Vec::new(); num_partitions];
                    for (edge, &partition_id) in self.edges.iter().zip(partition_ids.iter()) {
                        partitions[partition_id].push(edge.clone());
                    }
                    return Ok(EdgeRDD {
                        partitions,
                        lineage: vec!["Graph.edgeRDD".to_string()],
                    });
                }
            }
        }
        EdgeRDD::from_graph(self, num_partitions)
    }
}

impl<E> EdgeRDD<E> {
    /// Local lineage trail of operations applied to this EdgeRDD.
    pub fn lineage(&self) -> &[String] {
        &self.lineage
    }
}

impl<E> EdgeRDD<E> {
    /// Replication factor: average number of partitions containing a
    /// replica of each vertex (distinct endpoints per partition summed,
    /// divided by the vertex count).
    pub fn replication_factor(&self, num_vertices: usize) -> f64 {
        if num_vertices == 0 {
            return 0.0;
        }
        let mut total_replicas = 0_usize;
        for partition in &self.partitions {
            let mut endpoints = std::collections::BTreeSet::new();
            for edge in partition {
                endpoints.insert(edge.src_id);
                endpoints.insert(edge.dst_id);
            }
            total_replicas += endpoints.len();
        }
        total_replicas as f64 / num_vertices as f64
    }
}

impl<V: Clone> VertexRDD<V> {
    /// Local diagnostic cross-type diff with caller-supplied equality.
    /// This extension includes additions/removals; Spark diff uses same-type
    /// values and only changed keys present on both sides.
    pub fn diff_with<W, F>(
        &self,
        other: &VertexRDD<W>,
        eq: F,
    ) -> Vec<(VertexId, (Option<V>, Option<W>))>
    where
        W: Clone + 'static,
        V: 'static,
        F: Fn(&V, &W) -> bool,
    {
        let mine = self.materialize_owned();
        let theirs = other.materialize_owned();
        let mut ids: std::collections::BTreeSet<VertexId> = std::collections::BTreeSet::new();
        ids.extend(mine.keys().copied());
        ids.extend(theirs.keys().copied());
        let mut out = Vec::new();
        for id in ids {
            let a = mine.get(&id).cloned();
            let b = theirs.get(&id).cloned();
            let differs = match (&a, &b) {
                (Some(x), Some(y)) => !eq(x, y),
                _ => true,
            };
            if differs {
                out.push((id, (a, b)));
            }
        }
        out
    }

    /// Force recomputation through the lineage now (Spark `RDD`
    /// recompute action): drops any memo and re-materializes.
    pub fn recompute(&self) -> &Self {
        *self.memo.borrow_mut() = None;
        let _ = self.materialize_owned();
        self
    }
}
