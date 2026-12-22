//! Deterministic local GraphX-style graph generators.

use crate::{Edge, Graph, GraphError};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Local safety ceiling for generated vertices. Random graph generators can
/// allocate one vertex record per requested id, so untrusted dimensions are
/// rejected before allocation.
pub const MAX_GENERATED_VERTICES: usize = 1_000_000;
/// Local safety ceiling for generated edges (including duplicate random
/// edges). This keeps notebook use bounded without pretending to be distributed.
pub const MAX_GENERATED_EDGES: usize = 2_000_000;

/// Small deterministic PRNG used to avoid an external RNG dependency. Its
/// output intentionally does not match Scala's `java.util.Random`.
#[derive(Clone)]
struct LocalRng(u64);

impl LocalRng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E3779B97F4A7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        z ^ (z >> 31)
    }
    fn unit(&mut self) -> f64 {
        ((self.next_u64() >> 11) as f64) * (1.0 / ((1u64 << 53) as f64))
    }
    fn index(&mut self, upper: usize) -> usize {
        (self.next_u64() % upper as u64) as usize
    }
}

/// `java.util.Random` compatibility for GraphX's seeded logNormalGraph path.
struct JavaRandom {
    seed: u64,
    cached_gaussian: Option<f64>,
}

static LOG_NORMAL_SEED_SEQUENCE: AtomicU64 = AtomicU64::new(0x9E3779B97F4A7C15);

fn fresh_log_normal_seed() -> i64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    let sequence = LOG_NORMAL_SEED_SEQUENCE.fetch_add(0x9E3779B97F4A7C15, Ordering::Relaxed);
    let mut value = nanos ^ (std::process::id() as u64).rotate_left(32) ^ sequence;
    value = (value ^ (value >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94D049BB133111EB);
    (value ^ (value >> 31)) as i64
}

/// Generates GraphX `GraphGenerators.generateRandomEdges` output using the
/// same `java.util.Random` stream for explicit seeds. A count at or below zero
/// returns an empty vector, matching Scala `Array.fill`; a positive count
/// requires a positive exclusive vertex bound. The local edge budget is kept
/// at [`MAX_GENERATED_EDGES`].
pub fn generate_random_edges(
    src: i32,
    num_edges: i32,
    max_vertex_id: i32,
    seed: i64,
) -> Result<Vec<Edge<i32>>, GraphError> {
    if num_edges <= 0 {
        return Ok(Vec::new());
    }
    if max_vertex_id <= 0 {
        return Err(GraphError::InvalidRandomEdgeVertexBound);
    }
    let num_edges = num_edges as usize;
    if num_edges > MAX_GENERATED_EDGES {
        return Err(GraphError::InvalidGeneratorSize);
    }
    let mut rng = JavaRandom::new(if seed == -1 {
        fresh_log_normal_seed()
    } else {
        seed
    });
    Ok((0..num_edges)
        .map(|_| {
            Edge::new(
                i64::from(src),
                i64::from(rng.next_int_bound(max_vertex_id)),
                1,
            )
        })
        .collect())
}

impl JavaRandom {
    const MULTIPLIER: u64 = 0x5DEECE66D;
    const ADDEND: u64 = 0xB;
    const MASK: u64 = (1 << 48) - 1;

    fn new(seed: i64) -> Self {
        Self {
            seed: (seed as u64 ^ Self::MULTIPLIER) & Self::MASK,
            cached_gaussian: None,
        }
    }

    fn next_bits(&mut self, bits: u32) -> u32 {
        self.seed = self
            .seed
            .wrapping_mul(Self::MULTIPLIER)
            .wrapping_add(Self::ADDEND)
            & Self::MASK;
        (self.seed >> (48 - bits)) as u32
    }

    fn next_int(&mut self) -> i32 {
        self.next_bits(32) as i32
    }

    fn next_int_bound(&mut self, bound: i32) -> i32 {
        debug_assert!(bound > 0);
        let bound_u32 = bound as u32;
        if bound_u32.is_power_of_two() {
            return ((bound_u32 as u64 * self.next_bits(31) as u64) >> 31) as i32;
        }
        loop {
            let bits = self.next_bits(31) as i32;
            let value = bits % bound;
            if bits.wrapping_sub(value).wrapping_add(bound - 1) >= 0 {
                return value;
            }
        }
    }

    fn next_double(&mut self) -> f64 {
        let high = (self.next_bits(26) as u64) << 27;
        let low = self.next_bits(27) as u64;
        (high + low) as f64 / (1u64 << 53) as f64
    }

    fn next_gaussian(&mut self) -> f64 {
        if let Some(value) = self.cached_gaussian.take() {
            return value;
        }
        loop {
            let x = 2.0 * self.next_double() - 1.0;
            let y = 2.0 * self.next_double() - 1.0;
            let radius_squared = x * x + y * y;
            if radius_squared >= 1.0 || radius_squared == 0.0 {
                continue;
            }
            let scale = (-2.0 * radius_squared.ln() / radius_squared).sqrt();
            self.cached_gaussian = Some(y * scale);
            return x * scale;
        }
    }
}

fn validate_random_dimensions(vertices: usize, edges: usize) -> Result<(), GraphError> {
    if vertices == 0 || vertices > MAX_GENERATED_VERTICES || edges > MAX_GENERATED_EDGES {
        return Err(GraphError::InvalidGeneratorSize);
    }
    Ok(())
}

/// Generates `num_vertices` vertices and `num_edges` directed random edges,
/// allowing loops and parallel edges. This local helper is not a GraphX
/// `GraphGenerators` API; it provides a bounded random graph primitive.
pub fn random_graph(
    num_vertices: usize,
    num_edges: usize,
    seed: u64,
) -> Result<Graph<i32, i32>, GraphError> {
    validate_random_dimensions(num_vertices, num_edges)?;
    let vertices = (0..num_vertices).map(|v| (v as i64, 1));
    let mut rng = LocalRng::new(seed);
    let edges = (0..num_edges)
        .map(|_| {
            Edge::new(
                rng.index(num_vertices) as i64,
                rng.index(num_vertices) as i64,
                1,
            )
        })
        .collect();
    Graph::try_new(vertices, edges)
}

/// Generates a seeded GraphX-compatible `logNormalGraph`.
/// Vertex attributes contain sampled out-degree and edge attributes are `1`.
/// The Java RNG stream, Gaussian rejection sampling, per-source seeds, and
/// target selection match Spark for a supplied seed. Seed `-1` selects a fresh
/// local seed, as Spark's default sentinel does. This local version keeps a
/// vertex/edge budget and a finite retry limit for out-of-range samples.
pub fn log_normal_graph<N, S>(
    num_vertices: N,
    mu: f64,
    sigma: f64,
    seed: S,
) -> Result<Graph<i64, i32>, GraphError>
where
    N: TryInto<i64>,
    S: TryInto<i128>,
{
    let num_vertices = num_vertices
        .try_into()
        .map_err(|_| GraphError::InvalidGeneratorSize)?;
    if num_vertices <= 0 {
        return Graph::try_new([], Vec::new());
    }
    let num_vertices = num_vertices as usize;
    if num_vertices > MAX_GENERATED_VERTICES || !mu.is_finite() || !sigma.is_finite() {
        return Err(GraphError::InvalidGeneratorSize);
    }
    const MAX_SAMPLE_RETRIES: usize = 10_000;
    let seed = seed
        .try_into()
        .map_err(|_| GraphError::InvalidGeneratorSize)?;
    let seed = if seed == -1 {
        fresh_log_normal_seed()
    } else {
        seed as i64
    };
    let mut seed_rng = JavaRandom::new(seed);
    let degree_seed = seed_rng.next_int();
    let target_seed = seed_rng.next_int();
    let mut vertices = Vec::with_capacity(num_vertices);
    let mut edges = Vec::new();
    let mut total = 0usize;
    for src in 0..num_vertices {
        let src_id = src as i32;
        let mut degree_rng = JavaRandom::new((degree_seed ^ src_id) as i64);
        let mut sample = num_vertices as f64;
        let mut retries = 0;
        while sample >= num_vertices as f64 {
            if retries == MAX_SAMPLE_RETRIES {
                return Err(GraphError::InvalidGeneratorSize);
            }
            retries += 1;
            sample = (mu + sigma * degree_rng.next_gaussian()).exp();
        }
        let degree = sample.floor() as usize;
        if total
            .checked_add(degree)
            .filter(|&n| n <= MAX_GENERATED_EDGES)
            .is_none()
        {
            return Err(GraphError::InvalidGeneratorSize);
        }
        total += degree;
        vertices.push((src as i64, degree as i64));
        let mut target_rng = JavaRandom::new((target_seed ^ src_id) as i64);
        edges.extend((0..degree).map(|_| {
            Edge::new(
                src as i64,
                target_rng.next_int_bound(num_vertices as i32) as i64,
                1,
            )
        }));
    }
    Graph::try_new(vertices, edges)
}

/// Generates a bounded R-MAT graph using GraphX's quadrant probabilities
/// (a=.45, b=.15, c=.15, d=.25). The generated adjacency cells occupy the
/// lower-right quarter of the padded matrix, matching GraphX `rmatGraph`.
/// Unlike Spark, this local version accepts a seed and rejects impossible
/// dimensions before looping. Its vertex set contains only edge endpoints,
/// with out-degree attributes, matching GraphX's `Graph` construction.
pub fn rmat_graph(
    requested_vertices: usize,
    num_edges: usize,
    seed: u64,
) -> Result<Graph<i32, i32>, GraphError> {
    if requested_vertices == 0
        || requested_vertices > MAX_GENERATED_VERTICES
        || num_edges > MAX_GENERATED_EDGES
    {
        return Err(GraphError::InvalidGeneratorSize);
    }
    let n = requested_vertices
        .checked_next_power_of_two()
        .ok_or(GraphError::InvalidGeneratorSize)?;
    if n > MAX_GENERATED_VERTICES {
        return Err(GraphError::InvalidGeneratorSize);
    }
    let edge_bound = n
        .checked_mul(n)
        .map(|x| x / 4)
        .ok_or(GraphError::InvalidGeneratorSize)?;
    if num_edges > edge_bound {
        return Err(GraphError::InvalidGeneratorSize);
    }
    let mut rng = LocalRng::new(seed);
    let mut unique = BTreeSet::new();
    // Rejection sampling is Spark's unique-edge strategy; a retry guard keeps
    // pathological/high-density requests from monopolizing the notebook.
    let retry_limit = num_edges.saturating_mul(100).saturating_add(1_000);
    let mut attempts = 0usize;
    while unique.len() < num_edges {
        if attempts >= retry_limit {
            return Err(GraphError::InvalidGeneratorSize);
        }
        attempts += 1;
        // GraphX starts `chooseCell` at (N / 2, N / 2) with side N / 2,
        // restricting samples to the lower-right quarter of the full matrix.
        let (mut src, mut dst, mut side) = (n / 2, n / 2, n / 2);
        while side > 1 {
            side = side.div_ceil(2);
            let p = rng.unit();
            let (right, lower) = if p < 0.45 {
                (false, false)
            } else if p < 0.60 {
                (true, false)
            } else if p < 0.75 {
                (false, true)
            } else {
                (true, true)
            };
            if right {
                src += side;
            }
            if lower {
                dst += side;
            }
        }
        unique.insert((src as i64, dst as i64));
    }
    let mut degrees = vec![0u64; n];
    let edges: Vec<_> = unique
        .into_iter()
        .map(|(src, dst)| {
            degrees[src as usize] += 1;
            Edge::new(src, dst, 1)
        })
        .collect();
    let mut incident = BTreeSet::new();
    for edge in &edges {
        incident.insert(edge.src_id);
        incident.insert(edge.dst_id);
    }
    let vertices = incident
        .into_iter()
        .map(|id| (id, degrees[id as usize] as i32));
    Graph::try_new(vertices, edges)
}

/// Builds a row-major grid. Edges point from each cell to its lower and right
/// neighbors, matching GraphX `gridGraph`; vertices carry `(row, column)` and
/// edges carry `1.0`.
pub fn grid_graph<R, C>(rows: R, columns: C) -> Result<Graph<(i32, i32), f64>, GraphError>
where
    R: TryInto<i64>,
    C: TryInto<i64>,
{
    let rows = rows
        .try_into()
        .map_err(|_| GraphError::InvalidGeneratorSize)?;
    let columns = columns
        .try_into()
        .map_err(|_| GraphError::InvalidGeneratorSize)?;
    if rows < 0 || columns < 0 {
        return Graph::try_new([], Vec::new());
    }
    let rows = rows as usize;
    let columns = columns as usize;
    let vertex_count = rows
        .checked_mul(columns)
        .filter(|count| *count <= i32::MAX as usize)
        .ok_or(GraphError::InvalidGeneratorSize)?;
    let id = |row: usize, column: usize| -> i64 { (row * columns + column) as i64 };
    let mut vertices = Vec::with_capacity(vertex_count);
    for row in 0..rows {
        for column in 0..columns {
            vertices.push((id(row, column), (row as i32, column as i32)));
        }
    }
    let mut edges = Vec::new();
    for row in 0..rows {
        for column in 0..columns {
            let source = id(row, column);
            if row + 1 < rows {
                edges.push(Edge::new(source, id(row + 1, column), 1.0));
            }
            if column + 1 < columns {
                edges.push(Edge::new(source, id(row, column + 1), 1.0));
            }
        }
    }
    debug_assert_eq!(vertex_count, rows.saturating_mul(columns));
    Graph::try_new(vertices, edges)
}

/// Builds a directed star with vertex `0` at the center and edges from every
/// other vertex to it, matching GraphX `starGraph`. GraphX constructs vertices
/// from the generated edge tuples, so counts zero and one both produce an
/// empty graph (there are no edges from which to infer a vertex).
pub fn star_graph<N>(vertex_count: N) -> Result<Graph<i32, i32>, GraphError>
where
    N: TryInto<i64>,
{
    let vertex_count = vertex_count
        .try_into()
        .map_err(|_| GraphError::InvalidGeneratorSize)?;
    if vertex_count < 0 {
        return Graph::try_new([], Vec::new());
    }
    if vertex_count > i32::MAX as i64 {
        return Err(GraphError::InvalidGeneratorSize);
    }
    let vertex_count = vertex_count as usize;
    let vertices = (0..vertex_count)
        .filter(|_| vertex_count > 1)
        .map(|id| (id as i64, 1));
    let edges = (1..vertex_count)
        .map(|id| Edge::new(id as i64, 0, 1))
        .collect();
    Graph::try_new(vertices, edges)
}
