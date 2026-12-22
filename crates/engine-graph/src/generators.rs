//! Deterministic local GraphX-style graph generators.

use crate::{Edge, Graph, GraphError};
use std::collections::BTreeSet;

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
    fn normal(&mut self) -> f64 {
        let u1 = (1.0 - self.unit()).max(f64::MIN_POSITIVE);
        let u2 = self.unit();
        (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos()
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

/// Generates a local approximation of GraphX `logNormalGraph`.
/// Vertex attributes contain sampled out-degree and edge attributes are `1`.
/// Each source uses a derived deterministic stream; the seed, degree samples,
/// target sequence and local single-process layout therefore differ from
/// Spark's partition-seeded Scala RNGs. `mu` and `sigma` use the normal-space
/// parameters in `exp(mu + sigma * Z)`; degrees are floored and capped so the
/// graph remains within the local edge budget.
pub fn log_normal_graph(
    num_vertices: usize,
    mu: f64,
    sigma: f64,
    seed: u64,
) -> Result<Graph<i64, i32>, GraphError> {
    if num_vertices == 0
        || num_vertices > MAX_GENERATED_VERTICES
        || !mu.is_finite()
        || !sigma.is_finite()
        || sigma < 0.0
    {
        return Err(GraphError::InvalidGeneratorSize);
    }
    let mut vertices = Vec::with_capacity(num_vertices);
    let mut edges = Vec::new();
    let mut total = 0usize;
    for src in 0..num_vertices {
        let mut degree_rng = LocalRng::new(seed ^ (src as u64).wrapping_mul(0xD6E8FEB86659FD93));
        let sample = (mu + sigma * degree_rng.normal()).exp();
        let degree = if !sample.is_finite() {
            MAX_GENERATED_EDGES
        } else {
            sample.floor().clamp(0.0, MAX_GENERATED_EDGES as f64) as usize
        };
        if total
            .checked_add(degree)
            .filter(|&n| n <= MAX_GENERATED_EDGES)
            .is_none()
        {
            return Err(GraphError::InvalidGeneratorSize);
        }
        total += degree;
        vertices.push((src as i64, degree as i64));
        let mut target_rng = LocalRng::new(seed.rotate_left(17) ^ src as u64);
        edges.extend(
            (0..degree).map(|_| Edge::new(src as i64, target_rng.index(num_vertices) as i64, 1)),
        );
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
