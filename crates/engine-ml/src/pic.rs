//! Local Rust core for Spark ML `PowerIterationClustering`.
//!
//! Spark 4.3's PIC has no fitted model: `assignClusters` runs power
//! iteration directly on the similarity graph. This local version
//! mirrors that with normalized-similarity power iteration and
//! recursive sign bisection. Spark's default `random` initialization
//! is unseeded there; this core uses a fixed Java-Random seed for
//! reproducibility, and `degree` initialization matches Spark's
//! deterministic mode. Cluster numbering follows ascending minimum
//! vertex id per cluster (Spark's labeling is run-dependent).

use std::collections::BTreeMap;
use std::fmt;

use crate::lsh::JavaRandom;

/// Initialization mode for power iteration.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PicInitMode {
    /// Fixed-seed random initialization (local reproducibility choice).
    #[default]
    Random,
    /// Deterministic weighted-degree initialization (Spark `degree`).
    Degree,
}

/// Local PowerIterationClustering configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct PowerIterationClustering {
    k: usize,
    max_iter: usize,
    init_mode: PicInitMode,
    src_col: String,
    dst_col: String,
    weight_col: String,
}

impl Default for PowerIterationClustering {
    fn default() -> Self {
        Self {
            k: 2,
            max_iter: 100,
            init_mode: PicInitMode::Random,
            src_col: "src".to_string(),
            dst_col: "dst".to_string(),
            weight_col: "weight".to_string(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum PicError {
    EmptyInput,
    InvalidK(usize),
    InvalidEdge { index: usize },
}

impl fmt::Display for PicError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "PowerIterationClustering requires at least one edge"),
            Self::InvalidK(k) => {
                write!(f, "PowerIterationClustering k must be at least 1, got {k}")
            }
            Self::InvalidEdge { index } => {
                write!(
                    f,
                    "PowerIterationClustering edge {index} has a non-finite or negative weight"
                )
            }
        }
    }
}

impl std::error::Error for PicError {}

impl PowerIterationClustering {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_k(mut self, k: usize) -> Result<Self, PicError> {
        if k == 0 {
            return Err(PicError::InvalidK(k));
        }
        self.k = k;
        Ok(self)
    }

    pub fn with_max_iter(mut self, value: usize) -> Self {
        self.max_iter = value;
        self
    }

    pub fn with_init_mode(mut self, mode: PicInitMode) -> Self {
        self.init_mode = mode;
        self
    }

    pub fn with_src_col(mut self, col: impl Into<String>) -> Self {
        self.src_col = col.into();
        self
    }

    pub fn with_dst_col(mut self, col: impl Into<String>) -> Self {
        self.dst_col = col.into();
        self
    }

    pub fn with_weight_col(mut self, col: impl Into<String>) -> Self {
        self.weight_col = col.into();
        self
    }

    pub fn k(&self) -> usize {
        self.k
    }
    pub fn src_col(&self) -> &str {
        &self.src_col
    }
    pub fn dst_col(&self) -> &str {
        &self.dst_col
    }
    pub fn weight_col(&self) -> &str {
        &self.weight_col
    }

    /// Assign a cluster index (0-based) to every vertex appearing in
    /// `edges` (`(src, dst, weight)`), mirroring Spark's
    /// `assignClusters` output column domain.
    pub fn assign_clusters(
        &self,
        edges: &[(i64, i64, f64)],
    ) -> Result<BTreeMap<i64, usize>, PicError> {
        if edges.is_empty() {
            return Err(PicError::EmptyInput);
        }
        if self.k == 0 {
            return Err(PicError::InvalidK(self.k));
        }
        for (index, (_, _, weight)) in edges.iter().enumerate() {
            if !weight.is_finite() || *weight < 0.0 {
                return Err(PicError::InvalidEdge { index });
            }
        }
        // Undirected weighted adjacency.
        let mut adjacency: BTreeMap<i64, BTreeMap<i64, f64>> = BTreeMap::new();
        for (src, dst, weight) in edges {
            adjacency.entry(*src).or_default();
            adjacency.entry(*dst).or_default();
            if src != dst {
                *adjacency.get_mut(src).unwrap().entry(*dst).or_insert(0.0) += *weight;
                *adjacency.get_mut(dst).unwrap().entry(*src).or_insert(0.0) += *weight;
            }
        }
        let vertices: Vec<i64> = adjacency.keys().copied().collect();
        if vertices.len() <= self.k {
            let mut assignment = BTreeMap::new();
            for (index, vertex) in vertices.iter().enumerate() {
                assignment.insert(*vertex, index);
            }
            return Ok(assignment);
        }
        let mut clusters: Vec<Vec<i64>> = vec![vertices];
        while clusters.len() < self.k {
            // Split the largest cluster (by size, then min vertex) that can split.
            let split_index = clusters
                .iter()
                .enumerate()
                .filter(|(_, cluster)| cluster.len() > 1)
                .max_by(|(ai, a), (bi, b)| a.len().cmp(&b.len()).then_with(|| bi.cmp(ai)))
                .map(|(index, _)| index);
            let Some(split_index) = split_index else {
                break;
            };
            let cluster = clusters.remove(split_index);
            let (left, right) = bisect(&cluster, &adjacency, self.max_iter, self.init_mode);
            if left.is_empty() || right.is_empty() {
                clusters.push(cluster);
                break;
            }
            clusters.push(left);
            clusters.push(right);
        }
        clusters.sort_by_key(|cluster| cluster.iter().min().copied());
        let mut assignment = BTreeMap::new();
        for (cluster_index, cluster) in clusters.iter().enumerate() {
            for vertex in cluster {
                assignment.insert(*vertex, cluster_index);
            }
        }
        Ok(assignment)
    }
}

fn bisect(
    cluster: &[i64],
    adjacency: &BTreeMap<i64, BTreeMap<i64, f64>>,
    max_iter: usize,
    init_mode: PicInitMode,
) -> (Vec<i64>, Vec<i64>) {
    let position: BTreeMap<i64, usize> = cluster
        .iter()
        .enumerate()
        .map(|(index, vertex)| (*vertex, index))
        .collect();
    let n = cluster.len();
    let mut degrees = vec![0.0_f64; n];
    for (i, vertex) in cluster.iter().enumerate() {
        if let Some(neighbors) = adjacency.get(vertex) {
            for (other, weight) in neighbors {
                if position.contains_key(other) {
                    degrees[i] += weight;
                }
            }
        }
    }
    // Deflated power iteration: the dominant eigenvector of the
    // normalized adjacency is the trivial sqrt-degree vector, so we
    // project it out each iteration and converge to the second
    // eigenvector (the spectral bisection direction).
    let mut trivial: Vec<f64> = degrees.iter().map(|d| d.sqrt()).collect();
    {
        let norm = trivial.iter().map(|x| x * x).sum::<f64>().sqrt();
        if norm > 0.0 {
            for value in &mut trivial {
                *value /= norm;
            }
        }
    }
    let mut vector: Vec<f64> = match init_mode {
        PicInitMode::Degree => {
            let mut rng = JavaRandom::new(42);
            degrees
                .iter()
                .map(|d| d.sqrt() + 1e-3 * rng.next_gaussian())
                .collect()
        }
        PicInitMode::Random => {
            let mut rng = JavaRandom::new(42);
            (0..n).map(|_| rng.next_gaussian()).collect()
        }
    };
    let normalize = |v: &mut Vec<f64>| {
        let norm = v.iter().map(|x| x * x).sum::<f64>().sqrt();
        if norm > 0.0 {
            for value in v.iter_mut() {
                *value /= norm;
            }
        }
    };
    let deflate = |v: &mut Vec<f64>| {
        let coefficient: f64 = v.iter().zip(&trivial).map(|(a, b)| a * b).sum();
        for (value, t) in v.iter_mut().zip(&trivial) {
            *value -= coefficient * t;
        }
    };
    deflate(&mut vector);
    normalize(&mut vector);
    for _ in 0..max_iter.max(1) {
        let mut next = vec![0.0_f64; n];
        for (i, vertex) in cluster.iter().enumerate() {
            if let Some(neighbors) = adjacency.get(vertex) {
                for (other, weight) in neighbors {
                    if let Some(&j) = position.get(other) {
                        let denom = (degrees[i] * degrees[j]).sqrt();
                        if denom > 0.0 {
                            next[i] += weight / denom * vector[j];
                        }
                    }
                }
            }
        }
        deflate(&mut next);
        normalize(&mut next);
        let delta: f64 = next
            .iter()
            .zip(&vector)
            .map(|(a, b)| (a - b).abs())
            .fold(0.0_f64, f64::max);
        vector = next;
        if delta < 1e-10 {
            break;
        }
    }
    let (mut left, mut right) = (Vec::new(), Vec::new());
    for (vertex, value) in cluster.iter().zip(vector.iter()) {
        if *value >= 0.0 {
            left.push(*vertex);
        } else {
            right.push(*vertex);
        }
    }
    if left.is_empty() || right.is_empty() {
        // Fallback: split at the median component to guarantee progress.
        let mut indexed: Vec<(i64, f64)> = cluster
            .iter()
            .copied()
            .zip(vector.iter().copied())
            .collect();
        indexed.sort_by(|a, b| a.1.total_cmp(&b.1));
        let mid = indexed.len() / 2;
        left = indexed[..mid].iter().map(|(v, _)| *v).collect();
        right = indexed[mid..].iter().map(|(v, _)| *v).collect();
        left.sort();
        right.sort();
    }
    (left, right)
}
