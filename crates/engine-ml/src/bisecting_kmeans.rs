use crate::MlVector;
use std::fmt;

pub const MAX_LOCAL_BKM_ROWS: usize = 50_000;
pub const MAX_LOCAL_BKM_DIMENSIONS: usize = 256;
pub const MAX_LOCAL_BKM_ITERATIONS: usize = 100;
pub const MAX_LOCAL_BKM_CLUSTERS: usize = 512;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BisectingDistanceMeasure {
    Euclidean,
    Cosine,
}

#[derive(Clone, Debug, PartialEq)]
pub struct BisectingKMeansConfig {
    pub k: usize,
    pub max_iter: usize,
    pub min_divisible_cluster_size: f64,
    pub seed: u64,
    pub distance_measure: BisectingDistanceMeasure,
}

impl Default for BisectingKMeansConfig {
    fn default() -> Self {
        Self {
            k: 4,
            max_iter: 20,
            min_divisible_cluster_size: 1.0,
            seed: 0,
            distance_measure: BisectingDistanceMeasure::Euclidean,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum BisectingKMeansError {
    EmptyInput,
    InvalidK(usize),
    InvalidIterations(usize),
    InvalidMinimumClusterSize,
    TooManyRows(usize),
    TooManyDimensions(usize),
    TooManyClusters(usize),
    DimensionMismatch {
        row: usize,
        expected: usize,
        actual: usize,
    },
    InvalidValue {
        row: usize,
        feature: usize,
    },
    NonFiniteResult,
}
impl fmt::Display for BisectingKMeansError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for BisectingKMeansError {}

#[derive(Clone, Debug)]
struct Leaf {
    rows: Vec<usize>,
    center: Vec<f64>,
    cost: f64,
    depth: usize,
}

/// Bounded, single-process bisecting k-means over native dense or sparse vectors.
pub struct BisectingKMeans;
impl BisectingKMeans {
    pub fn fit(
        points: &[MlVector],
        config: BisectingKMeansConfig,
    ) -> Result<BisectingKMeansModel, BisectingKMeansError> {
        let n = points.len();
        if n == 0 {
            return Err(BisectingKMeansError::EmptyInput);
        }
        if config.k < 2 {
            return Err(BisectingKMeansError::InvalidK(config.k));
        }
        if config.k > MAX_LOCAL_BKM_CLUSTERS {
            return Err(BisectingKMeansError::TooManyClusters(config.k));
        }
        if config.max_iter == 0 || config.max_iter > MAX_LOCAL_BKM_ITERATIONS {
            return Err(BisectingKMeansError::InvalidIterations(config.max_iter));
        }
        if !config.min_divisible_cluster_size.is_finite()
            || config.min_divisible_cluster_size <= 0.0
        {
            return Err(BisectingKMeansError::InvalidMinimumClusterSize);
        }
        if n > MAX_LOCAL_BKM_ROWS {
            return Err(BisectingKMeansError::TooManyRows(n));
        }
        let d = points[0].size();
        if d == 0 || d > MAX_LOCAL_BKM_DIMENSIONS {
            return Err(BisectingKMeansError::TooManyDimensions(d));
        }
        let mut data = Vec::with_capacity(n);
        for (row, point) in points.iter().enumerate() {
            if point.size() != d {
                return Err(BisectingKMeansError::DimensionMismatch {
                    row,
                    expected: d,
                    actual: point.size(),
                });
            }
            let values = point.to_dense();
            if let Some(feature) = values.iter().position(|x| !x.is_finite()) {
                return Err(BisectingKMeansError::InvalidValue { row, feature });
            }
            data.push(values);
        }
        let threshold = if config.min_divisible_cluster_size < 1.0 {
            (config.min_divisible_cluster_size * n as f64)
                .ceil()
                .max(1.0) as usize
        } else {
            config.min_divisible_cluster_size.ceil() as usize
        };
        let mut leaves = vec![leaf_for((0..n).collect(), &data, config.distance_measure)];
        let mut rng = config.seed ^ 0x9e3779b97f4a7c15;
        let mut iterations = 0;
        while leaves.len() < config.k {
            // Spark prioritizes divisible clusters at the bottom level and then larger clusters.
            let candidate = leaves
                .iter()
                .enumerate()
                .filter(|(_, leaf)| leaf.rows.len() >= threshold.max(2))
                .max_by(|(_, a), (_, b)| {
                    a.depth.cmp(&b.depth).then(a.rows.len().cmp(&b.rows.len()))
                })
                .map(|(i, _)| i);
            let Some(index) = candidate else { break };
            let old = leaves.remove(index);
            let (left, right, used) = split(
                &old.rows,
                &data,
                config.max_iter,
                &mut rng,
                config.distance_measure,
            );
            iterations += used;
            if left.is_empty() || right.is_empty() {
                leaves.insert(index, old);
                break;
            }
            leaves.push(leaf_for(left, &data, config.distance_measure).with_depth(old.depth + 1));
            leaves.push(leaf_for(right, &data, config.distance_measure).with_depth(old.depth + 1));
        }
        leaves.sort_by_key(|leaf| leaf.rows.iter().copied().min().unwrap_or(usize::MAX));
        let mut assignments = vec![0; n];
        for (cluster, leaf) in leaves.iter().enumerate() {
            for &row in &leaf.rows {
                assignments[row] = cluster;
            }
        }
        let centers: Vec<MlVector> = leaves
            .iter()
            .map(|l| MlVector::Dense(l.center.clone()))
            .collect();
        let training_cost = leaves.iter().map(|l| l.cost).sum::<f64>();
        if !training_cost.is_finite() {
            return Err(BisectingKMeansError::NonFiniteResult);
        }
        Ok(BisectingKMeansModel {
            centers,
            assignments,
            training_cost,
            iterations,
            distance_measure: config.distance_measure,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct BisectingKMeansModel {
    centers: Vec<MlVector>,
    assignments: Vec<usize>,
    training_cost: f64,
    iterations: usize,
    distance_measure: BisectingDistanceMeasure,
}
impl BisectingKMeansModel {
    pub fn cluster_centers(&self) -> &[MlVector] {
        &self.centers
    }
    pub fn assignments(&self) -> &[usize] {
        &self.assignments
    }
    pub fn training_cost(&self) -> f64 {
        self.training_cost
    }
    pub fn iterations(&self) -> usize {
        self.iterations
    }
    pub fn predict(&self, point: &MlVector) -> Result<usize, BisectingKMeansError> {
        let d = self.centers[0].size();
        if point.size() != d {
            return Err(BisectingKMeansError::DimensionMismatch {
                row: 0,
                expected: d,
                actual: point.size(),
            });
        }
        let x = point.to_dense();
        if let Some(feature) = x.iter().position(|v| !v.is_finite()) {
            return Err(BisectingKMeansError::InvalidValue { row: 0, feature });
        }
        Ok(self
            .centers
            .iter()
            .enumerate()
            .min_by(|(_, a), (_, b)| {
                distance(&x, &a.to_dense(), self.distance_measure).total_cmp(&distance(
                    &x,
                    &b.to_dense(),
                    self.distance_measure,
                ))
            })
            .map(|(i, _)| i)
            .unwrap_or(0))
    }
    pub fn predict_all(&self, points: &[MlVector]) -> Result<Vec<usize>, BisectingKMeansError> {
        points.iter().map(|p| self.predict(p)).collect()
    }
    pub fn compute_cost(&self, points: &[MlVector]) -> Result<f64, BisectingKMeansError> {
        let mut cost = 0.0;
        for p in points {
            let c = self.predict(p)?;
            cost += distance(
                &p.to_dense(),
                &self.centers[c].to_dense(),
                self.distance_measure,
            );
        }
        if !cost.is_finite() {
            return Err(BisectingKMeansError::NonFiniteResult);
        }
        Ok(cost)
    }
}

impl Leaf {
    fn with_depth(mut self, depth: usize) -> Self {
        self.depth = depth;
        self
    }
}
fn leaf_for(rows: Vec<usize>, data: &[Vec<f64>], measure: BisectingDistanceMeasure) -> Leaf {
    let d = data[0].len();
    let mut center = vec![0.0; d];
    for &i in &rows {
        for (c, x) in center.iter_mut().zip(&data[i]) {
            *c += x;
        }
    }
    for c in &mut center {
        *c /= rows.len() as f64;
    }
    if measure == BisectingDistanceMeasure::Cosine {
        normalize(&mut center);
    }
    let cost = rows
        .iter()
        .map(|&i| distance(&data[i], &center, measure))
        .sum();
    Leaf {
        rows,
        center,
        cost,
        depth: 0,
    }
}
fn split(
    rows: &[usize],
    data: &[Vec<f64>],
    max_iter: usize,
    rng: &mut u64,
    measure: BisectingDistanceMeasure,
) -> (Vec<usize>, Vec<usize>, usize) {
    let a = rows[(next(rng) as usize) % rows.len()];
    let b = rows
        .iter()
        .copied()
        .max_by(|&i, &j| {
            distance(&data[i], &data[a], measure).total_cmp(&distance(&data[j], &data[a], measure))
        })
        .unwrap_or(a);
    let mut centers = [data[a].clone(), data[b].clone()];
    let mut labels = vec![0; rows.len()];
    let mut used = 0;
    for it in 0..max_iter {
        let mut sums = [vec![0.0; data[0].len()], vec![0.0; data[0].len()]];
        let mut counts = [0usize; 2];
        for (j, &i) in rows.iter().enumerate() {
            let label = usize::from(
                distance(&data[i], &centers[1], measure) < distance(&data[i], &centers[0], measure),
            );
            labels[j] = label;
            counts[label] += 1;
            for (s, x) in sums[label].iter_mut().zip(&data[i]) {
                *s += x;
            }
        }
        if counts.contains(&0) {
            break;
        }
        let prev = centers.clone();
        for c in 0..2 {
            for j in 0..data[0].len() {
                centers[c][j] = sums[c][j] / counts[c] as f64;
            }
            if measure == BisectingDistanceMeasure::Cosine {
                normalize(&mut centers[c]);
            }
        }
        used = it + 1;
        if (0..2).all(|c| distance(&centers[c], &prev[c], measure) <= 1e-12) {
            break;
        }
    }
    let mut left = Vec::new();
    let mut right = Vec::new();
    for (j, &i) in rows.iter().enumerate() {
        if labels[j] == 0 {
            left.push(i);
        } else {
            right.push(i);
        }
    }
    (left, right, used)
}
fn distance(a: &[f64], b: &[f64], measure: BisectingDistanceMeasure) -> f64 {
    match measure {
        BisectingDistanceMeasure::Euclidean => {
            a.iter().zip(b).map(|(x, y)| (x - y) * (x - y)).sum()
        }
        BisectingDistanceMeasure::Cosine => {
            let dot: f64 = a.iter().zip(b).map(|(x, y)| x * y).sum();
            let norm_a = a.iter().map(|x| x * x).sum::<f64>().sqrt();
            let norm_b = b.iter().map(|x| x * x).sum::<f64>().sqrt();
            if norm_a == 0.0 || norm_b == 0.0 {
                1.0
            } else {
                (1.0 - (dot / (norm_a * norm_b)).clamp(-1.0, 1.0)).max(0.0)
            }
        }
    }
}
fn normalize(v: &mut [f64]) {
    let norm = v.iter().map(|x| x * x).sum::<f64>().sqrt();
    if norm > 0.0 {
        for x in v {
            *x /= norm;
        }
    }
}
fn next(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e3779b97f4a7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
    z ^ (z >> 31)
}
