//! Local silhouette metrics corresponding to Spark ML's `ClusteringEvaluator`.
//!
//! The evaluator accepts dense feature vectors in an in-memory batch. It uses
//! Spark's weighted cluster-statistics formulas for squared Euclidean and
//! cosine distance, but does not provide DataFrame conversion, distributed
//! aggregation, or ML persistence APIs.

use std::collections::HashMap;
use std::fmt;

/// Local safety bound for one clustering evaluation.
pub const MAX_LOCAL_CLUSTERING_ROWS: usize = 1_000_000;
/// Bound on the number of feature-statistic cells retained for all clusters.
pub const MAX_CLUSTER_FEATURE_CELLS: usize = 8_000_000;
/// Bound on local point × cluster × dimension work.
pub const MAX_SILHOUETTE_OPERATIONS: usize = 50_000_000;

/// Distance metric supported by Spark's `ClusteringEvaluator`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ClusteringDistance {
    /// Squared Euclidean dissimilarity, Spark's default.
    #[default]
    SquaredEuclidean,
    /// Cosine distance `1 - cosineSimilarity`.
    Cosine,
}

/// One labeled feature vector for local silhouette evaluation.
#[derive(Clone, Debug, PartialEq)]
pub struct ClusteringExample {
    /// Predicted cluster identifier. Spark casts this value to `Double`.
    pub prediction: f64,
    /// Dense feature vector.
    pub features: Vec<f64>,
    /// Non-negative sample weight; omit weights to use `1.0` for every row.
    pub weight: f64,
}

impl ClusteringExample {
    pub fn new(prediction: f64, features: Vec<f64>) -> Self {
        Self {
            prediction,
            features,
            weight: 1.0,
        }
    }

    pub fn with_weight(prediction: f64, features: Vec<f64>, weight: f64) -> Self {
        Self {
            prediction,
            features,
            weight,
        }
    }
}

/// Errors for invalid parameters or bounded local workloads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClusteringEvaluatorError {
    EmptyInput,
    FeatureDimensionMismatch {
        row: usize,
        expected: usize,
        actual: usize,
    },
    WeightLengthMismatch {
        rows: usize,
        weights: usize,
    },
    InvalidWeight {
        row: usize,
    },
    InvalidDistanceMeasure(String),
    TooFewClusters(usize),
    LocalRowLimitExceeded(usize),
    LocalClusterStatsLimitExceeded {
        cells: usize,
        limit: usize,
    },
    LocalWorkLimitExceeded {
        operations: usize,
        limit: usize,
    },
    ZeroTotalWeight,
}

impl fmt::Display for ClusteringEvaluatorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "clustering evaluation requires at least one row"),
            Self::FeatureDimensionMismatch {
                row,
                expected,
                actual,
            } => write!(
                f,
                "feature vector at row {row} has dimension {actual}; expected {expected}"
            ),
            Self::WeightLengthMismatch { rows, weights } => {
                write!(
                    f,
                    "row count ({rows}) differs from weight count ({weights})"
                )
            }
            Self::InvalidWeight { row } => {
                write!(f, "weight at row {row} must be finite and non-negative")
            }
            Self::InvalidDistanceMeasure(value) => write!(
                f,
                "unsupported clustering distance measure {value:?}; expected squaredEuclidean or cosine"
            ),
            Self::TooFewClusters(count) => {
                write!(f, "silhouette requires more than one cluster, got {count}")
            }
            Self::LocalRowLimitExceeded(count) => write!(
                f,
                "local clustering batch has {count} rows; limit is {MAX_LOCAL_CLUSTERING_ROWS}"
            ),
            Self::LocalClusterStatsLimitExceeded { cells, limit } => write!(
                f,
                "local clustering statistics require {cells} cells; limit is {limit}"
            ),
            Self::LocalWorkLimitExceeded { operations, limit } => write!(
                f,
                "local silhouette requires {operations} operations; limit is {limit}"
            ),
            Self::ZeroTotalWeight => {
                write!(f, "clustering evaluation requires positive total weight")
            }
        }
    }
}

impl std::error::Error for ClusteringEvaluatorError {}

/// Configuration and local evaluator for Spark's `ClusteringEvaluator`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClusteringEvaluator {
    distance: ClusteringDistance,
}

impl ClusteringEvaluator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_distance_measure(mut self, value: &str) -> Result<Self, ClusteringEvaluatorError> {
        self.distance = if value.eq_ignore_ascii_case("squaredEuclidean") {
            ClusteringDistance::SquaredEuclidean
        } else if value.eq_ignore_ascii_case("cosine") {
            ClusteringDistance::Cosine
        } else {
            return Err(ClusteringEvaluatorError::InvalidDistanceMeasure(
                value.to_owned(),
            ));
        };
        Ok(self)
    }

    pub fn distance_measure(&self) -> ClusteringDistance {
        self.distance
    }

    /// Computes Spark's weighted silhouette score over one local batch.
    ///
    /// When `weights` is absent, the weight stored in each example is used
    /// (examples built with [`ClusteringExample::new`] have unit weight).
    /// Weights must be finite and non-negative. Cluster IDs are compared as
    /// Spark SQL doubles: both signed zeroes and all NaNs are grouped into one
    /// cluster each.
    pub fn evaluate(
        &self,
        examples: &[ClusteringExample],
        weights: Option<&[f64]>,
    ) -> Result<f64, ClusteringEvaluatorError> {
        if examples.is_empty() {
            return Err(ClusteringEvaluatorError::EmptyInput);
        }
        if examples.len() > MAX_LOCAL_CLUSTERING_ROWS {
            return Err(ClusteringEvaluatorError::LocalRowLimitExceeded(
                examples.len(),
            ));
        }
        if let Some(weights) = weights {
            if weights.len() != examples.len() {
                return Err(ClusteringEvaluatorError::WeightLengthMismatch {
                    rows: examples.len(),
                    weights: weights.len(),
                });
            }
        }

        let dimensions = examples[0].features.len();
        let mut cluster_index = HashMap::<u64, usize>::new();
        let mut clusters = Vec::<ClusterStats>::new();
        let mut row_clusters = Vec::with_capacity(examples.len());
        let mut total_weight = 0.0;

        for (row, example) in examples.iter().enumerate() {
            if example.features.len() != dimensions {
                return Err(ClusteringEvaluatorError::FeatureDimensionMismatch {
                    row,
                    expected: dimensions,
                    actual: example.features.len(),
                });
            }
            let weight = weights.map_or(example.weight, |values| values[row]);
            if !weight.is_finite() || weight < 0.0 {
                return Err(ClusteringEvaluatorError::InvalidWeight { row });
            }
            total_weight += weight;
            let key = canonical_cluster_key(example.prediction);
            let index = match cluster_index.get(&key).copied() {
                Some(index) => index,
                None => {
                    let cells = (clusters.len() + 1)
                        .checked_mul(dimensions.saturating_add(1))
                        .unwrap_or(usize::MAX);
                    if cells > MAX_CLUSTER_FEATURE_CELLS {
                        return Err(ClusteringEvaluatorError::LocalClusterStatsLimitExceeded {
                            cells,
                            limit: MAX_CLUSTER_FEATURE_CELLS,
                        });
                    }
                    let index = clusters.len();
                    cluster_index.insert(key, index);
                    clusters.push(ClusterStats::new(dimensions));
                    index
                }
            };
            clusters[index].add(&example.features, weight, self.distance);
            row_clusters.push(index);
        }

        if clusters.len() <= 1 {
            return Err(ClusteringEvaluatorError::TooFewClusters(clusters.len()));
        }
        if total_weight == 0.0 {
            return Err(ClusteringEvaluatorError::ZeroTotalWeight);
        }
        let operations = examples
            .len()
            .checked_mul(clusters.len())
            .and_then(|count| count.checked_mul(dimensions.max(1)))
            .unwrap_or(usize::MAX);
        if operations > MAX_SILHOUETTE_OPERATIONS {
            return Err(ClusteringEvaluatorError::LocalWorkLimitExceeded {
                operations,
                limit: MAX_SILHOUETTE_OPERATIONS,
            });
        }

        let mut weighted_score = 0.0;
        for (row, example) in examples.iter().enumerate() {
            let weight = weights.map_or(example.weight, |values| values[row]);
            let current = row_clusters[row];
            let mut current_average = 0.0;
            let mut nearest_other: Option<f64> = None;
            for (cluster_id, cluster) in clusters.iter().enumerate() {
                let average = cluster.average_dissimilarity(&example.features, self.distance);
                if cluster_id == current {
                    current_average = average;
                } else if nearest_other.is_none_or(|nearest| average.total_cmp(&nearest).is_lt()) {
                    // Scala's Double ordering puts NaN after finite values;
                    // total_cmp gives the same choice for nearest clusters.
                    nearest_other = Some(average);
                }
            }
            let nearest_other = nearest_other.unwrap_or(f64::NAN);

            let current_weight = clusters[current].weight_sum;
            let score = if current_weight == weight {
                // Spark returns zero for a one-element/one-weight cluster.
                0.0
            } else {
                // Cluster average includes the point at zero distance. Remove
                // its weighted contribution, matching ClusteringMetrics.scala.
                let own = current_average * current_weight / (current_weight - weight);
                if own < nearest_other {
                    1.0 - own / nearest_other
                } else if own > nearest_other {
                    nearest_other / own - 1.0
                } else {
                    0.0
                }
            };
            weighted_score += score * weight;
        }
        Ok(weighted_score / total_weight)
    }
}

#[derive(Clone, Debug)]
struct ClusterStats {
    feature_sum: Vec<f64>,
    norm_sum: f64,
    weight_sum: f64,
}

impl ClusterStats {
    fn new(dimensions: usize) -> Self {
        Self {
            feature_sum: vec![0.0; dimensions],
            norm_sum: 0.0,
            weight_sum: 0.0,
        }
    }

    fn add(&mut self, features: &[f64], weight: f64, distance: ClusteringDistance) {
        self.weight_sum += weight;
        match distance {
            ClusteringDistance::SquaredEuclidean => {
                self.norm_sum += squared_norm(features) * weight;
                for (sum, value) in self.feature_sum.iter_mut().zip(features) {
                    *sum += value * weight;
                }
            }
            ClusteringDistance::Cosine => {
                let normalized = normalize(features);
                for (sum, value) in self.feature_sum.iter_mut().zip(normalized) {
                    *sum += value * weight;
                }
            }
        }
    }

    fn average_dissimilarity(&self, features: &[f64], distance: ClusteringDistance) -> f64 {
        match distance {
            ClusteringDistance::SquaredEuclidean => {
                squared_norm(features) + self.norm_sum / self.weight_sum
                    - 2.0 * dot(features, &self.feature_sum) / self.weight_sum
            }
            ClusteringDistance::Cosine => {
                1.0 - dot(&normalize(features), &self.feature_sum) / self.weight_sum
            }
        }
    }
}

fn canonical_cluster_key(value: f64) -> u64 {
    if value == 0.0 {
        0.0_f64.to_bits()
    } else if value.is_nan() {
        f64::NAN.to_bits()
    } else {
        value.to_bits()
    }
}

fn squared_norm(values: &[f64]) -> f64 {
    stable_norm(values).powi(2)
}

fn dot(left: &[f64], right: &[f64]) -> f64 {
    left.iter().zip(right).map(|(a, b)| a * b).sum()
}

fn normalize(values: &[f64]) -> Vec<f64> {
    let norm = stable_norm(values);
    values.iter().map(|value| value / norm).collect()
}

fn stable_norm(values: &[f64]) -> f64 {
    values
        .iter()
        .fold(0.0_f64, |norm, value| norm.hypot(*value))
}
