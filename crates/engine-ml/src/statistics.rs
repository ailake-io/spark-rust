//! Local JVM-independent statistics over Spark-compatible dense and sparse vectors.
//!
//! Column summaries use online updates over represented nonzero values and
//! account for implicit zeros when producing means, variances and extrema.
//! Correlation supports Pearson and Spearman methods on an in-memory batch.
//! Distributed aggregation, weighted samples, Spark matrix wrappers, and exact
//! error/numerical parity are not part of this local core.

use std::fmt;

use crate::MlVector;

/// Column-wise sample statistics for a nonempty vector batch.
#[derive(Clone, Debug, PartialEq)]
pub struct MultivariateStatisticalSummary {
    pub count: u64,
    pub mean: Vec<f64>,
    /// Unbiased sample variance, using denominator `count - 1`.
    pub variance: Vec<f64>,
    pub min: Vec<f64>,
    pub max: Vec<f64>,
    pub norm_l1: Vec<f64>,
    pub norm_l2: Vec<f64>,
    pub num_nonzeros: Vec<u64>,
}

/// Correlation method supported by Spark MLlib.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CorrelationMethod {
    #[default]
    Pearson,
    Spearman,
}

/// Local column statistics and correlation helpers.
#[derive(Clone, Copy, Debug, Default)]
pub struct Statistics;

/// Invalid input for local statistics or correlation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StatisticsError {
    EmptyInput,
    NoFeatures,
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    PairCountMismatch {
        left: usize,
        right: usize,
    },
    CorrelationMatrixTooLarge {
        dimension: usize,
    },
}

impl fmt::Display for StatisticsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "statistics requires at least one sample"),
            Self::NoFeatures => write!(f, "statistics requires at least one feature"),
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::PairCountMismatch { left, right } => {
                write!(f, "correlation inputs have lengths {left} and {right}")
            }
            Self::CorrelationMatrixTooLarge { dimension } => write!(
                f,
                "correlation matrix dimension {dimension} overflows addressable storage"
            ),
        }
    }
}

impl std::error::Error for StatisticsError {}

impl Statistics {
    /// Computes Spark-style column summaries over a local batch.
    pub fn col_stats(
        vectors: &[MlVector],
    ) -> Result<MultivariateStatisticalSummary, StatisticsError> {
        let first = vectors.first().ok_or(StatisticsError::EmptyInput)?;
        let dimension = first.size();
        if dimension == 0 {
            return Err(StatisticsError::NoFeatures);
        }
        for (sample, vector) in vectors.iter().enumerate() {
            if vector.size() != dimension {
                return Err(StatisticsError::DimensionMismatch {
                    sample,
                    expected: dimension,
                    actual: vector.size(),
                });
            }
        }

        let mut nonzero_counts = vec![0_u64; dimension];
        let mut nonzero_means = vec![0.0_f64; dimension];
        let mut nonzero_m2 = vec![0.0_f64; dimension];
        let mut sum_squares = vec![0.0_f64; dimension];
        let mut norm_l1 = vec![0.0_f64; dimension];
        let mut min_nonzero = vec![f64::MAX; dimension];
        let mut max_nonzero = vec![f64::MIN; dimension];

        for vector in vectors {
            visit_nonzero(vector, |index, value| {
                // Spark's summarizer skips explicit zero values as well as
                // sparse implicit zeros when updating the online state.
                if value == 0.0 {
                    return;
                }
                let old_count = nonzero_counts[index];
                let new_count = old_count + 1;
                let delta = value - nonzero_means[index];
                nonzero_means[index] += delta / new_count as f64;
                nonzero_m2[index] += delta * (value - nonzero_means[index]);
                nonzero_counts[index] = new_count;
                sum_squares[index] += value * value;
                norm_l1[index] += value.abs();
                if value < min_nonzero[index] {
                    min_nonzero[index] = value;
                }
                if value > max_nonzero[index] {
                    max_nonzero[index] = value;
                }
            });
        }

        let count = vectors.len() as u64;
        let mut mean = vec![0.0; dimension];
        let mut variance = vec![0.0; dimension];
        let mut min = vec![0.0; dimension];
        let mut max = vec![0.0; dimension];
        let norm_l2 = sum_squares.into_iter().map(f64::sqrt).collect();

        for index in 0..dimension {
            let nonzeros = nonzero_counts[index];
            if nonzeros == 0 {
                // Every sample in this column is zero, including stored zeros.
                continue;
            }
            let zeros = count - nonzeros;
            mean[index] = nonzero_means[index] * (nonzeros as f64 / count as f64);
            if count > 1 {
                // Merge the online summary of nonzeros with a zero-valued
                // group. This is the stable parallel-Welford correction used
                // by Spark's MultivariateOnlineSummarizer.
                let m = nonzeros as f64;
                let n = count as f64;
                let delta = nonzero_means[index];
                let total_m2 = nonzero_m2[index] + delta * delta * m * zeros as f64 / n;
                variance[index] = if total_m2 < 0.0 {
                    0.0
                } else {
                    total_m2 / (n - 1.0)
                };
            }
            min[index] = if zeros > 0 && min_nonzero[index] > 0.0 {
                0.0
            } else {
                min_nonzero[index]
            };
            max[index] = if zeros > 0 && max_nonzero[index] < 0.0 {
                0.0
            } else {
                max_nonzero[index]
            };
        }

        Ok(MultivariateStatisticalSummary {
            count,
            mean,
            variance,
            min,
            max,
            norm_l1,
            norm_l2,
            num_nonzeros: nonzero_counts,
        })
    }

    /// Computes a column-wise correlation matrix. Spearman ranks each column
    /// pair independently, bounding temporary memory to O(sample count).
    pub fn corr(
        vectors: &[MlVector],
        method: CorrelationMethod,
    ) -> Result<Vec<Vec<f64>>, StatisticsError> {
        let first = vectors.first().ok_or(StatisticsError::EmptyInput)?;
        let dimension = first.size();
        if dimension == 0 {
            return Err(StatisticsError::NoFeatures);
        }
        for (sample, vector) in vectors.iter().enumerate() {
            if vector.size() != dimension {
                return Err(StatisticsError::DimensionMismatch {
                    sample,
                    expected: dimension,
                    actual: vector.size(),
                });
            }
        }
        dimension
            .checked_mul(dimension)
            .ok_or(StatisticsError::CorrelationMatrixTooLarge { dimension })?;

        let mut matrix = vec![vec![f64::NAN; dimension]; dimension];
        for left in 0..dimension {
            for right in left..dimension {
                let value = match method {
                    CorrelationMethod::Pearson => pearson_vectors(vectors, left, right),
                    CorrelationMethod::Spearman => spearman_vectors(vectors, left, right),
                };
                matrix[left][right] = value;
                matrix[right][left] = value;
            }
        }
        Ok(matrix)
    }

    /// Computes Pearson or Spearman correlation for equal-length scalar data.
    /// Constant inputs return NaN, as in Spark MLlib.
    pub fn corr_pair(
        left: &[f64],
        right: &[f64],
        method: CorrelationMethod,
    ) -> Result<f64, StatisticsError> {
        if left.is_empty() || right.is_empty() {
            return Err(StatisticsError::EmptyInput);
        }
        if left.len() != right.len() {
            return Err(StatisticsError::PairCountMismatch {
                left: left.len(),
                right: right.len(),
            });
        }
        Ok(match method {
            CorrelationMethod::Pearson => pearson(left, right),
            CorrelationMethod::Spearman => {
                let left_rank = average_ranks(left);
                let right_rank = average_ranks(right);
                pearson(&left_rank, &right_rank)
            }
        })
    }
}

fn visit_nonzero(vector: &MlVector, mut visit: impl FnMut(usize, f64)) {
    match vector {
        MlVector::Dense(values) => {
            for (index, &value) in values.iter().enumerate() {
                if value != 0.0 {
                    visit(index, value);
                }
            }
        }
        MlVector::Sparse(sparse) => {
            for (&index, &value) in sparse.indices().iter().zip(sparse.values()) {
                if value != 0.0 {
                    visit(index, value);
                }
            }
        }
    }
}

fn pearson_vectors(vectors: &[MlVector], left: usize, right: usize) -> f64 {
    let mut left_mean = 0.0;
    let mut right_mean = 0.0;
    let mut left_m2 = 0.0;
    let mut right_m2 = 0.0;
    let mut cross_m2 = 0.0;
    for (index, vector) in vectors.iter().enumerate() {
        let x = vector.get(left).expect("validated vector dimension");
        let y = vector.get(right).expect("validated vector dimension");
        let count = (index + 1) as f64;
        let dx = x - left_mean;
        let dy = y - right_mean;
        left_mean += dx / count;
        right_mean += dy / count;
        left_m2 += dx * (x - left_mean);
        right_m2 += dy * (y - right_mean);
        cross_m2 += dx * (y - right_mean);
    }
    correlation_from_moments(cross_m2, left_m2, right_m2)
}

fn pearson(left: &[f64], right: &[f64]) -> f64 {
    let mut left_mean = 0.0;
    let mut right_mean = 0.0;
    let mut left_m2 = 0.0;
    let mut right_m2 = 0.0;
    let mut cross_m2 = 0.0;
    for (index, (&x, &y)) in left.iter().zip(right).enumerate() {
        let count = (index + 1) as f64;
        let dx = x - left_mean;
        let dy = y - right_mean;
        left_mean += dx / count;
        right_mean += dy / count;
        left_m2 += dx * (x - left_mean);
        right_m2 += dy * (y - right_mean);
        cross_m2 += dx * (y - right_mean);
    }
    correlation_from_moments(cross_m2, left_m2, right_m2)
}

fn correlation_from_moments(cross: f64, left: f64, right: f64) -> f64 {
    if left <= 0.0 || right <= 0.0 {
        f64::NAN
    } else {
        (cross / (left * right).sqrt()).clamp(-1.0, 1.0)
    }
}

fn spearman_vectors(vectors: &[MlVector], left: usize, right: usize) -> f64 {
    let left_values: Vec<f64> = vectors
        .iter()
        .map(|vector| vector.get(left).expect("validated vector dimension"))
        .collect();
    let right_values: Vec<f64> = vectors
        .iter()
        .map(|vector| vector.get(right).expect("validated vector dimension"))
        .collect();
    let left_ranks = average_ranks(&left_values);
    let right_ranks = average_ranks(&right_values);
    pearson(&left_ranks, &right_ranks)
}

fn average_ranks(values: &[f64]) -> Vec<f64> {
    let mut order: Vec<usize> = (0..values.len()).collect();
    order.sort_by(|&left, &right| compare_values(values[left], values[right]));
    let mut ranks = vec![0.0; values.len()];
    let mut start = 0;
    while start < order.len() {
        let mut end = start + 1;
        while end < order.len()
            && compare_values(values[order[start]], values[order[end]]) == std::cmp::Ordering::Equal
        {
            end += 1;
        }
        // Average of the 1-based rank interval [start + 1, end].
        let rank = ((start + 1) as f64 + end as f64) * 0.5;
        for &index in &order[start..end] {
            ranks[index] = rank;
        }
        start = end;
    }
    ranks
}

fn compare_values(left: f64, right: f64) -> std::cmp::Ordering {
    match (left.is_nan(), right.is_nan()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Greater,
        (false, true) => std::cmp::Ordering::Less,
        (false, false) if left == right => std::cmp::Ordering::Equal,
        (false, false) => left.total_cmp(&right),
    }
}
