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

    /// Spark MLlib `Summarizer`: select named per-column metrics over a
    /// vector batch. `count` is the sample count; other metrics are
    /// per-feature vectors. Variance is the unbiased sample variance.
    pub fn summarize(
        vectors: &[MlVector],
        metrics: &[SummarizerMetric],
    ) -> Result<SummarizerResult, StatisticsError> {
        let summary = Self::col_stats(vectors)?;
        let mut values = std::collections::BTreeMap::new();
        for metric in metrics {
            let vector = match metric {
                SummarizerMetric::Count => continue,
                SummarizerMetric::Mean => summary.mean.clone(),
                SummarizerMetric::Variance => summary.variance.clone(),
                SummarizerMetric::Stddev => summary.variance.iter().map(|v| v.sqrt()).collect(),
                SummarizerMetric::Min => summary.min.clone(),
                SummarizerMetric::Max => summary.max.clone(),
                SummarizerMetric::Sum => summary
                    .mean
                    .iter()
                    .map(|mean| mean * summary.count as f64)
                    .collect(),
                SummarizerMetric::NormL1 => summary.norm_l1.clone(),
                SummarizerMetric::NormL2 => summary.norm_l2.clone(),
                SummarizerMetric::NumNonzeros => {
                    summary.num_nonzeros.iter().map(|v| *v as f64).collect()
                }
            };
            values.insert(metric.name().to_string(), vector);
        }
        Ok(SummarizerResult {
            count: summary.count,
            values,
        })
    }

    /// Spark MLlib `ChiSquareTest`: Pearson chi-square independence test
    /// of each feature against the label. P-values come from the
    /// regularized upper incomplete gamma function.
    pub fn chi_square_test(
        vectors: &[MlVector],
        labels: &[f64],
    ) -> Result<ChiSquareTestResult, StatisticsError> {
        if vectors.len() != labels.len() {
            return Err(StatisticsError::PairCountMismatch {
                left: vectors.len(),
                right: labels.len(),
            });
        }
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
        let mut distinct_labels: Vec<f64> = Vec::new();
        for label in labels {
            if !distinct_labels
                .iter()
                .any(|v| v.total_cmp(label) == std::cmp::Ordering::Equal)
            {
                distinct_labels.push(*label);
            }
        }
        distinct_labels.sort_by(|a, b| a.total_cmp(b));

        let mut statistics = Vec::with_capacity(dimension);
        let mut p_values = Vec::with_capacity(dimension);
        let mut degrees_of_freedom = Vec::with_capacity(dimension);
        let n = vectors.len() as f64;
        for feature in 0..dimension {
            let mut categories: Vec<f64> = Vec::new();
            for vector in vectors {
                let value = match vector {
                    MlVector::Dense(values) => values[feature],
                    MlVector::Sparse(sparse) => sparse
                        .indices()
                        .binary_search(&feature)
                        .map(|pos| sparse.values()[pos])
                        .unwrap_or(0.0),
                };
                if !categories
                    .iter()
                    .any(|v: &f64| v.total_cmp(&value) == std::cmp::Ordering::Equal)
                {
                    categories.push(value);
                }
            }
            categories.sort_by(|a, b| a.total_cmp(b));
            let rows = categories.len();
            let cols = distinct_labels.len();
            let mut contingency = vec![vec![0.0_f64; cols]; rows];
            for (vector, label) in vectors.iter().zip(labels) {
                let value = match vector {
                    MlVector::Dense(values) => values[feature],
                    MlVector::Sparse(sparse) => sparse
                        .indices()
                        .binary_search(&feature)
                        .map(|pos| sparse.values()[pos])
                        .unwrap_or(0.0),
                };
                let r = categories
                    .iter()
                    .position(|v| v.total_cmp(&value) == std::cmp::Ordering::Equal)
                    .unwrap();
                let c = distinct_labels
                    .iter()
                    .position(|v| v.total_cmp(label) == std::cmp::Ordering::Equal)
                    .unwrap();
                contingency[r][c] += 1.0;
            }
            let row_totals: Vec<f64> = contingency.iter().map(|row| row.iter().sum()).collect();
            let col_totals: Vec<f64> = (0..cols)
                .map(|c| contingency.iter().map(|row| row[c]).sum())
                .collect();
            let mut stat = 0.0_f64;
            for r in 0..rows {
                for c in 0..cols {
                    let expected = row_totals[r] * col_totals[c] / n;
                    if expected > 0.0 {
                        let diff = contingency[r][c] - expected;
                        stat += diff * diff / expected;
                    }
                }
            }
            let dof = if rows > 1 && cols > 1 {
                (rows - 1) * (cols - 1)
            } else {
                0
            };
            let p_value = if dof == 0 {
                1.0
            } else {
                gamma_q(dof as f64 / 2.0, stat / 2.0)
            };
            statistics.push(stat);
            p_values.push(p_value);
            degrees_of_freedom.push(dof);
        }
        Ok(ChiSquareTestResult {
            p_values,
            degrees_of_freedom,
            statistics,
        })
    }

    /// Spark MLlib `KolmogorovSmirnovTest`: one-sample KS test of the
    /// sample against a theoretical distribution. The p-value uses the
    /// standard asymptotic Kolmogorov distribution.
    pub fn kolmogorov_smirnov_test(
        samples: &[f64],
        distribution: KsDistribution,
    ) -> Result<KsTestResult, StatisticsError> {
        if samples.is_empty() {
            return Err(StatisticsError::EmptyInput);
        }
        for (index, value) in samples.iter().enumerate() {
            if !value.is_finite() {
                return Err(StatisticsError::DimensionMismatch {
                    sample: index,
                    expected: 0,
                    actual: 0,
                });
            }
        }
        let mut sorted: Vec<f64> = samples.to_vec();
        sorted.sort_by(|a, b| a.total_cmp(b));
        let n = sorted.len() as f64;
        let mut statistic = 0.0_f64;
        for (i, value) in sorted.iter().enumerate() {
            let cdf = distribution.cdf(*value);
            let d_plus = (i as f64 + 1.0) / n - cdf;
            let d_minus = cdf - i as f64 / n;
            statistic = statistic.max(d_plus.max(d_minus));
        }
        let lambda = (n.sqrt() + 0.12 + 0.11 / n.sqrt()) * statistic;
        let mut p_value = 0.0_f64;
        if lambda > 0.0 {
            let mut term_sign = 1.0_f64;
            let mut sum = 0.0_f64;
            for k in 1..=100 {
                let term = 2.0 * (-2.0 * (k as f64).powi(2) * lambda * lambda).exp();
                sum += term_sign * term;
                if term.abs() < 1e-15 {
                    break;
                }
                term_sign = -term_sign;
            }
            p_value = sum.clamp(0.0, 1.0);
        } else {
            p_value = 1.0;
        }
        Ok(KsTestResult { p_value, statistic })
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

/// A metric selectable through Spark's `Summarizer`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SummarizerMetric {
    Count,
    Mean,
    Variance,
    Stddev,
    Min,
    Max,
    Sum,
    NormL1,
    NormL2,
    NumNonzeros,
}

impl SummarizerMetric {
    pub fn name(&self) -> &'static str {
        match self {
            SummarizerMetric::Count => "count",
            SummarizerMetric::Mean => "mean",
            SummarizerMetric::Variance => "variance",
            SummarizerMetric::Stddev => "stddev",
            SummarizerMetric::Min => "min",
            SummarizerMetric::Max => "max",
            SummarizerMetric::Sum => "sum",
            SummarizerMetric::NormL1 => "normL1",
            SummarizerMetric::NormL2 => "normL2",
            SummarizerMetric::NumNonzeros => "numNonzeros",
        }
    }
}

/// Result of `Summarizer`: scalar count plus per-feature metric vectors.
#[derive(Clone, Debug, PartialEq)]
pub struct SummarizerResult {
    pub count: u64,
    pub values: std::collections::BTreeMap<String, Vec<f64>>,
}

/// Result of Spark's chi-square independence test (per feature).
#[derive(Clone, Debug, PartialEq)]
pub struct ChiSquareTestResult {
    pub p_values: Vec<f64>,
    pub degrees_of_freedom: Vec<usize>,
    pub statistics: Vec<f64>,
}

/// Theoretical distributions for the one-sample KS test (Spark names).
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum KsDistribution {
    Normal { mean: f64, sigma: f64 },
    Uniform { min: f64, max: f64 },
    Exponential { mean: f64 },
    Logistic { location: f64, scale: f64 },
    Cauchy { location: f64, scale: f64 },
}

impl KsDistribution {
    pub fn cdf(&self, x: f64) -> f64 {
        match *self {
            KsDistribution::Normal { mean, sigma } => normal_cdf((x - mean) / sigma),
            KsDistribution::Uniform { min, max } => {
                if x <= min {
                    0.0
                } else if x >= max {
                    1.0
                } else {
                    (x - min) / (max - min)
                }
            }
            KsDistribution::Exponential { mean } => {
                if x <= 0.0 {
                    0.0
                } else {
                    1.0 - (-x / mean).exp()
                }
            }
            KsDistribution::Logistic { location, scale } => {
                1.0 / (1.0 + (-(x - location) / scale).exp())
            }
            KsDistribution::Cauchy { location, scale } => {
                0.5 + ((x - location) / scale).atan() / std::f64::consts::PI
            }
        }
    }
}

fn normal_cdf(z: f64) -> f64 {
    // Phi(z) = 0.5 * erfc(-z/sqrt(2)) and erfc(y) = Q(1/2, y^2).
    let tail = 0.5 * gamma_q(0.5, z * z / 2.0);
    if z >= 0.0 { 1.0 - tail } else { tail }
}

/// Regularized upper incomplete gamma Q(a, x) (Numerical Recipes
/// series/continued-fraction evaluation).
pub(crate) fn gamma_q(a: f64, x: f64) -> f64 {
    if x <= 0.0 {
        return 1.0;
    }
    if a <= 0.0 {
        return 0.0;
    }
    let log_factor = -x + a * x.ln() - ln_gamma(a);
    let result = if x < a + 1.0 {
        // Series for P(a, x); Q = 1 - P.
        let mut ap = a;
        let mut sum = 1.0 / a;
        let mut delta = sum;
        for _ in 0..1000 {
            ap += 1.0;
            delta *= x / ap;
            sum += delta;
            if delta.abs() < sum.abs() * 1e-15 {
                break;
            }
        }
        1.0 - sum * log_factor.exp()
    } else {
        // Continued fraction for Q(a, x) directly.
        let mut b = x + 1.0 - a;
        let mut c = 1.0 / 1e-300;
        let mut d = 1.0 / b;
        let mut h = d;
        for i in 1..=1000 {
            let an = -(i as f64) * (i as f64 - a);
            b += 2.0;
            d = an * d + b;
            if d.abs() < 1e-300 {
                d = 1e-300;
            }
            c = b + an / c;
            if c.abs() < 1e-300 {
                c = 1e-300;
            }
            d = 1.0 / d;
            let delta = d * c;
            h *= delta;
            if (delta - 1.0).abs() < 1e-15 {
                break;
            }
        }
        log_factor.exp() * h
    };
    result.clamp(0.0, 1.0)
}

fn ln_gamma(x: f64) -> f64 {
    // Lanczos approximation (g = 7, n = 9).
    const COEFF: [f64; 9] = [
        0.99999999999980993,
        676.5203681218851,
        -1259.1392167224028,
        771.32342877765313,
        -176.61502916214059,
        12.507343278686905,
        -0.13857109526572012,
        9.9843695780195716e-6,
        1.5056327351493116e-7,
    ];
    if x < 0.5 {
        (std::f64::consts::PI / (std::f64::consts::PI * x).sin()).ln() - ln_gamma(1.0 - x)
    } else {
        let x = x - 1.0;
        let mut sum = COEFF[0];
        for (i, coeff) in COEFF.iter().enumerate().skip(1) {
            sum += coeff / (x + i as f64);
        }
        let t = x + 7.5;
        0.5 * (2.0 * std::f64::consts::PI).ln() + (x + 0.5) * t.ln() - t + sum.ln()
    }
}

/// Result of a one-sample Kolmogorov-Smirnov test.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct KsTestResult {
    pub p_value: f64,
    pub statistic: f64,
}
