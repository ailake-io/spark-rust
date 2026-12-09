//! Local Rust core for Spark ML PCA.
//!
//! Fitting builds a centered sample covariance matrix and extracts its largest
//! eigenvectors with a symmetric Jacobi solver. The fitted model projects the
//! original (un-centered) input vector, matching Spark's `PCAModel` transform.
//! This is a local dense covariance implementation; DataFrame integration,
//! persistence, distributed SVD and exact numerical parity with Breeze remain
//! outside this module.

use std::fmt;

use crate::{MlVector, VectorError};

const MAX_LOCAL_DIMENSION: usize = 128;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PCAError {
    EmptyInput,
    TooFewSamples(usize),
    NoFeatures,
    InvalidComponentCount(usize),
    TooManyComponents {
        components: usize,
        features: usize,
    },
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    NonFiniteInput {
        sample: usize,
        feature: usize,
    },
    FeatureDimensionTooLarge {
        actual: usize,
        maximum: usize,
    },
    EigensolverDidNotConverge,
    InvalidColumnName(&'static str),
    TransformDimensionMismatch {
        expected: usize,
        actual: usize,
    },
    Vector(VectorError),
}

impl fmt::Display for PCAError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "PCA requires at least one input vector"),
            Self::TooFewSamples(n) => write!(f, "PCA requires at least two samples, got {n}"),
            Self::NoFeatures => write!(f, "PCA requires vectors with at least one feature"),
            Self::InvalidComponentCount(k) => write!(f, "PCA k must be positive, got {k}"),
            Self::TooManyComponents {
                components,
                features,
            } => write!(f, "PCA k={components} exceeds input dimension {features}"),
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "PCA sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::NonFiniteInput { sample, feature } => {
                write!(f, "PCA sample {sample}, feature {feature} is not finite")
            }
            Self::FeatureDimensionTooLarge { actual, maximum } => write!(
                f,
                "local PCA supports at most {maximum} features, got {actual}"
            ),
            Self::EigensolverDidNotConverge => {
                write!(f, "PCA covariance eigensolver did not converge")
            }
            Self::InvalidColumnName(param) => {
                write!(f, "PCA {param} must be a non-empty column name")
            }
            Self::TransformDimensionMismatch { expected, actual } => write!(
                f,
                "PCA transform vector has dimension {actual}, expected {expected}"
            ),
            Self::Vector(error) => write!(f, "PCA vector operation failed: {error}"),
        }
    }
}

impl std::error::Error for PCAError {}

impl From<VectorError> for PCAError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PCA {
    k: usize,
    input_col: String,
    output_col: String,
}

impl Default for PCA {
    fn default() -> Self {
        Self {
            k: 2,
            input_col: String::new(),
            output_col: String::new(),
        }
    }
}

impl PCA {
    pub fn new(k: usize) -> Result<Self, PCAError> {
        if k == 0 {
            return Err(PCAError::InvalidComponentCount(k));
        }
        Ok(Self {
            k,
            ..Self::default()
        })
    }
    pub fn with_k(mut self, k: usize) -> Result<Self, PCAError> {
        if k == 0 {
            return Err(PCAError::InvalidComponentCount(k));
        }
        self.k = k;
        Ok(self)
    }
    pub fn with_input_col(mut self, value: impl Into<String>) -> Self {
        self.input_col = value.into();
        self
    }
    pub fn with_output_col(mut self, value: impl Into<String>) -> Self {
        self.output_col = value.into();
        self
    }
    pub fn k(&self) -> usize {
        self.k
    }
    pub fn input_col(&self) -> &str {
        &self.input_col
    }
    pub fn output_col(&self) -> &str {
        &self.output_col
    }
    pub fn validate_columns(
        &self,
        vector_columns: &[&str],
        existing_columns: &[&str],
    ) -> Result<(), PCAError> {
        if self.input_col.is_empty() || !vector_columns.contains(&self.input_col.as_str()) {
            return Err(PCAError::InvalidColumnName("inputCol"));
        }
        if self.output_col.is_empty() || existing_columns.contains(&self.output_col.as_str()) {
            return Err(PCAError::InvalidColumnName("outputCol"));
        }
        Ok(())
    }

    /// Fits PCA on local vectors. Sparse vectors are densified for covariance
    /// computation; centering is performed only while fitting, as in Spark.
    pub fn fit(&self, vectors: &[MlVector]) -> Result<PCAModel, PCAError> {
        if self.k == 0 {
            return Err(PCAError::InvalidComponentCount(self.k));
        }
        let first = vectors.first().ok_or(PCAError::EmptyInput)?;
        let dimension = first.size();
        if dimension == 0 {
            return Err(PCAError::NoFeatures);
        }
        if dimension > MAX_LOCAL_DIMENSION {
            return Err(PCAError::FeatureDimensionTooLarge {
                actual: dimension,
                maximum: MAX_LOCAL_DIMENSION,
            });
        }
        if self.k > dimension {
            return Err(PCAError::TooManyComponents {
                components: self.k,
                features: dimension,
            });
        }
        if vectors.len() < 2 {
            return Err(PCAError::TooFewSamples(vectors.len()));
        }

        // Welford's online covariance update is more stable than E[x*x'] - mean*mean'.
        let mut mean = vec![0.0; dimension];
        let mut scatter = vec![0.0; dimension * dimension];
        let mut count = 0.0;
        for (sample, vector) in vectors.iter().enumerate() {
            if vector.size() != dimension {
                return Err(PCAError::DimensionMismatch {
                    sample,
                    expected: dimension,
                    actual: vector.size(),
                });
            }
            let dense = vector.to_dense();
            if let Some(feature) = dense.iter().position(|value| !value.is_finite()) {
                return Err(PCAError::NonFiniteInput { sample, feature });
            }
            count += 1.0;
            let delta: Vec<f64> = dense.iter().zip(&mean).map(|(x, m)| x - m).collect();
            for (m, d) in mean.iter_mut().zip(&delta) {
                *m += *d / count;
            }
            for row in 0..dimension {
                for col in 0..dimension {
                    scatter[row * dimension + col] += delta[row] * (dense[col] - mean[col]);
                }
            }
        }
        let divisor = count - 1.0;
        let mut covariance = vec![0.0; dimension * dimension];
        for row in 0..dimension {
            for col in 0..dimension {
                let a = scatter[row * dimension + col] / divisor;
                let b = scatter[col * dimension + row] / divisor;
                covariance[row * dimension + col] = (a + b) * 0.5;
            }
        }

        let (eigenvalues, eigenvectors) = symmetric_eigen(covariance, dimension)?;
        let mut order: Vec<usize> = (0..dimension).collect();
        order.sort_by(|&a, &b| eigenvalues[b].total_cmp(&eigenvalues[a]));
        let total_variance: f64 = eigenvalues.iter().map(|v| v.max(0.0)).sum();
        let components: Vec<Vec<f64>> = order
            .iter()
            .take(self.k)
            .map(|&index| {
                (0..dimension)
                    .map(|row| eigenvectors[row * dimension + index])
                    .collect()
            })
            .collect();
        let explained_variance = order
            .iter()
            .take(self.k)
            .map(|&index| {
                if total_variance == 0.0 {
                    0.0
                } else {
                    eigenvalues[index].max(0.0) / total_variance
                }
            })
            .collect();
        Ok(PCAModel {
            input_dimension: dimension,
            components,
            explained_variance,
            input_col: self.input_col.clone(),
            output_col: self.output_col.clone(),
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct PCAModel {
    input_dimension: usize,
    /// Principal axes as rows; each row corresponds to a column of Spark's `pc` matrix.
    components: Vec<Vec<f64>>,
    explained_variance: Vec<f64>,
    input_col: String,
    output_col: String,
}

impl PCAModel {
    pub fn k(&self) -> usize {
        self.components.len()
    }
    pub fn input_dimension(&self) -> usize {
        self.input_dimension
    }
    pub fn components(&self) -> &[Vec<f64>] {
        &self.components
    }
    pub fn explained_variance(&self) -> &[f64] {
        &self.explained_variance
    }
    pub fn input_col(&self) -> &str {
        &self.input_col
    }
    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    /// Spark's PCAModel multiplies the original vector by `pc.transpose`; it
    /// does not subtract the fit-time mean during transform.
    pub fn transform(&self, vector: &MlVector) -> Result<MlVector, PCAError> {
        if vector.size() != self.input_dimension {
            return Err(PCAError::TransformDimensionMismatch {
                expected: self.input_dimension,
                actual: vector.size(),
            });
        }
        let mut output = Vec::with_capacity(self.k());
        for component in &self.components {
            let mut value = 0.0;
            match vector {
                MlVector::Dense(values) => {
                    for (axis, x) in component.iter().zip(values) {
                        value += axis * x;
                    }
                }
                MlVector::Sparse(sparse) => {
                    for (&index, &x) in sparse.indices().iter().zip(sparse.values()) {
                        value += component[index] * x;
                    }
                }
            }
            output.push(value);
        }
        Ok(MlVector::Dense(output))
    }
}

/// Jacobi rotations for a symmetric matrix, returning eigenvalues and a
/// row-major matrix whose columns are the corresponding eigenvectors.
fn symmetric_eigen(mut matrix: Vec<f64>, n: usize) -> Result<(Vec<f64>, Vec<f64>), PCAError> {
    let mut vectors = vec![0.0; n * n];
    for i in 0..n {
        vectors[i * n + i] = 1.0;
    }
    let max_sweeps = 64usize;
    for _ in 0..max_sweeps {
        let scale = (0..n)
            .map(|i| matrix[i * n + i].abs())
            .fold(1.0_f64, f64::max);
        let tolerance = f64::EPSILON * scale * n as f64 * 8.0;
        let mut changed = false;
        for p in 0..n {
            for q in (p + 1)..n {
                let apq = matrix[p * n + q];
                if apq.abs() <= tolerance {
                    continue;
                }
                changed = true;
                let tau = (matrix[q * n + q] - matrix[p * n + p]) / (2.0 * apq);
                let sign = if tau >= 0.0 { 1.0 } else { -1.0 };
                let t = sign / (tau.abs() + (1.0 + tau * tau).sqrt());
                let c = 1.0 / (1.0 + t * t).sqrt();
                let s = t * c;
                let app = matrix[p * n + p];
                let aqq = matrix[q * n + q];
                matrix[p * n + p] = app - t * apq;
                matrix[q * n + q] = aqq + t * apq;
                matrix[p * n + q] = 0.0;
                matrix[q * n + p] = 0.0;
                for r in 0..n {
                    if r != p && r != q {
                        let arp = matrix[r * n + p];
                        let arq = matrix[r * n + q];
                        matrix[r * n + p] = c * arp - s * arq;
                        matrix[p * n + r] = matrix[r * n + p];
                        matrix[r * n + q] = s * arp + c * arq;
                        matrix[q * n + r] = matrix[r * n + q];
                    }
                    let vrp = vectors[r * n + p];
                    let vrq = vectors[r * n + q];
                    vectors[r * n + p] = c * vrp - s * vrq;
                    vectors[r * n + q] = s * vrp + c * vrq;
                }
            }
        }
        if !changed {
            return Ok(((0..n).map(|i| matrix[i * n + i]).collect(), vectors));
        }
    }
    Err(PCAError::EigensolverDidNotConverge)
}
