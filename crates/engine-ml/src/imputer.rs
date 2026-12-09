//! Local Rust core for Spark ML feature imputation.
//!
//! Each vector coordinate is treated as one numeric input column. This is an
//! algorithm core only: Spark's DataFrame Estimator/Model parameters, schema
//! validation, nullable scalar columns and persistence are not implemented.

use crate::{MlVector, SparseVector};
use std::fmt;

/// Spark ML Imputer strategies supported by the local core.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ImputationStrategy {
    /// Replace missing values with the arithmetic mean of observed values.
    #[default]
    Mean,
    /// Replace missing values with the lower observed median.
    Median,
    /// Replace missing values with the most frequent value; ties select the smallest.
    Mode,
}

/// Errors from local imputer configuration, fitting, or transformation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ImputerError {
    EmptyInput,
    NoFeatures,
    InvalidRelativeError,
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    FeatureAllMissing {
        feature: usize,
    },
}

impl fmt::Display for ImputerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "Imputer requires at least one input vector"),
            Self::NoFeatures => write!(f, "Imputer requires at least one feature"),
            Self::InvalidRelativeError => {
                write!(f, "Imputer relative_error must be in the range [0, 1]")
            }
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "Imputer sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::FeatureAllMissing { feature } => write!(
                f,
                "Imputer surrogate cannot be computed: feature {feature} is entirely missing"
            ),
        }
    }
}

impl std::error::Error for ImputerError {}

/// Configuration for the JVM-independent Imputer algorithm core.
#[derive(Clone, Debug, PartialEq)]
pub struct Imputer {
    strategy: ImputationStrategy,
    missing_value: f64,
    relative_error: f64,
}

impl Default for Imputer {
    fn default() -> Self {
        Self {
            strategy: ImputationStrategy::Mean,
            missing_value: f64::NAN,
            relative_error: 0.001,
        }
    }
}

impl Imputer {
    /// Create an Imputer with Spark's default missing marker and relative error.
    pub fn new(strategy: ImputationStrategy) -> Self {
        Self {
            strategy,
            ..Self::default()
        }
    }

    /// Set the value marker used by the fitted model during transformation.
    /// Fitting filters all NaNs regardless of this value; transformation only
    /// replaces NaN when this marker is also NaN.
    pub fn with_missing_value(mut self, missing_value: f64) -> Self {
        self.missing_value = missing_value;
        self
    }

    /// Set the requested median rank error. This local implementation computes
    /// an exact order statistic, which satisfies any valid rank-error bound.
    pub fn with_relative_error(mut self, relative_error: f64) -> Result<Self, ImputerError> {
        if !relative_error.is_finite() || !(0.0..=1.0).contains(&relative_error) {
            return Err(ImputerError::InvalidRelativeError);
        }
        self.relative_error = relative_error;
        Ok(self)
    }

    pub fn strategy(&self) -> ImputationStrategy {
        self.strategy
    }

    pub fn missing_value(&self) -> f64 {
        self.missing_value
    }

    pub fn relative_error(&self) -> f64 {
        self.relative_error
    }

    /// Fit one surrogate value per vector feature.
    ///
    /// The input vectors may be dense or sparse and must all have equal size.
    /// Implicit sparse zeros are observed values unless zero is the configured
    /// missing marker.
    pub fn fit(&self, samples: &[MlVector]) -> Result<ImputerModel, ImputerError> {
        if samples.is_empty() {
            return Err(ImputerError::EmptyInput);
        }
        if !self.relative_error.is_finite() || !(0.0..=1.0).contains(&self.relative_error) {
            return Err(ImputerError::InvalidRelativeError);
        }
        let feature_count = samples[0].size();
        if feature_count == 0 {
            return Err(ImputerError::NoFeatures);
        }

        let mut observed_by_feature = vec![Vec::with_capacity(samples.len()); feature_count];
        for (sample_index, sample) in samples.iter().enumerate() {
            if sample.size() != feature_count {
                return Err(ImputerError::DimensionMismatch {
                    sample: sample_index,
                    expected: feature_count,
                    actual: sample.size(),
                });
            }
            for (feature, value) in sample.to_dense().into_iter().enumerate() {
                if !self.is_missing_for_fit(value) {
                    // Treat signed zero as a single numeric value, as Spark's
                    // equality/grouping operations do for DoubleType values.
                    observed_by_feature[feature].push(if value == 0.0 { 0.0 } else { value });
                }
            }
        }

        let surrogates = observed_by_feature
            .into_iter()
            .enumerate()
            .map(|(feature, mut values)| {
                if values.is_empty() {
                    return Err(ImputerError::FeatureAllMissing { feature });
                }
                let surrogate = match self.strategy {
                    ImputationStrategy::Mean => values.iter().sum::<f64>() / values.len() as f64,
                    ImputationStrategy::Median => {
                        values.sort_by(f64::total_cmp);
                        // Spark's approximate median is an observed value, not
                        // the arithmetic mean of the two middle observations.
                        values[(values.len() - 1) / 2]
                    }
                    ImputationStrategy::Mode => mode(&mut values),
                };
                Ok(surrogate)
            })
            .collect::<Result<Vec<_>, _>>()?;

        Ok(ImputerModel {
            strategy: self.strategy,
            missing_value: self.missing_value,
            relative_error: self.relative_error,
            surrogates,
        })
    }

    fn is_missing_for_fit(&self, value: f64) -> bool {
        value.is_nan() || value == self.missing_value
    }
}

/// Fitted per-feature replacement values and a local vector transformer.
#[derive(Clone, Debug, PartialEq)]
pub struct ImputerModel {
    strategy: ImputationStrategy,
    missing_value: f64,
    relative_error: f64,
    surrogates: Vec<f64>,
}

impl ImputerModel {
    pub fn strategy(&self) -> ImputationStrategy {
        self.strategy
    }

    pub fn missing_value(&self) -> f64 {
        self.missing_value
    }

    pub fn relative_error(&self) -> f64 {
        self.relative_error
    }

    pub fn surrogates(&self) -> &[f64] {
        &self.surrogates
    }

    /// Transform a dense or sparse vector while preserving its representation.
    pub fn transform(&self, vector: &MlVector) -> Result<MlVector, ImputerError> {
        if vector.size() != self.surrogates.len() {
            return Err(ImputerError::DimensionMismatch {
                sample: 0,
                expected: self.surrogates.len(),
                actual: vector.size(),
            });
        }
        match vector {
            MlVector::Dense(values) => Ok(MlVector::Dense(
                values
                    .iter()
                    .enumerate()
                    .map(|(index, &value)| {
                        if self.matches_missing_value(value) {
                            self.surrogates[index]
                        } else {
                            value
                        }
                    })
                    .collect(),
            )),
            MlVector::Sparse(sparse) => self.transform_sparse(sparse),
        }
    }

    pub fn transform_all(&self, vectors: &[MlVector]) -> Result<Vec<MlVector>, ImputerError> {
        vectors
            .iter()
            .map(|vector| self.transform(vector))
            .collect()
    }

    fn matches_missing_value(&self, value: f64) -> bool {
        if self.missing_value.is_nan() {
            value.is_nan()
        } else {
            value == self.missing_value
        }
    }

    fn transform_sparse(&self, sparse: &SparseVector) -> Result<MlVector, ImputerError> {
        let mut indices = Vec::with_capacity(sparse.indices().len());
        let mut values = Vec::with_capacity(sparse.values().len());

        if self.missing_value == 0.0 {
            // Every implicit zero is missing; materialize only nonzero output
            // values into a canonical sparse vector.
            let mut active_index = 0;
            for feature in 0..sparse.size() {
                let value = if sparse.indices().get(active_index) == Some(&feature) {
                    let value = sparse.values()[active_index];
                    active_index += 1;
                    value
                } else {
                    0.0
                };
                let transformed = if self.matches_missing_value(value) {
                    self.surrogates[feature]
                } else {
                    value
                };
                if transformed != 0.0 {
                    indices.push(feature);
                    values.push(transformed);
                }
            }
        } else {
            // With a nonzero marker, implicit zeros are observed and remain
            // absent. Only stored values can require replacement.
            for (&feature, &value) in sparse.indices().iter().zip(sparse.values()) {
                let transformed = if self.matches_missing_value(value) {
                    self.surrogates[feature]
                } else {
                    value
                };
                if transformed != 0.0 {
                    indices.push(feature);
                    values.push(transformed);
                }
            }
        }
        Ok(MlVector::sparse(sparse.size(), indices, values)
            .expect("Imputer emits sorted, in-bounds sparse coordinates"))
    }
}

fn mode(values: &mut [f64]) -> f64 {
    values.sort_by(f64::total_cmp);
    let mut best_value = values[0];
    let mut best_count = 0;
    let mut index = 0;
    while index < values.len() {
        let value = values[index];
        let mut end = index + 1;
        while end < values.len() && values[end] == value {
            end += 1;
        }
        let count = end - index;
        if count > best_count {
            best_value = value;
            best_count = count;
        }
        // Values are sorted ascending; retaining the earlier value selects the
        // smallest mode in the event of a tie, matching Spark 4.3.0.
        index = end;
    }
    best_value
}
