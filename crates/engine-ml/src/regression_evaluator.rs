//! Local regression metrics corresponding to Spark ML's `RegressionEvaluator`.
//!
//! This is a batch metric core. It does not implement Spark's DataFrame
//! estimator API, schema handling, distributed aggregation, or model
//! persistence.

use std::fmt;

/// Metric selected by Spark ML's `RegressionEvaluator`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegressionMetric {
    MeanAbsoluteError,
    MeanSquaredError,
    RootMeanSquaredError,
    R2,
    ExplainedVariance,
}

/// Metrics computed from one in-memory set of labels and predictions.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RegressionMetrics {
    pub mean_absolute_error: f64,
    pub mean_squared_error: f64,
    pub root_mean_squared_error: f64,
    pub r2: f64,
    pub explained_variance: f64,
}

impl RegressionMetrics {
    /// Compute Spark's principal regression metrics.
    ///
    /// `weights` may be omitted; when present it must contain one finite,
    /// non-negative weight per row. Zero-weight rows do not contribute.
    /// Empty data and all-zero weights are rejected because they have no
    /// meaningful local aggregate.
    pub fn evaluate(
        labels: &[f64],
        predictions: &[f64],
        weights: Option<&[f64]>,
    ) -> Result<Self, RegressionEvaluatorError> {
        if labels.len() != predictions.len() {
            return Err(RegressionEvaluatorError::LengthMismatch {
                labels: labels.len(),
                predictions: predictions.len(),
            });
        }
        if labels.is_empty() {
            return Err(RegressionEvaluatorError::EmptyInput);
        }
        if let Some(weights) = weights {
            if weights.len() != labels.len() {
                return Err(RegressionEvaluatorError::WeightLengthMismatch {
                    rows: labels.len(),
                    weights: weights.len(),
                });
            }
        }

        let mut weight_sum = 0.0;
        let mut label_sum = 0.0;
        let mut absolute_error_sum = 0.0;
        let mut squared_error_sum = 0.0;
        for i in 0..labels.len() {
            let label = labels[i];
            let prediction = predictions[i];
            let weight = weights.map_or(1.0, |values| values[i]);
            if !label.is_finite() {
                return Err(RegressionEvaluatorError::NonFiniteValue {
                    field: "label",
                    row: i,
                });
            }
            if !prediction.is_finite() {
                return Err(RegressionEvaluatorError::NonFiniteValue {
                    field: "prediction",
                    row: i,
                });
            }
            if !weight.is_finite() || weight < 0.0 {
                return Err(RegressionEvaluatorError::InvalidWeight { row: i, weight });
            }
            let error = label - prediction;
            weight_sum += weight;
            label_sum += weight * label;
            absolute_error_sum += weight * error.abs();
            squared_error_sum += weight * error * error;
        }
        if weight_sum == 0.0 {
            return Err(RegressionEvaluatorError::ZeroTotalWeight);
        }

        let label_mean = label_sum / weight_sum;
        let mut total_sum_squares = 0.0;
        let mut explained_sum_squares = 0.0;
        for i in 0..labels.len() {
            let weight = weights.map_or(1.0, |values| values[i]);
            let label_delta = labels[i] - label_mean;
            let prediction_delta = predictions[i] - label_mean;
            total_sum_squares += weight * label_delta * label_delta;
            // Spark's RegressionMetrics defines explained variance around the
            // weighted label mean, not around the prediction mean.
            explained_sum_squares += weight * prediction_delta * prediction_delta;
        }

        let mse = squared_error_sum / weight_sum;
        Ok(Self {
            mean_absolute_error: absolute_error_sum / weight_sum,
            mean_squared_error: mse,
            root_mean_squared_error: mse.sqrt(),
            r2: 1.0 - squared_error_sum / total_sum_squares,
            explained_variance: explained_sum_squares / weight_sum,
        })
    }

    pub fn metric(&self, metric: RegressionMetric) -> f64 {
        match metric {
            RegressionMetric::MeanAbsoluteError => self.mean_absolute_error,
            RegressionMetric::MeanSquaredError => self.mean_squared_error,
            RegressionMetric::RootMeanSquaredError => self.root_mean_squared_error,
            RegressionMetric::R2 => self.r2,
            RegressionMetric::ExplainedVariance => self.explained_variance,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum RegressionEvaluatorError {
    EmptyInput,
    LengthMismatch { labels: usize, predictions: usize },
    WeightLengthMismatch { rows: usize, weights: usize },
    NonFiniteValue { field: &'static str, row: usize },
    InvalidWeight { row: usize, weight: f64 },
    ZeroTotalWeight,
}

impl fmt::Display for RegressionEvaluatorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "regression evaluation requires at least one row"),
            Self::LengthMismatch {
                labels,
                predictions,
            } => write!(
                f,
                "label count ({labels}) differs from prediction count ({predictions})"
            ),
            Self::WeightLengthMismatch { rows, weights } => write!(
                f,
                "row count ({rows}) differs from weight count ({weights})"
            ),
            Self::NonFiniteValue { field, row } => {
                write!(f, "non-finite {field} at row {row}")
            }
            Self::InvalidWeight { row, weight } => {
                write!(
                    f,
                    "invalid weight {weight} at row {row}; expected finite non-negative value"
                )
            }
            Self::ZeroTotalWeight => write!(f, "sum of weights must be positive"),
        }
    }
}

impl std::error::Error for RegressionEvaluatorError {}
