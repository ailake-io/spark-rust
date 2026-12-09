//! Local binomial logistic regression over Spark ML vectors.
//!
//! The trainer uses batch L-BFGS with a backtracking Armijo line search and
//! optional L2 regularization. It does not implement Spark's DataFrame
//! estimator, standardization, elastic net/L1, multinomial family, persistence,
//! or Spark's distributed aggregation and solver behavior.

use crate::{MlVector, SparseVector};
use std::fmt;

const LBFGS_MEMORY: usize = 10;
const MAX_LINE_SEARCH: usize = 50;

/// Configuration for the local binomial logistic-regression core.
#[derive(Clone, Debug, PartialEq)]
pub struct LogisticRegressionConfig {
    reg_param: f64,
    max_iter: usize,
    tol: f64,
    fit_intercept: bool,
    threshold: f64,
}

impl Default for LogisticRegressionConfig {
    fn default() -> Self {
        Self {
            reg_param: 0.0,
            max_iter: 100,
            tol: 1e-6,
            fit_intercept: true,
            threshold: 0.5,
        }
    }
}

impl LogisticRegressionConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_reg_param(mut self, reg_param: f64) -> Result<Self, LogisticRegressionError> {
        if !reg_param.is_finite() || reg_param < 0.0 {
            return Err(LogisticRegressionError::InvalidRegParam(reg_param));
        }
        self.reg_param = reg_param;
        Ok(self)
    }

    pub fn with_max_iter(mut self, max_iter: usize) -> Result<Self, LogisticRegressionError> {
        if max_iter == 0 {
            return Err(LogisticRegressionError::InvalidMaxIter);
        }
        self.max_iter = max_iter;
        Ok(self)
    }

    pub fn with_tolerance(mut self, tol: f64) -> Result<Self, LogisticRegressionError> {
        if !tol.is_finite() || tol <= 0.0 {
            return Err(LogisticRegressionError::InvalidTolerance(tol));
        }
        self.tol = tol;
        Ok(self)
    }

    pub fn with_fit_intercept(mut self, fit_intercept: bool) -> Self {
        self.fit_intercept = fit_intercept;
        self
    }

    pub fn with_threshold(mut self, threshold: f64) -> Result<Self, LogisticRegressionError> {
        if !threshold.is_finite() || !(0.0..=1.0).contains(&threshold) {
            return Err(LogisticRegressionError::InvalidThreshold(threshold));
        }
        self.threshold = threshold;
        Ok(self)
    }

    pub fn reg_param(&self) -> f64 {
        self.reg_param
    }

    pub fn max_iter(&self) -> usize {
        self.max_iter
    }

    pub fn tolerance(&self) -> f64 {
        self.tol
    }

    pub fn fit_intercept(&self) -> bool {
        self.fit_intercept
    }

    pub fn threshold(&self) -> f64 {
        self.threshold
    }
}

/// Errors from the local logistic-regression trainer and model.
#[derive(Clone, Debug, PartialEq)]
pub enum LogisticRegressionError {
    EmptyInput,
    LabelCountMismatch {
        samples: usize,
        labels: usize,
    },
    WeightCountMismatch {
        samples: usize,
        weights: usize,
    },
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    NonFiniteFeature {
        sample: usize,
        index: usize,
    },
    InvalidLabel {
        sample: usize,
        label: f64,
    },
    InvalidWeight {
        sample: usize,
        weight: f64,
    },
    ZeroTotalWeight,
    InvalidRegParam(f64),
    InvalidMaxIter,
    InvalidTolerance(f64),
    InvalidThreshold(f64),
    NumericalFailure,
}

impl fmt::Display for LogisticRegressionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "LogisticRegression requires at least one sample"),
            Self::LabelCountMismatch { samples, labels } => {
                write!(f, "received {samples} samples but {labels} labels")
            }
            Self::WeightCountMismatch { samples, weights } => {
                write!(f, "received {samples} samples but {weights} weights")
            }
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::NonFiniteFeature { sample, index } => {
                write!(f, "feature {index} in sample {sample} is not finite")
            }
            Self::InvalidLabel { sample, label } => {
                write!(f, "label {label} in sample {sample} is not 0.0 or 1.0")
            }
            Self::InvalidWeight { sample, weight } => write!(
                f,
                "weight {weight} in sample {sample} is not finite and non-negative"
            ),
            Self::ZeroTotalWeight => write!(f, "sum of sample weights must be positive"),
            Self::InvalidRegParam(value) => {
                write!(f, "regParam must be finite and non-negative, got {value}")
            }
            Self::InvalidMaxIter => write!(f, "maxIter must be greater than zero"),
            Self::InvalidTolerance(value) => {
                write!(f, "tol must be finite and positive, got {value}")
            }
            Self::InvalidThreshold(value) => {
                write!(f, "threshold must be finite and in [0, 1], got {value}")
            }
            Self::NumericalFailure => write!(f, "logistic-regression optimization diverged"),
        }
    }
}

impl std::error::Error for LogisticRegressionError {}

/// Local batch binomial logistic-regression trainer.
pub struct LogisticRegression;

impl LogisticRegression {
    /// Fits a binary model from dense or sparse feature vectors.
    ///
    /// Labels must be exactly `0.0` or `1.0`; all features and optional weights
    /// must be finite, and weights must be non-negative. The L2 penalty is
    /// normalized by total sample weight and is not applied to the intercept.
    pub fn fit(
        samples: &[MlVector],
        labels: &[f64],
        weights: Option<&[f64]>,
        config: LogisticRegressionConfig,
    ) -> Result<LogisticRegressionModel, LogisticRegressionError> {
        validate_inputs(samples, labels, weights, &config)?;
        let feature_count = samples[0].size();
        let weight_sum = weights.map_or(samples.len() as f64, |values| values.iter().sum());
        if !weight_sum.is_finite() || weight_sum <= 0.0 {
            return Err(LogisticRegressionError::ZeroTotalWeight);
        }

        let positive_weight = samples
            .iter()
            .enumerate()
            .filter(|(index, _)| labels[*index] == 1.0)
            .map(|(index, _)| weights.map_or(1.0, |values| values[index]))
            .sum::<f64>();
        if positive_weight == 0.0 || positive_weight == weight_sum {
            if config.fit_intercept {
                return Ok(LogisticRegressionModel {
                    coefficients: vec![0.0; feature_count],
                    intercept: if positive_weight == 0.0 {
                        f64::NEG_INFINITY
                    } else {
                        f64::INFINITY
                    },
                    threshold: config.threshold,
                    iterations: 0,
                    converged: true,
                });
            }
        }

        let parameter_count = feature_count + usize::from(config.fit_intercept);
        let intercept_index = config.fit_intercept.then_some(feature_count);
        let mut parameters = vec![0.0; parameter_count];
        if let Some(intercept) = intercept_index {
            let negative_weight = weight_sum - positive_weight;
            parameters[intercept] = (positive_weight / negative_weight).ln();
        }

        let (mut objective, mut gradient) = objective_and_gradient(
            samples,
            labels,
            weights,
            weight_sum,
            config.reg_param,
            intercept_index,
            &parameters,
        )?;
        let mut history = Vec::<(Vec<f64>, Vec<f64>, f64)>::new();
        let mut converged =
            gradient_norm(&gradient) <= config.tol * parameter_norm(&parameters).max(1.0);
        let mut iterations = 0;

        while !converged && iterations < config.max_iter {
            let mut direction = lbfgs_direction(&gradient, &history);
            let directional_derivative = dot(&gradient, &direction);
            if !directional_derivative.is_finite() || directional_derivative >= 0.0 {
                direction = gradient.iter().map(|value| -value).collect();
            }

            let descent = dot(&gradient, &direction);
            let mut step = 1.0;
            let mut candidate = None;
            for _ in 0..MAX_LINE_SEARCH {
                let trial = parameters
                    .iter()
                    .zip(&direction)
                    .map(|(parameter, delta)| parameter + step * delta)
                    .collect::<Vec<_>>();
                match objective_and_gradient(
                    samples,
                    labels,
                    weights,
                    weight_sum,
                    config.reg_param,
                    intercept_index,
                    &trial,
                ) {
                    Ok((trial_objective, trial_gradient))
                        if trial_objective <= objective + 1e-4 * step * descent =>
                    {
                        candidate = Some((trial, trial_objective, trial_gradient));
                        break;
                    }
                    _ => step *= 0.5,
                }
            }

            let Some((next_parameters, next_objective, next_gradient)) = candidate else {
                break;
            };
            let s = subtract(&next_parameters, &parameters);
            let y = subtract(&next_gradient, &gradient);
            let sy = dot(&s, &y);
            if sy > 0.0 && sy.is_finite() {
                if history.len() == LBFGS_MEMORY {
                    history.remove(0);
                }
                history.push((s, y, 1.0 / sy));
            }
            parameters = next_parameters;
            objective = next_objective;
            gradient = next_gradient;
            iterations += 1;
            converged =
                gradient_norm(&gradient) <= config.tol * parameter_norm(&parameters).max(1.0);
        }

        if parameters.iter().any(|parameter| !parameter.is_finite()) {
            return Err(LogisticRegressionError::NumericalFailure);
        }
        let intercept = intercept_index.map_or(0.0, |index| parameters[index]);
        Ok(LogisticRegressionModel {
            coefficients: parameters[..feature_count].to_vec(),
            intercept,
            threshold: config.threshold,
            iterations,
            converged,
        })
    }
}

/// Fitted local binomial model with class-1 probabilities and thresholded labels.
#[derive(Clone, Debug, PartialEq)]
pub struct LogisticRegressionModel {
    coefficients: Vec<f64>,
    intercept: f64,
    threshold: f64,
    iterations: usize,
    converged: bool,
}

impl LogisticRegressionModel {
    pub fn coefficients(&self) -> &[f64] {
        &self.coefficients
    }

    pub fn intercept(&self) -> f64 {
        self.intercept
    }

    pub fn threshold(&self) -> f64 {
        self.threshold
    }

    pub fn iterations(&self) -> usize {
        self.iterations
    }

    pub fn converged(&self) -> bool {
        self.converged
    }

    pub fn predict_probability(&self, vector: &MlVector) -> Result<f64, LogisticRegressionError> {
        if vector.size() != self.coefficients.len() {
            return Err(LogisticRegressionError::DimensionMismatch {
                sample: 0,
                expected: self.coefficients.len(),
                actual: vector.size(),
            });
        }
        validate_vector(vector, 0)?;
        let margin = dot_vector(vector, &self.coefficients) + self.intercept;
        Ok(sigmoid(margin))
    }

    /// Returns `[P(class 0), P(class 1)]`.
    pub fn predict_proba(&self, vector: &MlVector) -> Result<Vec<f64>, LogisticRegressionError> {
        let positive = self.predict_probability(vector)?;
        Ok(vec![1.0 - positive, positive])
    }

    /// Returns numeric class label `0.0` or `1.0`; equality with the threshold
    /// predicts class 0, matching Spark's strict probability comparison.
    pub fn predict(&self, vector: &MlVector) -> Result<f64, LogisticRegressionError> {
        Ok(if self.predict_probability(vector)? > self.threshold {
            1.0
        } else {
            0.0
        })
    }
}

fn validate_inputs(
    samples: &[MlVector],
    labels: &[f64],
    weights: Option<&[f64]>,
    config: &LogisticRegressionConfig,
) -> Result<(), LogisticRegressionError> {
    if samples.is_empty() {
        return Err(LogisticRegressionError::EmptyInput);
    }
    if samples.len() != labels.len() {
        return Err(LogisticRegressionError::LabelCountMismatch {
            samples: samples.len(),
            labels: labels.len(),
        });
    }
    if let Some(weights) = weights {
        if weights.len() != samples.len() {
            return Err(LogisticRegressionError::WeightCountMismatch {
                samples: samples.len(),
                weights: weights.len(),
            });
        }
    }
    if !config.reg_param.is_finite() || config.reg_param < 0.0 {
        return Err(LogisticRegressionError::InvalidRegParam(config.reg_param));
    }
    if config.max_iter == 0 {
        return Err(LogisticRegressionError::InvalidMaxIter);
    }
    if !config.tol.is_finite() || config.tol <= 0.0 {
        return Err(LogisticRegressionError::InvalidTolerance(config.tol));
    }
    if !config.threshold.is_finite() || !(0.0..=1.0).contains(&config.threshold) {
        return Err(LogisticRegressionError::InvalidThreshold(config.threshold));
    }
    let expected = samples[0].size();
    for (sample, vector) in samples.iter().enumerate() {
        if vector.size() != expected {
            return Err(LogisticRegressionError::DimensionMismatch {
                sample,
                expected,
                actual: vector.size(),
            });
        }
        validate_vector(vector, sample)?;
        if labels[sample] != 0.0 && labels[sample] != 1.0 {
            return Err(LogisticRegressionError::InvalidLabel {
                sample,
                label: labels[sample],
            });
        }
        if let Some(weights) = weights {
            if !weights[sample].is_finite() || weights[sample] < 0.0 {
                return Err(LogisticRegressionError::InvalidWeight {
                    sample,
                    weight: weights[sample],
                });
            }
        }
    }
    Ok(())
}

fn validate_vector(vector: &MlVector, sample: usize) -> Result<(), LogisticRegressionError> {
    let values = match vector {
        MlVector::Dense(values) => values.as_slice(),
        MlVector::Sparse(vector) => vector.values.as_slice(),
    };
    if let Some(index) = values.iter().position(|value| !value.is_finite()) {
        let index = match vector {
            MlVector::Dense(_) => index,
            MlVector::Sparse(vector) => vector.indices[index],
        };
        return Err(LogisticRegressionError::NonFiniteFeature { sample, index });
    }
    Ok(())
}

fn dot_vector(vector: &MlVector, coefficients: &[f64]) -> f64 {
    match vector {
        MlVector::Dense(values) => values.iter().zip(coefficients).map(|(x, w)| x * w).sum(),
        MlVector::Sparse(vector) => sparse_dot(vector, coefficients),
    }
}

fn sparse_dot(vector: &SparseVector, coefficients: &[f64]) -> f64 {
    vector
        .indices
        .iter()
        .zip(&vector.values)
        .map(|(&index, value)| coefficients[index] * value)
        .sum()
}

fn add_scaled_vector(vector: &MlVector, scale: f64, gradient: &mut [f64]) {
    match vector {
        MlVector::Dense(values) => {
            for (gradient, value) in gradient.iter_mut().zip(values) {
                *gradient += scale * value;
            }
        }
        MlVector::Sparse(vector) => {
            for (&index, value) in vector.indices.iter().zip(&vector.values) {
                gradient[index] += scale * value;
            }
        }
    }
}

fn objective_and_gradient(
    samples: &[MlVector],
    labels: &[f64],
    weights: Option<&[f64]>,
    weight_sum: f64,
    reg_param: f64,
    intercept_index: Option<usize>,
    parameters: &[f64],
) -> Result<(f64, Vec<f64>), LogisticRegressionError> {
    let feature_count = samples[0].size();
    let coefficients = &parameters[..feature_count];
    let mut objective = 0.0;
    let mut gradient = vec![0.0; parameters.len()];
    for sample in 0..samples.len() {
        let weight = weights.map_or(1.0, |values| values[sample]);
        if weight == 0.0 {
            continue;
        }
        let margin = dot_vector(&samples[sample], coefficients)
            + intercept_index.map_or(0.0, |index| parameters[index]);
        let probability = sigmoid(margin);
        let loss = if margin >= 0.0 {
            margin + (-margin).exp().ln_1p() - labels[sample] * margin
        } else {
            (-margin).exp().ln_1p() - labels[sample] * margin
        };
        objective += weight * loss / weight_sum;
        let residual = weight * (probability - labels[sample]) / weight_sum;
        add_scaled_vector(&samples[sample], residual, &mut gradient[..feature_count]);
        if let Some(index) = intercept_index {
            gradient[index] += residual;
        }
    }
    for index in 0..feature_count {
        objective += 0.5 * reg_param * coefficients[index] * coefficients[index];
        gradient[index] += reg_param * coefficients[index];
    }
    if !objective.is_finite() || gradient.iter().any(|value| !value.is_finite()) {
        return Err(LogisticRegressionError::NumericalFailure);
    }
    Ok((objective, gradient))
}

fn sigmoid(value: f64) -> f64 {
    if value >= 0.0 {
        1.0 / (1.0 + (-value).exp())
    } else {
        let exp = value.exp();
        exp / (1.0 + exp)
    }
}

fn lbfgs_direction(gradient: &[f64], history: &[(Vec<f64>, Vec<f64>, f64)]) -> Vec<f64> {
    if history.is_empty() {
        return gradient.iter().map(|value| -value).collect();
    }
    let mut q = gradient.to_vec();
    let mut alphas = Vec::with_capacity(history.len());
    for (s, y, rho) in history.iter().rev() {
        let alpha = rho * dot(s, &q);
        alphas.push(alpha);
        for (q, y) in q.iter_mut().zip(y) {
            *q -= alpha * y;
        }
    }
    let (last_s, last_y, _) = history.last().expect("history is not empty");
    let yy = dot(last_y, last_y);
    let gamma = if yy > 0.0 {
        dot(last_s, last_y) / yy
    } else {
        1.0
    };
    let mut r = q.into_iter().map(|value| gamma * value).collect::<Vec<_>>();
    for ((s, y, rho), alpha) in history.iter().zip(alphas.iter().rev()) {
        let beta = rho * dot(y, &r);
        for (r, s) in r.iter_mut().zip(s) {
            *r += s * (alpha - beta);
        }
    }
    r.into_iter().map(|value| -value).collect()
}

fn dot(left: &[f64], right: &[f64]) -> f64 {
    left.iter()
        .zip(right)
        .map(|(left, right)| left * right)
        .sum()
}

fn subtract(left: &[f64], right: &[f64]) -> Vec<f64> {
    left.iter()
        .zip(right)
        .map(|(left, right)| left - right)
        .collect()
}

fn gradient_norm(gradient: &[f64]) -> f64 {
    gradient
        .iter()
        .map(|value| value * value)
        .sum::<f64>()
        .sqrt()
}

fn parameter_norm(parameters: &[f64]) -> f64 {
    parameters
        .iter()
        .map(|value| value * value)
        .sum::<f64>()
        .sqrt()
}
