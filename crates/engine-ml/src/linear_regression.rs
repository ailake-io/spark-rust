//! Local batch linear regression over Spark ML dense and sparse vectors.
//!
//! The solver uses incremental Givens QR, so it keeps only an upper-triangular
//! factor rather than a design matrix. L2 regularization is implemented by
//! augmenting the system with diagonal rows; the intercept is not regularized.
//! This is an algorithm core only: Spark's DataFrame API, distributed solvers,
//! elastic net, standardization, bounds, and persistence are not implemented.

use std::fmt;

use crate::MlVector;

/// Upper bound for local normal-system storage (`features^2` f64 values).
/// This protects a notebook from accidental high-dimensional dense fitting.
const MAX_FEATURES: usize = 2048;

/// Local Spark-style linear-regression estimator core.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct LinearRegression {
    fit_intercept: bool,
    reg_param: f64,
}

impl Default for LinearRegression {
    fn default() -> Self {
        Self::new()
    }
}

impl LinearRegression {
    pub fn new() -> Self {
        Self {
            fit_intercept: true,
            reg_param: 0.0,
        }
    }

    pub fn with_fit_intercept(mut self, fit_intercept: bool) -> Self {
        self.fit_intercept = fit_intercept;
        self
    }

    /// Set the local L2 coefficient. `reg_param` must be finite and nonnegative.
    pub fn with_reg_param(mut self, reg_param: f64) -> Result<Self, LinearRegressionError> {
        if !reg_param.is_finite() || reg_param < 0.0 {
            return Err(LinearRegressionError::InvalidRegParam(reg_param));
        }
        self.reg_param = reg_param;
        Ok(self)
    }

    pub fn fit_intercept(&self) -> bool {
        self.fit_intercept
    }

    pub fn reg_param(&self) -> f64 {
        self.reg_param
    }

    /// Fit a local batch of feature vectors and numeric labels.
    ///
    /// Optional weights must be finite and nonnegative. The default objective
    /// is weighted least squares; a positive `reg_param` adds an L2 penalty to
    /// feature coefficients while leaving the intercept unpenalized.
    pub fn fit(
        &self,
        features: &[MlVector],
        labels: &[f64],
        weights: Option<&[f64]>,
    ) -> Result<LinearRegressionModel, LinearRegressionError> {
        if features.is_empty() {
            return Err(LinearRegressionError::EmptyInput);
        }
        if features.len() != labels.len() {
            return Err(LinearRegressionError::LengthMismatch {
                features: features.len(),
                labels: labels.len(),
            });
        }
        if let Some(weights) = weights {
            if weights.len() != features.len() {
                return Err(LinearRegressionError::WeightLengthMismatch {
                    rows: features.len(),
                    weights: weights.len(),
                });
            }
        }
        let feature_count = features[0].size();
        if feature_count > MAX_FEATURES {
            return Err(LinearRegressionError::TooManyFeatures {
                features: feature_count,
                max: MAX_FEATURES,
            });
        }
        let mut dimension = feature_count;
        if self.fit_intercept {
            dimension += 1;
        }
        let mut qr = GivensQr::new(dimension);
        let intercept_index = self.fit_intercept.then_some(feature_count);
        let mut total_weight = 0.0;
        let mut usable_rows = 0usize;

        for row in 0..features.len() {
            let vector = &features[row];
            if vector.size() != feature_count {
                return Err(LinearRegressionError::DimensionMismatch {
                    row,
                    expected: feature_count,
                    actual: vector.size(),
                });
            }
            if !labels[row].is_finite() {
                return Err(LinearRegressionError::NonFiniteValue {
                    field: "label",
                    row,
                    index: None,
                });
            }
            let weight = weights.map_or(1.0, |values| values[row]);
            if !weight.is_finite() || weight < 0.0 {
                return Err(LinearRegressionError::InvalidWeight { row, weight });
            }
            let non_finite_index = match vector {
                MlVector::Dense(values) => values.iter().position(|value| !value.is_finite()),
                MlVector::Sparse(sparse) => sparse
                    .indices()
                    .iter()
                    .zip(sparse.values())
                    .find_map(|(&index, value)| (!value.is_finite()).then_some(index)),
            };
            if let Some(index) = non_finite_index {
                return Err(LinearRegressionError::NonFiniteValue {
                    field: "feature",
                    row,
                    index: Some(index),
                });
            }
            total_weight += weight;
            if weight == 0.0 {
                continue;
            }
            let scale = weight.sqrt();
            let mut design_row = vec![0.0; dimension];
            match vector {
                MlVector::Dense(values) => {
                    for (index, value) in values.iter().enumerate() {
                        design_row[index] = value * scale;
                    }
                }
                MlVector::Sparse(sparse) => {
                    for (&index, &value) in sparse.indices().iter().zip(sparse.values()) {
                        design_row[index] = value * scale;
                    }
                }
            }
            if let Some(intercept) = intercept_index {
                design_row[intercept] = scale;
            }
            let scaled_label = labels[row] * scale;
            if !scaled_label.is_finite() || design_row.iter().any(|value| !value.is_finite()) {
                return Err(LinearRegressionError::NumericalOverflow);
            }
            qr.push_row(&mut design_row, scaled_label);
            usable_rows += 1;
        }

        if !total_weight.is_finite() {
            return Err(LinearRegressionError::WeightSumOverflow);
        }
        if total_weight == 0.0 || usable_rows == 0 {
            return Err(LinearRegressionError::ZeroTotalWeight);
        }

        if self.reg_param > 0.0 {
            let penalty = self.reg_param.sqrt();
            for feature in 0..feature_count {
                let mut row = vec![0.0; dimension];
                row[feature] = penalty;
                qr.push_row(&mut row, 0.0);
            }
        }

        let solution = qr.solve()?;
        if solution.iter().any(|value| !value.is_finite()) {
            return Err(LinearRegressionError::NumericalOverflow);
        }
        let coefficients = solution[..feature_count].to_vec();
        let intercept = intercept_index.map_or(0.0, |index| solution[index]);
        Ok(LinearRegressionModel {
            coefficients,
            intercept,
        })
    }
}

/// Fitted local linear-regression model.
#[derive(Clone, Debug, PartialEq)]
pub struct LinearRegressionModel {
    coefficients: Vec<f64>,
    intercept: f64,
}

impl LinearRegressionModel {
    pub fn coefficients(&self) -> &[f64] {
        &self.coefficients
    }

    pub fn intercept(&self) -> f64 {
        self.intercept
    }

    pub fn predict(&self, features: &MlVector) -> Result<f64, LinearRegressionError> {
        if features.size() != self.coefficients.len() {
            return Err(LinearRegressionError::PredictionDimensionMismatch {
                expected: self.coefficients.len(),
                actual: features.size(),
            });
        }
        for (index, value) in features.values_iter().enumerate() {
            if !value.is_finite() {
                return Err(LinearRegressionError::NonFiniteValue {
                    field: "feature",
                    row: 0,
                    index: Some(index),
                });
            }
        }
        let coefficients = MlVector::Dense(self.coefficients.clone());
        Ok(features.dot(&coefficients)? + self.intercept)
    }
}

/// Errors from the local linear-regression core.
#[derive(Clone, Debug, PartialEq)]
pub enum LinearRegressionError {
    EmptyInput,
    LengthMismatch {
        features: usize,
        labels: usize,
    },
    WeightLengthMismatch {
        rows: usize,
        weights: usize,
    },
    DimensionMismatch {
        row: usize,
        expected: usize,
        actual: usize,
    },
    PredictionDimensionMismatch {
        expected: usize,
        actual: usize,
    },
    NonFiniteValue {
        field: &'static str,
        row: usize,
        index: Option<usize>,
    },
    InvalidWeight {
        row: usize,
        weight: f64,
    },
    InvalidRegParam(f64),
    TooManyFeatures {
        features: usize,
        max: usize,
    },
    ZeroTotalWeight,
    WeightSumOverflow,
    NumericalOverflow,
    SingularSystem {
        pivot: usize,
    },
    Vector(crate::VectorError),
}

impl fmt::Display for LinearRegressionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "linear regression requires at least one row"),
            Self::LengthMismatch { features, labels } => write!(
                f,
                "feature row count ({features}) differs from label count ({labels})"
            ),
            Self::WeightLengthMismatch { rows, weights } => write!(
                f,
                "row count ({rows}) differs from weight count ({weights})"
            ),
            Self::DimensionMismatch {
                row,
                expected,
                actual,
            } => write!(
                f,
                "feature vector at row {row} has dimension {actual}, expected {expected}"
            ),
            Self::PredictionDimensionMismatch { expected, actual } => write!(
                f,
                "prediction vector has dimension {actual}, expected {expected}"
            ),
            Self::NonFiniteValue { field, row, index } => match index {
                Some(index) => write!(f, "non-finite {field} at row {row}, index {index}"),
                None => write!(f, "non-finite {field} at row {row}"),
            },
            Self::InvalidWeight { row, weight } => write!(
                f,
                "invalid weight {weight} at row {row}; expected finite non-negative value"
            ),
            Self::InvalidRegParam(value) => {
                write!(f, "reg_param must be finite and non-negative, got {value}")
            }
            Self::TooManyFeatures { features, max } => write!(
                f,
                "feature dimension {features} exceeds local solver limit {max}"
            ),
            Self::ZeroTotalWeight => write!(f, "sum of weights must be positive"),
            Self::WeightSumOverflow => write!(f, "sum of weights overflowed f64"),
            Self::NumericalOverflow => {
                write!(
                    f,
                    "linear regression intermediate or solution overflowed f64"
                )
            }
            Self::SingularSystem { pivot } => {
                write!(
                    f,
                    "linear regression design is rank deficient at pivot {pivot}"
                )
            }
            Self::Vector(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for LinearRegressionError {}

impl From<crate::VectorError> for LinearRegressionError {
    fn from(error: crate::VectorError) -> Self {
        Self::Vector(error)
    }
}

struct GivensQr {
    r: Vec<Vec<f64>>,
    qty: Vec<f64>,
}

impl GivensQr {
    fn new(dimension: usize) -> Self {
        Self {
            r: vec![vec![0.0; dimension]; dimension],
            qty: vec![0.0; dimension],
        }
    }

    fn push_row(&mut self, row: &mut [f64], mut target: f64) {
        for pivot in 0..self.r.len() {
            let diagonal = self.r[pivot][pivot];
            let value = row[pivot];
            let radius = diagonal.hypot(value);
            if radius == 0.0 {
                continue;
            }
            let cosine = diagonal / radius;
            let sine = value / radius;
            self.r[pivot][pivot] = radius;
            for column in (pivot + 1)..self.r.len() {
                let existing = self.r[pivot][column];
                let incoming = row[column];
                self.r[pivot][column] = cosine * existing + sine * incoming;
                row[column] = -sine * existing + cosine * incoming;
            }
            let existing_target = self.qty[pivot];
            self.qty[pivot] = cosine * existing_target + sine * target;
            target = -sine * existing_target + cosine * target;
            row[pivot] = 0.0;
        }
    }

    fn solve(&self) -> Result<Vec<f64>, LinearRegressionError> {
        let dimension = self.r.len();
        let scale = (0..dimension)
            .map(|index| self.r[index][index].abs())
            .fold(0.0_f64, f64::max);
        let threshold = f64::EPSILON * scale * dimension as f64;
        let mut solution = vec![0.0; dimension];
        for row in (0..dimension).rev() {
            let diagonal = self.r[row][row];
            if !diagonal.is_finite() || diagonal.abs() <= threshold {
                return Err(LinearRegressionError::SingularSystem { pivot: row });
            }
            let known = ((row + 1)..dimension)
                .map(|column| self.r[row][column] * solution[column])
                .sum::<f64>();
            solution[row] = (self.qty[row] - known) / diagonal;
        }
        Ok(solution)
    }
}
