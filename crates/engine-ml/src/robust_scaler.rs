//! Local Rust core for Spark ML `RobustScaler` and `RobustScalerModel`.
//!
//! Fitting uses exact local order statistics. Spark uses distributed
//! Greenwald-Khanna quantile summaries, so large or partitioned datasets may
//! produce slightly different quantiles. DataFrame schema/metadata,
//! distributed fitting, and Spark persistence are outside this core.

use std::fmt;

use crate::{MlVector, SparseVector, VectorError};

/// Local RobustScaler estimator configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct RobustScaler {
    input_col: String,
    output_col: String,
    lower: f64,
    upper: f64,
    relative_error: f64,
    with_centering: bool,
    with_scaling: bool,
}

/// Fitted medians and quantile ranges.
#[derive(Clone, Debug, PartialEq)]
pub struct RobustScalerModel {
    uid: String,
    input_col: String,
    output_col: String,
    lower: f64,
    upper: f64,
    relative_error: f64,
    medians: Vec<f64>,
    ranges: Vec<f64>,
    with_centering: bool,
    with_scaling: bool,
}

/// Errors from RobustScaler configuration, fitting, or transformation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RobustScalerError {
    InvalidQuantileRange,
    InvalidRelativeError,
    EmptyInput,
    NoFeatures,
    EmptyFeature {
        index: usize,
    },
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    TransformDimensionMismatch {
        expected: usize,
        actual: usize,
    },
    InvalidColumnName(&'static str),
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for RobustScalerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidQuantileRange => write!(f, "RobustScaler requires 0 < lower < upper < 1"),
            Self::InvalidRelativeError => write!(
                f,
                "RobustScaler relativeError must be finite and non-negative"
            ),
            Self::EmptyInput => write!(f, "RobustScaler requires at least one input vector"),
            Self::NoFeatures => {
                write!(f, "RobustScaler requires vectors with at least one feature")
            }
            Self::EmptyFeature { index } => write!(
                f,
                "RobustScaler feature {index} has no non-NaN values for quantile calculation"
            ),
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "RobustScaler sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::TransformDimensionMismatch { expected, actual } => write!(
                f,
                "RobustScaler transform vector has dimension {actual}, expected {expected}"
            ),
            Self::InvalidColumnName(param) => {
                write!(f, "RobustScaler {param} must be a non-empty column name")
            }
            Self::Vector(error) => write!(f, "RobustScaler vector operation failed: {error}"),
            Self::Persistence(detail) => {
                write!(f, "RobustScaler persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for RobustScalerError {}

impl From<VectorError> for RobustScalerError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

impl Default for RobustScaler {
    fn default() -> Self {
        Self {
            input_col: String::new(),
            output_col: String::new(),
            lower: 0.25,
            upper: 0.75,
            relative_error: 0.001,
            with_centering: false,
            with_scaling: true,
        }
    }
}

impl RobustScaler {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_input_col(mut self, input_col: impl Into<String>) -> Self {
        self.input_col = input_col.into();
        self
    }

    pub fn with_output_col(mut self, output_col: impl Into<String>) -> Self {
        self.output_col = output_col.into();
        self
    }

    pub fn with_quantile_range(
        mut self,
        lower: f64,
        upper: f64,
    ) -> Result<Self, RobustScalerError> {
        validate_quantile_range(lower, upper)?;
        self.lower = lower;
        self.upper = upper;
        Ok(self)
    }

    pub fn with_relative_error(mut self, relative_error: f64) -> Result<Self, RobustScalerError> {
        if !relative_error.is_finite() || relative_error < 0.0 {
            return Err(RobustScalerError::InvalidRelativeError);
        }
        self.relative_error = relative_error;
        Ok(self)
    }

    pub fn with_centering(mut self, with_centering: bool) -> Self {
        self.with_centering = with_centering;
        self
    }

    pub fn with_scaling(mut self, with_scaling: bool) -> Self {
        self.with_scaling = with_scaling;
        self
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn quantile_range(&self) -> (f64, f64) {
        (self.lower, self.upper)
    }

    /// Spark's default `relativeError` is `0.001`; it is retained in the
    /// configuration for API compatibility. The local fit is exact and does
    /// not use this value to approximate quantiles.
    pub fn relative_error(&self) -> f64 {
        self.relative_error
    }

    pub fn with_centering_enabled(&self) -> bool {
        self.with_centering
    }

    pub fn with_scaling_enabled(&self) -> bool {
        self.with_scaling
    }

    /// Validate column names against a caller-provided schema inventory.
    pub fn validate_columns(
        &self,
        vector_columns: &[&str],
        existing_columns: &[&str],
    ) -> Result<(), RobustScalerError> {
        if self.input_col.is_empty() {
            return Err(RobustScalerError::InvalidColumnName("inputCol"));
        }
        if self.output_col.is_empty() {
            return Err(RobustScalerError::InvalidColumnName("outputCol"));
        }
        if !vector_columns.contains(&self.input_col.as_str()) {
            return Err(RobustScalerError::InvalidColumnName("inputCol"));
        }
        if existing_columns.contains(&self.output_col.as_str()) {
            return Err(RobustScalerError::InvalidColumnName("outputCol"));
        }
        Ok(())
    }

    /// Fit exact local quantiles, ignoring NaN independently for each feature.
    /// Sparse implicit zeros participate in every feature's summary, matching
    /// Spark's vector iteration semantics.
    pub fn fit(&self, vectors: &[MlVector]) -> Result<RobustScalerModel, RobustScalerError> {
        validate_quantile_range(self.lower, self.upper)?;
        let first = vectors.first().ok_or(RobustScalerError::EmptyInput)?;
        let dimension = first.size();
        if dimension == 0 {
            return Err(RobustScalerError::NoFeatures);
        }

        let mut samples = vec![Vec::<f64>::with_capacity(vectors.len()); dimension];
        for (sample, vector) in vectors.iter().enumerate() {
            if vector.size() != dimension {
                return Err(RobustScalerError::DimensionMismatch {
                    sample,
                    expected: dimension,
                    actual: vector.size(),
                });
            }
            match vector {
                MlVector::Dense(values) => {
                    for (index, &value) in values.iter().enumerate() {
                        if !value.is_nan() {
                            samples[index].push(value);
                        }
                    }
                }
                MlVector::Sparse(sparse) => {
                    let mut active = 0;
                    for (index, feature_samples) in samples.iter_mut().enumerate() {
                        let value = if sparse.indices().get(active) == Some(&index) {
                            let value = sparse.values()[active];
                            active += 1;
                            value
                        } else {
                            0.0
                        };
                        if !value.is_nan() {
                            feature_samples.push(value);
                        }
                    }
                }
            }
        }

        let mut medians = Vec::with_capacity(dimension);
        let mut ranges = Vec::with_capacity(dimension);
        for (index, values) in samples.iter_mut().enumerate() {
            if values.is_empty() {
                return Err(RobustScalerError::EmptyFeature { index });
            }
            values.sort_by(f64::total_cmp);
            let lower = exact_quantile(values, self.lower);
            let upper = exact_quantile(values, self.upper);
            medians.push(exact_quantile(values, 0.5));
            ranges.push(upper - lower);
        }

        Ok(RobustScalerModel {
            uid: crate::string_indexer::generate_ml_uid("RobustScaler"),
            input_col: self.input_col.clone(),
            output_col: self.output_col.clone(),
            lower: self.lower,
            upper: self.upper,
            relative_error: self.relative_error,
            medians,
            ranges,
            with_centering: self.with_centering,
            with_scaling: self.with_scaling,
        })
    }
}

impl RobustScalerModel {
    pub fn uid(&self) -> &str {
        &self.uid
    }

    /// Write in Spark 4.3.0's `RobustScalerModel` layout.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), RobustScalerError> {
        let default_output = format!("{}__output", self.uid);
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "inputCol".to_string(),
            serde_json::Value::String(self.input_col.clone()),
        );
        if self.output_col != default_output {
            param_map.insert(
                "outputCol".to_string(),
                serde_json::Value::String(self.output_col.clone()),
            );
        }
        if self.with_centering {
            param_map.insert("withCentering".to_string(), serde_json::Value::Bool(true));
        }
        if !self.with_scaling {
            param_map.insert("withScaling".to_string(), serde_json::Value::Bool(false));
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert("lower".to_string(), serde_json::json!(self.lower));
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        default_map.insert(
            "relativeError".to_string(),
            serde_json::json!(self.relative_error),
        );
        default_map.insert("upper".to_string(), serde_json::json!(self.upper));
        default_map.insert("withCentering".to_string(), serde_json::Value::Bool(false));
        default_map.insert("withScaling".to_string(), serde_json::Value::Bool(true));
        crate::spark_ml_write_model(
            path.as_ref(),
            "org.apache.spark.ml.feature.RobustScalerModel",
            &self.uid,
            param_map,
            default_map,
            &[
                ("range", self.ranges.as_slice()),
                ("median", self.medians.as_slice()),
            ],
        )
        .map_err(RobustScalerError::Persistence)
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, RobustScalerError> {
        let (uid, params, vectors) = crate::spark_ml_load_model(
            path.as_ref(),
            "org.apache.spark.ml.feature.RobustScalerModel",
        )
        .map_err(RobustScalerError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let number =
            |key: &str, default: f64| params.get(key).and_then(|v| v.as_f64()).unwrap_or(default);
        let flag = |key: &str, default: bool| {
            params
                .get(key)
                .and_then(|value| value.as_bool())
                .unwrap_or(default)
        };
        let find = |name: &str| {
            vectors
                .iter()
                .find(|(column, _)| column == name)
                .map(|(_, values)| values.clone())
                .ok_or_else(|| {
                    RobustScalerError::Persistence(format!("missing {name} column in model data"))
                })
        };
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("RobustScaler")
            } else {
                uid
            },
            input_col: text("inputCol").unwrap_or_else(|| "features".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "scaled".to_string()),
            lower: number("lower", 0.25),
            upper: number("upper", 0.75),
            relative_error: number("relativeError", 0.001),
            medians: find("median")?,
            ranges: find("range")?,
            with_centering: flag("withCentering", false),
            with_scaling: flag("withScaling", true),
        })
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn medians(&self) -> &[f64] {
        &self.medians
    }

    pub fn ranges(&self) -> &[f64] {
        &self.ranges
    }

    pub fn quantile_range(&self) -> (f64, f64) {
        (self.lower, self.upper)
    }

    pub fn relative_error(&self) -> f64 {
        self.relative_error
    }

    pub fn with_centering_enabled(&self) -> bool {
        self.with_centering
    }

    pub fn with_scaling_enabled(&self) -> bool {
        self.with_scaling
    }

    /// Apply median centering and quantile-range scaling.
    /// Centering always returns dense output; without centering, sparse input
    /// remains sparse. A zero quantile range uses Spark's zero scale factor.
    pub fn transform(&self, vector: &MlVector) -> Result<MlVector, RobustScalerError> {
        if vector.size() != self.medians.len() {
            return Err(RobustScalerError::TransformDimensionMismatch {
                expected: self.medians.len(),
                actual: vector.size(),
            });
        }

        if self.with_centering {
            let values = vector
                .to_dense()
                .into_iter()
                .enumerate()
                .map(|(index, value)| {
                    let centered = value - self.medians[index];
                    if self.with_scaling {
                        centered * scale_for_range(self.ranges[index])
                    } else {
                        centered
                    }
                })
                .collect();
            return Ok(MlVector::Dense(values));
        }

        if !self.with_scaling {
            return Ok(vector.clone());
        }

        match vector {
            MlVector::Dense(values) => Ok(MlVector::Dense(
                values
                    .iter()
                    .enumerate()
                    .map(|(index, value)| value * scale_for_range(self.ranges[index]))
                    .collect(),
            )),
            MlVector::Sparse(sparse) => {
                let values = sparse
                    .indices()
                    .iter()
                    .zip(sparse.values())
                    .map(|(&index, &value)| value * scale_for_range(self.ranges[index]))
                    .collect();
                Ok(MlVector::Sparse(SparseVector::new(
                    sparse.size(),
                    sparse.indices().to_vec(),
                    values,
                )?))
            }
        }
    }
}

fn validate_quantile_range(lower: f64, upper: f64) -> Result<(), RobustScalerError> {
    if !lower.is_finite() || !upper.is_finite() || lower <= 0.0 || upper >= 1.0 || lower >= upper {
        return Err(RobustScalerError::InvalidQuantileRange);
    }
    Ok(())
}

/// Spark's QuantileSummaries uses `ceil(percentile * count)` as the target
/// rank; exact sorted observations use the corresponding one-based rank.
fn exact_quantile(sorted_values: &[f64], percentile: f64) -> f64 {
    let rank = (percentile * sorted_values.len() as f64).ceil() as usize;
    sorted_values[rank.saturating_sub(1).min(sorted_values.len() - 1)]
}

fn scale_for_range(range: f64) -> f64 {
    if range == 0.0 { 0.0 } else { 1.0 / range }
}
