//! Local Rust core for Spark ML's MaxAbsScaler.
//!
//! Fits per-coordinate maximum absolute values over local `MlVector` inputs
//! and scales dense or sparse vectors into `[-1, 1]` without centering. This
//! does not implement Spark's DataFrame Estimator/Model, schema metadata,
//! pipeline API, or persistence format.

use crate::{MlVector, SparseVector, VectorError};
use std::fmt;

/// Errors from local MaxAbsScaler fitting or transformation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MaxAbsScalerError {
    EmptyInput,
    NoFeatures,
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    InvalidColumnName(&'static str),
    InvalidStatistics,
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for MaxAbsScalerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "MaxAbsScaler requires at least one input vector"),
            Self::NoFeatures => {
                write!(f, "MaxAbsScaler requires vectors with at least one feature")
            }
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "MaxAbsScaler sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::InvalidColumnName(param) => {
                write!(f, "MaxAbsScaler {param} must be a non-empty column name")
            }
            Self::InvalidStatistics => write!(f, "MaxAbsScaler statistics are invalid"),
            Self::Vector(error) => write!(f, "MaxAbsScaler vector operation failed: {error}"),
            Self::Persistence(detail) => write!(f, "MaxAbsScaler persistence failed: {detail}"),
        }
    }
}

impl std::error::Error for MaxAbsScalerError {}

/// Local MaxAbsScaler configuration.
///
/// Spark's DataFrame API has empty `inputCol`/`outputCol` defaults. The local
/// vector core also permits those defaults because it can fit vectors without
/// column names; use [`Self::validate_columns`] before a schema-oriented use.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MaxAbsScaler {
    input_col: String,
    output_col: String,
}

impl MaxAbsScaler {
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

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    /// Validate the column-name portion of Spark's transform schema contract.
    /// `vector_columns` identifies existing fields with Spark VectorUDT type.
    /// The caller remains responsible for appending a non-nullable VectorUDT
    /// output field after this succeeds.
    pub fn validate_columns(
        &self,
        vector_columns: &[&str],
        existing_columns: &[&str],
    ) -> Result<(), MaxAbsScalerError> {
        if self.input_col.is_empty() {
            return Err(MaxAbsScalerError::InvalidColumnName("inputCol"));
        }
        if self.output_col.is_empty() {
            return Err(MaxAbsScalerError::InvalidColumnName("outputCol"));
        }
        if !vector_columns.contains(&self.input_col.as_str()) {
            return Err(MaxAbsScalerError::InvalidColumnName("inputCol"));
        }
        if existing_columns.contains(&self.output_col.as_str()) {
            return Err(MaxAbsScalerError::InvalidColumnName("outputCol"));
        }
        Ok(())
    }

    /// Fit one maximum absolute value per feature.
    ///
    /// Like Spark's `MultivariateOnlineSummarizer`, zero values are implicit
    /// in max/min summaries and NaN values do not update those extrema. Values
    /// are not shifted, so sparse zeros remain zero. Empty input and zero
    /// dimensional vectors are rejected as Spark's summarizer does.
    pub fn fit(&self, vectors: &[MlVector]) -> Result<MaxAbsScalerModel, MaxAbsScalerError> {
        let Some(first) = vectors.first() else {
            return Err(MaxAbsScalerError::EmptyInput);
        };
        let dimension = first.size();
        if dimension == 0 {
            return Err(MaxAbsScalerError::NoFeatures);
        }

        let mut maxima = vec![f64::MIN; dimension];
        let mut minima = vec![f64::MAX; dimension];
        let mut nonzero_counts = vec![0_usize; dimension];

        for (sample, vector) in vectors.iter().enumerate() {
            if vector.size() != dimension {
                return Err(MaxAbsScalerError::DimensionMismatch {
                    sample,
                    expected: dimension,
                    actual: vector.size(),
                });
            }
            let mut observe = |index: usize, value: f64| {
                if value.is_nan() {
                    return;
                }
                if value != 0.0 {
                    nonzero_counts[index] += 1;
                    if maxima[index] < value {
                        maxima[index] = value;
                    }
                    if minima[index] > value {
                        minima[index] = value;
                    }
                }
            };
            match vector {
                MlVector::Dense(values) => {
                    for (index, &value) in values.iter().enumerate() {
                        observe(index, value);
                    }
                }
                MlVector::Sparse(sparse) => {
                    for (&index, &value) in sparse.indices().iter().zip(sparse.values()) {
                        observe(index, value);
                    }
                }
            }
        }

        let count = vectors.len();
        let max_abs = (0..dimension)
            .map(|index| {
                if nonzero_counts[index] < count {
                    maxima[index] = maxima[index].max(0.0);
                    minima[index] = minima[index].min(0.0);
                }
                minima[index].abs().max(maxima[index].abs())
            })
            .collect();

        Ok(MaxAbsScalerModel {
            uid: crate::string_indexer::generate_ml_uid("MaxAbsScaler"),
            max_abs,
            input_col: self.input_col.clone(),
            output_col: self.output_col.clone(),
        })
    }

    /// Build a model from per-coordinate maxima reduced by a distributed query.
    /// Missing coordinates are treated as all-zero dimensions, matching sparse
    /// vector semantics in Spark's online summarizer.
    pub fn fit_from_max_abs(
        &self,
        max_abs: Vec<f64>,
    ) -> Result<MaxAbsScalerModel, MaxAbsScalerError> {
        if max_abs.is_empty() {
            return Err(MaxAbsScalerError::NoFeatures);
        }
        if max_abs.iter().any(|value| value.is_nan() || *value < 0.0) {
            return Err(MaxAbsScalerError::InvalidStatistics);
        }
        Ok(MaxAbsScalerModel {
            uid: crate::string_indexer::generate_ml_uid("MaxAbsScaler"),
            max_abs,
            input_col: self.input_col.clone(),
            output_col: self.output_col.clone(),
        })
    }
}

/// Fitted local MaxAbsScaler statistics and transform parameters.
#[derive(Clone, Debug, PartialEq)]
pub struct MaxAbsScalerModel {
    uid: String,
    max_abs: Vec<f64>,
    input_col: String,
    output_col: String,
}

impl MaxAbsScalerModel {
    pub fn uid(&self) -> &str {
        &self.uid
    }

    /// Write in Spark 4.3.0's `MaxAbsScalerModel` layout.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), MaxAbsScalerError> {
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
        let mut default_map = serde_json::Map::new();
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        crate::spark_ml_write_model(
            path.as_ref(),
            "org.apache.spark.ml.feature.MaxAbsScalerModel",
            &self.uid,
            param_map,
            default_map,
            &[("maxAbs", self.max_abs.as_slice())],
        )
        .map_err(MaxAbsScalerError::Persistence)
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, MaxAbsScalerError> {
        let (uid, params, vectors) = crate::spark_ml_load_model(
            path.as_ref(),
            "org.apache.spark.ml.feature.MaxAbsScalerModel",
        )
        .map_err(MaxAbsScalerError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let max_abs = vectors
            .iter()
            .find(|(column, _)| column == "maxAbs")
            .map(|(_, values)| values.clone())
            .ok_or_else(|| {
                MaxAbsScalerError::Persistence("missing maxAbs column in model data".to_string())
            })?;
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("MaxAbsScaler")
            } else {
                uid
            },
            max_abs,
            input_col: text("inputCol").unwrap_or_else(|| "features".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "scaled".to_string()),
        })
    }

    /// Per-feature maximum absolute value learned by `fit`.
    pub fn max_abs(&self) -> &[f64] {
        &self.max_abs
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn with_input_col(mut self, input_col: impl Into<String>) -> Self {
        self.input_col = input_col.into();
        self
    }

    pub fn with_output_col(mut self, output_col: impl Into<String>) -> Self {
        self.output_col = output_col.into();
        self
    }

    /// Validate the model's column parameters against an Arrow/DataFrame-like
    /// field-name inventory. The caller supplies fields already known to use
    /// VectorUDT and all existing field names separately.
    pub fn validate_transform_columns(
        &self,
        vector_columns: &[&str],
        existing_columns: &[&str],
    ) -> Result<(), MaxAbsScalerError> {
        MaxAbsScaler {
            input_col: self.input_col.clone(),
            output_col: self.output_col.clone(),
        }
        .validate_columns(vector_columns, existing_columns)
    }

    /// Scale one vector, using a multiplier of one for all-zero features as
    /// Spark does. Sparse inputs remain sparse.
    pub fn transform(&self, vector: &MlVector) -> Result<MlVector, MaxAbsScalerError> {
        if vector.size() != self.max_abs.len() {
            return Err(MaxAbsScalerError::DimensionMismatch {
                sample: 0,
                expected: self.max_abs.len(),
                actual: vector.size(),
            });
        }
        match vector {
            MlVector::Dense(values) => Ok(MlVector::Dense(
                values
                    .iter()
                    .zip(&self.max_abs)
                    .map(|(value, max_abs)| {
                        let scale = if *max_abs == 0.0 { 1.0 } else { 1.0 / *max_abs };
                        value * scale
                    })
                    .collect(),
            )),
            MlVector::Sparse(vector) => {
                let values = vector
                    .values()
                    .iter()
                    .zip(vector.indices())
                    .map(|(value, &index)| {
                        let scale = if self.max_abs[index] == 0.0 {
                            1.0
                        } else {
                            1.0 / self.max_abs[index]
                        };
                        value * scale
                    })
                    .collect();
                let output = SparseVector::new(vector.size(), vector.indices().to_vec(), values)
                    .map_err(MaxAbsScalerError::Vector)?;
                Ok(MlVector::Sparse(output))
            }
        }
    }

    pub fn transform_all(&self, vectors: &[MlVector]) -> Result<Vec<MlVector>, MaxAbsScalerError> {
        vectors
            .iter()
            .map(|vector| self.transform(vector))
            .collect()
    }
}
