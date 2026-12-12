//! Local vector core for Spark ML `VarianceThresholdSelector`.
//!
//! It computes sample variance per coordinate, retaining features whose
//! variance is strictly greater than the configured threshold. The DataFrame
//! estimator/model, Arrow metadata, persistence, and distributed summaries are
//! not part of this local core.

use std::fmt;

use crate::{MlVector, SparseVector, VectorError};

#[derive(Clone, Debug, PartialEq)]
pub struct VarianceThresholdSelector {
    variance_threshold: f64,
    features_col: String,
    output_col: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct VarianceThresholdSelectorModel {
    uid: String,
    selected_features: Vec<usize>,
    input_dimension: usize,
    variance_threshold: f64,
    features_col: String,
    output_col: String,
}

#[derive(Clone, Debug, PartialEq)]
pub enum VarianceThresholdSelectorError {
    InvalidVarianceThreshold(f64),
    EmptyInput,
    NoFeatures,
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

impl fmt::Display for VarianceThresholdSelectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidVarianceThreshold(value) => write!(
                f,
                "varianceThreshold must be non-negative and not NaN, got {value}"
            ),
            Self::EmptyInput => write!(
                f,
                "VarianceThresholdSelector requires at least one input vector"
            ),
            Self::NoFeatures => write!(
                f,
                "VarianceThresholdSelector requires vectors with at least one feature"
            ),
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "VarianceThresholdSelector sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::TransformDimensionMismatch { expected, actual } => write!(
                f,
                "VarianceThresholdSelector transform vector has dimension {actual}, expected {expected}"
            ),
            Self::InvalidColumnName(param) => write!(
                f,
                "VarianceThresholdSelector {param} must be a non-empty column name"
            ),
            Self::Vector(error) => write!(f, "{error}"),
            Self::Persistence(detail) => {
                write!(
                    f,
                    "variance threshold selector persistence failed: {detail}"
                )
            }
        }
    }
}

impl std::error::Error for VarianceThresholdSelectorError {}

impl From<VectorError> for VarianceThresholdSelectorError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

impl Default for VarianceThresholdSelector {
    fn default() -> Self {
        Self {
            variance_threshold: 0.0,
            features_col: "features".into(),
            output_col: "selectedFeatures".into(),
        }
    }
}

impl VarianceThresholdSelector {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_variance_threshold(
        mut self,
        value: f64,
    ) -> Result<Self, VarianceThresholdSelectorError> {
        validate_threshold(value)?;
        self.variance_threshold = value;
        Ok(self)
    }

    pub fn with_features_col(mut self, value: impl Into<String>) -> Self {
        self.features_col = value.into();
        self
    }

    pub fn with_output_col(mut self, value: impl Into<String>) -> Self {
        self.output_col = value.into();
        self
    }

    pub fn variance_threshold(&self) -> f64 {
        self.variance_threshold
    }

    pub fn features_col(&self) -> &str {
        &self.features_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn validate_columns(
        &self,
        vector_columns: &[&str],
        existing_columns: &[&str],
    ) -> Result<(), VarianceThresholdSelectorError> {
        if self.features_col.is_empty() || !vector_columns.contains(&self.features_col.as_str()) {
            return Err(VarianceThresholdSelectorError::InvalidColumnName(
                "featuresCol",
            ));
        }
        if self.output_col.is_empty() || existing_columns.contains(&self.output_col.as_str()) {
            return Err(VarianceThresholdSelectorError::InvalidColumnName(
                "outputCol",
            ));
        }
        Ok(())
    }

    /// Fits local sample variances and stores the selected coordinate indices.
    /// Sparse implicit zeros are included in each feature's statistics.
    pub fn fit(
        &self,
        vectors: &[MlVector],
    ) -> Result<VarianceThresholdSelectorModel, VarianceThresholdSelectorError> {
        validate_threshold(self.variance_threshold)?;
        let first = vectors
            .first()
            .ok_or(VarianceThresholdSelectorError::EmptyInput)?;
        let dimension = first.size();
        if dimension == 0 {
            return Err(VarianceThresholdSelectorError::NoFeatures);
        }

        let mut means = vec![0.0; dimension];
        let mut m2 = vec![0.0; dimension];
        let mut minima = vec![f64::INFINITY; dimension];
        let mut maxima = vec![f64::NEG_INFINITY; dimension];
        let mut count = 0.0_f64;

        for (sample, vector) in vectors.iter().enumerate() {
            if vector.size() != dimension {
                return Err(VarianceThresholdSelectorError::DimensionMismatch {
                    sample,
                    expected: dimension,
                    actual: vector.size(),
                });
            }
            count += 1.0;
            let dense = vector.to_dense();
            for (feature, value) in dense.into_iter().enumerate() {
                minima[feature] = minima[feature].min(value);
                maxima[feature] = maxima[feature].max(value);
                let delta = value - means[feature];
                means[feature] += delta / count;
                m2[feature] += delta * (value - means[feature]);
            }
        }

        // Spark uses peak-to-peak equality to avoid precision artifacts for
        // constant features; its Summarizer reports sample variance.
        let selected_features = (0..dimension)
            .filter(|&feature| {
                let variance = if minima[feature] == maxima[feature] || count <= 1.0 {
                    0.0
                } else {
                    m2[feature] / (count - 1.0)
                };
                variance > self.variance_threshold
            })
            .collect();

        Ok(VarianceThresholdSelectorModel {
            uid: crate::string_indexer::generate_ml_uid("VarianceThresholdSelector"),
            selected_features,
            input_dimension: dimension,
            variance_threshold: self.variance_threshold,
            features_col: self.features_col.clone(),
            output_col: self.output_col.clone(),
        })
    }
}

impl VarianceThresholdSelectorModel {
    pub fn selected_features(&self) -> &[usize] {
        &self.selected_features
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    /// Write in Spark 4.3.0's `VarianceThresholdSelectorModel` layout.
    pub fn save(
        &self,
        path: impl AsRef<std::path::Path>,
    ) -> Result<(), VarianceThresholdSelectorError> {
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String(self.features_col.clone()),
        );
        param_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(self.output_col.clone()),
        );
        if self.variance_threshold != 0.0 {
            param_map.insert(
                "varianceThreshold".to_string(),
                serde_json::json!(self.variance_threshold),
            );
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String("features".to_string()),
        );
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(format!("{}__output", self.uid)),
        );
        default_map.insert("varianceThreshold".to_string(), serde_json::json!(0.0_f64));
        crate::spark_ml_write_selected_features(
            path.as_ref(),
            "org.apache.spark.ml.feature.VarianceThresholdSelectorModel",
            &self.uid,
            param_map,
            default_map,
            &self.selected_features,
        )
        .map_err(VarianceThresholdSelectorError::Persistence)
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, VarianceThresholdSelectorError> {
        let (uid, params, selected_features) = crate::spark_ml_read_selected_features(
            path.as_ref(),
            "org.apache.spark.ml.feature.VarianceThresholdSelectorModel",
        )
        .map_err(VarianceThresholdSelectorError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let dimension = selected_features.iter().max().map(|v| v + 1).unwrap_or(0);
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("VarianceThresholdSelector")
            } else {
                uid
            },
            selected_features,
            input_dimension: dimension,
            variance_threshold: params
                .get("varianceThreshold")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0),
            features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "selectedFeatures".to_string()),
        })
    }

    pub fn input_dimension(&self) -> usize {
        self.input_dimension
    }

    pub fn variance_threshold(&self) -> f64 {
        self.variance_threshold
    }

    pub fn features_col(&self) -> &str {
        &self.features_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    /// Projects a vector to selected features, preserving sparse storage.
    pub fn transform(&self, vector: &MlVector) -> Result<MlVector, VarianceThresholdSelectorError> {
        if vector.size() != self.input_dimension {
            return Err(VarianceThresholdSelectorError::TransformDimensionMismatch {
                expected: self.input_dimension,
                actual: vector.size(),
            });
        }
        match vector {
            MlVector::Dense(values) => Ok(MlVector::Dense(
                self.selected_features
                    .iter()
                    .map(|&index| values[index])
                    .collect(),
            )),
            MlVector::Sparse(values) => {
                let mut indices = Vec::new();
                let mut output_values = Vec::new();
                let mut input_position = 0;
                for (output_index, &input_index) in self.selected_features.iter().enumerate() {
                    while input_position < values.indices().len()
                        && values.indices()[input_position] < input_index
                    {
                        input_position += 1;
                    }
                    if input_position < values.indices().len()
                        && values.indices()[input_position] == input_index
                    {
                        indices.push(output_index);
                        output_values.push(values.values()[input_position]);
                    }
                }
                Ok(MlVector::Sparse(SparseVector::new(
                    self.selected_features.len(),
                    indices,
                    output_values,
                )?))
            }
        }
    }

    pub fn transform_column(
        &self,
        vectors: &[MlVector],
    ) -> Result<Vec<MlVector>, VarianceThresholdSelectorError> {
        vectors
            .iter()
            .map(|vector| self.transform(vector))
            .collect()
    }
}

fn validate_threshold(value: f64) -> Result<(), VarianceThresholdSelectorError> {
    if value.is_nan() || value < 0.0 {
        return Err(VarianceThresholdSelectorError::InvalidVarianceThreshold(
            value,
        ));
    }
    Ok(())
}
