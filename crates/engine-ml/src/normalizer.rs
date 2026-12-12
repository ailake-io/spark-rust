//! Local Rust core for Spark ML's Normalizer transformer.

use crate::{MlVector, SparseVector, VectorError};
use std::fmt;

/// Errors from configuring or applying the local Spark Normalizer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NormalizerError {
    InvalidP,
    InvalidColumnName(&'static str),
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for NormalizerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidP => write!(f, "Normalizer p must be greater than or equal to 1"),
            Self::InvalidColumnName(param) => {
                write!(f, "Normalizer {param} must be a non-empty column name")
            }
            Self::Vector(error) => write!(f, "Normalizer vector operation failed: {error}"),
            Self::Persistence(detail) => {
                write!(f, "Normalizer persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for NormalizerError {}

/// Local Spark ML Normalizer configuration and vector transform.
///
/// Spark's default `p` is 2. The local vector core can transform directly
/// without column names; call [`Self::validate_columns`] before applying it
/// to a DataFrame-like schema.
#[derive(Clone, Debug, PartialEq)]
pub struct Normalizer {
    uid: String,
    p: f64,
    input_col: String,
    output_col: String,
}

impl Default for Normalizer {
    fn default() -> Self {
        Self {
            uid: crate::string_indexer::generate_ml_uid("Normalizer"),
            p: 2.0,
            input_col: String::new(),
            output_col: String::new(),
        }
    }
}

impl Normalizer {
    pub fn new() -> Self {
        Self::default()
    }

    /// Set Spark's Lp norm order. Values must be at least one; positive
    /// infinity selects the maximum absolute coordinate.
    pub fn with_p(mut self, p: f64) -> Result<Self, NormalizerError> {
        if !(p >= 1.0) {
            return Err(NormalizerError::InvalidP);
        }
        self.p = p;
        Ok(self)
    }

    pub fn p(&self) -> f64 {
        self.p
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    /// Write in Spark 4.3.0's `Normalizer` transformer layout
    /// (metadata only, no data dir).
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), NormalizerError> {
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
        if self.p != 2.0 {
            param_map.insert("p".to_string(), serde_json::json!(self.p));
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        default_map.insert("p".to_string(), serde_json::json!(2.0_f64));
        crate::spark_ml_write_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.Normalizer",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(NormalizerError::Persistence)
    }

    /// Load a transformer written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, NormalizerError> {
        let (uid, params) = crate::spark_ml_load_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.Normalizer",
        )
        .map_err(NormalizerError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let mut normalizer = Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("Normalizer")
            } else {
                uid
            },
            p: 2.0,
            input_col: text("inputCol").unwrap_or_else(|| "features".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "normalized".to_string()),
        };
        if let Some(p) = params.get("p").and_then(|v| v.as_f64()) {
            normalizer.p = p;
        }
        Ok(normalizer)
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

    /// Validate column names and that the input is known to be VectorUDT.
    /// The caller remains responsible for appending a non-nullable VectorUDT
    /// output field and its feature metadata.
    pub fn validate_columns(
        &self,
        vector_columns: &[&str],
        existing_columns: &[&str],
    ) -> Result<(), NormalizerError> {
        if self.input_col.is_empty() {
            return Err(NormalizerError::InvalidColumnName("inputCol"));
        }
        if self.output_col.is_empty() {
            return Err(NormalizerError::InvalidColumnName("outputCol"));
        }
        if !vector_columns.contains(&self.input_col.as_str()) {
            return Err(NormalizerError::InvalidColumnName("inputCol"));
        }
        if existing_columns.contains(&self.output_col.as_str()) {
            return Err(NormalizerError::InvalidColumnName("outputCol"));
        }
        Ok(())
    }

    /// Normalize one dense or sparse vector to unit Lp norm.
    ///
    /// This follows Spark's `Vectors.norm` accumulation order for p=1, p=2,
    /// and p=+infinity. A zero norm returns the original vector unchanged;
    /// nonzero sparse vectors remain sparse.
    pub fn transform(&self, vector: &MlVector) -> Result<MlVector, NormalizerError> {
        let norm = vector_norm(vector, self.p);
        if norm == 0.0 {
            return Ok(vector.clone());
        }

        match vector {
            MlVector::Dense(values) => Ok(MlVector::Dense(
                values.iter().map(|value| value / norm).collect(),
            )),
            MlVector::Sparse(vector) => {
                let values = vector.values().iter().map(|value| value / norm).collect();
                let scaled = SparseVector::new(vector.size(), vector.indices().to_vec(), values)
                    .map_err(NormalizerError::Vector)?;
                Ok(MlVector::Sparse(scaled))
            }
        }
    }

    pub fn transform_all(&self, vectors: &[MlVector]) -> Result<Vec<MlVector>, NormalizerError> {
        vectors
            .iter()
            .map(|vector| self.transform(vector))
            .collect()
    }
}

fn vector_norm(vector: &MlVector, p: f64) -> f64 {
    let values = match vector {
        MlVector::Dense(values) => values.as_slice(),
        MlVector::Sparse(vector) => vector.values(),
    };
    if p == 1.0 {
        let mut sum = 0.0;
        for value in values {
            sum += value.abs();
        }
        sum
    } else if p == 2.0 {
        let mut sum = 0.0;
        for value in values {
            sum += value * value;
        }
        sum.sqrt()
    } else if p == f64::INFINITY {
        let mut max = 0.0_f64;
        for value in values {
            let value = value.abs();
            if value > max {
                max = value;
            }
        }
        max
    } else {
        let mut sum = 0.0;
        for value in values {
            sum += value.abs().powf(p);
        }
        sum.powf(1.0 / p)
    }
}
