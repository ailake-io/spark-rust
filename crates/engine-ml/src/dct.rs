//! Local Rust core for Spark ML's discrete cosine transform (DCT).
//!
//! Spark uses the unitary/scaled DCT-II for forward transforms and the
//! corresponding inverse transform. DataFrame columns, VectorUDT metadata,
//! and persistence remain outside this vector-level API.

use std::f64::consts::PI;
use std::fmt;

use crate::MlVector;

/// Local DCT configuration. Spark defaults to forward DCT-II.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DCT {
    uid: String,
    inverse: bool,
    input_col: String,
    output_col: String,
}

/// Error returned when a vector cannot be transformed by DCT.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DCTError {
    EmptyInput,
    Persistence(String),
}

impl fmt::Display for DCTError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "DCT requires a vector with at least one value"),
            Self::Persistence(detail) => write!(f, "DCT persistence failed: {detail}"),
        }
    }
}

impl std::error::Error for DCTError {}

impl DCT {
    /// Creates a forward DCT-II transformer, matching Spark's default.
    pub fn new() -> Self {
        Self {
            uid: crate::string_indexer::generate_ml_uid("DCT"),
            inverse: false,
            input_col: String::new(),
            output_col: String::new(),
        }
    }

    pub fn with_input_col(mut self, input_col: impl Into<String>) -> Self {
        self.input_col = input_col.into();
        self
    }

    pub fn with_output_col(mut self, output_col: impl Into<String>) -> Self {
        self.output_col = output_col.into();
        self
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    /// Write in Spark 4.3.0's `DCT` transformer layout (metadata only).
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), DCTError> {
        let default_output = format!("{}__output", self.uid);
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "inputCol".to_string(),
            serde_json::Value::String(self.input_col.clone()),
        );
        if self.inverse {
            param_map.insert("inverse".to_string(), serde_json::Value::Bool(true));
        }
        if self.output_col != default_output {
            param_map.insert(
                "outputCol".to_string(),
                serde_json::Value::String(self.output_col.clone()),
            );
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert("inverse".to_string(), serde_json::Value::Bool(false));
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        crate::spark_ml_write_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.DCT",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(DCTError::Persistence)
    }

    /// Load a transformer written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, DCTError> {
        let (uid, params) =
            crate::spark_ml_load_metadata_only(path.as_ref(), "org.apache.spark.ml.feature.DCT")
                .map_err(DCTError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("DCT")
            } else {
                uid
            },
            inverse: params
                .get("inverse")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
            input_col: text("inputCol").unwrap_or_else(|| "features".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "dctFeatures".to_string()),
        })
    }

    pub fn with_inverse(mut self, inverse: bool) -> Self {
        self.inverse = inverse;
        self
    }

    pub fn inverse(&self) -> bool {
        self.inverse
    }

    /// Transforms a dense or sparse vector to a dense vector of the same size.
    /// Sparse input is densified, as Spark's DCT converts every vector to an
    /// array before applying the transform.
    pub fn transform(&self, input: &MlVector) -> Result<MlVector, DCTError> {
        let values = match input {
            MlVector::Dense(values) => values.clone(),
            MlVector::Sparse(vector) => {
                let mut values = vec![0.0; vector.size()];
                for (&index, &value) in vector.indices().iter().zip(vector.values()) {
                    values[index] = value;
                }
                values
            }
        };
        if values.is_empty() {
            return Err(DCTError::EmptyInput);
        }
        let output = if self.inverse {
            inverse_dct_ii(&values)
        } else {
            forward_dct_ii(&values)
        };
        Ok(MlVector::Dense(output))
    }
}

impl Default for DCT {
    fn default() -> Self {
        Self::new()
    }
}

/// Orthonormal DCT-II (JTransforms `forward(..., true)`).
fn forward_dct_ii(input: &[f64]) -> Vec<f64> {
    let n = input.len();
    let scale = (2.0 / n as f64).sqrt();
    (0..n)
        .map(|k| {
            let sum = input
                .iter()
                .enumerate()
                .map(|(i, value)| value * (PI * (i as f64 + 0.5) * k as f64 / n as f64).cos())
                .sum::<f64>();
            let first_coefficient = if k == 0 { 1.0 / 2.0_f64.sqrt() } else { 1.0 };
            scale * first_coefficient * sum
        })
        .collect()
}

/// Inverse of the orthonormal DCT-II (JTransforms `inverse(..., true)`).
fn inverse_dct_ii(input: &[f64]) -> Vec<f64> {
    let n = input.len();
    let scale = (2.0 / n as f64).sqrt();
    (0..n)
        .map(|i| {
            scale
                * (0..n)
                    .map(|k| {
                        let first_coefficient = if k == 0 { 1.0 / 2.0_f64.sqrt() } else { 1.0 };
                        input[k]
                            * first_coefficient
                            * (PI * (i as f64 + 0.5) * k as f64 / n as f64).cos()
                    })
                    .sum::<f64>()
        })
        .collect()
}
