//! Local Rust core for Spark ML's vector Binarizer transformer.

use crate::{MlVector, SparseVector, VectorError};
use std::fmt;

/// Errors from configuring or applying the local Spark Binarizer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BinarizerError {
    InvalidThreshold,
    InvalidColumnName(&'static str),
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for BinarizerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidThreshold => {
                write!(f, "Binarizer vector threshold cannot be NaN")
            }
            Self::InvalidColumnName(param) => {
                write!(f, "Binarizer {param} must be a non-empty column name")
            }
            Self::Vector(error) => write!(f, "Binarizer vector operation failed: {error}"),
            Self::Persistence(detail) => {
                write!(f, "Binarizer persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for BinarizerError {}

/// Local Spark ML Binarizer configuration and vector transform.
///
/// Spark's threshold defaults to zero. Values strictly greater than the
/// threshold become 1.0; other finite values become 0.0. The vector path
/// preserves Spark's sparse-vector strategy for non-negative thresholds and
/// accounts for implicit zeros when the threshold is negative.
#[derive(Clone, Debug, PartialEq)]
pub struct Binarizer {
    uid: String,
    threshold: f64,
    input_col: String,
    output_col: String,
}

impl Default for Binarizer {
    fn default() -> Self {
        Self {
            uid: crate::string_indexer::generate_ml_uid("Binarizer"),
            threshold: 0.0,
            input_col: String::new(),
            output_col: String::new(),
        }
    }
}

impl Binarizer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_threshold(mut self, threshold: f64) -> Self {
        self.threshold = threshold;
        self
    }

    pub fn threshold(&self) -> f64 {
        self.threshold
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    /// Write in Spark 4.3.0's `Binarizer` transformer layout
    /// (metadata only, no data dir).
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), BinarizerError> {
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
        if self.threshold != 0.0 {
            param_map.insert("threshold".to_string(), serde_json::json!(self.threshold));
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        default_map.insert("threshold".to_string(), serde_json::json!(0.0_f64));
        crate::spark_ml_write_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.Binarizer",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(BinarizerError::Persistence)
    }

    /// Load a transformer written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, BinarizerError> {
        let (uid, params) = crate::spark_ml_load_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.Binarizer",
        )
        .map_err(BinarizerError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("Binarizer")
            } else {
                uid
            },
            threshold: params
                .get("threshold")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0),
            input_col: text("inputCol").unwrap_or_else(|| "features".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "binarized".to_string()),
        })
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
    /// The caller remains responsible for adding the output field metadata.
    pub fn validate_columns(
        &self,
        vector_columns: &[&str],
        existing_columns: &[&str],
    ) -> Result<(), BinarizerError> {
        if self.input_col.is_empty() {
            return Err(BinarizerError::InvalidColumnName("inputCol"));
        }
        if self.output_col.is_empty() {
            return Err(BinarizerError::InvalidColumnName("outputCol"));
        }
        if !vector_columns.contains(&self.input_col.as_str()) {
            return Err(BinarizerError::InvalidColumnName("inputCol"));
        }
        if existing_columns.contains(&self.output_col.as_str()) {
            return Err(BinarizerError::InvalidColumnName("outputCol"));
        }
        Ok(())
    }

    /// Binarize one scalar Double as Spark's scalar-column path does.
    /// NaN maps to zero, including when the threshold is NaN.
    pub fn transform_scalar(&self, value: f64) -> f64 {
        if !value.is_nan() && value > self.threshold {
            1.0
        } else {
            0.0
        }
    }

    /// Binarize a dense or sparse vector.
    pub fn transform(&self, vector: &MlVector) -> Result<MlVector, BinarizerError> {
        if self.threshold.is_nan() {
            // Spark's VectorUDT transform has separate threshold >= 0 and
            // threshold < 0 branches, so a NaN threshold matches neither.
            return Err(BinarizerError::InvalidThreshold);
        }

        let size = vector.size();
        let values = if self.threshold >= 0.0 {
            let mut output = Vec::new();
            match vector {
                MlVector::Dense(input) => {
                    for (index, &value) in input.iter().enumerate() {
                        if value != 0.0 && value > self.threshold {
                            output.push((index, 1.0));
                        }
                    }
                }
                MlVector::Sparse(input) => {
                    for (&index, &value) in input.indices().iter().zip(input.values()) {
                        if value != 0.0 && value > self.threshold {
                            output.push((index, 1.0));
                        }
                    }
                }
            }
            output
        } else {
            let mut output = vec![1.0; size];
            match vector {
                MlVector::Dense(input) => {
                    for (index, &value) in input.iter().enumerate() {
                        if value != 0.0 && value <= self.threshold {
                            output[index] = 0.0;
                        }
                    }
                }
                MlVector::Sparse(input) => {
                    for (&index, &value) in input.indices().iter().zip(input.values()) {
                        if value != 0.0 && value <= self.threshold {
                            output[index] = 0.0;
                        }
                    }
                }
            }
            output
                .into_iter()
                .enumerate()
                .filter(|(_, value)| *value != 0.0)
                .collect()
        };

        Ok(compress_binary_vector(size, values).map_err(BinarizerError::Vector)?)
    }

    pub fn transform_all(&self, vectors: &[MlVector]) -> Result<Vec<MlVector>, BinarizerError> {
        vectors
            .iter()
            .map(|vector| self.transform(vector))
            .collect()
    }
}

fn compress_binary_vector(
    size: usize,
    nonzero_values: Vec<(usize, f64)>,
) -> Result<MlVector, VectorError> {
    // Spark 4.3 compares estimated storage: 12*nnz + 28 bytes for
    // sparse vectors versus 8*size + 12 for dense, choosing dense on ties.
    let sparse_size = 12_u128 * nonzero_values.len() as u128 + 28;
    let dense_size = 8_u128 * size as u128 + 12;
    if sparse_size < dense_size {
        let (indices, values): (Vec<_>, Vec<_>) = nonzero_values.into_iter().unzip();
        Ok(MlVector::Sparse(SparseVector::new(size, indices, values)?))
    } else {
        let mut values = vec![0.0; size];
        for (index, value) in nonzero_values {
            values[index] = value;
        }
        Ok(MlVector::Dense(values))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vector_thresholds_match_spark_sparse_and_nan_rules() {
        let sparse = MlVector::Sparse(SparseVector::new(4, vec![0], vec![-1.0]).unwrap());
        assert_eq!(
            Binarizer::new().transform(&sparse).unwrap(),
            MlVector::Sparse(SparseVector::new(4, vec![], vec![]).unwrap())
        );
        assert_eq!(
            Binarizer::new()
                .with_threshold(-0.5)
                .transform(&sparse)
                .unwrap(),
            MlVector::Dense(vec![0.0, 1.0, 1.0, 1.0])
        );
        let dense = MlVector::Dense(vec![f64::NAN, 0.0, 0.5, 1.0]);
        assert_eq!(
            Binarizer::new()
                .with_threshold(0.5)
                .transform(&dense)
                .unwrap()
                .to_dense(),
            vec![0.0, 0.0, 0.0, 1.0]
        );
        assert_eq!(
            Binarizer::new()
                .with_threshold(-0.5)
                .transform(&dense)
                .unwrap()
                .to_dense(),
            vec![1.0; 4]
        );
        assert_eq!(
            Binarizer::new().with_threshold(f64::NAN).transform(&dense),
            Err(BinarizerError::InvalidThreshold)
        );
        assert_eq!(
            Binarizer::new()
                .transform(&MlVector::Dense(vec![0.0; 2]))
                .unwrap(),
            MlVector::Dense(vec![0.0; 2])
        );
        assert_eq!(
            Binarizer::new()
                .transform(&MlVector::Dense(vec![0.0; 3]))
                .unwrap(),
            MlVector::Sparse(SparseVector::new(3, vec![], vec![]).unwrap())
        );
        assert_eq!(
            Binarizer::new()
                .transform(&MlVector::Dense(vec![1.0, 1.0, 0.0, 0.0, 0.0]))
                .unwrap(),
            MlVector::Dense(vec![1.0, 1.0, 0.0, 0.0, 0.0])
        );
        assert_eq!(
            Binarizer::new()
                .transform(&MlVector::Dense(vec![1.0, 1.0, 0.0, 0.0, 0.0, 0.0]))
                .unwrap(),
            MlVector::Sparse(SparseVector::new(6, vec![0, 1], vec![1.0, 1.0]).unwrap())
        );
    }
}
