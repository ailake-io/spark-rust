//! Local Rust core for Spark ML's vector Binarizer transformer.

use crate::{MlVector, SparseVector, VectorError};
use std::fmt;

/// Errors from configuring or applying the local Spark Binarizer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BinarizerError {
    InvalidThreshold,
    InvalidColumnName(&'static str),
    Vector(VectorError),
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
    threshold: f64,
    input_col: String,
    output_col: String,
}

impl Default for Binarizer {
    fn default() -> Self {
        Self {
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
    if 1.5 * (nonzero_values.len() as f64 + 1.0) < size as f64 {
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
