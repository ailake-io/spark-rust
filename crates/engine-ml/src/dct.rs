//! Local Rust core for Spark ML's discrete cosine transform (DCT).
//!
//! Spark uses the unitary/scaled DCT-II for forward transforms and the
//! corresponding inverse transform. DataFrame columns, VectorUDT metadata,
//! and persistence remain outside this vector-level API.

use std::f64::consts::PI;
use std::fmt;

use crate::MlVector;

/// Local DCT configuration. Spark defaults to forward DCT-II.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DCT {
    inverse: bool,
}

/// Error returned when a vector cannot be transformed by DCT.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DCTError {
    EmptyInput,
}

impl fmt::Display for DCTError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "DCT requires a vector with at least one value"),
        }
    }
}

impl std::error::Error for DCTError {}

impl DCT {
    /// Creates a forward DCT-II transformer, matching Spark's default.
    pub fn new() -> Self {
        Self { inverse: false }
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
