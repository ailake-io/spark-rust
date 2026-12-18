//! Local Rust core for Spark ML's `PolynomialExpansion`.
//!
//! The expansion order follows Spark's recursive implementation: recursively
//! enumerate the previous coordinates at degree `d`, then append terms
//! multiplied by the last coordinate to powers 1 through `d`. The constant
//! term is omitted. DataFrame schema, VectorUDT metadata, and persistence are
//! outside this local vector API.

use std::fmt;

use crate::{MlVector, SparseVector, VectorError};

/// Local configuration for Spark ML's polynomial feature expansion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PolynomialExpansion {
    degree: usize,
}

/// Errors from the local polynomial expansion core.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PolynomialExpansionError {
    InvalidDegree(usize),
    ExpansionTooLarge,
    AllocationFailed,
    Vector(VectorError),
}

impl fmt::Display for PolynomialExpansionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidDegree(degree) => {
                write!(
                    f,
                    "PolynomialExpansion degree must be at least 1, got {degree}"
                )
            }
            Self::ExpansionTooLarge => write!(
                f,
                "PolynomialExpansion output exceeds Spark's signed 32-bit vector size"
            ),
            Self::AllocationFailed => write!(f, "PolynomialExpansion could not allocate output"),
            Self::Vector(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for PolynomialExpansionError {}

impl From<VectorError> for PolynomialExpansionError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

impl PolynomialExpansion {
    /// Creates a polynomial expander with Spark's default degree of 2.
    pub fn new() -> Self {
        Self { degree: 2 }
    }

    pub fn with_degree(mut self, degree: usize) -> Result<Self, PolynomialExpansionError> {
        if degree == 0 {
            return Err(PolynomialExpansionError::InvalidDegree(degree));
        }
        self.degree = degree;
        Ok(self)
    }

    pub fn degree(&self) -> usize {
        self.degree
    }

    /// Expands the input into all non-constant monomials of total degree up to
    /// the configured degree. Dense input stays dense; sparse input stays sparse.
    pub fn transform(&self, vector: &MlVector) -> Result<MlVector, PolynomialExpansionError> {
        let output_size = polynomial_size(vector.size(), self.degree)? - 1;
        match vector {
            MlVector::Dense(values) => {
                let mut output = Vec::new();
                output
                    .try_reserve_exact(output_size)
                    .map_err(|_| PolynomialExpansionError::AllocationFailed)?;
                output.resize(output_size, 0.0);
                expand_dense(
                    values,
                    values.len() as isize - 1,
                    self.degree,
                    1.0,
                    &mut output,
                    -1,
                )?;
                Ok(MlVector::Dense(output))
            }
            MlVector::Sparse(vector) => {
                let mut indices = Vec::new();
                let mut values = Vec::new();
                expand_sparse(
                    vector.indices(),
                    vector.values(),
                    vector.indices().len() as isize - 1,
                    vector.size() as isize - 1,
                    self.degree,
                    1.0,
                    &mut indices,
                    &mut values,
                    -1,
                )?;
                Ok(MlVector::Sparse(SparseVector::new(
                    output_size,
                    indices,
                    values,
                )?))
            }
        }
    }
}

impl Default for PolynomialExpansion {
    fn default() -> Self {
        Self::new()
    }
}

/// Returns the number of terms including the omitted constant term.
fn polynomial_size(features: usize, degree: usize) -> Result<usize, PolynomialExpansionError> {
    let n = features
        .checked_add(degree)
        .ok_or(PolynomialExpansionError::ExpansionTooLarge)?;
    let k = degree.min(features);
    let mut result = 1_u128;
    for i in 0..k {
        result = result
            .checked_mul((n - i) as u128)
            .ok_or(PolynomialExpansionError::ExpansionTooLarge)?
            / (i + 1) as u128;
        if result > i32::MAX as u128 {
            return Err(PolynomialExpansionError::ExpansionTooLarge);
        }
    }
    usize::try_from(result).map_err(|_| PolynomialExpansionError::ExpansionTooLarge)
}

fn expand_dense(
    values: &[f64],
    last_index: isize,
    degree: usize,
    multiplier: f64,
    output: &mut [f64],
    current_index: isize,
) -> Result<isize, PolynomialExpansionError> {
    if multiplier != 0.0 {
        if degree == 0 || last_index < 0 {
            if current_index >= 0 {
                let target = usize::try_from(current_index)
                    .map_err(|_| PolynomialExpansionError::ExpansionTooLarge)?;
                let value = output
                    .get_mut(target)
                    .ok_or(PolynomialExpansionError::ExpansionTooLarge)?;
                *value = multiplier;
            }
        } else {
            let value = values[last_index as usize];
            let mut alpha = multiplier;
            let mut start = current_index;
            for power in 0..=degree {
                start = expand_dense(values, last_index - 1, degree - power, alpha, output, start)?;
                alpha *= value;
            }
        }
    }
    let increment = polynomial_size((last_index + 1) as usize, degree)?;
    current_index
        .checked_add(increment as isize)
        .ok_or(PolynomialExpansionError::ExpansionTooLarge)
}

fn expand_sparse(
    input_indices: &[usize],
    input_values: &[f64],
    last_nonzero: isize,
    last_feature: isize,
    degree: usize,
    multiplier: f64,
    output_indices: &mut Vec<usize>,
    output_values: &mut Vec<f64>,
    current_index: isize,
) -> Result<isize, PolynomialExpansionError> {
    if multiplier != 0.0 {
        if degree == 0 || last_nonzero < 0 {
            if current_index >= 0 {
                output_indices.push(current_index as usize);
                output_values.push(multiplier);
            }
        } else {
            // Sparse input can skip all implicit zero coordinates at its tail.
            let value = input_values[last_nonzero as usize];
            let next_nonzero = last_nonzero - 1;
            let next_feature = input_indices[last_nonzero as usize] as isize - 1;
            let mut alpha = multiplier;
            let mut start = current_index;
            for power in 0..=degree {
                start = expand_sparse(
                    input_indices,
                    input_values,
                    next_nonzero,
                    next_feature,
                    degree - power,
                    alpha,
                    output_indices,
                    output_values,
                    start,
                )?;
                alpha *= value;
            }
        }
    }
    let increment = polynomial_size((last_feature + 1) as usize, degree)?;
    current_index
        .checked_add(increment as isize)
        .ok_or(PolynomialExpansionError::ExpansionTooLarge)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expansion_preserves_spark_order_and_rejects_oversized_output() {
        let model=PolynomialExpansion::new();
        assert_eq!(model.transform(&MlVector::Dense(vec![2.0,3.0])).unwrap().to_dense(),vec![2.0,4.0,3.0,6.0,9.0]);
        let input=MlVector::Sparse(SparseVector::new(2,vec![0],vec![2.0]).unwrap());
        assert_eq!(model.transform(&input).unwrap(),MlVector::Sparse(SparseVector::new(5,vec![0,1],vec![2.0,4.0]).unwrap()));
        let oversized=MlVector::Sparse(SparseVector::new(100000,vec![],vec![]).unwrap());
        assert_eq!(model.with_degree(5).unwrap().transform(&oversized),Err(PolynomialExpansionError::ExpansionTooLarge));
        assert!(PolynomialExpansion::new().with_degree(0).is_err());
    }
}
