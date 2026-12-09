//! Local vector core for Spark ML `Interaction`.
//!
//! Numeric scalar, boolean scalar, and dense/sparse vector inputs are combined
//! as a flattened Kronecker product, with the last input varying fastest and
//! multiplication evaluated in reverse input order like Spark. Nominal one-hot
//! expansion and DataFrame attribute metadata require Spark's schema metadata
//! and are not represented by this local API.

use std::fmt;

use crate::{MlVector, SparseVector, VectorError};

/// One input value for a row transformed by [`Interaction`].
#[derive(Clone, Copy, Debug)]
pub enum InteractionInput<'a> {
    Numeric(f64),
    Boolean(bool),
    Vector(&'a MlVector),
    Null,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InteractionError {
    NoInputColumns,
    EmptyColumnName(&'static str),
    DuplicateInputColumn(String),
    MissingInputColumn(String),
    InputCountMismatch { expected: usize, actual: usize },
    NullInput { column: String },
    EmptyVector { column: String },
    OutputSizeOverflow,
    Vector(VectorError),
}

impl fmt::Display for InteractionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoInputColumns => write!(f, "Interaction requires at least one input column"),
            Self::EmptyColumnName(param) => write!(f, "Interaction {param} must not be empty"),
            Self::DuplicateInputColumn(column) => {
                write!(f, "Interaction input column {column} is duplicated")
            }
            Self::MissingInputColumn(column) => {
                write!(f, "Interaction input column {column} does not exist")
            }
            Self::InputCountMismatch { expected, actual } => write!(
                f,
                "Interaction expected {expected} input values, received {actual}"
            ),
            Self::NullInput { column } => {
                write!(f, "Interaction cannot interact NULL input column {column}")
            }
            Self::EmptyVector { column } => {
                write!(
                    f,
                    "Interaction input vector in column {column} has no features"
                )
            }
            Self::OutputSizeOverflow => {
                write!(f, "Interaction output size exceeds Spark vector size limit")
            }
            Self::Vector(error) => write!(f, "Interaction vector construction failed: {error}"),
        }
    }
}

impl std::error::Error for InteractionError {}

impl From<VectorError> for InteractionError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Interaction {
    input_cols: Vec<String>,
    output_col: String,
}

impl Interaction {
    pub fn new(
        input_cols: Vec<String>,
        output_col: impl Into<String>,
    ) -> Result<Self, InteractionError> {
        if input_cols.is_empty() {
            return Err(InteractionError::NoInputColumns);
        }
        for column in &input_cols {
            if column.is_empty() {
                return Err(InteractionError::EmptyColumnName("inputCols"));
            }
        }
        let mut unique = input_cols.clone();
        unique.sort();
        if let Some(duplicate) = unique.windows(2).find(|pair| pair[0] == pair[1]) {
            return Err(InteractionError::DuplicateInputColumn(duplicate[0].clone()));
        }
        let output_col = output_col.into();
        if output_col.is_empty() {
            return Err(InteractionError::EmptyColumnName("outputCol"));
        }
        Ok(Self {
            input_cols,
            output_col,
        })
    }

    pub fn input_cols(&self) -> &[String] {
        &self.input_cols
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn validate_columns(&self, schema_columns: &[&str]) -> Result<(), InteractionError> {
        for column in &self.input_cols {
            if !schema_columns.contains(&column.as_str()) {
                return Err(InteractionError::MissingInputColumn(column.clone()));
            }
        }
        Ok(())
    }

    /// Interacts numeric scalar and vector values from one row.
    ///
    /// Features are multiplied in input column order. Within each vector,
    /// feature order is retained, so the last input varies fastest. The result
    /// is compressed using Spark's `Vectors.compressed` storage rule.
    pub fn transform(&self, values: &[InteractionInput<'_>]) -> Result<MlVector, InteractionError> {
        if values.len() != self.input_cols.len() {
            return Err(InteractionError::InputCountMismatch {
                expected: self.input_cols.len(),
                actual: values.len(),
            });
        }

        let mut dimensions = Vec::with_capacity(values.len());
        let mut features = Vec::with_capacity(values.len());
        for (column, input) in self.input_cols.iter().zip(values) {
            let (dimension, active): (usize, Vec<(usize, f64)>) = match input {
                InteractionInput::Numeric(value) => (1, vec![(0, *value)]),
                InteractionInput::Boolean(value) => (1, vec![(0, if *value { 1.0 } else { 0.0 })]),
                InteractionInput::Vector(MlVector::Dense(vector)) => {
                    (vector.len(), vector.iter().copied().enumerate().collect())
                }
                InteractionInput::Vector(MlVector::Sparse(vector)) => (
                    vector.size(),
                    vector
                        .indices()
                        .iter()
                        .copied()
                        .zip(vector.values().iter().copied())
                        .collect(),
                ),
                InteractionInput::Null => {
                    return Err(InteractionError::NullInput {
                        column: column.clone(),
                    });
                }
            };
            if dimension == 0 {
                return Err(InteractionError::EmptyVector {
                    column: column.clone(),
                });
            }
            dimensions.push(dimension);
            features.push(active);
        }

        let output_size = dimensions.iter().try_fold(1_usize, |size, dimension| {
            size.checked_mul(*dimension)
                .filter(|size| *size <= i32::MAX as usize)
        });
        let output_size = output_size.ok_or(InteractionError::OutputSizeOverflow)?;
        let mut indices = Vec::new();
        let mut output_values = Vec::new();
        append_interactions(
            0,
            0,
            &mut Vec::with_capacity(values.len()),
            &dimensions,
            &features,
            &mut indices,
            &mut output_values,
        )?;

        // Spark first constructs a sparse vector and then chooses the lower
        // storage-cost dense or sparse representation.
        if 1.5 * (output_values.len() as f64 + 1.0) < output_size as f64 {
            Ok(MlVector::Sparse(SparseVector::new(
                output_size,
                indices,
                output_values,
            )?))
        } else {
            let mut dense = vec![0.0; output_size];
            for (index, value) in indices.into_iter().zip(output_values) {
                dense[index] = value;
            }
            Ok(MlVector::Dense(dense))
        }
    }
}

fn append_interactions(
    depth: usize,
    index: usize,
    feature_values: &mut Vec<f64>,
    dimensions: &[usize],
    features: &[Vec<(usize, f64)>],
    indices: &mut Vec<usize>,
    values: &mut Vec<f64>,
) -> Result<(), InteractionError> {
    if depth == dimensions.len() {
        // Spark starts from the final input and multiplies toward the first
        // one. Retain that order to match floating-point rounding while the
        // index traversal stays in natural order.
        let value = feature_values
            .iter()
            .rev()
            .fold(1.0, |product, feature| product * feature);
        if value != 0.0 {
            indices.push(index);
            values.push(value);
        }
        return Ok(());
    }
    for &(feature_index, feature_value) in &features[depth] {
        let next_index = index
            .checked_mul(dimensions[depth])
            .and_then(|index| index.checked_add(feature_index))
            .ok_or(InteractionError::OutputSizeOverflow)?;
        feature_values.push(feature_value);
        append_interactions(
            depth + 1,
            next_index,
            feature_values,
            dimensions,
            features,
            indices,
            values,
        )?;
        feature_values.pop();
    }
    Ok(())
}
