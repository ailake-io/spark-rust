//! Local Rust core for Spark ML's `VectorAssembler`.
//!
//! It assembles numeric, boolean, and vector values into a sparse vector.
//! DataFrame schema/metadata inference, row-level filtering, and persistence
//! are left to the caller.

use std::fmt;

use crate::{MlVector, SparseVector, VectorError};

/// One input value supported by Spark's VectorAssembler.
#[derive(Clone, Copy, Debug)]
pub enum VectorAssemblerValue<'a> {
    Numeric(f64),
    Boolean(bool),
    Vector(&'a MlVector),
    /// A NULL scalar column.
    NullScalar,
    /// A NULL vector column with a known size from its schema metadata.
    NullVector {
        size: usize,
    },
}

/// Spark's `handleInvalid` policy for VectorAssembler.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum VectorAssemblerHandleInvalid {
    /// Error on null and NaN values.
    #[default]
    Error,
    /// Skip rows containing null or NaN values.
    Skip,
    /// Replace null scalar/vector values with one or more NaNs.
    Keep,
}

/// Local VectorAssembler configuration for an ordered set of input columns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorAssembler {
    input_cols: Vec<String>,
    output_col: String,
    handle_invalid: VectorAssemblerHandleInvalid,
}

/// Errors from local VectorAssembler configuration or transformation.
#[derive(Clone, Debug, PartialEq)]
pub enum VectorAssemblerError {
    NoInputColumns,
    EmptyColumnName(&'static str),
    InputCountMismatch { expected: usize, actual: usize },
    OutputColumnAlreadyExists(String),
    MissingInputColumn(String),
    NaNInput { column: String },
    NullInput { column: String },
    OutputSizeOverflow,
    Vector(VectorError),
}

impl fmt::Display for VectorAssemblerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoInputColumns => write!(f, "VectorAssembler requires at least one input column"),
            Self::EmptyColumnName(which) => {
                write!(f, "VectorAssembler {which} column name must not be empty")
            }
            Self::InputCountMismatch { expected, actual } => write!(
                f,
                "VectorAssembler expected {expected} values, received {actual}"
            ),
            Self::OutputColumnAlreadyExists(column) => {
                write!(f, "VectorAssembler output column already exists: {column}")
            }
            Self::MissingInputColumn(column) => {
                write!(f, "VectorAssembler input column is missing: {column}")
            }
            Self::NaNInput { column } => write!(
                f,
                "VectorAssembler encountered NaN in column {column} with handleInvalid=error"
            ),
            Self::NullInput { column } => write!(
                f,
                "VectorAssembler encountered NULL in column {column} with handleInvalid=error"
            ),
            Self::OutputSizeOverflow => {
                write!(f, "VectorAssembler output exceeds Spark vector size limit")
            }
            Self::Vector(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for VectorAssemblerError {}

impl From<VectorError> for VectorAssemblerError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

impl VectorAssembler {
    pub fn new(
        input_cols: Vec<String>,
        output_col: impl Into<String>,
    ) -> Result<Self, VectorAssemblerError> {
        if input_cols.is_empty() {
            return Err(VectorAssemblerError::NoInputColumns);
        }
        let output_col = output_col.into();
        if output_col.is_empty() {
            return Err(VectorAssemblerError::EmptyColumnName("outputCol"));
        }
        for column in &input_cols {
            if column.is_empty() {
                return Err(VectorAssemblerError::EmptyColumnName("inputCols"));
            }
        }
        Ok(Self {
            input_cols,
            output_col,
            handle_invalid: VectorAssemblerHandleInvalid::Error,
        })
    }

    pub fn with_handle_invalid(mut self, handle_invalid: VectorAssemblerHandleInvalid) -> Self {
        self.handle_invalid = handle_invalid;
        self
    }

    pub fn input_cols(&self) -> &[String] {
        &self.input_cols
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn handle_invalid(&self) -> VectorAssemblerHandleInvalid {
        self.handle_invalid
    }

    /// Validates column names against a caller-provided schema name list.
    pub fn validate_columns(&self, schema_columns: &[&str]) -> Result<(), VectorAssemblerError> {
        for input in &self.input_cols {
            if !schema_columns.contains(&input.as_str()) {
                return Err(VectorAssemblerError::MissingInputColumn(input.clone()));
            }
        }
        if schema_columns.contains(&self.output_col.as_str()) {
            return Err(VectorAssemblerError::OutputColumnAlreadyExists(
                self.output_col.clone(),
            ));
        }
        Ok(())
    }

    /// Assembles a row. `Ok(None)` means the row contains a null or scalar NaN
    /// and is skipped under Spark's `handleInvalid="skip"` policy.
    pub fn transform(
        &self,
        values: &[VectorAssemblerValue<'_>],
    ) -> Result<Option<MlVector>, VectorAssemblerError> {
        if values.len() != self.input_cols.len() {
            return Err(VectorAssemblerError::InputCountMismatch {
                expected: self.input_cols.len(),
                actual: values.len(),
            });
        }

        let mut size = 0_usize;
        let mut indices = Vec::new();
        let mut output_values = Vec::new();

        for (column, value) in self.input_cols.iter().zip(values) {
            match value {
                VectorAssemblerValue::Numeric(number) => {
                    if number.is_nan() {
                        match self.handle_invalid {
                            VectorAssemblerHandleInvalid::Error => {
                                return Err(VectorAssemblerError::NaNInput {
                                    column: column.clone(),
                                });
                            }
                            VectorAssemblerHandleInvalid::Skip => return Ok(None),
                            VectorAssemblerHandleInvalid::Keep => {}
                        }
                    }
                    append_scalar(*number, &mut size, &mut indices, &mut output_values)?;
                }
                VectorAssemblerValue::Boolean(boolean) => {
                    append_scalar(
                        if *boolean { 1.0 } else { 0.0 },
                        &mut size,
                        &mut indices,
                        &mut output_values,
                    )?;
                }
                VectorAssemblerValue::Vector(vector) => {
                    append_vector(vector, &mut size, &mut indices, &mut output_values)?;
                }
                VectorAssemblerValue::NullScalar => match self.handle_invalid {
                    VectorAssemblerHandleInvalid::Error => {
                        return Err(VectorAssemblerError::NullInput {
                            column: column.clone(),
                        });
                    }
                    VectorAssemblerHandleInvalid::Skip => return Ok(None),
                    VectorAssemblerHandleInvalid::Keep => {
                        append_scalar(f64::NAN, &mut size, &mut indices, &mut output_values)?;
                    }
                },
                VectorAssemblerValue::NullVector { size: vector_size } => {
                    match self.handle_invalid {
                        VectorAssemblerHandleInvalid::Error => {
                            return Err(VectorAssemblerError::NullInput {
                                column: column.clone(),
                            });
                        }
                        VectorAssemblerHandleInvalid::Skip => return Ok(None),
                        VectorAssemblerHandleInvalid::Keep => {
                            let next_size = checked_size(size, *vector_size)?;
                            for index in size..next_size {
                                indices.push(index);
                                output_values.push(f64::NAN);
                            }
                            size = next_size;
                        }
                    }
                }
            }
        }

        Ok(Some(MlVector::Sparse(SparseVector::new(
            size,
            indices,
            output_values,
        )?)))
    }
}

fn append_scalar(
    value: f64,
    size: &mut usize,
    indices: &mut Vec<usize>,
    values: &mut Vec<f64>,
) -> Result<(), VectorAssemblerError> {
    let next_size = checked_size(*size, 1)?;
    if value != 0.0 {
        indices.push(*size);
        values.push(value);
    }
    *size = next_size;
    Ok(())
}

fn append_vector(
    vector: &MlVector,
    size: &mut usize,
    indices: &mut Vec<usize>,
    values: &mut Vec<f64>,
) -> Result<(), VectorAssemblerError> {
    let offset = *size;
    let next_size = checked_size(offset, vector.size())?;
    match vector {
        MlVector::Dense(vector_values) => {
            for (index, &value) in vector_values.iter().enumerate() {
                if value != 0.0 {
                    indices.push(offset + index);
                    values.push(value);
                }
            }
        }
        MlVector::Sparse(vector) => {
            for (&index, &value) in vector.indices().iter().zip(vector.values()) {
                if value != 0.0 {
                    indices.push(offset + index);
                    values.push(value);
                }
            }
        }
    }
    *size = next_size;
    Ok(())
}

fn checked_size(current: usize, additional: usize) -> Result<usize, VectorAssemblerError> {
    let size = current
        .checked_add(additional)
        .filter(|size| *size <= i32::MAX as usize)
        .ok_or(VectorAssemblerError::OutputSizeOverflow)?;
    Ok(size)
}
