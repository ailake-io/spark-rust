//! Local validation core for Spark ML's `VectorSizeHint`.
//!
//! The caller supplies an existing metadata size and applies the returned
//! expected size to its DataFrame/Arrow field. This module does not serialize
//! Spark `AttributeGroup` metadata or alter a DataFrame schema itself.

use std::fmt;

use crate::MlVector;

/// Spark's invalid-vector policy for `VectorSizeHint`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum VectorSizeHintHandleInvalid {
    /// Fail on a null vector or a vector with the wrong size.
    #[default]
    Error,
    /// Drop rows with null vectors or a size different from the hint.
    Skip,
    /// Keep all rows without checking vector contents.
    Optimistic,
}

/// Local `VectorSizeHint` parameters and validation behavior.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorSizeHint {
    input_col: String,
    size: usize,
    handle_invalid: VectorSizeHintHandleInvalid,
}

/// Errors from local `VectorSizeHint` configuration or validation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VectorSizeHintError {
    EmptyInputColumn,
    SizeOutOfRange(usize),
    ExistingMetadataMismatch { expected: usize, actual: usize },
    NullVector,
    VectorSizeMismatch { expected: usize, actual: usize },
}

impl fmt::Display for VectorSizeHintError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInputColumn => write!(f, "VectorSizeHint inputCol must not be empty"),
            Self::SizeOutOfRange(size) => {
                write!(f, "VectorSizeHint size exceeds Spark's INT range: {size}")
            }
            Self::ExistingMetadataMismatch { expected, actual } => write!(
                f,
                "VectorSizeHint size {expected} conflicts with existing metadata size {actual}"
            ),
            Self::NullVector => write!(
                f,
                "Got null vector in VectorSizeHint; set handleInvalid to 'skip' to filter invalid rows"
            ),
            Self::VectorSizeMismatch { expected, actual } => write!(
                f,
                "VectorSizeHint expected a vector of size {expected} but got {actual}"
            ),
        }
    }
}

impl std::error::Error for VectorSizeHintError {}

impl VectorSizeHint {
    /// Creates a hint with Spark's default `handleInvalid="error"`.
    pub fn new(input_col: impl Into<String>, size: usize) -> Result<Self, VectorSizeHintError> {
        let input_col = input_col.into();
        if input_col.is_empty() {
            return Err(VectorSizeHintError::EmptyInputColumn);
        }
        if size > i32::MAX as usize {
            return Err(VectorSizeHintError::SizeOutOfRange(size));
        }
        Ok(Self {
            input_col,
            size,
            handle_invalid: VectorSizeHintHandleInvalid::Error,
        })
    }

    pub fn with_handle_invalid(mut self, handle_invalid: VectorSizeHintHandleInvalid) -> Self {
        self.handle_invalid = handle_invalid;
        self
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn size(&self) -> usize {
        self.size
    }

    pub fn handle_invalid(&self) -> VectorSizeHintHandleInvalid {
        self.handle_invalid
    }

    /// Validates a pre-existing metadata size and returns the size to annotate.
    /// `None` means the field does not currently declare a vector size.
    pub fn metadata_size(&self, existing: Option<usize>) -> Result<usize, VectorSizeHintError> {
        if let Some(actual) = existing {
            if actual != self.size {
                return Err(VectorSizeHintError::ExistingMetadataMismatch {
                    expected: self.size,
                    actual,
                });
            }
        }
        Ok(self.size)
    }

    /// Validates one row's nullable vector.
    ///
    /// Returns `true` when the row should be kept and `false` when Spark's
    /// `handleInvalid="skip"` policy drops it. `optimistic` deliberately does
    /// not inspect nullability or vector length.
    pub fn validate_row(&self, vector: Option<&MlVector>) -> Result<bool, VectorSizeHintError> {
        match self.handle_invalid {
            VectorSizeHintHandleInvalid::Optimistic => Ok(true),
            VectorSizeHintHandleInvalid::Skip => Ok(matches!(
                vector,
                Some(vector) if vector.size() == self.size
            )),
            VectorSizeHintHandleInvalid::Error => {
                let vector = vector.ok_or(VectorSizeHintError::NullVector)?;
                let actual = vector.size();
                if actual == self.size {
                    Ok(true)
                } else {
                    Err(VectorSizeHintError::VectorSizeMismatch {
                        expected: self.size,
                        actual,
                    })
                }
            }
        }
    }
}
