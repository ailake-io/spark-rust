//! Local Rust core for Spark ML's `Bucketizer`.
//!
//! This maps values into the half-open split intervals `[lower, upper)`,
//! including the final upper split in the last bucket. Spark DataFrame schema,
//! multi-column orchestration, row filtering, and persistence are outside this
//! scalar core.

use std::fmt;

/// Spark's policy for invalid values passed to `Bucketizer`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BucketizerHandleInvalid {
    /// Return an error for NaN values.
    #[default]
    Error,
    /// Mark NaN values as rows to skip. In a multi-column transform, Spark
    /// skips the entire row if any input column is null or NaN.
    Skip,
    /// Assign NaN values to an extra bucket after all split buckets.
    Keep,
}

/// Local Spark `Bucketizer` parameters for one numeric input column.
#[derive(Clone, Debug, PartialEq)]
pub struct Bucketizer {
    input_col: String,
    output_col: String,
    splits: Vec<f64>,
    handle_invalid: BucketizerHandleInvalid,
}

/// Errors from local Bucketizer configuration or transformation.
#[derive(Clone, Debug, PartialEq)]
pub enum BucketizerError {
    InvalidSplitsLength(usize),
    InvalidSplitOrder { index: usize, left: f64, right: f64 },
    NaNSplit { index: usize },
    NaNInput,
    OutOfBounds { value: f64, lower: f64, upper: f64 },
    EmptyColumnName(&'static str),
}

impl fmt::Display for BucketizerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidSplitsLength(length) => write!(
                f,
                "Bucketizer requires at least three split points, got {length}"
            ),
            Self::InvalidSplitOrder { index, left, right } => write!(
                f,
                "Bucketizer splits must be strictly increasing: split {index} is {left}, next is {right}"
            ),
            Self::NaNSplit { index } => {
                write!(f, "Bucketizer split at index {index} must not be NaN")
            }
            Self::NaNInput => write!(
                f,
                "Bucketizer encountered NaN value. To handle or skip NaNs, set handleInvalid."
            ),
            Self::OutOfBounds {
                value,
                lower,
                upper,
            } => write!(
                f,
                "Feature value {value} out of Bucketizer bounds [{lower}, {upper}]"
            ),
            Self::EmptyColumnName(which) => {
                write!(f, "Bucketizer {which} column name must not be empty")
            }
        }
    }
}

impl std::error::Error for BucketizerError {}

impl Bucketizer {
    /// Creates a Bucketizer using Spark's default `handleInvalid="error"`.
    pub fn new(splits: Vec<f64>) -> Result<Self, BucketizerError> {
        validate_splits(&splits)?;
        Ok(Self {
            input_col: String::new(),
            output_col: String::new(),
            splits,
            handle_invalid: BucketizerHandleInvalid::Error,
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

    pub fn with_handle_invalid(mut self, handle_invalid: BucketizerHandleInvalid) -> Self {
        self.handle_invalid = handle_invalid;
        self
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn splits(&self) -> &[f64] {
        &self.splits
    }

    pub fn handle_invalid(&self) -> BucketizerHandleInvalid {
        self.handle_invalid
    }

    /// Checks that configured column names can be used with a DataFrame.
    pub fn validate_columns(&self) -> Result<(), BucketizerError> {
        if self.input_col.is_empty() {
            return Err(BucketizerError::EmptyColumnName("inputCol"));
        }
        if self.output_col.is_empty() {
            return Err(BucketizerError::EmptyColumnName("outputCol"));
        }
        Ok(())
    }

    /// Returns the bucket index as a `f64`, matching Spark's output type.
    /// `Ok(None)` means the value is a NaN configured to be skipped.
    pub fn transform(&self, value: f64) -> Result<Option<f64>, BucketizerError> {
        if value.is_nan() {
            return match self.handle_invalid {
                BucketizerHandleInvalid::Error => Err(BucketizerError::NaNInput),
                BucketizerHandleInvalid::Skip => Ok(None),
                BucketizerHandleInvalid::Keep => Ok(Some((self.splits.len() - 1) as f64)),
            };
        }

        if value < self.splits[0] || value > self.splits[self.splits.len() - 1] {
            return Err(BucketizerError::OutOfBounds {
                value,
                lower: self.splits[0],
                upper: self.splits[self.splits.len() - 1],
            });
        }

        let last = self.splits.len() - 1;
        if value == self.splits[last] {
            return Ok(Some((last - 1) as f64));
        }

        let bucket = match self
            .splits
            .binary_search_by(|split| split.partial_cmp(&value).expect("validated non-NaN split"))
        {
            Ok(index) => index,
            Err(insertion_index) => insertion_index - 1,
        };
        Ok(Some(bucket as f64))
    }

    /// Transforms a nullable value. Spark's `skip` path drops null and NaN
    /// rows; for `error` and `keep`, a null input produces a null output.
    pub fn transform_nullable(&self, value: Option<f64>) -> Result<Option<f64>, BucketizerError> {
        match value {
            Some(value) => self.transform(value),
            None => Ok(None),
        }
    }
}

fn validate_splits(splits: &[f64]) -> Result<(), BucketizerError> {
    if splits.len() < 3 {
        return Err(BucketizerError::InvalidSplitsLength(splits.len()));
    }
    for (index, &split) in splits.iter().enumerate() {
        if split.is_nan() {
            return Err(BucketizerError::NaNSplit { index });
        }
        if let Some(&right) = splits.get(index + 1) {
            if split >= right {
                return Err(BucketizerError::InvalidSplitOrder {
                    index,
                    left: split,
                    right,
                });
            }
        }
    }
    Ok(())
}
