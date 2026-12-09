//! Local Rust core for Spark's `OneHotEncoder` and `OneHotEncoderModel`.
//!
//! This module covers one input column at a time. Spark's DataFrame schema,
//! attribute metadata, multi-column parameters, and persistence are outside
//! this local algorithm API.

use std::fmt;

use crate::{MlVector, SparseVector, VectorError};

/// Spark's `handleInvalid` policy for one-hot encoding.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OneHotEncoderHandleInvalid {
    /// Throw when a category is negative or was not observed at fit time.
    #[default]
    Error,
    /// Encode invalid values in the extra category after the fitted categories.
    Keep,
}

/// Local Spark `OneHotEncoder` configuration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OneHotEncoder {
    drop_last: bool,
    handle_invalid: OneHotEncoderHandleInvalid,
}

impl OneHotEncoder {
    /// Creates an encoder with Spark defaults: `dropLast=true`, `handleInvalid="error"`.
    pub fn new() -> Self {
        Self {
            drop_last: true,
            handle_invalid: OneHotEncoderHandleInvalid::Error,
        }
    }

    pub fn with_drop_last(mut self, drop_last: bool) -> Self {
        self.drop_last = drop_last;
        self
    }

    pub fn with_handle_invalid(mut self, handle_invalid: OneHotEncoderHandleInvalid) -> Self {
        self.handle_invalid = handle_invalid;
        self
    }

    pub fn drop_last(&self) -> bool {
        self.drop_last
    }

    pub fn handle_invalid(&self) -> OneHotEncoderHandleInvalid {
        self.handle_invalid
    }

    /// Infers the category size as `max(index) + 1` and returns a fitted model.
    ///
    /// As in Spark, indices must be finite, non-negative integers representable
    /// by a signed 32-bit integer. Missing values are rejected during fitting.
    pub fn fit<I>(self, categories: I) -> Result<OneHotEncoderModel, OneHotEncoderError>
    where
        I: IntoIterator<Item = Option<f64>>,
    {
        let mut max_index = 0_i32;
        for (row, category) in categories.into_iter().enumerate() {
            let category = category.ok_or(OneHotEncoderError::NullDuringFit { row })?;
            let index = checked_fit_index(category, row)?;
            max_index = max_index.max(index);
        }
        // Spark's distributed aggregation starts from 0, so an empty input
        // produces one category after adding one to the maximum.
        let category_size = usize::try_from(
            max_index
                .checked_add(1)
                .ok_or(OneHotEncoderError::CategorySizeOverflow)?,
        )
        .map_err(|_| OneHotEncoderError::CategorySizeOverflow)?;
        OneHotEncoderModel::new(category_size, self.drop_last, self.handle_invalid)
    }
}

impl Default for OneHotEncoder {
    fn default() -> Self {
        Self::new()
    }
}

/// Fitted local model retaining the original number of categories.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OneHotEncoderModel {
    category_size: usize,
    drop_last: bool,
    handle_invalid: OneHotEncoderHandleInvalid,
}

impl OneHotEncoderModel {
    /// Builds a model from a known category size, as when restoring fitted state.
    pub fn new(
        category_size: usize,
        drop_last: bool,
        handle_invalid: OneHotEncoderHandleInvalid,
    ) -> Result<Self, OneHotEncoderError> {
        if category_size == 0 {
            return Err(OneHotEncoderError::ZeroCategorySize);
        }
        if category_size > i32::MAX as usize {
            return Err(OneHotEncoderError::CategorySizeOverflow);
        }
        Ok(Self {
            category_size,
            drop_last,
            handle_invalid,
        })
    }

    pub fn category_size(&self) -> usize {
        self.category_size
    }

    /// Number of output features after applying Spark's `dropLast`/`keep` rules.
    pub fn output_size(&self) -> usize {
        match (self.drop_last, self.handle_invalid) {
            (false, OneHotEncoderHandleInvalid::Keep) => self.category_size + 1,
            (true, OneHotEncoderHandleInvalid::Error) => self.category_size - 1,
            _ => self.category_size,
        }
    }

    pub fn transform(&self, category: f64) -> Result<MlVector, OneHotEncoderError> {
        self.transform_nullable(Some(category))?
            .ok_or(OneHotEncoderError::UnexpectedNullOutput)
    }

    /// Transforms one numeric category index into a sparse binary vector.
    /// Null input propagates as null, matching Spark SQL UDF null propagation.
    pub fn transform_nullable(
        &self,
        category: Option<f64>,
    ) -> Result<Option<MlVector>, OneHotEncoderError> {
        let Some(category) = category else {
            return Ok(None);
        };
        let (index, valid) = checked_transform_index(category, self.category_size);
        let index = match (valid, self.handle_invalid) {
            (true, _) => index,
            (false, OneHotEncoderHandleInvalid::Keep) => self.category_size,
            (false, OneHotEncoderHandleInvalid::Error) => {
                if category < 0.0 {
                    return Err(OneHotEncoderError::NegativeCategory(category));
                }
                return Err(OneHotEncoderError::UnseenCategory(category));
            }
        };

        let output_size = self.output_size();
        let (indices, values) = if index < output_size {
            (vec![index], vec![1.0])
        } else {
            (Vec::new(), Vec::new())
        };
        let vector = SparseVector::new(output_size, indices, values)?;
        Ok(Some(MlVector::Sparse(vector)))
    }
}

fn checked_fit_index(category: f64, row: usize) -> Result<i32, OneHotEncoderError> {
    if !category.is_finite() || category < 0.0 || category.fract() != 0.0 {
        return Err(OneHotEncoderError::InvalidFitCategory { row, category });
    }
    if category > i32::MAX as f64 {
        return Err(OneHotEncoderError::CategoryIndexOverflow { row, category });
    }
    Ok(category as i32)
}

fn checked_transform_index(category: f64, category_size: usize) -> (usize, bool) {
    if category.is_finite()
        && category >= 0.0
        && category.fract() == 0.0
        && category < category_size as f64
        && category <= usize::MAX as f64
    {
        (category as usize, true)
    } else {
        (0, false)
    }
}

/// Errors surfaced by the local one-hot encoder core.
#[derive(Clone, Debug, PartialEq)]
pub enum OneHotEncoderError {
    NullDuringFit { row: usize },
    InvalidFitCategory { row: usize, category: f64 },
    CategoryIndexOverflow { row: usize, category: f64 },
    CategorySizeOverflow,
    ZeroCategorySize,
    NegativeCategory(f64),
    UnseenCategory(f64),
    UnexpectedNullOutput,
    Vector(VectorError),
}

impl fmt::Display for OneHotEncoderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NullDuringFit { row } => write!(f, "null category at row {row} during fit"),
            Self::InvalidFitCategory { row, category } => write!(
                f,
                "category at row {row} must be a non-negative integer index, got {category}"
            ),
            Self::CategoryIndexOverflow { row, category } => write!(
                f,
                "category at row {row} exceeds the maximum supported index: {category}"
            ),
            Self::CategorySizeOverflow => write!(f, "category size exceeds the supported range"),
            Self::ZeroCategorySize => write!(f, "OneHotEncoder requires at least one category"),
            Self::NegativeCategory(category) => write!(
                f,
                "Negative value: {category}. Input can't be negative. To handle invalid values, set Param handleInvalid to keep"
            ),
            Self::UnseenCategory(category) => write!(
                f,
                "Unseen value: {category}. To handle unseen values, set Param handleInvalid to keep"
            ),
            Self::UnexpectedNullOutput => write!(f, "unexpected null result for non-null input"),
            Self::Vector(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for OneHotEncoderError {}

impl From<VectorError> for OneHotEncoderError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}
