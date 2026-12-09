//! Local Rust core for Spark ML `VectorIndexer`.
//!
//! Features with at most `maxCategories` distinct values are indexed in
//! ascending numeric order, with zero reserved as category index zero when it
//! occurs. Continuous features pass through unchanged. Spark DataFrame schema
//! metadata, distributed fitting and persistence are outside this local core.

use std::collections::{HashMap, HashSet};
use std::fmt;

use crate::{MlVector, SparseVector, VectorError};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum VectorIndexerHandleInvalid {
    #[default]
    Error,
    Skip,
    Keep,
}

#[derive(Clone, Debug, PartialEq)]
pub struct VectorIndexer {
    max_categories: usize,
    input_col: String,
    output_col: String,
    handle_invalid: VectorIndexerHandleInvalid,
}

#[derive(Clone, Debug, PartialEq)]
struct CategoryMap {
    values: Vec<f64>,
    index_by_bits: HashMap<u64, usize>,
}

impl CategoryMap {
    fn from_sorted_values(values: Vec<f64>) -> Self {
        let index_by_bits = values
            .iter()
            .copied()
            .enumerate()
            .map(|(index, value)| (value_key(value), index))
            .collect();
        Self {
            values,
            index_by_bits,
        }
    }

    fn index(&self, value: f64) -> Option<usize> {
        self.index_by_bits.get(&value_key(value)).copied()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct VectorIndexerModel {
    category_maps: Vec<Option<CategoryMap>>,
    input_col: String,
    output_col: String,
    handle_invalid: VectorIndexerHandleInvalid,
}

#[derive(Clone, Debug, PartialEq)]
pub enum VectorIndexerError {
    InvalidMaxCategories(usize),
    EmptyInput,
    NoFeatures,
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    TransformDimensionMismatch {
        expected: usize,
        actual: usize,
    },
    InvalidValue {
        feature: usize,
        value: f64,
    },
    EmptyColumnName(&'static str),
    Vector(VectorError),
}

impl fmt::Display for VectorIndexerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidMaxCategories(value) => write!(
                f,
                "maxCategories must be between 2 and {}, got {value}",
                i32::MAX
            ),
            Self::EmptyInput => write!(f, "VectorIndexer requires at least one input vector"),
            Self::NoFeatures => write!(f, "VectorIndexer requires vectors with features"),
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "VectorIndexer sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::TransformDimensionMismatch { expected, actual } => write!(
                f,
                "VectorIndexer transform vector has dimension {actual}, expected {expected}"
            ),
            Self::InvalidValue { feature, value } => write!(
                f,
                "VectorIndexer encountered unseen value {value} at feature index {feature}"
            ),
            Self::EmptyColumnName(param) => write!(f, "VectorIndexer {param} must not be empty"),
            Self::Vector(error) => write!(f, "VectorIndexer vector operation failed: {error}"),
        }
    }
}

impl std::error::Error for VectorIndexerError {}

impl From<VectorError> for VectorIndexerError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

impl Default for VectorIndexer {
    fn default() -> Self {
        Self {
            max_categories: 20,
            input_col: String::new(),
            output_col: String::new(),
            handle_invalid: VectorIndexerHandleInvalid::Error,
        }
    }
}

impl VectorIndexer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_categories(mut self, value: usize) -> Result<Self, VectorIndexerError> {
        if !(2..=i32::MAX as usize).contains(&value) {
            return Err(VectorIndexerError::InvalidMaxCategories(value));
        }
        self.max_categories = value;
        Ok(self)
    }

    pub fn with_input_col(mut self, value: impl Into<String>) -> Self {
        self.input_col = value.into();
        self
    }

    pub fn with_output_col(mut self, value: impl Into<String>) -> Self {
        self.output_col = value.into();
        self
    }

    pub fn with_handle_invalid(mut self, value: VectorIndexerHandleInvalid) -> Self {
        self.handle_invalid = value;
        self
    }

    pub fn max_categories(&self) -> usize {
        self.max_categories
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn handle_invalid(&self) -> VectorIndexerHandleInvalid {
        self.handle_invalid
    }

    pub fn validate_columns(
        &self,
        vector_columns: &[&str],
        existing_columns: &[&str],
    ) -> Result<(), VectorIndexerError> {
        if self.input_col.is_empty() || !vector_columns.contains(&self.input_col.as_str()) {
            return Err(VectorIndexerError::EmptyColumnName("inputCol"));
        }
        if self.output_col.is_empty() || existing_columns.contains(&self.output_col.as_str()) {
            return Err(VectorIndexerError::EmptyColumnName("outputCol"));
        }
        Ok(())
    }

    /// Fits category maps locally. A feature becomes continuous after the
    /// `(maxCategories + 1)`th distinct value is observed. Sparse implicit
    /// zeros are included in fitting, as they are in Spark's `CategoryStats`.
    pub fn fit(&self, vectors: &[MlVector]) -> Result<VectorIndexerModel, VectorIndexerError> {
        if !(2..=i32::MAX as usize).contains(&self.max_categories) {
            return Err(VectorIndexerError::InvalidMaxCategories(
                self.max_categories,
            ));
        }
        let first = vectors.first().ok_or(VectorIndexerError::EmptyInput)?;
        let dimension = first.size();
        if dimension == 0 {
            return Err(VectorIndexerError::NoFeatures);
        }

        // Retain at most maxCategories + 1 values per feature: the extra value
        // proves that the feature is continuous and further collection is not
        // needed. Hashes canonicalize signed zero and NaN like Spark's map keys.
        let mut values = vec![Vec::<f64>::new(); dimension];
        let mut seen = vec![HashSet::<u64>::new(); dimension];
        for (sample, vector) in vectors.iter().enumerate() {
            if vector.size() != dimension {
                return Err(VectorIndexerError::DimensionMismatch {
                    sample,
                    expected: dimension,
                    actual: vector.size(),
                });
            }
            for (feature, value) in vector.to_dense().into_iter().enumerate() {
                if values[feature].len() <= self.max_categories {
                    let value = canonical_value(value);
                    if seen[feature].insert(value.to_bits()) {
                        values[feature].push(value);
                    }
                }
            }
        }

        let category_maps = values
            .into_iter()
            .map(|mut feature_values| {
                if feature_values.len() > self.max_categories {
                    return None;
                }
                let contains_zero = feature_values.iter().any(|value| *value == 0.0);
                feature_values.retain(|value| *value != 0.0);
                feature_values.sort_by(f64::total_cmp);
                if contains_zero {
                    feature_values.insert(0, 0.0);
                }
                Some(CategoryMap::from_sorted_values(feature_values))
            })
            .collect();

        Ok(VectorIndexerModel {
            category_maps,
            input_col: self.input_col.clone(),
            output_col: self.output_col.clone(),
            handle_invalid: self.handle_invalid,
        })
    }
}

impl VectorIndexerModel {
    /// Returns sorted category values per feature; `None` marks a continuous feature.
    pub fn category_values(&self) -> Vec<Option<&[f64]>> {
        self.category_maps
            .iter()
            .map(|map| map.as_ref().map(|map| map.values.as_slice()))
            .collect()
    }

    pub fn num_features(&self) -> usize {
        self.category_maps.len()
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn handle_invalid(&self) -> VectorIndexerHandleInvalid {
        self.handle_invalid
    }

    /// Indexes known categorical values. For sparse vectors, implicit zeros
    /// remain zero; Spark likewise only inspects explicitly stored values at
    /// transform time, even if zero was not observed during fitting.
    /// Returns `None` when `handleInvalid=skip` rejects this row.
    pub fn transform(&self, vector: &MlVector) -> Result<Option<MlVector>, VectorIndexerError> {
        if vector.size() != self.num_features() {
            return Err(VectorIndexerError::TransformDimensionMismatch {
                expected: self.num_features(),
                actual: vector.size(),
            });
        }
        match vector {
            MlVector::Dense(values) => {
                let mut output = values.clone();
                for (feature, category_map) in self.category_maps.iter().enumerate() {
                    let Some(category_map) = category_map else {
                        continue;
                    };
                    output[feature] = match category_map.index(values[feature]) {
                        Some(index) => index as f64,
                        None => match self.handle_invalid {
                            VectorIndexerHandleInvalid::Error => {
                                return Err(VectorIndexerError::InvalidValue {
                                    feature,
                                    value: values[feature],
                                });
                            }
                            VectorIndexerHandleInvalid::Skip => return Ok(None),
                            VectorIndexerHandleInvalid::Keep => category_map.values.len() as f64,
                        },
                    };
                }
                Ok(Some(MlVector::Dense(output)))
            }
            MlVector::Sparse(sparse) => {
                let mut output_values = sparse.values().to_vec();
                for (&feature, value) in sparse.indices().iter().zip(&mut output_values) {
                    let Some(category_map) = &self.category_maps[feature] else {
                        continue;
                    };
                    *value = match category_map.index(*value) {
                        Some(index) => index as f64,
                        None => match self.handle_invalid {
                            VectorIndexerHandleInvalid::Error => {
                                return Err(VectorIndexerError::InvalidValue {
                                    feature,
                                    value: *value,
                                });
                            }
                            VectorIndexerHandleInvalid::Skip => return Ok(None),
                            VectorIndexerHandleInvalid::Keep => category_map.values.len() as f64,
                        },
                    };
                }
                Ok(Some(MlVector::Sparse(SparseVector::new(
                    sparse.size(),
                    sparse.indices().to_vec(),
                    output_values,
                )?)))
            }
        }
    }

    pub fn transform_column(
        &self,
        vectors: &[MlVector],
    ) -> Result<Vec<Option<MlVector>>, VectorIndexerError> {
        vectors
            .iter()
            .map(|vector| self.transform(vector))
            .collect()
    }
}

fn canonical_value(value: f64) -> f64 {
    if value == 0.0 {
        0.0
    } else if value.is_nan() {
        f64::NAN
    } else {
        value
    }
}

fn value_key(value: f64) -> u64 {
    canonical_value(value).to_bits()
}
