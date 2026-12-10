//! Local Rust core for Spark ML's `FeatureHasher`.
//!
//! Numeric columns hash their names and contribute their numeric values.
//! String/boolean columns, and numeric columns explicitly marked categorical,
//! hash `column=value` and contribute one. Nulls are ignored. Spark DataFrame
//! schema validation, metadata, distributed execution, and persistence remain
//! outside this local row API.

use std::collections::{HashMap, HashSet};
use std::fmt;

use crate::{HashingTerm, MlVector, SparseVector, VectorError, hashing_tf::murmur3_hash};

/// One value from an input column supported by Spark's FeatureHasher.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum FeatureHasherValue<'a> {
    Null,
    /// A numeric value represented as Spark SQL DOUBLE.
    Numeric(f64),
    Byte(i8),
    Short(i16),
    Integer(i32),
    Long(i64),
    Float(f32),
    Boolean(bool),
    String(&'a str),
}

/// Errors from local FeatureHasher configuration or transformation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeatureHasherError {
    InvalidNumFeatures(usize),
    InputCountMismatch { expected: usize, actual: usize },
    EmptyColumnName,
    Vector(VectorError),
}

impl fmt::Display for FeatureHasherError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidNumFeatures(size) => {
                write!(
                    f,
                    "FeatureHasher numFeatures must be in 1..=INT_MAX, got {size}"
                )
            }
            Self::InputCountMismatch { expected, actual } => write!(
                f,
                "FeatureHasher expected {expected} input values, received {actual}"
            ),
            Self::EmptyColumnName => {
                write!(f, "FeatureHasher input column names must not be empty")
            }
            Self::Vector(error) => write!(f, "FeatureHasher vector creation failed: {error}"),
        }
    }
}

impl std::error::Error for FeatureHasherError {}

impl From<VectorError> for FeatureHasherError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

/// Spark ML FeatureHasher configuration for an ordered list of input columns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeatureHasher {
    input_cols: Vec<String>,
    num_features: usize,
    categorical_cols: HashSet<String>,
}

impl FeatureHasher {
    /// Creates a hasher with Spark's default `numFeatures=2^18`.
    pub fn new(input_cols: Vec<String>) -> Result<Self, FeatureHasherError> {
        if input_cols.iter().any(String::is_empty) {
            return Err(FeatureHasherError::EmptyColumnName);
        }
        Ok(Self {
            input_cols,
            num_features: 1 << 18,
            categorical_cols: HashSet::new(),
        })
    }

    pub fn with_num_features(mut self, num_features: usize) -> Result<Self, FeatureHasherError> {
        if num_features == 0 || num_features > i32::MAX as usize {
            return Err(FeatureHasherError::InvalidNumFeatures(num_features));
        }
        self.num_features = num_features;
        Ok(self)
    }

    /// Marks selected numeric columns as categorical. Names outside `inputCols`
    /// are ignored, matching Spark's warning-only behavior for unused names.
    pub fn with_categorical_cols(
        mut self,
        categorical_cols: impl IntoIterator<Item = String>,
    ) -> Self {
        let inputs = self
            .input_cols
            .iter()
            .map(String::as_str)
            .collect::<HashSet<_>>();
        self.categorical_cols = categorical_cols
            .into_iter()
            .filter(|column| inputs.contains(column.as_str()))
            .collect();
        self
    }

    pub fn input_cols(&self) -> &[String] {
        &self.input_cols
    }

    pub fn num_features(&self) -> usize {
        self.num_features
    }

    pub fn categorical_cols(&self) -> &HashSet<String> {
        &self.categorical_cols
    }

    /// Hashes one row into a sparse vector. Numeric values in the same bucket
    /// are summed; categorical collisions add indicators. Null values are
    /// skipped, and numeric zero still creates its hashed sparse entry.
    pub fn transform(
        &self,
        values: &[FeatureHasherValue<'_>],
    ) -> Result<MlVector, FeatureHasherError> {
        if values.len() != self.input_cols.len() {
            return Err(FeatureHasherError::InputCountMismatch {
                expected: self.input_cols.len(),
                actual: values.len(),
            });
        }

        let mut features = HashMap::<usize, f64>::new();
        for (column, value) in self.input_cols.iter().zip(values) {
            match value {
                FeatureHasherValue::Null => {}
                FeatureHasherValue::Numeric(number) => {
                    if self.categorical_cols.contains(column) {
                        let term = format!("{column}={}", java_double_string(*number));
                        self.add_categorical(&term, &mut features);
                    } else {
                        let index = self.index_of_string(column);
                        *features.entry(index).or_default() += *number;
                    }
                }
                FeatureHasherValue::Byte(number) => {
                    self.add_numeric_or_category(
                        column,
                        f64::from(*number),
                        number.to_string(),
                        &mut features,
                    );
                }
                FeatureHasherValue::Short(number) => {
                    self.add_numeric_or_category(
                        column,
                        f64::from(*number),
                        number.to_string(),
                        &mut features,
                    );
                }
                FeatureHasherValue::Integer(number) => {
                    self.add_numeric_or_category(
                        column,
                        f64::from(*number),
                        number.to_string(),
                        &mut features,
                    );
                }
                FeatureHasherValue::Long(number) => {
                    self.add_numeric_or_category(
                        column,
                        *number as f64,
                        number.to_string(),
                        &mut features,
                    );
                }
                FeatureHasherValue::Float(number) => {
                    self.add_numeric_or_category(
                        column,
                        f64::from(*number),
                        java_float_string(*number),
                        &mut features,
                    );
                }
                FeatureHasherValue::Boolean(boolean) => {
                    let term = format!("{column}={boolean}");
                    self.add_categorical(&term, &mut features);
                }
                FeatureHasherValue::String(string) => {
                    let term = format!("{column}={string}");
                    self.add_categorical(&term, &mut features);
                }
            }
        }

        let mut entries = features.into_iter().collect::<Vec<_>>();
        entries.sort_unstable_by_key(|(index, _)| *index);
        let (indices, data): (Vec<_>, Vec<_>) = entries.into_iter().unzip();
        Ok(MlVector::Sparse(SparseVector::new(
            self.num_features,
            indices,
            data,
        )?))
    }

    fn index_of_string(&self, value: &str) -> usize {
        (murmur3_hash(HashingTerm::String(value)) as i64).rem_euclid(self.num_features as i64)
            as usize
    }

    fn add_categorical(&self, term: &str, features: &mut HashMap<usize, f64>) {
        let index = self.index_of_string(term);
        *features.entry(index).or_default() += 1.0;
    }

    fn add_numeric_or_category(
        &self,
        column: &str,
        value: f64,
        categorical_string: String,
        features: &mut HashMap<usize, f64>,
    ) {
        if self.categorical_cols.contains(column) {
            let term = format!("{column}={categorical_string}");
            self.add_categorical(&term, features);
        } else {
            let index = self.index_of_string(column);
            *features.entry(index).or_default() += value;
        }
    }
}

impl Default for FeatureHasher {
    fn default() -> Self {
        Self {
            input_cols: Vec::new(),
            num_features: 1 << 18,
            categorical_cols: HashSet::new(),
        }
    }
}

fn java_double_string(value: f64) -> String {
    if value.is_nan() {
        "NaN".to_owned()
    } else if value == f64::INFINITY {
        "Infinity".to_owned()
    } else if value == f64::NEG_INFINITY {
        "-Infinity".to_owned()
    } else {
        let rendered = format!("{value:?}");
        if rendered.contains('.') || rendered.contains('e') || rendered.contains('E') {
            rendered
        } else {
            format!("{rendered}.0")
        }
    }
}

fn java_float_string(value: f32) -> String {
    if value.is_nan() {
        "NaN".to_owned()
    } else if value == f32::INFINITY {
        "Infinity".to_owned()
    } else if value == f32::NEG_INFINITY {
        "-Infinity".to_owned()
    } else {
        let rendered = format!("{value:?}");
        if rendered.contains('.') || rendered.contains('e') || rendered.contains('E') {
            rendered
        } else {
            format!("{rendered}.0")
        }
    }
}
