//! Local Rust core for Spark ML `StringIndexer` / `StringIndexerModel`.
//!
//! This models one string input column over in-memory nullable values. It does
//! not implement Spark's Dataset/schema, metadata, persistence, or casting of
//! non-string SQL values.

use std::collections::HashMap;
use std::fmt;

/// Spark's invalid-value handling modes for `StringIndexer`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StringIndexerHandleInvalid {
    /// Fail on null or a label not present during fitting.
    #[default]
    Error,
    /// Drop rows containing null or unknown labels.
    Skip,
    /// Map null and unknown labels to the extra index `num_labels`.
    Keep,
}

/// Spark's label ordering choices.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StringIndexerOrder {
    /// Most frequent label first; ties sort alphabetically ascending.
    #[default]
    FrequencyDesc,
    /// Least frequent label first; ties sort alphabetically ascending.
    FrequencyAsc,
    AlphabetAsc,
    AlphabetDesc,
}

/// Local configuration for fitting a single-column `StringIndexer`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StringIndexer {
    input_col: String,
    output_col: String,
    handle_invalid: StringIndexerHandleInvalid,
    order: StringIndexerOrder,
}

/// Fitted labels and local transform configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StringIndexerModel {
    labels: Vec<String>,
    input_col: String,
    output_col: String,
    handle_invalid: StringIndexerHandleInvalid,
}

/// Errors from the local StringIndexer core.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StringIndexerError {
    EmptyColumnName(&'static str),
    SameInputOutputColumn,
    InvalidValue { row: usize, value: Option<String> },
    IndexOutOfRange(usize),
}

impl fmt::Display for StringIndexerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyColumnName(which) => write!(f, "StringIndexer {which} column name is empty"),
            Self::SameInputOutputColumn => {
                write!(f, "StringIndexer input and output columns must differ")
            }
            Self::InvalidValue {
                row,
                value: Some(value),
            } => write!(
                f,
                "StringIndexer encountered unseen label {value:?} at row {row}"
            ),
            Self::InvalidValue { row, value: None } => {
                write!(f, "StringIndexer encountered NULL value at row {row}")
            }
            Self::IndexOutOfRange(index) => write!(
                f,
                "StringIndexer label index {index} cannot be represented as f64"
            ),
        }
    }
}

impl std::error::Error for StringIndexerError {}

impl Default for StringIndexer {
    fn default() -> Self {
        Self::new("input", "indexed").expect("static default names are valid")
    }
}

impl StringIndexer {
    /// Create a single-column indexer. Spark defaults are `frequencyDesc` and `error`.
    pub fn new(
        input_col: impl Into<String>,
        output_col: impl Into<String>,
    ) -> Result<Self, StringIndexerError> {
        let input_col = input_col.into();
        let output_col = output_col.into();
        validate_columns(&input_col, &output_col)?;
        Ok(Self {
            input_col,
            output_col,
            handle_invalid: StringIndexerHandleInvalid::default(),
            order: StringIndexerOrder::default(),
        })
    }

    pub fn with_handle_invalid(mut self, handle_invalid: StringIndexerHandleInvalid) -> Self {
        self.handle_invalid = handle_invalid;
        self
    }

    pub fn with_order(mut self, order: StringIndexerOrder) -> Self {
        self.order = order;
        self
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }
    pub fn output_col(&self) -> &str {
        &self.output_col
    }
    pub fn handle_invalid(&self) -> StringIndexerHandleInvalid {
        self.handle_invalid
    }
    pub fn order(&self) -> StringIndexerOrder {
        self.order
    }

    /// Fit ordered labels. Nulls do not contribute to label counts, matching Spark.
    pub fn fit(&self, values: &[Option<String>]) -> StringIndexerModel {
        let mut frequencies: HashMap<&str, usize> = HashMap::new();
        for label in values.iter().flatten() {
            *frequencies.entry(label.as_str()).or_default() += 1;
        }
        let mut labels: Vec<String> = frequencies
            .keys()
            .map(|label| (*label).to_owned())
            .collect();
        match self.order {
            StringIndexerOrder::FrequencyDesc | StringIndexerOrder::FrequencyAsc => {
                let ascending = self.order == StringIndexerOrder::FrequencyAsc;
                labels.sort_by(|left, right| {
                    let left_count = frequencies[left.as_str()];
                    let right_count = frequencies[right.as_str()];
                    (if ascending {
                        left_count.cmp(&right_count)
                    } else {
                        right_count.cmp(&left_count)
                    })
                    .then_with(|| left.cmp(right))
                });
            }
            StringIndexerOrder::AlphabetAsc => labels.sort(),
            StringIndexerOrder::AlphabetDesc => labels.sort_by(|a, b| b.cmp(a)),
        }
        StringIndexerModel {
            labels,
            input_col: self.input_col.clone(),
            output_col: self.output_col.clone(),
            handle_invalid: self.handle_invalid,
        }
    }
}

impl StringIndexerModel {
    pub fn labels(&self) -> &[String] {
        &self.labels
    }
    pub fn input_col(&self) -> &str {
        &self.input_col
    }
    pub fn output_col(&self) -> &str {
        &self.output_col
    }
    pub fn handle_invalid(&self) -> StringIndexerHandleInvalid {
        self.handle_invalid
    }

    /// Transform nullable strings to Spark-compatible zero-based `DoubleType` indexes.
    /// In `Skip` mode invalid rows are omitted, so output length may be shorter than input.
    /// In `Keep` mode the final index is `labels.len()` (the metadata label is `__unknown`).
    pub fn transform(&self, values: &[Option<String>]) -> Result<Vec<f64>, StringIndexerError> {
        let indices: HashMap<&str, usize> = self
            .labels
            .iter()
            .enumerate()
            .map(|(index, label)| (label.as_str(), index))
            .collect();
        let mut output = Vec::with_capacity(values.len());
        for (row, value) in values.iter().enumerate() {
            let index = value
                .as_deref()
                .and_then(|label| indices.get(label).copied());
            let index = match (index, value, self.handle_invalid) {
                (Some(index), _, _) => Some(index),
                (None, _, StringIndexerHandleInvalid::Keep) => Some(self.labels.len()),
                (None, _, StringIndexerHandleInvalid::Skip) => None,
                (None, value, StringIndexerHandleInvalid::Error) => {
                    return Err(StringIndexerError::InvalidValue {
                        row,
                        value: value.clone(),
                    });
                }
            };
            if let Some(index) = index {
                output.push(index as f64);
            }
        }
        Ok(output)
    }

    /// Spark appends this label to output nominal metadata in `keep` mode.
    pub fn output_labels(&self) -> Vec<String> {
        let mut labels = self.labels.clone();
        if self.handle_invalid == StringIndexerHandleInvalid::Keep {
            labels.push("__unknown".to_owned());
        }
        labels
    }
}

fn validate_columns(input_col: &str, output_col: &str) -> Result<(), StringIndexerError> {
    if input_col.is_empty() {
        return Err(StringIndexerError::EmptyColumnName("input"));
    }
    if output_col.is_empty() {
        return Err(StringIndexerError::EmptyColumnName("output"));
    }
    if input_col == output_col {
        return Err(StringIndexerError::SameInputOutputColumn);
    }
    Ok(())
}
