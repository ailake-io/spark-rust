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
    uid: String,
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
    Persistence(String),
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
            Self::Persistence(detail) => {
                write!(f, "Bucketizer persistence failed: {detail}")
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
            uid: crate::string_indexer::generate_ml_uid("Bucketizer"),
            input_col: String::new(),
            output_col: String::new(),
            splits,
            handle_invalid: BucketizerHandleInvalid::Error,
        })
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    pub fn handle_invalid(&self) -> BucketizerHandleInvalid {
        self.handle_invalid
    }

    fn handle_invalid_name(&self) -> &'static str {
        match self.handle_invalid {
            BucketizerHandleInvalid::Error => "error",
            BucketizerHandleInvalid::Skip => "skip",
            BucketizerHandleInvalid::Keep => "keep",
        }
    }

    /// Write in Spark 4.3.0's `Bucketizer` layout (metadata only).
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), BucketizerError> {
        let default_output = format!("{}__output", self.uid);
        let mut param_map = serde_json::Map::new();
        if self.handle_invalid != BucketizerHandleInvalid::Error {
            param_map.insert(
                "handleInvalid".to_string(),
                serde_json::Value::String(self.handle_invalid_name().to_string()),
            );
        }
        param_map.insert(
            "inputCol".to_string(),
            serde_json::Value::String(self.input_col.clone()),
        );
        if self.output_col != default_output {
            param_map.insert(
                "outputCol".to_string(),
                serde_json::Value::String(self.output_col.clone()),
            );
        }
        param_map.insert(
            "splits".to_string(),
            serde_json::Value::Array(crate::spark_splits_to_json(&self.splits)),
        );
        let mut default_map = serde_json::Map::new();
        default_map.insert(
            "handleInvalid".to_string(),
            serde_json::Value::String("error".to_string()),
        );
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        crate::spark_ml_write_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.Bucketizer",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(BucketizerError::Persistence)
    }

    /// Load a transformer written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, BucketizerError> {
        let (uid, params) = crate::spark_ml_load_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.Bucketizer",
        )
        .map_err(BucketizerError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let splits_json = params
            .get("splits")
            .and_then(|v| v.as_array())
            .ok_or_else(|| BucketizerError::Persistence("missing splits param".to_string()))?;
        let splits =
            crate::spark_splits_from_json(splits_json).map_err(BucketizerError::Persistence)?;
        let mut bucketizer = Self::new(splits)?;
        bucketizer.uid = if uid.is_empty() {
            crate::string_indexer::generate_ml_uid("Bucketizer")
        } else {
            uid
        };
        bucketizer.input_col = text("inputCol").unwrap_or_else(|| "input".to_string());
        bucketizer.output_col = text("outputCol").unwrap_or_else(|| "bucket".to_string());
        bucketizer.handle_invalid = match text("handleInvalid").as_deref() {
            Some("skip") => BucketizerHandleInvalid::Skip,
            Some("keep") => BucketizerHandleInvalid::Keep,
            _ => BucketizerHandleInvalid::Error,
        };
        Ok(bucketizer)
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
