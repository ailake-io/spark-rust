//! Local Rust core for Spark ML `IndexToString`.
//!
//! This transformer works on nullable `f64` values and explicit labels. Spark
//! can also read labels from nominal column metadata when `labels` is empty;
//! that metadata path is unavailable in this DataFrame-independent core.
//!
//! Spark 4.3.0 casts the input to `IntegerType` before checking bounds. This
//! implementation truncates finite floating-point values toward zero and
//! saturates within the JVM conversion range; NaN/infinity raise an ANSI cast
//! overflow, while an index outside `[0, labels.len())` raises `Unseen index`.

use std::fmt;

/// Local `IndexToString` transformer with labels supplied in index order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexToString {
    uid: String,
    input_col: String,
    output_col: String,
    labels: Vec<String>,
}

/// Errors from the local `IndexToString` core.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IndexToStringError {
    EmptyColumnName(&'static str),
    SameInputOutputColumn,
    LabelsRequired,
    UnseenIndex { row: usize, index: Option<i32> },
    CastOverflow { row: usize, value: String },
    Persistence(String),
}

impl fmt::Display for IndexToStringError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyColumnName(which) => {
                write!(f, "IndexToString {which} column name is empty")
            }
            Self::SameInputOutputColumn => {
                write!(f, "IndexToString input and output columns must differ")
            }
            Self::LabelsRequired => write!(
                f,
                "IndexToString requires explicit labels when input metadata is unavailable"
            ),
            Self::UnseenIndex {
                index: Some(index), ..
            } => write!(f, "Unseen index: {index} ??"),
            Self::UnseenIndex { index: None, .. } => write!(f, "Unseen index: null ??"),
            Self::CastOverflow { value, .. } => {
                write!(
                    f,
                    "IndexToString cannot cast {value} to INT without overflow"
                )
            }
            Self::Persistence(detail) => {
                write!(f, "IndexToString persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for IndexToStringError {}

impl IndexToString {
    /// Create a transformer with labels ordered by their zero-based index.
    ///
    /// Empty labels are rejected: Spark would try to retrieve nominal values
    /// from the input column metadata in that case, which this local API does
    /// not have access to.
    pub fn new(
        input_col: impl Into<String>,
        output_col: impl Into<String>,
        labels: Vec<String>,
    ) -> Result<Self, IndexToStringError> {
        let input_col = input_col.into();
        let output_col = output_col.into();
        if input_col.is_empty() {
            return Err(IndexToStringError::EmptyColumnName("input"));
        }
        if output_col.is_empty() {
            return Err(IndexToStringError::EmptyColumnName("output"));
        }
        if input_col == output_col {
            return Err(IndexToStringError::SameInputOutputColumn);
        }
        if labels.is_empty() {
            return Err(IndexToStringError::LabelsRequired);
        }
        Ok(Self {
            uid: crate::string_indexer::generate_ml_uid("IndexToString"),
            input_col,
            output_col,
            labels,
        })
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn labels(&self) -> &[String] {
        &self.labels
    }

    /// Return the matching label for one value, or `None` for null, cast
    /// overflow, or an index outside the explicit labels.
    ///
    /// Spark classic reports cast overflow separately from an unseen index;
    /// callers that need exact error details can distinguish non-finite
    /// values before using this nullable mapping helper.
    pub fn transform_value(&self, value: Option<f64>) -> Option<&str> {
        let index = value.and_then(spark_double_to_int);
        index
            .and_then(|index| usize::try_from(index).ok())
            .and_then(|index| self.labels.get(index))
            .map(String::as_str)
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    /// Write in Spark 4.3.0's `IndexToString` transformer layout
    /// (metadata only; `labels` is an array param in the JSON).
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), IndexToStringError> {
        let default_output = format!("{}__output", self.uid);
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "inputCol".to_string(),
            serde_json::Value::String(self.input_col.clone()),
        );
        param_map.insert(
            "labels".to_string(),
            serde_json::Value::Array(
                self.labels
                    .iter()
                    .map(|label| serde_json::Value::String(label.clone()))
                    .collect(),
            ),
        );
        if self.output_col != default_output {
            param_map.insert(
                "outputCol".to_string(),
                serde_json::Value::String(self.output_col.clone()),
            );
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        crate::spark_ml_write_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.IndexToString",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(IndexToStringError::Persistence)
    }

    /// Load a transformer written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, IndexToStringError> {
        let (uid, params) = crate::spark_ml_load_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.IndexToString",
        )
        .map_err(IndexToStringError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let labels: Vec<String> = params
            .get("labels")
            .and_then(|v| v.as_array())
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| item.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        if labels.is_empty() {
            return Err(IndexToStringError::Persistence(
                "missing labels in model metadata".to_string(),
            ));
        }
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("IndexToString")
            } else {
                uid
            },
            input_col: text("inputCol").unwrap_or_else(|| "predictionIdx".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "predictedLabel".to_string()),
            labels,
        })
    }

    /// Convert nullable numeric indices into labels.
    ///
    /// Spark casts values to signed 32-bit integers before lookup. Fractional
    /// values are truncated toward zero. Null, NaN/infinity, and indices
    /// outside the labels raise an error; no partial result is returned.
    pub fn transform(&self, values: &[Option<f64>]) -> Result<Vec<String>, IndexToStringError> {
        let mut output = Vec::with_capacity(values.len());
        for (row, value) in values.iter().enumerate() {
            match self.transform_value(*value) {
                Some(label) => output.push(label.to_string()),
                None => {
                    if let Some(value) = value {
                        let Some(index) = spark_double_to_int(*value) else {
                            return Err(IndexToStringError::CastOverflow {
                                row,
                                value: value.to_string(),
                            });
                        };
                        return Err(IndexToStringError::UnseenIndex {
                            row,
                            index: Some(index),
                        });
                    }
                    return Err(IndexToStringError::UnseenIndex { row, index: None });
                }
            }
        }
        Ok(output)
    }
}

/// Match Spark 4.3.0 ANSI `DOUBLE -> INT`: finite values truncate toward zero,
/// with the half-open overflow range checked before conversion.
fn spark_double_to_int(value: f64) -> Option<i32> {
    if !value.is_finite() || value >= i32::MAX as f64 + 1.0 || value <= i32::MIN as f64 - 1.0 {
        None
    } else {
        Some(value.trunc() as i32)
    }
}
