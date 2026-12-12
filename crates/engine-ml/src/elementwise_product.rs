//! Local Rust core for Spark ML's ElementwiseProduct transformer.

use crate::{MlVector, SparseVector, VectorError};
use std::fmt;

/// Errors from configuring or applying Spark's ElementwiseProduct.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ElementwiseProductError {
    MissingScalingVec,
    DimensionMismatch { expected: usize, actual: usize },
    InvalidColumnName(&'static str),
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for ElementwiseProductError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingScalingVec => write!(f, "transformation requires a weight vector"),
            Self::DimensionMismatch { expected, actual } => write!(
                f,
                "vector sizes do not match: Expected {expected} but found {actual}"
            ),
            Self::InvalidColumnName(param) => {
                write!(f, "ElementwiseProduct {param} must be a valid column name")
            }
            Self::Vector(error) => write!(f, "ElementwiseProduct vector operation failed: {error}"),
            Self::Persistence(detail) => {
                write!(f, "ElementwiseProduct persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for ElementwiseProductError {}

/// Local vector transformer matching Spark 4.3.0 ElementwiseProduct.
///
/// The Spark DataFrame transformer has empty `inputCol` and `outputCol`
/// defaults and requires `scalingVec` to be set before transformation. This
/// local core can be used without column names; `validate_columns` checks the
/// column part of the DataFrame schema contract. The output feature count is
/// the weight vector size, matching Spark's output AttributeGroup metadata.
#[derive(Clone, Debug, PartialEq)]
pub struct ElementwiseProduct {
    uid: String,
    scaling_vec: Option<MlVector>,
    input_col: String,
    output_col: String,
}

impl Default for ElementwiseProduct {
    fn default() -> Self {
        Self {
            uid: crate::string_indexer::generate_ml_uid("ElementwiseProduct"),
            scaling_vec: None,
            input_col: String::new(),
            output_col: String::new(),
        }
    }
}

impl ElementwiseProduct {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_scaling_vec(mut self, scaling_vec: MlVector) -> Self {
        self.scaling_vec = Some(scaling_vec);
        self
    }

    pub fn set_scaling_vec(&mut self, scaling_vec: MlVector) {
        self.scaling_vec = Some(scaling_vec);
    }

    pub fn scaling_vec(&self) -> Option<&MlVector> {
        self.scaling_vec.as_ref()
    }

    /// Number of features Spark writes to output vector metadata, when set.
    pub fn output_vector_size(&self) -> Option<usize> {
        self.scaling_vec.as_ref().map(MlVector::size)
    }

    pub fn with_input_col(mut self, input_col: impl Into<String>) -> Self {
        self.input_col = input_col.into();
        self
    }

    pub fn with_output_col(mut self, output_col: impl Into<String>) -> Self {
        self.output_col = output_col.into();
        self
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    /// Write in Spark 4.3.0's `ElementwiseProduct` transformer layout
    /// (metadata only; `scalingVec` is a vector param in the JSON).
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), ElementwiseProductError> {
        let default_output = format!("{}__output", self.uid);
        let mut param_map = serde_json::Map::new();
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
        if let Some(scaling_vec) = &self.scaling_vec {
            let encoded = match scaling_vec {
                MlVector::Dense(values) => serde_json::json!({"type": 1, "values": values}),
                MlVector::Sparse(vector) => serde_json::json!({
                    "type": 0,
                    "size": vector.size(),
                    "indices": vector.indices(),
                    "values": vector.values(),
                }),
            };
            param_map.insert("scalingVec".to_string(), encoded);
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        crate::spark_ml_write_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.ElementwiseProduct",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(ElementwiseProductError::Persistence)
    }

    /// Load a transformer written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, ElementwiseProductError> {
        let (uid, params) = crate::spark_ml_load_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.ElementwiseProduct",
        )
        .map_err(ElementwiseProductError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let scaling_vec = match params.get("scalingVec") {
            None => None,
            Some(encoded) => {
                let kind = encoded.get("type").and_then(|v| v.as_i64()).unwrap_or(1);
                let values: Vec<f64> = encoded
                    .get("values")
                    .and_then(|v| v.as_array())
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(|item| item.as_f64())
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                if kind == 0 {
                    let size = encoded
                        .get("size")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(values.len() as i64) as usize;
                    let indices: Vec<usize> = encoded
                        .get("indices")
                        .and_then(|v| v.as_array())
                        .map(|items| {
                            items
                                .iter()
                                .filter_map(|item| item.as_i64())
                                .map(|index| index as usize)
                                .collect::<Vec<_>>()
                        })
                        .unwrap_or_default();
                    let sparse = SparseVector::new(size, indices, values).map_err(|e| {
                        ElementwiseProductError::Persistence(format!(
                            "invalid scalingVec in model metadata: {e}"
                        ))
                    })?;
                    Some(MlVector::Sparse(sparse))
                } else {
                    Some(MlVector::Dense(values))
                }
            }
        };
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("ElementwiseProduct")
            } else {
                uid
            },
            scaling_vec,
            input_col: text("inputCol").unwrap_or_else(|| "features".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "productFeatures".to_string()),
        })
    }

    /// Validate input VectorUDT knowledge and Spark's non-overwriting output
    /// column rule. The caller remains responsible for checking/producing the
    /// actual VectorUDT field and copying the output feature metadata size.
    pub fn validate_columns(
        &self,
        vector_columns: &[&str],
        existing_columns: &[&str],
    ) -> Result<(), ElementwiseProductError> {
        if self.input_col.is_empty() {
            return Err(ElementwiseProductError::InvalidColumnName("inputCol"));
        }
        if self.output_col.is_empty() {
            return Err(ElementwiseProductError::InvalidColumnName("outputCol"));
        }
        if !vector_columns.contains(&self.input_col.as_str()) {
            return Err(ElementwiseProductError::InvalidColumnName("inputCol"));
        }
        if existing_columns.contains(&self.output_col.as_str()) {
            return Err(ElementwiseProductError::InvalidColumnName("outputCol"));
        }
        Ok(())
    }

    /// Apply the Hadamard product, preserving dense/sparse representation.
    /// Spark retains every stored sparse index, including entries whose
    /// product becomes zero or NaN; this deliberately does not compress.
    pub fn transform(&self, vector: &MlVector) -> Result<MlVector, ElementwiseProductError> {
        let weights = self
            .scaling_vec
            .as_ref()
            .ok_or(ElementwiseProductError::MissingScalingVec)?;
        if vector.size() != weights.size() {
            return Err(ElementwiseProductError::DimensionMismatch {
                expected: weights.size(),
                actual: vector.size(),
            });
        }

        match (vector, weights) {
            (MlVector::Dense(values), MlVector::Dense(weight_values)) => Ok(MlVector::Dense(
                values
                    .iter()
                    .zip(weight_values)
                    .map(|(value, weight)| value * weight)
                    .collect(),
            )),
            (MlVector::Dense(values), MlVector::Sparse(weight_vector)) => Ok(MlVector::Dense(
                values
                    .iter()
                    .enumerate()
                    .map(|(index, value)| value * sparse_value(weight_vector, index))
                    .collect(),
            )),
            (MlVector::Sparse(vector), MlVector::Dense(weight_values)) => {
                let values = vector
                    .indices()
                    .iter()
                    .zip(vector.values())
                    .map(|(index, value)| value * weight_values[*index])
                    .collect();
                let result = SparseVector::new(vector.size(), vector.indices().to_vec(), values)
                    .map_err(ElementwiseProductError::Vector)?;
                Ok(MlVector::Sparse(result))
            }
            (MlVector::Sparse(vector), MlVector::Sparse(weight_vector)) => {
                let values = vector
                    .indices()
                    .iter()
                    .zip(vector.values())
                    .map(|(index, value)| value * sparse_value(weight_vector, *index))
                    .collect();
                let result = SparseVector::new(vector.size(), vector.indices().to_vec(), values)
                    .map_err(ElementwiseProductError::Vector)?;
                Ok(MlVector::Sparse(result))
            }
        }
    }
}

fn sparse_value(vector: &SparseVector, index: usize) -> f64 {
    match vector.indices().binary_search(&index) {
        Ok(position) => vector.values()[position],
        Err(_) => 0.0,
    }
}
