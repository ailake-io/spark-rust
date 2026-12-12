//! Local Rust core for Spark ML feature imputation.
//!
//! Each vector coordinate is treated as one numeric input column. This is an
//! algorithm core only: Spark's DataFrame Estimator/Model parameters, schema
//! validation, nullable scalar columns and persistence are not implemented.

use crate::{MlVector, SparseVector};
use std::fmt;

/// Spark ML Imputer strategies supported by the local core.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ImputationStrategy {
    /// Replace missing values with the arithmetic mean of observed values.
    #[default]
    Mean,
    /// Replace missing values with the lower observed median.
    Median,
    /// Replace missing values with the most frequent value; ties select the smallest.
    Mode,
}

/// Errors from local imputer configuration, fitting, or transformation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ImputerError {
    EmptyInput,
    NoFeatures,
    InvalidRelativeError,
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    FeatureAllMissing {
        feature: usize,
    },
    Persistence(String),
}

impl fmt::Display for ImputerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "Imputer requires at least one input vector"),
            Self::NoFeatures => write!(f, "Imputer requires at least one feature"),
            Self::InvalidRelativeError => {
                write!(f, "Imputer relative_error must be in the range [0, 1]")
            }
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "Imputer sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::Persistence(detail) => write!(f, "Imputer persistence failed: {detail}"),
            Self::FeatureAllMissing { feature } => write!(
                f,
                "Imputer surrogate cannot be computed: feature {feature} is entirely missing"
            ),
        }
    }
}

impl std::error::Error for ImputerError {}

/// Configuration for the JVM-independent Imputer algorithm core.
#[derive(Clone, Debug, PartialEq)]
pub struct Imputer {
    strategy: ImputationStrategy,
    missing_value: f64,
    relative_error: f64,
    input_cols: Vec<String>,
    output_cols: Vec<String>,
}

impl Default for Imputer {
    fn default() -> Self {
        Self {
            strategy: ImputationStrategy::Mean,
            missing_value: f64::NAN,
            relative_error: 0.001,
            input_cols: Vec::new(),
            output_cols: Vec::new(),
        }
    }
}

impl Imputer {
    /// Create an Imputer with Spark's default missing marker and relative error.
    pub fn new(strategy: ImputationStrategy) -> Self {
        Self {
            strategy,
            ..Self::default()
        }
    }

    /// Set the value marker used by the fitted model during transformation.
    /// Fitting filters all NaNs regardless of this value; transformation only
    /// replaces NaN when this marker is also NaN.
    pub fn with_missing_value(mut self, missing_value: f64) -> Self {
        self.missing_value = missing_value;
        self
    }

    /// Set input column names (recorded in the model for Spark
    /// persistence; local fitting operates on vectors directly).
    pub fn with_input_cols(mut self, input_cols: Vec<String>) -> Self {
        self.input_cols = input_cols;
        self
    }

    /// Set output column names (see `with_input_cols`).
    pub fn with_output_cols(mut self, output_cols: Vec<String>) -> Self {
        self.output_cols = output_cols;
        self
    }

    /// Set the requested median rank error. This local implementation computes
    /// an exact order statistic, which satisfies any valid rank-error bound.
    pub fn with_relative_error(mut self, relative_error: f64) -> Result<Self, ImputerError> {
        if !relative_error.is_finite() || !(0.0..=1.0).contains(&relative_error) {
            return Err(ImputerError::InvalidRelativeError);
        }
        self.relative_error = relative_error;
        Ok(self)
    }

    pub fn strategy(&self) -> ImputationStrategy {
        self.strategy
    }

    pub fn missing_value(&self) -> f64 {
        self.missing_value
    }

    pub fn relative_error(&self) -> f64 {
        self.relative_error
    }

    /// Fit one surrogate value per vector feature.
    ///
    /// The input vectors may be dense or sparse and must all have equal size.
    /// Implicit sparse zeros are observed values unless zero is the configured
    /// missing marker.
    pub fn fit(&self, samples: &[MlVector]) -> Result<ImputerModel, ImputerError> {
        if samples.is_empty() {
            return Err(ImputerError::EmptyInput);
        }
        if !self.relative_error.is_finite() || !(0.0..=1.0).contains(&self.relative_error) {
            return Err(ImputerError::InvalidRelativeError);
        }
        let feature_count = samples[0].size();
        if feature_count == 0 {
            return Err(ImputerError::NoFeatures);
        }

        let mut observed_by_feature = vec![Vec::with_capacity(samples.len()); feature_count];
        for (sample_index, sample) in samples.iter().enumerate() {
            if sample.size() != feature_count {
                return Err(ImputerError::DimensionMismatch {
                    sample: sample_index,
                    expected: feature_count,
                    actual: sample.size(),
                });
            }
            for (feature, value) in sample.to_dense().into_iter().enumerate() {
                if !self.is_missing_for_fit(value) {
                    // Treat signed zero as a single numeric value, as Spark's
                    // equality/grouping operations do for DoubleType values.
                    observed_by_feature[feature].push(if value == 0.0 { 0.0 } else { value });
                }
            }
        }

        let surrogates = observed_by_feature
            .into_iter()
            .enumerate()
            .map(|(feature, mut values)| {
                if values.is_empty() {
                    return Err(ImputerError::FeatureAllMissing { feature });
                }
                let surrogate = match self.strategy {
                    ImputationStrategy::Mean => values.iter().sum::<f64>() / values.len() as f64,
                    ImputationStrategy::Median => {
                        values.sort_by(f64::total_cmp);
                        // Spark's approximate median is an observed value, not
                        // the arithmetic mean of the two middle observations.
                        values[(values.len() - 1) / 2]
                    }
                    ImputationStrategy::Mode => mode(&mut values),
                };
                Ok(surrogate)
            })
            .collect::<Result<Vec<_>, _>>()?;

        Ok(ImputerModel {
            uid: crate::string_indexer::generate_ml_uid("Imputer"),
            strategy: self.strategy,
            missing_value: self.missing_value,
            relative_error: self.relative_error,
            surrogates,
            input_cols: self.input_cols.clone(),
            output_cols: self.output_cols.clone(),
        })
    }

    fn is_missing_for_fit(&self, value: f64) -> bool {
        value.is_nan() || value == self.missing_value
    }
}

/// Fitted per-feature replacement values and a local vector transformer.
#[derive(Clone, Debug, PartialEq)]
pub struct ImputerModel {
    uid: String,
    strategy: ImputationStrategy,
    missing_value: f64,
    relative_error: f64,
    surrogates: Vec<f64>,
    input_cols: Vec<String>,
    output_cols: Vec<String>,
}

impl ImputerModel {
    pub fn strategy(&self) -> ImputationStrategy {
        self.strategy
    }

    pub fn missing_value(&self) -> f64 {
        self.missing_value
    }

    pub fn relative_error(&self) -> f64 {
        self.relative_error
    }

    pub fn surrogates(&self) -> &[f64] {
        &self.surrogates
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    pub fn input_cols(&self) -> &[String] {
        &self.input_cols
    }

    pub fn output_cols(&self) -> &[String] {
        &self.output_cols
    }

    fn effective_cols(&self) -> (Vec<String>, Vec<String>) {
        let count = self.surrogates.len();
        let inputs = if self.input_cols.len() == count && !self.input_cols.is_empty() {
            self.input_cols.clone()
        } else {
            (0..count).map(|i| format!("col{i}")).collect()
        };
        let outputs = if self.output_cols.len() == count && !self.output_cols.is_empty() {
            self.output_cols.clone()
        } else {
            inputs.iter().map(|name| format!("{name}_imp")).collect()
        };
        (inputs, outputs)
    }

    /// Write in Spark 4.3.0's `ImputerModel` layout: one double column
    /// per input column holding the surrogate value.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), ImputerError> {
        use arrow::array::{ArrayRef, Float64Array};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;
        use std::sync::Arc;

        let root = path.as_ref();
        let (input_cols, output_cols) = self.effective_cols();
        let strategy_name = match self.strategy {
            ImputationStrategy::Mean => "mean",
            ImputationStrategy::Median => "median",
            ImputationStrategy::Mode => "mode",
        };
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "inputCols".to_string(),
            serde_json::Value::Array(
                input_cols
                    .iter()
                    .map(|c| serde_json::Value::String(c.clone()))
                    .collect(),
            ),
        );
        param_map.insert(
            "outputCols".to_string(),
            serde_json::Value::Array(
                output_cols
                    .iter()
                    .map(|c| serde_json::Value::String(c.clone()))
                    .collect(),
            ),
        );
        param_map.insert(
            "strategy".to_string(),
            serde_json::Value::String(strategy_name.to_string()),
        );
        if !self.missing_value.is_nan() {
            param_map.insert(
                "missingValue".to_string(),
                serde_json::json!(self.missing_value),
            );
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert(
            "missingValue".to_string(),
            serde_json::Value::String("NaN".to_string()),
        );
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(format!("{}__output", self.uid)),
        );
        default_map.insert(
            "relativeError".to_string(),
            serde_json::json!(self.relative_error),
        );
        default_map.insert(
            "strategy".to_string(),
            serde_json::Value::String("mean".to_string()),
        );
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.feature.ImputerModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(ImputerError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| ImputerError::Persistence(format!("create data dir: {e}")))?;
        let fields: Vec<Field> = input_cols
            .iter()
            .map(|name| Field::new(name.clone(), DataType::Float64, false))
            .collect();
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": input_cols.iter().map(|name| serde_json::json!({
                "name": name, "type": "double", "nullable": false, "metadata": {}
            })).collect::<Vec<_>>()
        });
        let mut schema_metadata = std::collections::HashMap::new();
        schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
        schema_metadata.insert(
            "org.apache.spark.sql.parquet.row.metadata".to_string(),
            row_metadata.to_string(),
        );
        let schema = Schema::new_with_metadata(fields, schema_metadata);
        let columns: Vec<ArrayRef> = self
            .surrogates
            .iter()
            .map(|value| Arc::new(Float64Array::from(vec![*value])) as ArrayRef)
            .collect();
        let batch = RecordBatch::try_new(Arc::new(schema.clone()), columns)
            .map_err(|e| ImputerError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| ImputerError::Persistence(format!("create data file: {e}")))?;
        let writer_properties = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![
                parquet::file::metadata::KeyValue::new(
                    "org.apache.spark.version".to_string(),
                    Some("4.3.0".to_string()),
                ),
                parquet::file::metadata::KeyValue::new(
                    "org.apache.spark.sql.parquet.row.metadata".to_string(),
                    Some(row_metadata.to_string()),
                ),
            ]))
            .build();
        let mut writer = ArrowWriter::try_new(file, Arc::new(schema), Some(writer_properties))
            .map_err(|e| ImputerError::Persistence(format!("create parquet writer: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| ImputerError::Persistence(format!("write parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| ImputerError::Persistence(format!("close parquet writer: {e}")))?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| ImputerError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, ImputerError> {
        use arrow::array::{Array, Float64Array};

        let root = path.as_ref();
        let (uid, params) =
            crate::spark_ml_read_metadata(root, "org.apache.spark.ml.feature.ImputerModel")
                .map_err(ImputerError::Persistence)?;
        let string_list = |key: &str| -> Vec<String> {
            params
                .get(key)
                .and_then(|v| v.as_array())
                .map(|items| {
                    items
                        .iter()
                        .filter_map(|item| item.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default()
        };
        let input_cols = string_list("inputCols");
        let output_cols = string_list("outputCols");
        let strategy = match params.get("strategy").and_then(|v| v.as_str()) {
            Some("median") => ImputationStrategy::Median,
            Some("mode") => ImputationStrategy::Mode,
            _ => ImputationStrategy::Mean,
        };
        let missing_value = match params.get("missingValue") {
            Some(serde_json::Value::String(text)) if text == "NaN" => f64::NAN,
            Some(value) => value.as_f64().unwrap_or(f64::NAN),
            None => f64::NAN,
        };
        let relative_error = params
            .get("relativeError")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.001);
        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| ImputerError::Persistence(format!("read data dir: {e}")))?
            .filter_map(|entry| entry.ok())
            .map(|entry| entry.path())
            .filter(|path| {
                path.extension().is_some_and(|ext| ext == "parquet")
                    && path
                        .file_name()
                        .is_some_and(|name| name.to_string_lossy().starts_with("part-"))
            })
            .collect();
        data_files.sort();
        let data_path = data_files
            .first()
            .ok_or_else(|| ImputerError::Persistence("no data part file found".to_string()))?;
        let file = std::fs::File::open(data_path)
            .map_err(|e| ImputerError::Persistence(format!("open data file: {e}")))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| ImputerError::Persistence(format!("open parquet: {e}")))?;
        let batch = reader
            .build()
            .map_err(|e| ImputerError::Persistence(format!("build parquet reader: {e}")))?
            .next()
            .ok_or_else(|| ImputerError::Persistence("no data rows".to_string()))?
            .map_err(|e| ImputerError::Persistence(format!("read parquet: {e}")))?;
        if batch.num_rows() == 0 {
            return Err(ImputerError::Persistence("no data rows".to_string()));
        }
        let mut surrogates: Vec<f64> = Vec::with_capacity(batch.num_columns());
        for (index, field) in batch.schema().fields().iter().enumerate() {
            let _ = field;
            let column = batch
                .column(index)
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| {
                    ImputerError::Persistence("surrogate column is not Float64".to_string())
                })?;
            surrogates.push(column.value(0));
        }
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("Imputer")
            } else {
                uid
            },
            strategy,
            missing_value,
            relative_error,
            surrogates,
            input_cols,
            output_cols,
        })
    }

    /// Transform a dense or sparse vector while preserving its representation.
    pub fn transform(&self, vector: &MlVector) -> Result<MlVector, ImputerError> {
        if vector.size() != self.surrogates.len() {
            return Err(ImputerError::DimensionMismatch {
                sample: 0,
                expected: self.surrogates.len(),
                actual: vector.size(),
            });
        }
        match vector {
            MlVector::Dense(values) => Ok(MlVector::Dense(
                values
                    .iter()
                    .enumerate()
                    .map(|(index, &value)| {
                        if self.matches_missing_value(value) {
                            self.surrogates[index]
                        } else {
                            value
                        }
                    })
                    .collect(),
            )),
            MlVector::Sparse(sparse) => self.transform_sparse(sparse),
        }
    }

    pub fn transform_all(&self, vectors: &[MlVector]) -> Result<Vec<MlVector>, ImputerError> {
        vectors
            .iter()
            .map(|vector| self.transform(vector))
            .collect()
    }

    fn matches_missing_value(&self, value: f64) -> bool {
        if self.missing_value.is_nan() {
            value.is_nan()
        } else {
            value == self.missing_value
        }
    }

    fn transform_sparse(&self, sparse: &SparseVector) -> Result<MlVector, ImputerError> {
        let mut indices = Vec::with_capacity(sparse.indices().len());
        let mut values = Vec::with_capacity(sparse.values().len());

        if self.missing_value == 0.0 {
            // Every implicit zero is missing; materialize only nonzero output
            // values into a canonical sparse vector.
            let mut active_index = 0;
            for feature in 0..sparse.size() {
                let value = if sparse.indices().get(active_index) == Some(&feature) {
                    let value = sparse.values()[active_index];
                    active_index += 1;
                    value
                } else {
                    0.0
                };
                let transformed = if self.matches_missing_value(value) {
                    self.surrogates[feature]
                } else {
                    value
                };
                if transformed != 0.0 {
                    indices.push(feature);
                    values.push(transformed);
                }
            }
        } else {
            // With a nonzero marker, implicit zeros are observed and remain
            // absent. Only stored values can require replacement.
            for (&feature, &value) in sparse.indices().iter().zip(sparse.values()) {
                let transformed = if self.matches_missing_value(value) {
                    self.surrogates[feature]
                } else {
                    value
                };
                if transformed != 0.0 {
                    indices.push(feature);
                    values.push(transformed);
                }
            }
        }
        Ok(MlVector::sparse(sparse.size(), indices, values)
            .expect("Imputer emits sorted, in-bounds sparse coordinates"))
    }
}

fn mode(values: &mut [f64]) -> f64 {
    values.sort_by(f64::total_cmp);
    let mut best_value = values[0];
    let mut best_count = 0;
    let mut index = 0;
    while index < values.len() {
        let value = values[index];
        let mut end = index + 1;
        while end < values.len() && values[end] == value {
            end += 1;
        }
        let count = end - index;
        if count > best_count {
            best_value = value;
            best_count = count;
        }
        // Values are sorted ascending; retaining the earlier value selects the
        // smallest mode in the event of a tie, matching Spark 4.3.0.
        index = end;
    }
    best_value
}
