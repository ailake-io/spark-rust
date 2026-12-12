//! Local Rust core for Spark ML `IsotonicRegression`.
//!
//! Fits a monotone (or antitonic) calibration map with the
//! pool-adjacent-violators algorithm (PAVA), matching Spark's
//! boundaries/predictions representation. Prediction linearly
//! interpolates between boundary points and clamps outside the range.

use std::fmt;

/// Local IsotonicRegression estimator configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct IsotonicRegression {
    feature_index: usize,
    isotonic: bool,
    features_col: String,
    label_col: String,
    prediction_col: String,
}

impl Default for IsotonicRegression {
    fn default() -> Self {
        Self {
            feature_index: 0,
            isotonic: true,
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
        }
    }
}

/// Fitted isotonic calibration: boundary x values, calibrated y values
/// at those boundaries, and the monotonic direction.
#[derive(Clone, Debug, PartialEq)]
pub struct IsotonicRegressionModel {
    uid: String,
    features_col: String,
    label_col: String,
    prediction_col: String,
    feature_index: usize,
    isotonic: bool,
    boundaries: Vec<f64>,
    predictions: Vec<f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum IsotonicRegressionError {
    EmptyInput,
    NonFiniteInput { index: usize },
    InvalidFeatureIndex(usize),
    EmptyColumnName(&'static str),
    Persistence(String),
}

impl fmt::Display for IsotonicRegressionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "IsotonicRegression requires at least one sample"),
            Self::NonFiniteInput { index } => {
                write!(
                    f,
                    "IsotonicRegression sample {index} has a non-finite value"
                )
            }
            Self::InvalidFeatureIndex(index) => {
                write!(f, "IsotonicRegression featureIndex {index} is out of range")
            }
            Self::EmptyColumnName(param) => {
                write!(
                    f,
                    "IsotonicRegression {param} must be a non-empty column name"
                )
            }
            Self::Persistence(detail) => {
                write!(f, "IsotonicRegression persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for IsotonicRegressionError {}

impl IsotonicRegression {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_feature_index(mut self, index: usize) -> Self {
        self.feature_index = index;
        self
    }

    pub fn with_isotonic(mut self, isotonic: bool) -> Self {
        self.isotonic = isotonic;
        self
    }

    pub fn with_features_col(mut self, col: impl Into<String>) -> Self {
        self.features_col = col.into();
        self
    }

    pub fn with_label_col(mut self, col: impl Into<String>) -> Self {
        self.label_col = col.into();
        self
    }

    pub fn with_prediction_col(mut self, col: impl Into<String>) -> Self {
        self.prediction_col = col.into();
        self
    }

    /// Fit on `(feature, label)` pairs using the configured feature index
    /// is applied by callers extracting `x` themselves; pairs here are
    /// already `(x, y)`.
    pub fn fit(
        &self,
        samples: &[(f64, f64)],
    ) -> Result<IsotonicRegressionModel, IsotonicRegressionError> {
        self.fit_weighted(samples, None)
    }

    pub fn fit_weighted(
        &self,
        samples: &[(f64, f64)],
        weights: Option<&[f64]>,
    ) -> Result<IsotonicRegressionModel, IsotonicRegressionError> {
        if samples.is_empty() {
            return Err(IsotonicRegressionError::EmptyInput);
        }
        if let Some(weights) = weights {
            if weights.len() != samples.len() {
                return Err(IsotonicRegressionError::EmptyInput);
            }
        }
        for (index, (x, y)) in samples.iter().enumerate() {
            if !x.is_finite() || !y.is_finite() {
                return Err(IsotonicRegressionError::NonFiniteInput { index });
            }
            if let Some(w) = weights {
                if !w[index].is_finite() || w[index] < 0.0 {
                    return Err(IsotonicRegressionError::NonFiniteInput { index });
                }
            }
        }
        // Aggregate identical x values (weighted average of y).
        let mut sorted: Vec<(f64, f64, f64)> = samples
            .iter()
            .enumerate()
            .map(|(i, (x, y))| {
                let w = weights.map(|ws| ws[i]).unwrap_or(1.0);
                (*x, *y, w)
            })
            .collect();
        sorted.sort_by(|a, b| a.0.total_cmp(&b.0));
        let mut boundaries: Vec<f64> = Vec::new();
        let mut predictions: Vec<f64> = Vec::new();
        let mut block_weights: Vec<f64> = Vec::new();
        let mut i = 0;
        while i < sorted.len() {
            let x = sorted[i].0;
            let mut weighted_sum = 0.0;
            let mut weight_sum = 0.0;
            while i < sorted.len() && sorted[i].0 == x {
                weighted_sum += sorted[i].1 * sorted[i].2;
                weight_sum += sorted[i].2;
                i += 1;
            }
            let mean = if weight_sum > 0.0 {
                weighted_sum / weight_sum
            } else {
                0.0
            };
            boundaries.push(x);
            predictions.push(mean);
            block_weights.push(weight_sum);
        }
        // PAVA with back-pooling over blocks.
        let direction = if self.isotonic { 1.0 } else { -1.0 };
        let mut pool_starts: Vec<usize> = Vec::new();
        let mut idx = 0;
        while idx < predictions.len() {
            let mut end = idx + 1;
            let mut weight_sum = block_weights[idx];
            let mut weighted_sum = predictions[idx] * block_weights[idx];
            while end < predictions.len() {
                let next_mean = predictions[end];
                let current_mean = weighted_sum / weight_sum.max(f64::MIN_POSITIVE);
                if direction * (next_mean - current_mean) < 0.0 {
                    weight_sum += block_weights[end];
                    weighted_sum += predictions[end] * block_weights[end];
                    end += 1;
                } else {
                    break;
                }
            }
            let pooled = weighted_sum / weight_sum.max(f64::MIN_POSITIVE);
            for slot in idx..end {
                predictions[slot] = pooled;
            }
            pool_starts.push(idx);
            idx = end;
        }
        let _ = pool_starts;
        Ok(IsotonicRegressionModel {
            uid: crate::string_indexer::generate_ml_uid("IsotonicRegression"),
            features_col: self.features_col.clone(),
            label_col: self.label_col.clone(),
            prediction_col: self.prediction_col.clone(),
            feature_index: self.feature_index,
            isotonic: self.isotonic,
            boundaries,
            predictions,
        })
    }
}

impl IsotonicRegressionModel {
    pub fn uid(&self) -> &str {
        &self.uid
    }
    pub fn features_col(&self) -> &str {
        &self.features_col
    }
    pub fn label_col(&self) -> &str {
        &self.label_col
    }
    pub fn prediction_col(&self) -> &str {
        &self.prediction_col
    }
    pub fn feature_index(&self) -> usize {
        self.feature_index
    }
    pub fn isotonic(&self) -> bool {
        self.isotonic
    }
    pub fn boundaries(&self) -> &[f64] {
        &self.boundaries
    }
    pub fn predictions(&self) -> &[f64] {
        &self.predictions
    }

    pub fn with_columns(
        mut self,
        features_col: impl Into<String>,
        label_col: impl Into<String>,
        prediction_col: impl Into<String>,
    ) -> Self {
        self.features_col = features_col.into();
        self.label_col = label_col.into();
        self.prediction_col = prediction_col.into();
        self
    }

    /// Predict by linear interpolation between boundary points,
    /// clamped to the end predictions outside the range (Spark).
    pub fn predict(&self, x: f64) -> f64 {
        if self.boundaries.is_empty() {
            return f64::NAN;
        }
        if x <= self.boundaries[0] {
            return self.predictions[0];
        }
        let last = self.boundaries.len() - 1;
        if x >= self.boundaries[last] {
            return self.predictions[last];
        }
        let upper = self.boundaries.partition_point(|boundary| *boundary <= x);
        let (x0, x1) = (self.boundaries[upper - 1], self.boundaries[upper]);
        let (y0, y1) = (self.predictions[upper - 1], self.predictions[upper]);
        if (x1 - x0).abs() < f64::MIN_POSITIVE {
            return y0;
        }
        y0 + (y1 - y0) * (x - x0) / (x1 - x0)
    }

    /// Write in Spark 4.3.0's `IsotonicRegressionModel` layout:
    /// `(boundaries, predictions, isotonic)` data columns.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), IsotonicRegressionError> {
        use arrow::array::{ArrayRef, BooleanArray, Float64Array, ListArray};
        use arrow::buffer::{OffsetBuffer, ScalarBuffer};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;
        use std::sync::Arc;

        let root = path.as_ref();
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String(self.features_col.clone()),
        );
        if !self.isotonic {
            param_map.insert("isotonic".to_string(), serde_json::Value::Bool(false));
        }
        param_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String(self.label_col.clone()),
        );
        param_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String(self.prediction_col.clone()),
        );
        let mut default_map = serde_json::Map::new();
        default_map.insert("featureIndex".to_string(), serde_json::json!(0_i64));
        default_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String("features".to_string()),
        );
        default_map.insert("isotonic".to_string(), serde_json::Value::Bool(true));
        default_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String("label".to_string()),
        );
        default_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String("prediction".to_string()),
        );
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.regression.IsotonicRegressionModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(IsotonicRegressionError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| IsotonicRegressionError::Persistence(format!("create data dir: {e}")))?;
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {"name": "boundaries", "type": {"type": "array", "elementType": "double", "containsNull": false}, "nullable": true, "metadata": {}},
                {"name": "predictions", "type": {"type": "array", "elementType": "double", "containsNull": false}, "nullable": true, "metadata": {}},
                {"name": "isotonic", "type": "boolean", "nullable": false, "metadata": {}}
            ]
        });
        let mut schema_metadata = std::collections::HashMap::new();
        schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
        schema_metadata.insert(
            "org.apache.spark.sql.parquet.row.metadata".to_string(),
            row_metadata.to_string(),
        );
        let list_field = || Field::new("element", DataType::Float64, false);
        let schema = Schema::new_with_metadata(
            vec![
                Field::new("boundaries", DataType::List(Arc::new(list_field())), true),
                Field::new("predictions", DataType::List(Arc::new(list_field())), true),
                Field::new("isotonic", DataType::Boolean, false),
            ],
            schema_metadata,
        );
        let make_list = |values: &[f64]| {
            ListArray::new(
                Arc::new(list_field()),
                OffsetBuffer::new(ScalarBuffer::new(
                    vec![0_i32, values.len() as i32].into(),
                    0,
                    2,
                )),
                Arc::new(Float64Array::from(values.to_vec())) as ArrayRef,
                None,
            )
        };
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(make_list(&self.boundaries)) as ArrayRef,
                Arc::new(make_list(&self.predictions)) as ArrayRef,
                Arc::new(BooleanArray::from(vec![self.isotonic])) as ArrayRef,
            ],
        )
        .map_err(|e| IsotonicRegressionError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| IsotonicRegressionError::Persistence(format!("create data file: {e}")))?;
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
            .map_err(|e| {
                IsotonicRegressionError::Persistence(format!("create parquet writer: {e}"))
            })?;
        writer
            .write(&batch)
            .map_err(|e| IsotonicRegressionError::Persistence(format!("write parquet: {e}")))?;
        writer.close().map_err(|e| {
            IsotonicRegressionError::Persistence(format!("close parquet writer: {e}"))
        })?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| IsotonicRegressionError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, IsotonicRegressionError> {
        use arrow::array::{Array, BooleanArray, Float64Array, ListArray};

        let root = path.as_ref();
        let (uid, params) = crate::spark_ml_read_metadata(
            root,
            "org.apache.spark.ml.regression.IsotonicRegressionModel",
        )
        .map_err(IsotonicRegressionError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| IsotonicRegressionError::Persistence(format!("read data dir: {e}")))?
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
        let data_path = data_files.first().ok_or_else(|| {
            IsotonicRegressionError::Persistence("no data part file found".to_string())
        })?;
        let file = std::fs::File::open(data_path)
            .map_err(|e| IsotonicRegressionError::Persistence(format!("open data file: {e}")))?;
        let reader =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
                .map_err(|e| IsotonicRegressionError::Persistence(format!("open parquet: {e}")))?;
        let batch = reader
            .build()
            .map_err(|e| {
                IsotonicRegressionError::Persistence(format!("build parquet reader: {e}"))
            })?
            .next()
            .ok_or_else(|| IsotonicRegressionError::Persistence("no data rows".to_string()))?
            .map_err(|e| IsotonicRegressionError::Persistence(format!("read parquet: {e}")))?;
        if batch.num_rows() == 0 {
            return Err(IsotonicRegressionError::Persistence(
                "no data rows".to_string(),
            ));
        }
        let double_list = |name: &str| -> Result<Vec<f64>, IsotonicRegressionError> {
            let index = batch.schema().index_of(name).map_err(|e| {
                IsotonicRegressionError::Persistence(format!("missing {name} column: {e}"))
            })?;
            let list = batch
                .column(index)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    IsotonicRegressionError::Persistence(format!("{name} is not a list"))
                })?;
            let values = list.value(0);
            Ok(values
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| {
                    IsotonicRegressionError::Persistence(format!("{name} entries are not Float64"))
                })?
                .values()
                .to_vec())
        };
        let boundaries = double_list("boundaries")?;
        let predictions = double_list("predictions")?;
        let isotonic_index = batch.schema().index_of("isotonic").map_err(|e| {
            IsotonicRegressionError::Persistence(format!("missing isotonic column: {e}"))
        })?;
        let isotonic = batch
            .column(isotonic_index)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                IsotonicRegressionError::Persistence("isotonic column is not Boolean".to_string())
            })?
            .value(0);
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("IsotonicRegression")
            } else {
                uid
            },
            features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
            label_col: text("labelCol").unwrap_or_else(|| "label".to_string()),
            prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
            feature_index: params
                .get("featureIndex")
                .and_then(|v| v.as_i64())
                .map(|v| v.max(0) as usize)
                .unwrap_or(0),
            isotonic,
            boundaries,
            predictions,
        })
    }
}
