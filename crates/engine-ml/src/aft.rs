//! Local Rust core for Spark ML `AFTSurvivalRegression`.
//!
//! Weibull accelerated-failure-time model: `log T = intercept + w·x +
//! scale * W` with standard extreme-value W. Fitted by maximizing the
//! Weibull log-likelihood with Adam (Spark uses L-BFGS; fitted values
//! therefore differ numerically, while the persistence layout and
//! prediction semantics match).

use std::fmt;

use crate::{MlVector, VectorError};

/// Euler-Mascheroni constant used by Spark's AFT mean prediction.
const EULER_GAMMA: f64 = 0.5772156649015329;

/// Errors from AFT configuration, fitting, or persistence.
#[derive(Clone, Debug, PartialEq)]
pub enum AftError {
    EmptyInput,
    LabelCountMismatch {
        samples: usize,
        labels: usize,
    },
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    NonFiniteInput {
        sample: usize,
        index: usize,
    },
    InvalidDuration {
        sample: usize,
        value: f64,
    },
    InvalidCensor {
        sample: usize,
        value: f64,
    },
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for AftError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => {
                write!(f, "AFTSurvivalRegression requires at least one sample")
            }
            Self::LabelCountMismatch { samples, labels } => {
                write!(f, "AFT received {samples} samples but {labels} labels")
            }
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "AFT sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::NonFiniteInput { sample, index } => {
                write!(f, "AFT sample {sample} feature {index} is not finite")
            }
            Self::InvalidDuration { sample, value } => {
                write!(
                    f,
                    "AFT duration at sample {sample} must be positive, got {value}"
                )
            }
            Self::InvalidCensor { sample, value } => {
                write!(
                    f,
                    "AFT censor indicator at sample {sample} must be 0 or 1, got {value}"
                )
            }
            Self::Vector(error) => write!(f, "AFT vector operation failed: {error}"),
            Self::Persistence(detail) => write!(f, "AFT persistence failed: {detail}"),
        }
    }
}

impl std::error::Error for AftError {}

impl From<VectorError> for AftError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

/// Local AFTSurvivalRegression configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct AFTSurvivalRegression {
    features_col: String,
    label_col: String,
    censor_col: String,
    prediction_col: String,
    quantiles_col: Option<String>,
    quantile_probabilities: Vec<f64>,
    fit_intercept: bool,
    max_iter: usize,
    tol: f64,
}

impl Default for AFTSurvivalRegression {
    fn default() -> Self {
        Self {
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            censor_col: "censor".to_string(),
            prediction_col: "prediction".to_string(),
            quantiles_col: None,
            quantile_probabilities: vec![0.01, 0.05, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99],
            fit_intercept: true,
            max_iter: 100,
            tol: 1e-6,
        }
    }
}

impl AFTSurvivalRegression {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_features_col(mut self, col: impl Into<String>) -> Self {
        self.features_col = col.into();
        self
    }

    pub fn with_label_col(mut self, col: impl Into<String>) -> Self {
        self.label_col = col.into();
        self
    }

    pub fn with_censor_col(mut self, col: impl Into<String>) -> Self {
        self.censor_col = col.into();
        self
    }

    pub fn with_prediction_col(mut self, col: impl Into<String>) -> Self {
        self.prediction_col = col.into();
        self
    }

    pub fn with_quantiles_col(mut self, col: impl Into<String>) -> Self {
        self.quantiles_col = Some(col.into());
        self
    }

    pub fn with_quantile_probabilities(mut self, probs: Vec<f64>) -> Self {
        self.quantile_probabilities = probs;
        self
    }

    pub fn with_fit_intercept(mut self, value: bool) -> Self {
        self.fit_intercept = value;
        self
    }

    pub fn with_max_iter(mut self, value: usize) -> Self {
        self.max_iter = value;
        self
    }

    pub fn features_col(&self) -> &str {
        &self.features_col
    }
    pub fn label_col(&self) -> &str {
        &self.label_col
    }
    pub fn censor_col(&self) -> &str {
        &self.censor_col
    }
    pub fn quantile_probabilities(&self) -> &[f64] {
        &self.quantile_probabilities
    }

    /// Fit on `(features, duration, event)` samples: `duration` is the
    /// observed time (Spark `labelCol`), `event` is 1.0 when the event
    /// was observed and 0.0 when censored (Spark `censorCol`).
    pub fn fit(
        &self,
        samples: &[MlVector],
        durations: &[f64],
        events: &[f64],
    ) -> Result<AFTSurvivalRegressionModel, AftError> {
        if samples.is_empty() {
            return Err(AftError::EmptyInput);
        }
        if samples.len() != durations.len() || samples.len() != events.len() {
            return Err(AftError::LabelCountMismatch {
                samples: samples.len(),
                labels: durations.len(),
            });
        }
        let dimension = samples[0].size();
        let mut dense: Vec<Vec<f64>> = Vec::with_capacity(samples.len());
        for (index, sample) in samples.iter().enumerate() {
            if sample.size() != dimension {
                return Err(AftError::DimensionMismatch {
                    sample: index,
                    expected: dimension,
                    actual: sample.size(),
                });
            }
            let values = sample.to_dense();
            if let Some(feature) = values.iter().position(|v| !v.is_finite()) {
                return Err(AftError::NonFiniteInput {
                    sample: index,
                    index: feature,
                });
            }
            if !durations[index].is_finite() || durations[index] <= 0.0 {
                return Err(AftError::InvalidDuration {
                    sample: index,
                    value: durations[index],
                });
            }
            if events[index] != 0.0 && events[index] != 1.0 {
                return Err(AftError::InvalidCensor {
                    sample: index,
                    value: events[index],
                });
            }
            dense.push(values);
        }
        // Parameters: [intercept?, coefficients..., log_scale]
        let width = dimension + if self.fit_intercept { 1 } else { 0 };
        let mut params = vec![0.0_f64; width + 1];
        if self.fit_intercept {
            params[0] = durations.iter().map(|d| d.ln()).sum::<f64>() / durations.len() as f64;
        }
        let mut adam_m = vec![0.0_f64; params.len()];
        let mut adam_v = vec![0.0_f64; params.len()];
        let n = samples.len() as f64;
        let learning_rate = 0.05_f64;
        for iteration in 0..self.max_iter.max(1) {
            let log_scale = params[width];
            let scale = log_scale.exp();
            let mut grads = vec![0.0_f64; params.len()];
            for (index, x) in dense.iter().enumerate() {
                let log_t = durations[index].ln();
                let eta: f64 = if self.fit_intercept {
                    params[0]
                        + x.iter()
                            .zip(&params[1..width])
                            .map(|(a, b)| a * b)
                            .sum::<f64>()
                } else {
                    x.iter()
                        .zip(&params[..width])
                        .map(|(a, b)| a * b)
                        .sum::<f64>()
                };
                let z = (log_t - eta) / scale;
                let ez = z.exp().min(1e300);
                let delta = events[index];
                // d ll/d eta = (e^z - delta) / scale
                let d_eta = (ez - delta) / scale / n;
                // d ll/d log_scale = delta*(-1 - z) + z*e^z
                let d_log_scale = (delta * (-1.0 - z) + z * ez) / n;
                grads[width] += d_log_scale;
                if self.fit_intercept {
                    grads[0] += d_eta;
                    for j in 0..dimension {
                        grads[1 + j] += d_eta * x[j];
                    }
                } else {
                    for j in 0..dimension {
                        grads[j] += d_eta * x[j];
                    }
                }
            }
            let t = (iteration + 1) as f64;
            for index in 0..params.len() {
                adam_m[index] = 0.9 * adam_m[index] + 0.1 * grads[index];
                adam_v[index] = 0.999 * adam_v[index] + 0.001 * grads[index] * grads[index];
                let m_hat = adam_m[index] / (1.0 - 0.9_f64.powf(t));
                let v_hat = adam_v[index] / (1.0 - 0.999_f64.powf(t));
                params[index] += learning_rate * m_hat / (v_hat.sqrt() + 1e-8);
            }
        }
        let scale = params[width].exp();
        let (intercept, coefficients) = if self.fit_intercept {
            (params[0], params[1..width].to_vec())
        } else {
            (0.0, params[..width].to_vec())
        };
        Ok(AFTSurvivalRegressionModel {
            uid: crate::string_indexer::generate_ml_uid("aftSurvReg"),
            features_col: self.features_col.clone(),
            label_col: self.label_col.clone(),
            censor_col: self.censor_col.clone(),
            prediction_col: self.prediction_col.clone(),
            quantiles_col: self.quantiles_col.clone(),
            quantile_probabilities: self.quantile_probabilities.clone(),
            fit_intercept: self.fit_intercept,
            intercept,
            coefficients,
            scale,
        })
    }
}

/// Fitted AFT survival model.
#[derive(Clone, Debug, PartialEq)]
pub struct AFTSurvivalRegressionModel {
    uid: String,
    features_col: String,
    label_col: String,
    censor_col: String,
    prediction_col: String,
    quantiles_col: Option<String>,
    quantile_probabilities: Vec<f64>,
    fit_intercept: bool,
    intercept: f64,
    coefficients: Vec<f64>,
    scale: f64,
}

impl AFTSurvivalRegressionModel {
    pub fn uid(&self) -> &str {
        &self.uid
    }
    pub fn features_col(&self) -> &str {
        &self.features_col
    }
    pub fn label_col(&self) -> &str {
        &self.label_col
    }
    pub fn censor_col(&self) -> &str {
        &self.censor_col
    }
    pub fn prediction_col(&self) -> &str {
        &self.prediction_col
    }
    pub fn intercept(&self) -> f64 {
        self.intercept
    }
    pub fn coefficients(&self) -> &[f64] {
        &self.coefficients
    }
    pub fn scale(&self) -> f64 {
        self.scale
    }

    pub fn with_columns(
        mut self,
        features_col: impl Into<String>,
        label_col: impl Into<String>,
        censor_col: impl Into<String>,
        prediction_col: impl Into<String>,
    ) -> Self {
        self.features_col = features_col.into();
        self.label_col = label_col.into();
        self.censor_col = censor_col.into();
        self.prediction_col = prediction_col.into();
        self
    }

    fn eta(&self, vector: &MlVector) -> Result<f64, AftError> {
        if vector.size() != self.coefficients.len() {
            return Err(AftError::DimensionMismatch {
                sample: 0,
                expected: self.coefficients.len(),
                actual: vector.size(),
            });
        }
        Ok(vector
            .to_dense()
            .iter()
            .zip(&self.coefficients)
            .map(|(x, w)| x * w)
            .sum::<f64>()
            + self.intercept)
    }

    /// Expected survival time: `exp(eta + scale * gamma)`.
    pub fn predict(&self, vector: &MlVector) -> Result<f64, AftError> {
        Ok((self.eta(vector)? + self.scale * EULER_GAMMA).exp())
    }

    /// Survival-time quantiles at the configured probabilities:
    /// `exp(eta + scale * ln(-ln(1 - q)))`.
    pub fn predict_quantiles(&self, vector: &MlVector) -> Result<Vec<f64>, AftError> {
        let eta = self.eta(vector)?;
        Ok(self
            .quantile_probabilities
            .iter()
            .map(|q| (eta + self.scale * (-(1.0 - q).ln()).ln()).exp())
            .collect())
    }

    /// Write in Spark 4.3.0's `AFTSurvivalRegressionModel` layout:
    /// `coefficients` VectorUDT, `intercept` and `scale` doubles.
    /// Spark writes metadata to `metadata/part-00000` (no extension).
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), AftError> {
        use arrow::array::{ArrayRef, Float64Array, Int8Array, Int32Array, ListArray, StructArray};
        use arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;
        use std::sync::Arc;

        let root = path.as_ref();
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "censorCol".to_string(),
            serde_json::Value::String(self.censor_col.clone()),
        );
        param_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String(self.features_col.clone()),
        );
        param_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String(self.label_col.clone()),
        );
        param_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String(self.prediction_col.clone()),
        );
        let mut default_map = serde_json::Map::new();
        default_map.insert("aggregationDepth".to_string(), serde_json::json!(2_i64));
        default_map.insert(
            "censorCol".to_string(),
            serde_json::Value::String("censor".to_string()),
        );
        default_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String("features".to_string()),
        );
        default_map.insert("fitIntercept".to_string(), serde_json::Value::Bool(true));
        default_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String("label".to_string()),
        );
        default_map.insert("maxBlockSizeInMB".to_string(), serde_json::json!(0.0_f64));
        default_map.insert("maxIter".to_string(), serde_json::json!(100_i64));
        default_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String("prediction".to_string()),
        );
        default_map.insert(
            "quantileProbabilities".to_string(),
            serde_json::Value::Array(vec![
                serde_json::json!(0.01),
                serde_json::json!(0.05),
                serde_json::json!(0.1),
                serde_json::json!(0.25),
                serde_json::json!(0.5),
                serde_json::json!(0.75),
                serde_json::json!(0.9),
                serde_json::json!(0.95),
                serde_json::json!(0.99),
            ]),
        );
        default_map.insert("tol".to_string(), serde_json::json!(0.000001_f64));
        // Spark's AFT writer uses the legacy part-00000 filename.
        write_aft_metadata(root, &self.uid, param_map, default_map)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| AftError::Persistence(format!("create data dir: {e}")))?;
        let vector_fields: Vec<Field> = vec![
            Field::new("type", DataType::Int8, false),
            Field::new("size", DataType::Int32, true),
            Field::new(
                "indices",
                DataType::List(Arc::new(Field::new("element", DataType::Int32, false))),
                true,
            ),
            Field::new(
                "values",
                DataType::List(Arc::new(Field::new("element", DataType::Float64, false))),
                true,
            ),
        ];
        let fields = vec![
            Field::new(
                "coefficients",
                DataType::Struct(vector_fields.clone().into()),
                true,
            ),
            Field::new("intercept", DataType::Float64, false),
            Field::new("scale", DataType::Float64, false),
        ];
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {
                    "name": "coefficients",
                    "type": {
                        "type": "udt",
                        "class": "org.apache.spark.ml.linalg.VectorUDT",
                        "pyClass": "pyspark.ml.linalg.VectorUDT",
                        "sqlType": {
                            "type": "struct",
                            "fields": [
                                {"name": "type", "type": "byte", "nullable": false, "metadata": {}},
                                {"name": "size", "type": "integer", "nullable": true, "metadata": {}},
                                {"name": "indices", "type": {"type": "array", "elementType": "integer", "containsNull": false}, "nullable": true, "metadata": {}},
                                {"name": "values", "type": {"type": "array", "elementType": "double", "containsNull": false}, "nullable": true, "metadata": {}}
                            ]
                        }
                    },
                    "nullable": true,
                    "metadata": {}
                },
                {"name": "intercept", "type": "double", "nullable": false, "metadata": {}},
                {"name": "scale", "type": "double", "nullable": false, "metadata": {}}
            ]
        });
        let mut schema_metadata = std::collections::HashMap::new();
        schema_metadata.insert("org.apache.spark.version".to_string(), "3.5.8".to_string());
        schema_metadata.insert(
            "org.apache.spark.sql.parquet.row.metadata".to_string(),
            row_metadata.to_string(),
        );
        let schema = Schema::new_with_metadata(fields, schema_metadata);
        let values_list = ListArray::new(
            Arc::new(Field::new("element", DataType::Float64, false)),
            OffsetBuffer::new(ScalarBuffer::new(
                vec![0_i32, self.coefficients.len() as i32].into(),
                0,
                2,
            )),
            Arc::new(Float64Array::from(self.coefficients.clone())) as ArrayRef,
            None,
        );
        let null_indices = ListArray::new(
            Arc::new(Field::new("element", DataType::Int32, false)),
            OffsetBuffer::new(ScalarBuffer::new(vec![0_i32, 0_i32].into(), 0, 2)),
            Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
            Some(NullBuffer::new(BooleanBuffer::from(vec![false]))),
        );
        let coefficients_array = StructArray::new(
            vector_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8])) as ArrayRef,
                Arc::new(Int32Array::new_null(1)) as ArrayRef,
                Arc::new(null_indices) as ArrayRef,
                Arc::new(values_list) as ArrayRef,
            ],
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(coefficients_array) as ArrayRef,
                Arc::new(Float64Array::from(vec![self.intercept])) as ArrayRef,
                Arc::new(Float64Array::from(vec![self.scale])) as ArrayRef,
            ],
        )
        .map_err(|e| AftError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| AftError::Persistence(format!("create data file: {e}")))?;
        let writer_properties = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![
                parquet::file::metadata::KeyValue::new(
                    "org.apache.spark.version".to_string(),
                    Some("3.5.8".to_string()),
                ),
                parquet::file::metadata::KeyValue::new(
                    "org.apache.spark.sql.parquet.row.metadata".to_string(),
                    Some(row_metadata.to_string()),
                ),
            ]))
            .build();
        let mut writer = ArrowWriter::try_new(file, Arc::new(schema), Some(writer_properties))
            .map_err(|e| AftError::Persistence(format!("create parquet writer: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| AftError::Persistence(format!("write parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| AftError::Persistence(format!("close parquet writer: {e}")))?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| AftError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, AftError> {
        use arrow::array::{Array, Float64Array, Int8Array, Int32Array, ListArray, StructArray};

        let root = path.as_ref();
        let (uid, params) = read_aft_metadata(root)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| AftError::Persistence(format!("read data dir: {e}")))?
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
            .ok_or_else(|| AftError::Persistence("no data part file found".to_string()))?;
        let file = std::fs::File::open(data_path)
            .map_err(|e| AftError::Persistence(format!("open data file: {e}")))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| AftError::Persistence(format!("open parquet: {e}")))?;
        let batch = reader
            .build()
            .map_err(|e| AftError::Persistence(format!("build parquet reader: {e}")))?
            .next()
            .ok_or_else(|| AftError::Persistence("no data rows".to_string()))?
            .map_err(|e| AftError::Persistence(format!("read parquet: {e}")))?;
        if batch.num_rows() == 0 {
            return Err(AftError::Persistence("no data rows".to_string()));
        }
        let coeff_index = batch
            .schema()
            .index_of("coefficients")
            .map_err(|e| AftError::Persistence(format!("missing coefficients column: {e}")))?;
        let coeff_struct = batch
            .column(coeff_index)
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                AftError::Persistence("coefficients is not a VectorUDT struct".to_string())
            })?;
        let kind = coeff_struct
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .ok_or_else(|| AftError::Persistence("coefficients type is not Int8".to_string()))?
            .value(0);
        let values_list = coeff_struct
            .column(3)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                AftError::Persistence("coefficients values is not a list".to_string())
            })?;
        let values_array = values_list.value(0);
        let values = values_array
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                AftError::Persistence("coefficients values are not Float64".to_string())
            })?
            .values()
            .to_vec();
        let coefficients = if kind == 1 {
            values
        } else {
            let size = coeff_struct
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| AftError::Persistence("coefficients size is not Int32".to_string()))?
                .value(0) as usize;
            let indices_list = coeff_struct
                .column(2)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    AftError::Persistence("coefficients indices is not a list".to_string())
                })?;
            let indices_array = indices_list.value(0);
            let indices = indices_array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    AftError::Persistence("coefficients indices are not Int32".to_string())
                })?;
            let mut dense = vec![0.0_f64; size];
            for (position, &value) in values.iter().enumerate() {
                dense[indices.value(position) as usize] = value;
            }
            dense
        };
        let double_col = |name: &str| -> Result<f64, AftError> {
            let index = batch
                .schema()
                .index_of(name)
                .map_err(|e| AftError::Persistence(format!("missing {name} column: {e}")))?;
            Ok(batch
                .column(index)
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| AftError::Persistence(format!("{name} is not Float64")))?
                .value(0))
        };
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("aftSurvReg")
            } else {
                uid
            },
            features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
            label_col: text("labelCol").unwrap_or_else(|| "label".to_string()),
            censor_col: text("censorCol").unwrap_or_else(|| "censor".to_string()),
            prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
            quantiles_col: text("quantilesCol"),
            quantile_probabilities: params
                .get("quantileProbabilities")
                .and_then(|v| v.as_array())
                .map(|items| {
                    items
                        .iter()
                        .filter_map(|item| item.as_f64())
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default(),
            fit_intercept: params
                .get("fitIntercept")
                .and_then(|v| v.as_bool())
                .unwrap_or(true),
            intercept: double_col("intercept")?,
            coefficients,
            scale: double_col("scale")?,
        })
    }
}

fn write_aft_metadata(
    root: &std::path::Path,
    uid: &str,
    param_map: serde_json::Map<String, serde_json::Value>,
    default_map: serde_json::Map<String, serde_json::Value>,
) -> Result<(), AftError> {
    let metadata_dir = root.join("metadata");
    std::fs::create_dir_all(&metadata_dir)
        .map_err(|e| AftError::Persistence(format!("create metadata dir: {e}")))?;
    let timestamp_millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0);
    let metadata = serde_json::json!({
        "class": "org.apache.spark.ml.regression.AFTSurvivalRegressionModel",
        "timestamp": timestamp_millis,
        "sparkVersion": "3.5.8",
        "uid": uid,
        "paramMap": param_map,
        "defaultParamMap": default_map,
    });
    std::fs::write(
        metadata_dir.join("part-00000"),
        format!("{}\n", metadata.to_string()),
    )
    .map_err(|e| AftError::Persistence(format!("write metadata: {e}")))?;
    std::fs::write(metadata_dir.join("_SUCCESS"), [])
        .map_err(|e| AftError::Persistence(format!("write _SUCCESS: {e}")))?;
    Ok(())
}

fn read_aft_metadata(
    root: &std::path::Path,
) -> Result<(String, serde_json::Map<String, serde_json::Value>), AftError> {
    let metadata_dir = root.join("metadata");
    let mut files: Vec<_> = std::fs::read_dir(&metadata_dir)
        .map_err(|e| AftError::Persistence(format!("read metadata dir: {e}")))?
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with("part-"))
        })
        .collect();
    files.sort();
    let metadata_path = files
        .first()
        .ok_or_else(|| AftError::Persistence("no metadata part file found".to_string()))?;
    let text = std::fs::read_to_string(metadata_path)
        .map_err(|e| AftError::Persistence(format!("read metadata: {e}")))?;
    let first_line = text
        .lines()
        .find(|line| !line.trim().is_empty())
        .ok_or_else(|| AftError::Persistence("empty metadata".to_string()))?;
    let metadata: serde_json::Value = serde_json::from_str(first_line)
        .map_err(|e| AftError::Persistence(format!("parse metadata: {e}")))?;
    if metadata.get("class").and_then(|c| c.as_str())
        != Some("org.apache.spark.ml.regression.AFTSurvivalRegressionModel")
    {
        return Err(AftError::Persistence(format!(
            "unexpected model class in {}",
            metadata_path.display()
        )));
    }
    let uid = metadata
        .get("uid")
        .and_then(|v| v.as_str())
        .map(str::to_owned)
        .unwrap_or_default();
    let mut params = serde_json::Map::new();
    if let Some(defaults) = metadata.get("defaultParamMap").and_then(|v| v.as_object()) {
        params.extend(defaults.iter().map(|(k, v)| (k.clone(), v.clone())));
    }
    if let Some(overrides) = metadata.get("paramMap").and_then(|v| v.as_object()) {
        params.extend(overrides.iter().map(|(k, v)| (k.clone(), v.clone())));
    }
    Ok((uid, params))
}
