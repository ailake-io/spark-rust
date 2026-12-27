//! Local Rust core for Spark ML `LinearSVC` (binary linear SVM).
//!
//! Training uses full-batch subgradient descent on the L2-regularized
//! squared-hinge objective (Spark uses OWLQN on a smoothed hinge;
//! coefficients therefore differ numerically from Spark's, while the
//! persistence layout and prediction semantics match).

use std::fmt;

use crate::{MlVector, VectorError};

/// Errors from LinearSVC configuration, fitting, or persistence.
#[derive(Clone, Debug, PartialEq)]
pub enum LinearSvcError {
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
    InvalidLabel {
        sample: usize,
        label: f64,
    },
    NonFiniteInput {
        sample: usize,
        index: usize,
    },
    InvalidRegParam(f64),
    InvalidMaxIter,
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for LinearSvcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "LinearSVC requires at least one sample"),
            Self::LabelCountMismatch { samples, labels } => {
                write!(
                    f,
                    "LinearSVC received {samples} samples but {labels} labels"
                )
            }
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "LinearSVC sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::InvalidLabel { sample, label } => {
                write!(
                    f,
                    "LinearSVC label at sample {sample} is not 0.0 or 1.0: {label}"
                )
            }
            Self::NonFiniteInput { sample, index } => {
                write!(f, "LinearSVC sample {sample} feature {index} is not finite")
            }
            Self::InvalidRegParam(value) => {
                write!(
                    f,
                    "LinearSVC regParam must be finite and non-negative, got {value}"
                )
            }
            Self::InvalidMaxIter => write!(f, "LinearSVC maxIter must be greater than zero"),
            Self::Vector(error) => write!(f, "LinearSVC vector operation failed: {error}"),
            Self::Persistence(detail) => write!(f, "LinearSVC persistence failed: {detail}"),
        }
    }
}

impl std::error::Error for LinearSvcError {}

impl From<VectorError> for LinearSvcError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

/// Local LinearSVC configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct LinearSVC {
    max_iter: usize,
    reg_param: f64,
    threshold: f64,
    fit_intercept: bool,
}

impl Default for LinearSVC {
    fn default() -> Self {
        Self {
            max_iter: 100,
            reg_param: 0.0,
            threshold: 0.0,
            fit_intercept: true,
        }
    }
}

impl LinearSVC {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_iter(mut self, value: usize) -> Result<Self, LinearSvcError> {
        if value == 0 {
            return Err(LinearSvcError::InvalidMaxIter);
        }
        self.max_iter = value;
        Ok(self)
    }

    pub fn with_reg_param(mut self, value: f64) -> Result<Self, LinearSvcError> {
        if !value.is_finite() || value < 0.0 {
            return Err(LinearSvcError::InvalidRegParam(value));
        }
        self.reg_param = value;
        Ok(self)
    }

    pub fn with_threshold(mut self, value: f64) -> Self {
        self.threshold = value;
        self
    }

    pub fn with_fit_intercept(mut self, value: bool) -> Self {
        self.fit_intercept = value;
        self
    }

    pub fn max_iter(&self) -> usize {
        self.max_iter
    }
    pub fn reg_param(&self) -> f64 {
        self.reg_param
    }
    pub fn threshold(&self) -> f64 {
        self.threshold
    }
    pub fn fit_intercept(&self) -> bool {
        self.fit_intercept
    }

    /// Fit a binary SVM: labels must be 0.0/1.0 (mapped to -1/+1).
    pub fn fit(
        &self,
        samples: &[MlVector],
        labels: &[f64],
    ) -> Result<LinearSVCModel, LinearSvcError> {
        if samples.is_empty() {
            return Err(LinearSvcError::EmptyInput);
        }
        if samples.len() != labels.len() {
            return Err(LinearSvcError::LabelCountMismatch {
                samples: samples.len(),
                labels: labels.len(),
            });
        }
        let dimension = samples[0].size();
        let dense_samples: Vec<Vec<f64>> = samples
            .iter()
            .enumerate()
            .map(|(index, sample)| {
                if sample.size() != dimension {
                    return Err(LinearSvcError::DimensionMismatch {
                        sample: index,
                        expected: dimension,
                        actual: sample.size(),
                    });
                }
                let values = sample.to_dense();
                if let Some(feature) = values.iter().position(|v| !v.is_finite()) {
                    return Err(LinearSvcError::NonFiniteInput {
                        sample: index,
                        index: feature,
                    });
                }
                Ok(values)
            })
            .collect::<Result<Vec<_>, LinearSvcError>>()?;
        for (index, label) in labels.iter().enumerate() {
            if *label != 0.0 && *label != 1.0 {
                return Err(LinearSvcError::InvalidLabel {
                    sample: index,
                    label: *label,
                });
            }
        }
        // Batch subgradient descent on 0.5*reg*||w||^2 + mean(squared hinge).
        let mut coefficients = vec![0.0_f64; dimension];
        let mut intercept = 0.0_f64;
        let n = samples.len() as f64;
        for iteration in 0..self.max_iter {
            let step = 1.0 / (1.0 + iteration as f64);
            let mut grad_w = vec![0.0_f64; dimension];
            let mut grad_b = 0.0_f64;
            for (values, label) in dense_samples.iter().zip(labels) {
                let y = if *label == 1.0 { 1.0 } else { -1.0 };
                let margin: f64 = values
                    .iter()
                    .zip(&coefficients)
                    .map(|(x, w)| x * w)
                    .sum::<f64>()
                    + intercept;
                let hinge = 1.0 - y * margin;
                if hinge > 0.0 {
                    for (g, x) in grad_w.iter_mut().zip(values) {
                        *g += -2.0 * hinge * y * x / n;
                    }
                    grad_b += -2.0 * hinge * y / n;
                }
            }
            for (index, weight) in coefficients.iter_mut().enumerate() {
                *weight -= step * (grad_w[index] + self.reg_param * *weight);
            }
            if self.fit_intercept {
                intercept -= step * grad_b;
            }
        }
        Ok(LinearSVCModel {
            uid: crate::string_indexer::generate_ml_uid("LinearSVC"),
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            coefficients,
            intercept,
            threshold: self.threshold,
        })
    }
}

/// Fitted binary LinearSVC model.
#[derive(Clone, Debug, PartialEq)]
pub struct LinearSVCModel {
    uid: String,
    features_col: String,
    label_col: String,
    prediction_col: String,
    coefficients: Vec<f64>,
    intercept: f64,
    threshold: f64,
}

impl LinearSVCModel {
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
    pub fn coefficients(&self) -> &[f64] {
        &self.coefficients
    }
    pub fn intercept(&self) -> f64 {
        self.intercept
    }
    pub fn threshold(&self) -> f64 {
        self.threshold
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

    /// Decision value `w·x + b` (Spark `rawPrediction` margin).
    pub fn decision_function(&self, vector: &MlVector) -> Result<f64, LinearSvcError> {
        if vector.size() != self.coefficients.len() {
            return Err(LinearSvcError::DimensionMismatch {
                sample: 0,
                expected: self.coefficients.len(),
                actual: vector.size(),
            });
        }
        let dense = vector.to_dense();
        Ok(dense
            .iter()
            .zip(&self.coefficients)
            .map(|(x, w)| x * w)
            .sum::<f64>()
            + self.intercept)
    }

    pub fn predict(&self, vector: &MlVector) -> Result<f64, LinearSvcError> {
        Ok(if self.decision_function(vector)? > self.threshold {
            1.0
        } else {
            0.0
        })
    }

    /// Write in Spark 4.3.0's `LinearSVCModel` layout: `coefficients`
    /// VectorUDT and `intercept` double data columns.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), LinearSvcError> {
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
            "rawPredictionCol".to_string(),
            serde_json::Value::String("rawPrediction".to_string()),
        );
        default_map.insert("regParam".to_string(), serde_json::json!(0.0_f64));
        default_map.insert("standardization".to_string(), serde_json::Value::Bool(true));
        default_map.insert("threshold".to_string(), serde_json::json!(self.threshold));
        default_map.insert("tol".to_string(), serde_json::json!(0.000001_f64));
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.classification.LinearSVCModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(LinearSvcError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| LinearSvcError::Persistence(format!("create data dir: {e}")))?;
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
                {"name": "intercept", "type": "double", "nullable": false, "metadata": {}}
            ]
        });
        let mut schema_metadata = std::collections::HashMap::new();
        schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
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
            ],
        )
        .map_err(|e| LinearSvcError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| LinearSvcError::Persistence(format!("create data file: {e}")))?;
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
            .map_err(|e| LinearSvcError::Persistence(format!("create parquet writer: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| LinearSvcError::Persistence(format!("write parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| LinearSvcError::Persistence(format!("close parquet writer: {e}")))?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| LinearSvcError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, LinearSvcError> {
        use arrow::array::{Array, Float64Array, Int8Array, Int32Array, ListArray, StructArray};

        let root = path.as_ref();
        let (uid, params) = crate::spark_ml_read_metadata(
            root,
            "org.apache.spark.ml.classification.LinearSVCModel",
        )
        .map_err(LinearSvcError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| LinearSvcError::Persistence(format!("read data dir: {e}")))?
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
            .ok_or_else(|| LinearSvcError::Persistence("no data part file found".to_string()))?;
        let file = std::fs::File::open(data_path)
            .map_err(|e| LinearSvcError::Persistence(format!("open data file: {e}")))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| LinearSvcError::Persistence(format!("open parquet: {e}")))?;
        let batch = reader
            .build()
            .map_err(|e| LinearSvcError::Persistence(format!("build parquet reader: {e}")))?
            .next()
            .ok_or_else(|| LinearSvcError::Persistence("no data rows".to_string()))?
            .map_err(|e| LinearSvcError::Persistence(format!("read parquet: {e}")))?;
        if batch.num_rows() == 0 {
            return Err(LinearSvcError::Persistence("no data rows".to_string()));
        }
        let coeff_index = batch.schema().index_of("coefficients").map_err(|e| {
            LinearSvcError::Persistence(format!("missing coefficients column: {e}"))
        })?;
        let coeff_struct = batch
            .column(coeff_index)
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                LinearSvcError::Persistence("coefficients is not a VectorUDT struct".to_string())
            })?;
        let kind = coeff_struct
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .ok_or_else(|| {
                LinearSvcError::Persistence("coefficients type is not Int8".to_string())
            })?
            .value(0);
        let values_list = coeff_struct
            .column(3)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                LinearSvcError::Persistence("coefficients values is not a list".to_string())
            })?;
        let values_array = values_list.value(0);
        let values = values_array
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                LinearSvcError::Persistence("coefficients values are not Float64".to_string())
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
                .ok_or_else(|| {
                    LinearSvcError::Persistence("coefficients size is not Int32".to_string())
                })?
                .value(0) as usize;
            let indices_list = coeff_struct
                .column(2)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    LinearSvcError::Persistence("coefficients indices is not a list".to_string())
                })?;
            let indices_array = indices_list.value(0);
            let indices = indices_array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    LinearSvcError::Persistence("coefficients indices are not Int32".to_string())
                })?;
            let mut dense = vec![0.0_f64; size];
            for (position, &value) in values.iter().enumerate() {
                dense[indices.value(position) as usize] = value;
            }
            dense
        };
        let intercept_index = batch
            .schema()
            .index_of("intercept")
            .map_err(|e| LinearSvcError::Persistence(format!("missing intercept column: {e}")))?;
        let intercept = batch
            .column(intercept_index)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| LinearSvcError::Persistence("intercept is not Float64".to_string()))?
            .value(0);
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("LinearSVC")
            } else {
                uid
            },
            features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
            label_col: text("labelCol").unwrap_or_else(|| "label".to_string()),
            prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
            coefficients,
            intercept,
            threshold: params
                .get("threshold")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0),
        })
    }
}
