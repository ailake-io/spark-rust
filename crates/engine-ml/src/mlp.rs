//! Local Rust core for Spark ML `MultilayerPerceptronClassifier`.
//!
//! Sigmoid hidden layers with a softmax output, trained by full-batch
//! gradient descent with momentum on cross-entropy loss (Spark uses
//! L-BFGS; trained weights therefore differ numerically, while the
//! persistence layout — flattened per-layer matrices including a bias
//! row, column-major — matches Spark's).

use std::fmt;

use crate::{MlVector, VectorError};

/// Errors from MLP configuration, fitting, or persistence.
#[derive(Clone, Debug, PartialEq)]
pub enum MlpError {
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
    InvalidLayers(Vec<usize>),
    NonFiniteInput {
        sample: usize,
        index: usize,
    },
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for MlpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(
                f,
                "MultilayerPerceptronClassifier requires at least one sample"
            ),
            Self::LabelCountMismatch { samples, labels } => {
                write!(f, "MLP received {samples} samples but {labels} labels")
            }
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "MLP sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::InvalidLabel { sample, label } => {
                write!(
                    f,
                    "MLP label at sample {sample} is not a valid class index: {label}"
                )
            }
            Self::InvalidLayers(layers) => write!(
                f,
                "MLP layers must have at least 2 entries and positive sizes, got {layers:?}"
            ),
            Self::NonFiniteInput { sample, index } => {
                write!(f, "MLP sample {sample} feature {index} is not finite")
            }
            Self::Vector(error) => write!(f, "MLP vector operation failed: {error}"),
            Self::Persistence(detail) => write!(f, "MLP persistence failed: {detail}"),
        }
    }
}

impl std::error::Error for MlpError {}

impl From<VectorError> for MlpError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

/// Sizes of the flattened weight vector for `layers` (each layer matrix
/// is `(in + 1) x out`, bias row last, stored row-major as in Spark).
fn weight_count(layers: &[usize]) -> usize {
    layers.windows(2).map(|pair| (pair[0] + 1) * pair[1]).sum()
}

/// Local MultilayerPerceptronClassifier configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct MultilayerPerceptronClassifier {
    features_col: String,
    label_col: String,
    prediction_col: String,
    layers: Vec<usize>,
    block_size: usize,
    max_iter: usize,
    seed: i64,
    step_size: f64,
    solver: String,
}

impl Default for MultilayerPerceptronClassifier {
    fn default() -> Self {
        Self {
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            layers: Vec::new(),
            block_size: 128,
            max_iter: 100,
            seed: 0,
            step_size: 0.03,
            solver: "lbfgs".to_string(),
        }
    }
}

impl MultilayerPerceptronClassifier {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_layers(mut self, layers: Vec<usize>) -> Result<Self, MlpError> {
        if layers.len() < 2 || layers.iter().any(|size| *size == 0) {
            return Err(MlpError::InvalidLayers(layers));
        }
        self.layers = layers;
        Ok(self)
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

    pub fn with_max_iter(mut self, value: usize) -> Self {
        self.max_iter = value;
        self
    }

    pub fn with_seed(mut self, seed: i64) -> Self {
        self.seed = seed;
        self
    }

    pub fn with_step_size(mut self, value: f64) -> Self {
        self.step_size = value;
        self
    }

    pub fn with_solver(mut self, solver: impl Into<String>) -> Self {
        self.solver = solver.into();
        self
    }

    pub fn solver(&self) -> &str {
        &self.solver
    }

    pub fn layers(&self) -> &[usize] {
        &self.layers
    }

    pub fn fit(
        &self,
        samples: &[MlVector],
        labels: &[f64],
    ) -> Result<MultilayerPerceptronClassificationModel, MlpError> {
        if samples.is_empty() {
            return Err(MlpError::EmptyInput);
        }
        if samples.len() != labels.len() {
            return Err(MlpError::LabelCountMismatch {
                samples: samples.len(),
                labels: labels.len(),
            });
        }
        if self.layers.len() < 2 || self.layers.iter().any(|size| *size == 0) {
            return Err(MlpError::InvalidLayers(self.layers.clone()));
        }
        let dimension = samples[0].size();
        if self.layers[0] != dimension {
            return Err(MlpError::DimensionMismatch {
                sample: 0,
                expected: self.layers[0],
                actual: dimension,
            });
        }
        let mut dense_samples: Vec<Vec<f64>> = Vec::with_capacity(samples.len());
        for (index, sample) in samples.iter().enumerate() {
            if sample.size() != dimension {
                return Err(MlpError::DimensionMismatch {
                    sample: index,
                    expected: dimension,
                    actual: sample.size(),
                });
            }
            let values = sample.to_dense();
            if let Some(feature) = values.iter().position(|v| !v.is_finite()) {
                return Err(MlpError::NonFiniteInput {
                    sample: index,
                    index: feature,
                });
            }
            dense_samples.push(values);
        }
        let mut class_set: Vec<f64> = Vec::new();
        for (index, label) in labels.iter().enumerate() {
            if label.fract() != 0.0 || *label < 0.0 || *label > i32::MAX as f64 {
                return Err(MlpError::InvalidLabel {
                    sample: index,
                    label: *label,
                });
            }
            if !class_set.contains(label) {
                class_set.push(*label);
            }
        }
        class_set.sort_by(|a, b| a.total_cmp(b));
        let num_classes = class_set.len();
        if self.layers[self.layers.len() - 1] != num_classes {
            return Err(MlpError::InvalidLayers(self.layers.clone()));
        }
        let class_indices: Vec<usize> = labels
            .iter()
            .map(|label| class_set.iter().position(|c| c == label).unwrap())
            .collect();

        // Glorot-style seeded initialization via Java Random gaussians.
        let total = weight_count(&self.layers);
        let mut rng = crate::lsh::JavaRandom::new(self.seed);
        let mut weights: Vec<f64> = Vec::with_capacity(total);
        for pair in self.layers.windows(2) {
            let scale = (2.0 / (pair[0] + pair[1]) as f64).sqrt();
            for _ in 0..(pair[0] + 1) * pair[1] {
                weights.push(rng.next_gaussian() * scale);
            }
        }
        // Full-batch Adam on cross-entropy (Spark uses L-BFGS; the local
        // optimizer differs numerically but converges to the same
        // classification on separable data).
        let learning_rate = (self.step_size * 2.0).clamp(0.01, 0.1);
        let mut velocity = vec![0.0_f64; total];
        let mut adam_m = vec![0.0_f64; total];
        let mut adam_v = vec![0.0_f64; total];
        let n = dense_samples.len() as f64;
        for iteration in 0..self.max_iter {
            let mut grads = vec![0.0_f64; total];
            for (input, target) in dense_samples.iter().zip(&class_indices) {
                let (activations, _) = forward(&self.layers, &weights, input);
                let output = activations.last().unwrap().clone();
                let mut delta: Vec<f64> = output.to_vec();
                delta[*target] -= 1.0;
                for layer in (0..self.layers.len() - 1).rev() {
                    let in_size = self.layers[layer];
                    let base = layer_offset(&self.layers, layer);
                    let mut augmented = activations[layer].clone();
                    augmented.push(1.0);
                    for j in 0..delta.len() {
                        for (i, value) in augmented.iter().enumerate() {
                            grads[base + i * delta.len() + j] += delta[j] * value / n;
                        }
                    }
                    if layer > 0 {
                        let previous = &activations[layer];
                        let mut prev_delta = vec![0.0_f64; previous.len()];
                        for i in 0..previous.len() {
                            let mut sum = 0.0;
                            for j in 0..delta.len() {
                                sum += delta[j] * weights[base + i * delta.len() + j];
                            }
                            prev_delta[i] = sum * previous[i] * (1.0 - previous[i]);
                        }
                        delta = prev_delta;
                    }
                }
            }
            let t = (iteration + 1) as f64;
            if self.solver.eq_ignore_ascii_case("gd") {
                let gd_step = self.step_size / t.sqrt();
                for index in 0..total {
                    weights[index] -= gd_step * grads[index];
                }
            } else {
                for index in 0..total {
                    adam_m[index] = 0.9 * adam_m[index] + 0.1 * grads[index];
                    adam_v[index] = 0.999 * adam_v[index] + 0.001 * grads[index] * grads[index];
                    let m_hat = adam_m[index] / (1.0 - 0.9_f64.powf(t));
                    let v_hat = adam_v[index] / (1.0 - 0.999_f64.powf(t));
                    velocity[index] = -learning_rate * m_hat / (v_hat.sqrt() + 1e-8);
                    weights[index] += velocity[index];
                }
            }
        }
        Ok(MultilayerPerceptronClassificationModel {
            uid: crate::string_indexer::generate_ml_uid("MultilayerPerceptronClassifier"),
            features_col: self.features_col.clone(),
            label_col: self.label_col.clone(),
            prediction_col: self.prediction_col.clone(),
            layers: self.layers.clone(),
            weights,
        })
    }
}

fn layer_offset(layers: &[usize], layer: usize) -> usize {
    layers[..=layer]
        .windows(2)
        .map(|pair| (pair[0] + 1) * pair[1])
        .sum()
}

/// Forward pass; returns activations per layer (input first, output last).
fn forward(layers: &[usize], weights: &[f64], input: &[f64]) -> (Vec<Vec<f64>>, ()) {
    let mut activations: Vec<Vec<f64>> = vec![input.to_vec()];
    let mut current: Vec<f64> = input.to_vec();
    for layer in 0..layers.len() - 1 {
        let in_size = layers[layer];
        let out_size = layers[layer + 1];
        let base = layer_offset(layers, layer);
        let mut augmented = current.clone();
        augmented.push(1.0);
        let mut next = vec![0.0_f64; out_size];
        for j in 0..out_size {
            let mut sum = 0.0;
            for i in 0..in_size + 1 {
                // Spark stores each layer matrix row-major (bias row last).
                sum += augmented[i] * weights[base + i * out_size + j];
            }
            next[j] = sum;
        }
        if layer < layers.len() - 2 {
            for value in &mut next {
                *value = 1.0 / (1.0 + (-*value).exp());
            }
        } else {
            // softmax for numerical stability
            let max = next.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
            let exps: Vec<f64> = next.iter().map(|v| (v - max).exp()).collect();
            let total: f64 = exps.iter().sum();
            for (value, exp) in next.iter_mut().zip(exps) {
                *value = exp / total;
            }
        }
        activations.push(next.clone());
        current = next;
    }
    (activations, ())
}

/// Fitted MLP classification model with Spark's flattened weights layout.
#[derive(Clone, Debug, PartialEq)]
pub struct MultilayerPerceptronClassificationModel {
    uid: String,
    features_col: String,
    label_col: String,
    prediction_col: String,
    layers: Vec<usize>,
    weights: Vec<f64>,
}

impl MultilayerPerceptronClassificationModel {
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
    pub fn layers(&self) -> &[usize] {
        &self.layers
    }
    pub fn weights(&self) -> &[f64] {
        &self.weights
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

    /// Build a model directly from persisted weights (validates size).
    pub fn from_parts(
        uid: String,
        features_col: String,
        label_col: String,
        prediction_col: String,
        layers: Vec<usize>,
        weights: Vec<f64>,
    ) -> Result<Self, MlpError> {
        if layers.len() < 2 || layers.iter().any(|size| *size == 0) {
            return Err(MlpError::InvalidLayers(layers));
        }
        if weights.len() != weight_count(&layers) {
            return Err(MlpError::Persistence(format!(
                "weights length {} does not match layers {layers:?}",
                weights.len()
            )));
        }
        Ok(Self {
            uid,
            features_col,
            label_col,
            prediction_col,
            layers,
            weights,
        })
    }

    pub fn predict_proba(&self, vector: &MlVector) -> Result<Vec<f64>, MlpError> {
        if vector.size() != self.layers[0] {
            return Err(MlpError::DimensionMismatch {
                sample: 0,
                expected: self.layers[0],
                actual: vector.size(),
            });
        }
        let (activations, _) = forward(&self.layers, &self.weights, &vector.to_dense());
        Ok(activations.last().unwrap().clone())
    }

    pub fn predict(&self, vector: &MlVector) -> Result<f64, MlpError> {
        let probabilities = self.predict_proba(vector)?;
        let best = probabilities
            .iter()
            .enumerate()
            .max_by(|(ai, a), (bi, b)| a.total_cmp(b).then_with(|| bi.cmp(ai)))
            .map(|(index, _)| index)
            .unwrap_or(0);
        Ok(best as f64)
    }

    /// Write in Spark 4.3.0's `MultilayerPerceptronClassificationModel`
    /// layout: a single flattened `weights` VectorUDT row.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), MlpError> {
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
            "layers".to_string(),
            serde_json::Value::Array(
                self.layers
                    .iter()
                    .map(|size| serde_json::json!(*size as i64))
                    .collect(),
            ),
        );
        param_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String(self.prediction_col.clone()),
        );
        let mut default_map = serde_json::Map::new();
        default_map.insert("blockSize".to_string(), serde_json::json!(128_i64));
        default_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String("features".to_string()),
        );
        default_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String("label".to_string()),
        );
        default_map.insert("maxIter".to_string(), serde_json::json!(100_i64));
        default_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String("prediction".to_string()),
        );
        default_map.insert(
            "probabilityCol".to_string(),
            serde_json::Value::String("probability".to_string()),
        );
        default_map.insert(
            "rawPredictionCol".to_string(),
            serde_json::Value::String("rawPrediction".to_string()),
        );
        default_map.insert("seed".to_string(), serde_json::json!(0_i64));
        default_map.insert(
            "solver".to_string(),
            serde_json::Value::String("l-bfgs".to_string()),
        );
        default_map.insert("stepSize".to_string(), serde_json::json!(0.03_f64));
        default_map.insert("tol".to_string(), serde_json::json!(0.000001_f64));
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.classification.MultilayerPerceptronClassificationModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(MlpError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| MlpError::Persistence(format!("create data dir: {e}")))?;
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
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {
                    "name": "weights",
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
                }
            ]
        });
        let mut schema_metadata = std::collections::HashMap::new();
        schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
        schema_metadata.insert(
            "org.apache.spark.sql.parquet.row.metadata".to_string(),
            row_metadata.to_string(),
        );
        let schema = Schema::new_with_metadata(
            vec![Field::new(
                "weights",
                DataType::Struct(vector_fields.clone().into()),
                true,
            )],
            schema_metadata,
        );
        let values_list = ListArray::new(
            Arc::new(Field::new("element", DataType::Float64, false)),
            OffsetBuffer::new(ScalarBuffer::new(
                vec![0_i32, self.weights.len() as i32].into(),
                0,
                2,
            )),
            Arc::new(Float64Array::from(self.weights.clone())) as ArrayRef,
            None,
        );
        let null_indices = ListArray::new(
            Arc::new(Field::new("element", DataType::Int32, false)),
            OffsetBuffer::new(ScalarBuffer::new(vec![0_i32, 0_i32].into(), 0, 2)),
            Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
            Some(NullBuffer::new(BooleanBuffer::from(vec![false]))),
        );
        let weights_array = StructArray::new(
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
            vec![Arc::new(weights_array) as ArrayRef],
        )
        .map_err(|e| MlpError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| MlpError::Persistence(format!("create data file: {e}")))?;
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
            .map_err(|e| MlpError::Persistence(format!("create parquet writer: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| MlpError::Persistence(format!("write parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| MlpError::Persistence(format!("close parquet writer: {e}")))?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| MlpError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, MlpError> {
        use arrow::array::{Array, Float64Array, Int8Array, Int32Array, ListArray, StructArray};

        let root = path.as_ref();
        let (uid, params) = crate::spark_ml_read_metadata(
            root,
            "org.apache.spark.ml.classification.MultilayerPerceptronClassificationModel",
        )
        .map_err(MlpError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let layers: Vec<usize> = params
            .get("layers")
            .and_then(|v| v.as_array())
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| item.as_i64())
                    .map(|v| v.max(0) as usize)
                    .collect()
            })
            .unwrap_or_default();
        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| MlpError::Persistence(format!("read data dir: {e}")))?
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
            .ok_or_else(|| MlpError::Persistence("no data part file found".to_string()))?;
        let file = std::fs::File::open(data_path)
            .map_err(|e| MlpError::Persistence(format!("open data file: {e}")))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| MlpError::Persistence(format!("open parquet: {e}")))?;
        let batch = reader
            .build()
            .map_err(|e| MlpError::Persistence(format!("build parquet reader: {e}")))?
            .next()
            .ok_or_else(|| MlpError::Persistence("no data rows".to_string()))?
            .map_err(|e| MlpError::Persistence(format!("read parquet: {e}")))?;
        if batch.num_rows() == 0 {
            return Err(MlpError::Persistence("no data rows".to_string()));
        }
        let index = batch
            .schema()
            .index_of("weights")
            .map_err(|e| MlpError::Persistence(format!("missing weights column: {e}")))?;
        let weights_struct = batch
            .column(index)
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                MlpError::Persistence("weights is not a VectorUDT struct".to_string())
            })?;
        let kind = weights_struct
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .ok_or_else(|| MlpError::Persistence("weights type is not Int8".to_string()))?
            .value(0);
        let values_list = weights_struct
            .column(3)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| MlpError::Persistence("weights values is not a list".to_string()))?;
        let values_array = values_list.value(0);
        let values = values_array
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| MlpError::Persistence("weights values are not Float64".to_string()))?
            .values()
            .to_vec();
        let weights = if kind == 1 {
            values
        } else {
            let size = weights_struct
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| MlpError::Persistence("weights size is not Int32".to_string()))?
                .value(0) as usize;
            let indices_list = weights_struct
                .column(2)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    MlpError::Persistence("weights indices is not a list".to_string())
                })?;
            let indices_array = indices_list.value(0);
            let indices = indices_array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    MlpError::Persistence("weights indices are not Int32".to_string())
                })?;
            let mut dense = vec![0.0_f64; size];
            for (position, &value) in values.iter().enumerate() {
                dense[indices.value(position) as usize] = value;
            }
            dense
        };
        Self::from_parts(
            if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("MultilayerPerceptronClassifier")
            } else {
                uid
            },
            text("featuresCol").unwrap_or_else(|| "features".to_string()),
            text("labelCol").unwrap_or_else(|| "label".to_string()),
            text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
            layers,
            weights,
        )
    }
}
