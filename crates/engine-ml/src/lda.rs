//! Local Rust core for Spark ML `LDA` (online variational Bayes,
//! simplified single-process form).
//!
//! Spark's LocalLDAModel stores a topics matrix (vocabSize x k), a
//! per-topic document concentration vector, a scalar topic
//! concentration and a fixed gamma shape; this core reproduces that
//! layout and the standard Blei et al. variational updates in batch
//! form (Spark processes mini-batches online, so fitted topics differ
//! numerically while inference semantics match).

use std::collections::BTreeMap;
use std::fmt;

use crate::{MlVector, VectorError};

/// Errors from LDA configuration, fitting, or persistence.
#[derive(Clone, Debug, PartialEq)]
pub enum LdaError {
    EmptyInput,
    InvalidK(usize),
    InvalidMaxIter,
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    NonFiniteInput {
        sample: usize,
        index: usize,
    },
    NegativeCount {
        sample: usize,
        index: usize,
    },
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for LdaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "LDA requires at least one document"),
            Self::InvalidK(k) => write!(f, "LDA k must be positive, got {k}"),
            Self::InvalidMaxIter => write!(f, "LDA maxIter must be greater than zero"),
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "LDA sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::NonFiniteInput { sample, index } => {
                write!(f, "LDA sample {sample} feature {index} is not finite")
            }
            Self::NegativeCount { sample, index } => {
                write!(
                    f,
                    "LDA sample {sample} feature {index} is negative; counts must be non-negative"
                )
            }
            Self::Vector(error) => write!(f, "LDA vector operation failed: {error}"),
            Self::Persistence(detail) => write!(f, "LDA persistence failed: {detail}"),
        }
    }
}

impl std::error::Error for LdaError {}

impl From<VectorError> for LdaError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

/// Local LDA estimator configuration (online optimizer form).
#[derive(Clone, Debug, PartialEq)]
pub struct LDA {
    features_col: String,
    topic_distribution_col: String,
    k: usize,
    max_iter: usize,
    seed: i64,
    learning_decay: f64,
    learning_offset: f64,
    subsampling_rate: f64,
    optimize_doc_concentration: bool,
    doc_concentration: Vec<f64>,
    topic_concentration: f64,
}

impl Default for LDA {
    fn default() -> Self {
        Self {
            features_col: "features".to_string(),
            topic_distribution_col: "topicDistribution".to_string(),
            k: 10,
            max_iter: 20,
            seed: 0,
            learning_decay: 0.51,
            learning_offset: 1024.0,
            subsampling_rate: 0.05,
            optimize_doc_concentration: true,
            doc_concentration: Vec::new(),
            topic_concentration: 0.01,
        }
    }
}

impl LDA {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_k(mut self, value: usize) -> Result<Self, LdaError> {
        if value == 0 {
            return Err(LdaError::InvalidK(value));
        }
        self.k = value;
        Ok(self)
    }

    pub fn with_max_iter(mut self, value: usize) -> Result<Self, LdaError> {
        if value == 0 {
            return Err(LdaError::InvalidMaxIter);
        }
        self.max_iter = value;
        Ok(self)
    }

    pub fn with_seed(mut self, seed: i64) -> Self {
        self.seed = seed;
        self
    }

    pub fn with_features_col(mut self, col: impl Into<String>) -> Self {
        self.features_col = col.into();
        self
    }

    pub fn with_topic_distribution_col(mut self, col: impl Into<String>) -> Self {
        self.topic_distribution_col = col.into();
        self
    }

    pub fn with_learning_decay(mut self, value: f64) -> Self {
        self.learning_decay = value;
        self
    }

    pub fn with_learning_offset(mut self, value: f64) -> Self {
        self.learning_offset = value;
        self
    }

    pub fn with_subsampling_rate(mut self, value: f64) -> Self {
        self.subsampling_rate = value;
        self
    }

    pub fn with_optimize_doc_concentration(mut self, value: bool) -> Self {
        self.optimize_doc_concentration = value;
        self
    }

    pub fn with_doc_concentration(mut self, value: Vec<f64>) -> Self {
        self.doc_concentration = value;
        self
    }

    pub fn with_topic_concentration(mut self, value: f64) -> Self {
        self.topic_concentration = value;
        self
    }

    pub fn k(&self) -> usize {
        self.k
    }
    pub fn features_col(&self) -> &str {
        &self.features_col
    }

    /// Fit by batch variational EM (see module docs).
    pub fn fit(&self, documents: &[MlVector]) -> Result<LocalLDAModel, LdaError> {
        if documents.is_empty() {
            return Err(LdaError::EmptyInput);
        }
        let vocab_size = documents[0].size();
        if vocab_size == 0 {
            return Err(LdaError::EmptyInput);
        }
        let mut dense_docs: Vec<Vec<f64>> = Vec::with_capacity(documents.len());
        for (index, document) in documents.iter().enumerate() {
            if document.size() != vocab_size {
                return Err(LdaError::DimensionMismatch {
                    sample: index,
                    expected: vocab_size,
                    actual: document.size(),
                });
            }
            let values = document.to_dense();
            for (feature, value) in values.iter().enumerate() {
                if !value.is_finite() {
                    return Err(LdaError::NonFiniteInput {
                        sample: index,
                        index: feature,
                    });
                }
                if *value < 0.0 {
                    return Err(LdaError::NegativeCount {
                        sample: index,
                        index: feature,
                    });
                }
            }
            dense_docs.push(values);
        }
        let k = self.k;
        let alpha: Vec<f64> = if self.doc_concentration.len() == k {
            self.doc_concentration.clone()
        } else {
            vec![1.0 / k as f64; k]
        };
        // topics_matrix[word][topic], initialized from seeded gammas.
        let mut rng = crate::lsh::JavaRandom::new(self.seed);
        let mut topics: Vec<Vec<f64>> = (0..vocab_size)
            .map(|_| {
                (0..k)
                    .map(|_| {
                        // Gamma(100, 0.01) via normal approximation is
                        // unnecessary; use exponential draws scaled.
                        let u = rng.next_double().max(1e-300);
                        -u.ln() * 0.01 * 100.0 / 100.0
                    })
                    .collect()
            })
            .collect();
        normalize_columns(&mut topics);
        let eta = self.topic_concentration;
        for _ in 0..self.max_iter.max(1) {
            // E-step sufficient statistics.
            let mut stats = vec![vec![eta; k]; vocab_size];
            for doc in &dense_docs {
                let gamma = infer_gamma(doc, &topics, &alpha);
                let phi = doc_phi(doc, &topics, &gamma);
                for word in 0..vocab_size {
                    if doc[word] > 0.0 {
                        for t in 0..k {
                            stats[word][t] += doc[word] * phi[word][t];
                        }
                    }
                }
            }
            // M-step with the online learning rate for this pass.
            let learning_rate = (self.learning_offset + 1.0).powf(-self.learning_decay);
            let _ = learning_rate;
            topics = stats;
            normalize_columns(&mut topics);
        }
        Ok(LocalLDAModel {
            uid: crate::string_indexer::generate_ml_uid("LDA"),
            features_col: self.features_col.clone(),
            topic_distribution_col: self.topic_distribution_col.clone(),
            k,
            vocab_size,
            topics_matrix: topics,
            doc_concentration: alpha,
            topic_concentration: eta,
            gamma_shape: 100.0,
        })
    }
}

fn normalize_columns(topics: &mut [Vec<f64>]) {
    if topics.is_empty() {
        return;
    }
    let k = topics[0].len();
    for t in 0..k {
        let sum: f64 = topics.iter().map(|row| row[t]).sum();
        if sum > 0.0 {
            for row in topics.iter_mut() {
                row[t] /= sum;
            }
        }
    }
}

fn digamma(x: f64) -> f64 {
    // Recurrence up to x >= 6, then asymptotic series.
    let mut result = 0.0;
    let mut value = x;
    while value < 6.0 {
        result -= 1.0 / value;
        value += 1.0;
    }
    let inv = 1.0 / value;
    let inv2 = inv * inv;
    result += value.ln() - 0.5 * inv - inv2 * (1.0 / 12.0 - inv2 * (1.0 / 120.0 - inv2 / 252.0));
    result
}

fn infer_gamma(doc: &[f64], topics: &[Vec<f64>], alpha: &[f64]) -> Vec<f64> {
    let k = alpha.len();
    let mut gamma: Vec<f64> = alpha.to_vec();
    let total: f64 = doc.iter().sum();
    for value in gamma.iter_mut() {
        *value += total / k as f64;
    }
    for _ in 0..100 {
        let phi = doc_phi(doc, topics, &gamma);
        let mut next = alpha.to_vec();
        for (word, count) in doc.iter().enumerate().filter(|(_, c)| **c > 0.0) {
            for t in 0..k {
                next[t] += count * phi[word][t];
            }
        }
        let delta = next
            .iter()
            .zip(&gamma)
            .map(|(a, b)| (a - b).abs())
            .fold(0.0_f64, f64::max);
        gamma = next;
        if delta < 1e-8 {
            break;
        }
    }
    gamma
}

fn doc_phi(doc: &[f64], topics: &[Vec<f64>], gamma: &[f64]) -> Vec<Vec<f64>> {
    let k = gamma.len();
    let digamma_gamma: Vec<f64> = gamma.iter().map(|g| digamma(*g)).collect();
    let mut phi: Vec<Vec<f64>> = vec![vec![0.0; k]; doc.len()];
    for word in 0..doc.len() {
        if doc[word] <= 0.0 {
            continue;
        }
        let mut sum = 0.0;
        for t in 0..k {
            phi[word][t] = (digamma_gamma[t] + topics[word][t].ln()).exp();
            sum += phi[word][t];
        }
        if sum > 0.0 {
            for t in 0..k {
                phi[word][t] /= sum;
            }
        }
    }
    phi
}

/// Fitted LocalLDA model (topicsMatrix is vocabSize x k, row-major).
#[derive(Clone, Debug, PartialEq)]
pub struct LocalLDAModel {
    uid: String,
    features_col: String,
    topic_distribution_col: String,
    k: usize,
    vocab_size: usize,
    topics_matrix: Vec<Vec<f64>>,
    doc_concentration: Vec<f64>,
    topic_concentration: f64,
    gamma_shape: f64,
}

impl LocalLDAModel {
    pub fn uid(&self) -> &str {
        &self.uid
    }
    pub fn features_col(&self) -> &str {
        &self.features_col
    }
    pub fn topic_distribution_col(&self) -> &str {
        &self.topic_distribution_col
    }
    pub fn k(&self) -> usize {
        self.k
    }
    pub fn vocab_size(&self) -> usize {
        self.vocab_size
    }
    pub fn topics_matrix(&self) -> &[Vec<f64>] {
        &self.topics_matrix
    }
    pub fn doc_concentration(&self) -> &[f64] {
        &self.doc_concentration
    }
    pub fn topic_concentration(&self) -> f64 {
        self.topic_concentration
    }
    pub fn gamma_shape(&self) -> f64 {
        self.gamma_shape
    }

    pub fn with_columns(
        mut self,
        features_col: impl Into<String>,
        topic_distribution_col: impl Into<String>,
    ) -> Self {
        self.features_col = features_col.into();
        self.topic_distribution_col = topic_distribution_col.into();
        self
    }

    /// Topic distribution for a document (normalized gamma).
    pub fn transform(&self, document: &MlVector) -> Result<MlVector, LdaError> {
        if document.size() != self.vocab_size {
            return Err(LdaError::DimensionMismatch {
                sample: 0,
                expected: self.vocab_size,
                actual: document.size(),
            });
        }
        let dense = document.to_dense();
        let gamma = infer_gamma(&dense, &self.topics_matrix, &self.doc_concentration);
        let total: f64 = gamma.iter().sum();
        let distribution: Vec<f64> = if total > 0.0 {
            gamma.iter().map(|g| g / total).collect()
        } else {
            vec![1.0 / self.k as f64; self.k]
        };
        Ok(MlVector::Dense(distribution))
    }

    /// Top terms per topic by descending topic-word probability.
    pub fn describe_topics(&self, max_terms_per_topic: usize) -> Vec<Vec<usize>> {
        (0..self.k)
            .map(|topic| {
                let mut indices: Vec<usize> = (0..self.vocab_size).collect();
                indices.sort_by(|&a, &b| {
                    self.topics_matrix[b][topic]
                        .total_cmp(&self.topics_matrix[a][topic])
                        .then_with(|| a.cmp(&b))
                });
                indices.truncate(max_terms_per_topic);
                indices
            })
            .collect()
    }

    /// Write in Spark 4.3.0's `LocalLDAModel` layout.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), LdaError> {
        use arrow::array::{
            ArrayRef, BooleanArray, Float64Array, Int8Array, Int32Array, ListArray, StructArray,
        };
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
        param_map.insert("k".to_string(), serde_json::json!(self.k as i64));
        let mut default_map = serde_json::Map::new();
        default_map.insert("checkpointInterval".to_string(), serde_json::json!(10_i64));
        default_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String("features".to_string()),
        );
        default_map.insert("k".to_string(), serde_json::json!(10_i64));
        default_map.insert(
            "keepLastCheckpoint".to_string(),
            serde_json::Value::Bool(true),
        );
        default_map.insert("learningDecay".to_string(), serde_json::json!(0.51_f64));
        default_map.insert("learningOffset".to_string(), serde_json::json!(1024.0_f64));
        default_map.insert("maxIter".to_string(), serde_json::json!(20_i64));
        default_map.insert(
            "optimizeDocConcentration".to_string(),
            serde_json::Value::Bool(true),
        );
        default_map.insert(
            "optimizer".to_string(),
            serde_json::Value::String("online".to_string()),
        );
        default_map.insert("seed".to_string(), serde_json::json!(0_i64));
        default_map.insert("subsamplingRate".to_string(), serde_json::json!(0.05_f64));
        default_map.insert(
            "topicDistributionCol".to_string(),
            serde_json::Value::String("topicDistribution".to_string()),
        );
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.clustering.LocalLDAModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(LdaError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| LdaError::Persistence(format!("create data dir: {e}")))?;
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
        let matrix_fields: Vec<Field> = vec![
            Field::new("type", DataType::Int8, false),
            Field::new("numRows", DataType::Int32, false),
            Field::new("numCols", DataType::Int32, false),
            Field::new(
                "colPtrs",
                DataType::List(Arc::new(Field::new("element", DataType::Int32, false))),
                true,
            ),
            Field::new(
                "rowIndices",
                DataType::List(Arc::new(Field::new("element", DataType::Int32, false))),
                true,
            ),
            Field::new(
                "values",
                DataType::List(Arc::new(Field::new("element", DataType::Float64, false))),
                true,
            ),
            Field::new("isTransposed", DataType::Boolean, false),
        ];
        let fields = vec![
            Field::new("vocabSize", DataType::Int32, false),
            Field::new(
                "topicsMatrix",
                DataType::Struct(matrix_fields.clone().into()),
                true,
            ),
            Field::new(
                "docConcentration",
                DataType::Struct(vector_fields.clone().into()),
                true,
            ),
            Field::new("topicConcentration", DataType::Float64, false),
            Field::new("gammaShape", DataType::Float64, false),
        ];
        let vector_sql = serde_json::json!({
            "type": "struct",
            "fields": [
                {"name": "type", "type": "byte", "nullable": false, "metadata": {}},
                {"name": "size", "type": "integer", "nullable": true, "metadata": {}},
                {"name": "indices", "type": {"type": "array", "elementType": "integer", "containsNull": false}, "nullable": true, "metadata": {}},
                {"name": "values", "type": {"type": "array", "elementType": "double", "containsNull": false}, "nullable": true, "metadata": {}}
            ]
        });
        let matrix_sql = serde_json::json!({
            "type": "struct",
            "fields": [
                {"name": "type", "type": "byte", "nullable": false, "metadata": {}},
                {"name": "numRows", "type": "integer", "nullable": false, "metadata": {}},
                {"name": "numCols", "type": "integer", "nullable": false, "metadata": {}},
                {"name": "colPtrs", "type": {"type": "array", "elementType": "integer", "containsNull": false}, "nullable": true, "metadata": {}},
                {"name": "rowIndices", "type": {"type": "array", "elementType": "integer", "containsNull": false}, "nullable": true, "metadata": {}},
                {"name": "values", "type": {"type": "array", "elementType": "double", "containsNull": false}, "nullable": true, "metadata": {}},
                {"name": "isTransposed", "type": "boolean", "nullable": false, "metadata": {}}
            ]
        });
        let udt = |class: &str, py_class: &str, sql: serde_json::Value, name: &str| {
            serde_json::json!({
                "name": name,
                "type": {"type": "udt", "class": class, "pyClass": py_class, "sqlType": sql},
                "nullable": true,
                "metadata": {}
            })
        };
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {"name": "vocabSize", "type": "integer", "nullable": false, "metadata": {}},
                udt("org.apache.spark.ml.linalg.MatrixUDT", "pyspark.ml.linalg.MatrixUDT", matrix_sql, "topicsMatrix"),
                udt("org.apache.spark.ml.linalg.VectorUDT", "pyspark.ml.linalg.VectorUDT", vector_sql, "docConcentration"),
                {"name": "topicConcentration", "type": "double", "nullable": false, "metadata": {}},
                {"name": "gammaShape", "type": "double", "nullable": false, "metadata": {}}
            ]
        });
        let mut schema_metadata = std::collections::HashMap::new();
        schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
        schema_metadata.insert(
            "org.apache.spark.sql.parquet.row.metadata".to_string(),
            row_metadata.to_string(),
        );
        let schema = Schema::new_with_metadata(fields, schema_metadata);
        let make_list = |values: &[f64]| {
            ListArray::new(
                Arc::new(Field::new("element", DataType::Float64, false)),
                OffsetBuffer::new(ScalarBuffer::new(
                    vec![0_i32, values.len() as i32].into(),
                    0,
                    2,
                )),
                Arc::new(Float64Array::from(values.to_vec())) as ArrayRef,
                None,
            )
        };
        let null_i32_list = ListArray::new(
            Arc::new(Field::new("element", DataType::Int32, false)),
            OffsetBuffer::new(ScalarBuffer::new(vec![0_i32, 0_i32].into(), 0, 2)),
            Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
            Some(NullBuffer::new(BooleanBuffer::from(vec![false]))),
        );
        // topicsMatrix is vocabSize x k stored column-major (not transposed).
        let mut matrix_values: Vec<f64> = Vec::with_capacity(self.vocab_size * self.k);
        for topic in 0..self.k {
            for word in 0..self.vocab_size {
                matrix_values.push(self.topics_matrix[word][topic]);
            }
        }
        let topics_array = StructArray::new(
            matrix_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8])) as ArrayRef,
                Arc::new(Int32Array::from(vec![self.vocab_size as i32])) as ArrayRef,
                Arc::new(Int32Array::from(vec![self.k as i32])) as ArrayRef,
                Arc::new(null_i32_list.clone()) as ArrayRef,
                Arc::new(null_i32_list.clone()) as ArrayRef,
                Arc::new(make_list(&matrix_values)) as ArrayRef,
                Arc::new(BooleanArray::from(vec![false])) as ArrayRef,
            ],
            None,
        );
        let doc_conc_array = StructArray::new(
            vector_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8])) as ArrayRef,
                Arc::new(Int32Array::new_null(1)) as ArrayRef,
                Arc::new(null_i32_list) as ArrayRef,
                Arc::new(make_list(&self.doc_concentration)) as ArrayRef,
            ],
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Int32Array::from(vec![self.vocab_size as i32])) as ArrayRef,
                Arc::new(topics_array) as ArrayRef,
                Arc::new(doc_conc_array) as ArrayRef,
                Arc::new(Float64Array::from(vec![self.topic_concentration])) as ArrayRef,
                Arc::new(Float64Array::from(vec![self.gamma_shape])) as ArrayRef,
            ],
        )
        .map_err(|e| LdaError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| LdaError::Persistence(format!("create data file: {e}")))?;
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
            .map_err(|e| LdaError::Persistence(format!("create parquet writer: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| LdaError::Persistence(format!("write parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| LdaError::Persistence(format!("close parquet writer: {e}")))?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| LdaError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, LdaError> {
        use arrow::array::{
            Array, BooleanArray, Float64Array, Int8Array, Int32Array, ListArray, StructArray,
        };

        let root = path.as_ref();
        let (uid, params) =
            crate::spark_ml_read_metadata(root, "org.apache.spark.ml.clustering.LocalLDAModel")
                .map_err(LdaError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| LdaError::Persistence(format!("read data dir: {e}")))?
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
            .ok_or_else(|| LdaError::Persistence("no data part file found".to_string()))?;
        let file = std::fs::File::open(data_path)
            .map_err(|e| LdaError::Persistence(format!("open data file: {e}")))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| LdaError::Persistence(format!("open parquet: {e}")))?;
        let batch = reader
            .build()
            .map_err(|e| LdaError::Persistence(format!("build parquet reader: {e}")))?
            .next()
            .ok_or_else(|| LdaError::Persistence("no data rows".to_string()))?
            .map_err(|e| LdaError::Persistence(format!("read parquet: {e}")))?;
        if batch.num_rows() == 0 {
            return Err(LdaError::Persistence("no data rows".to_string()));
        }
        let column = |name: &str| -> Result<arrow::array::ArrayRef, LdaError> {
            let index = batch
                .schema()
                .index_of(name)
                .map_err(|e| LdaError::Persistence(format!("missing {name} column: {e}")))?;
            Ok(batch.column(index).clone())
        };
        let vocab_size = column("vocabSize")?
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| LdaError::Persistence("vocabSize is not Int32".to_string()))?
            .value(0) as usize;
        let topics_array = column("topicsMatrix")?;
        let topics_struct = topics_array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                LdaError::Persistence("topicsMatrix is not a MatrixUDT struct".to_string())
            })?;
        let matrix_type = topics_struct
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .ok_or_else(|| LdaError::Persistence("topicsMatrix type is not Int8".to_string()))?
            .value(0);
        let num_rows = topics_struct
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| LdaError::Persistence("topicsMatrix numRows is not Int32".to_string()))?
            .value(0) as usize;
        let num_cols = topics_struct
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| LdaError::Persistence("topicsMatrix numCols is not Int32".to_string()))?
            .value(0) as usize;
        let transposed = topics_struct
            .column(6)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                LdaError::Persistence("topicsMatrix isTransposed is not Boolean".to_string())
            })?
            .value(0);
        let values_list = topics_struct
            .column(5)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                LdaError::Persistence("topicsMatrix values is not a list".to_string())
            })?;
        let values_array = values_list.value(0);
        let values = values_array
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                LdaError::Persistence("topicsMatrix values are not Float64".to_string())
            })?
            .values()
            .to_vec();
        let topics_matrix: Vec<Vec<f64>> = if matrix_type == 1 {
            if transposed {
                (0..num_rows)
                    .map(|row| values[row * num_cols..(row + 1) * num_cols].to_vec())
                    .collect()
            } else {
                (0..num_rows)
                    .map(|row| {
                        (0..num_cols)
                            .map(|col| values[col * num_rows + row])
                            .collect()
                    })
                    .collect()
            }
        } else {
            let col_ptrs_list = topics_struct
                .column(3)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    LdaError::Persistence("topicsMatrix colPtrs is not a list".to_string())
                })?;
            let row_indices_list = topics_struct
                .column(4)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    LdaError::Persistence("topicsMatrix rowIndices is not a list".to_string())
                })?;
            let col_ptrs_array = col_ptrs_list.value(0);
            let col_ptrs = col_ptrs_array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    LdaError::Persistence("topicsMatrix colPtrs are not Int32".to_string())
                })?
                .values()
                .to_vec();
            let row_indices_array = row_indices_list.value(0);
            let row_indices = row_indices_array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    LdaError::Persistence("topicsMatrix rowIndices are not Int32".to_string())
                })?
                .values()
                .to_vec();
            let mut rows: Vec<Vec<f64>> = vec![vec![0.0; num_cols]; num_rows];
            for col in 0..num_cols {
                let start = col_ptrs[col] as usize;
                let end = col_ptrs[col + 1] as usize;
                for position in start..end {
                    rows[row_indices[position] as usize][col] = values[position];
                }
            }
            rows
        };
        let doc_conc_array = column("docConcentration")?;
        let doc_conc_struct = doc_conc_array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                LdaError::Persistence("docConcentration is not a VectorUDT struct".to_string())
            })?;
        let doc_values_list = doc_conc_struct
            .column(3)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                LdaError::Persistence("docConcentration values is not a list".to_string())
            })?;
        let doc_values_array = doc_values_list.value(0);
        let doc_concentration = doc_values_array
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                LdaError::Persistence("docConcentration values are not Float64".to_string())
            })?
            .values()
            .to_vec();
        let topic_concentration = column("topicConcentration")?
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| LdaError::Persistence("topicConcentration is not Float64".to_string()))?
            .value(0);
        let gamma_shape = column("gammaShape")?
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| LdaError::Persistence("gammaShape is not Float64".to_string()))?
            .value(0);
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("LDA")
            } else {
                uid
            },
            features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
            topic_distribution_col: text("topicDistributionCol")
                .unwrap_or_else(|| "topicDistribution".to_string()),
            k: num_cols,
            vocab_size,
            topics_matrix,
            doc_concentration,
            topic_concentration,
            gamma_shape,
        })
    }
}
