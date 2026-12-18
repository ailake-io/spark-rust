//! Local Rust core for Spark ML `IDF` and `IDFModel`.
//!
//! Fits inverse document frequencies over dense or sparse term-frequency
//! vectors. DataFrame integration, schema metadata, distributed fitting, and
//! Spark persistence are outside this local API.

use std::fmt;

use crate::{MlVector, SparseVector, VectorError};

/// Local IDF estimator configuration.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IDF {
    min_doc_freq: i32,
    input_col: String,
    output_col: String,
}

/// Fitted inverse document frequency data.
#[derive(Clone, Debug, PartialEq)]
pub struct IDFModel {
    uid: String,
    idf: Vec<f64>,
    doc_freq: Vec<u64>,
    num_docs: u64,
    input_col: String,
    output_col: String,
}

/// Errors from local IDF fitting or transformation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IDFError {
    InvalidMinDocFreq(i32),
    EmptyInput,
    DimensionMismatch {
        document: usize,
        expected: usize,
        actual: usize,
    },
    InvalidDocumentFrequencyIndex {
        index: usize,
        size: usize,
    },
    TransformDimensionMismatch {
        expected: usize,
        actual: usize,
    },
    CountOverflow,
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for IDFError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidMinDocFreq(value) => {
                write!(f, "IDF minDocFreq must be non-negative, got {value}")
            }
            Self::EmptyInput => write!(f, "IDF requires at least one document"),
            Self::DimensionMismatch {
                document,
                expected,
                actual,
            } => write!(
                f,
                "IDF document {document} has vector size {actual}, expected {expected}"
            ),
            Self::InvalidDocumentFrequencyIndex { index, size } => write!(
                f,
                "IDF document frequency index {index} is outside vector size {size}"
            ),
            Self::TransformDimensionMismatch { expected, actual } => write!(
                f,
                "IDF transform vector has size {actual}, expected {expected}"
            ),
            Self::CountOverflow => write!(f, "IDF document frequency count overflowed"),
            Self::Vector(error) => write!(f, "IDF vector operation failed: {error}"),
            Self::Persistence(detail) => write!(f, "IDF persistence failed: {detail}"),
        }
    }
}

impl std::error::Error for IDFError {}

impl From<VectorError> for IDFError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

impl IDF {
    /// Creates an IDF estimator with Spark's default `minDocFreq=0`.
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_min_doc_freq(mut self, min_doc_freq: i32) -> Result<Self, IDFError> {
        if min_doc_freq < 0 {
            return Err(IDFError::InvalidMinDocFreq(min_doc_freq));
        }
        self.min_doc_freq = min_doc_freq;
        Ok(self)
    }

    pub fn min_doc_freq(&self) -> i32 {
        self.min_doc_freq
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

    /// Fits IDF weights and document frequencies from a local corpus.
    ///
    /// A term is present in a document only when its vector value is positive,
    /// matching Spark MLlib's document frequency aggregator.
    pub fn fit(&self, documents: &[MlVector]) -> Result<IDFModel, IDFError> {
        let first = documents.first().ok_or(IDFError::EmptyInput)?;
        let size = first.size();
        let mut doc_freq = vec![0_u64; size];

        for (document, vector) in documents.iter().enumerate() {
            let actual = vector.size();
            if actual != size {
                return Err(IDFError::DimensionMismatch {
                    document,
                    expected: size,
                    actual,
                });
            }
            match vector {
                MlVector::Dense(values) => {
                    for (index, value) in values.iter().enumerate() {
                        if *value > 0.0 {
                            doc_freq[index] = doc_freq[index]
                                .checked_add(1)
                                .ok_or(IDFError::CountOverflow)?;
                        }
                    }
                }
                MlVector::Sparse(vector) => {
                    for (&index, &value) in vector.indices().iter().zip(vector.values()) {
                        if value > 0.0 {
                            doc_freq[index] = doc_freq[index]
                                .checked_add(1)
                                .ok_or(IDFError::CountOverflow)?;
                        }
                    }
                }
            }
        }

        let num_docs = u64::try_from(documents.len()).map_err(|_| IDFError::CountOverflow)?;
        let counts = doc_freq
            .into_iter()
            .enumerate()
            .filter_map(|(index, count)| (count > 0).then_some((index, count)))
            .collect::<Vec<_>>();
        self.fit_from_document_frequencies(size, num_docs, &counts)
    }

    /// Fits IDF from mergeable per-dimension document frequencies, such as a
    /// distributed aggregation. Dimensions with no positive values are
    /// implicit zero counts, matching [`Self::fit`].
    pub fn fit_from_document_frequencies(
        &self,
        size: usize,
        num_docs: u64,
        document_frequencies: &[(usize, u64)],
    ) -> Result<IDFModel, IDFError> {
        if num_docs == 0 {
            return Err(IDFError::EmptyInput);
        }
        let mut doc_freq = vec![0_u64; size];
        for &(index, frequency) in document_frequencies {
            let count = doc_freq
                .get_mut(index)
                .ok_or(IDFError::InvalidDocumentFrequencyIndex { index, size })?;
            *count = count
                .checked_add(frequency)
                .ok_or(IDFError::CountOverflow)?;
        }
        let mut idf = vec![0.0; size];
        let mut filtered_doc_freq = vec![0; size];
        for (index, &frequency) in doc_freq.iter().enumerate() {
            if frequency >= self.min_doc_freq as u64 {
                idf[index] = (((num_docs as f64) + 1.0) / ((frequency as f64) + 1.0)).ln();
                filtered_doc_freq[index] = frequency;
            }
        }

        Ok(IDFModel {
            uid: crate::string_indexer::generate_ml_uid("IDF"),
            idf,
            doc_freq: filtered_doc_freq,
            num_docs,
            input_col: self.input_col.clone(),
            output_col: self.output_col.clone(),
        })
    }
}

impl IDFModel {
    pub fn idf(&self) -> &[f64] {
        &self.idf
    }

    pub fn doc_freq(&self) -> &[u64] {
        &self.doc_freq
    }

    pub fn num_docs(&self) -> u64 {
        self.num_docs
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    /// Write in Spark 4.3.0's `IDFModel` layout: `idf` VectorUDT column,
    /// `docFreq` array column and `numDocs` long column.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), IDFError> {
        use arrow::array::{
            ArrayRef, Float64Array, Int8Array, Int32Array, Int64Array, ListArray, StructArray,
        };
        use arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;
        use std::sync::Arc;

        let root = path.as_ref();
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
        let mut default_map = serde_json::Map::new();
        default_map.insert("minDocFreq".to_string(), serde_json::json!(0_i64));
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.feature.IDFModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(IDFError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| IDFError::Persistence(format!("create data dir: {e}")))?;

        let f64_list = ListArray::new(
            Arc::new(Field::new("element", DataType::Float64, false)),
            OffsetBuffer::new(ScalarBuffer::new(
                vec![0_i32, self.idf.len() as i32].into(),
                0,
                2,
            )),
            Arc::new(Float64Array::from(self.idf.clone())) as ArrayRef,
            None,
        );
        let null_i32_list = ListArray::new(
            Arc::new(Field::new("element", DataType::Int32, false)),
            OffsetBuffer::new(ScalarBuffer::new(vec![0_i32, 0_i32].into(), 0, 2)),
            Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
            Some(NullBuffer::new(BooleanBuffer::from(vec![false]))),
        );
        let doc_freq_list = ListArray::new(
            Arc::new(Field::new("element", DataType::Int64, false)),
            OffsetBuffer::new(ScalarBuffer::new(
                vec![0_i32, self.doc_freq.len() as i32].into(),
                0,
                2,
            )),
            Arc::new(Int64Array::from(
                self.doc_freq
                    .iter()
                    .map(|value| *value as i64)
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            None,
        );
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
            Field::new("idf", DataType::Struct(vector_fields.clone().into()), true),
            Field::new(
                "docFreq",
                DataType::List(Arc::new(Field::new("element", DataType::Int64, false))),
                true,
            ),
            Field::new("numDocs", DataType::Int64, false),
        ];
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {
                    "name": "idf",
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
                {"name": "docFreq", "type": {"type": "array", "elementType": "long", "containsNull": false}, "nullable": true, "metadata": {}},
                {"name": "numDocs", "type": "long", "nullable": false, "metadata": {}}
            ]
        });
        let mut schema_metadata = std::collections::HashMap::new();
        schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
        schema_metadata.insert(
            "org.apache.spark.sql.parquet.row.metadata".to_string(),
            row_metadata.to_string(),
        );
        let schema = Schema::new_with_metadata(fields, schema_metadata);
        let idf_array = StructArray::new(
            vector_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8])) as ArrayRef,
                Arc::new(Int32Array::new_null(1)) as ArrayRef,
                Arc::new(null_i32_list) as ArrayRef,
                Arc::new(f64_list) as ArrayRef,
            ],
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(idf_array) as ArrayRef,
                Arc::new(doc_freq_list) as ArrayRef,
                Arc::new(Int64Array::from(vec![self.num_docs as i64])) as ArrayRef,
            ],
        )
        .map_err(|e| IDFError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| IDFError::Persistence(format!("create data file: {e}")))?;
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
            .map_err(|e| IDFError::Persistence(format!("create parquet writer: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| IDFError::Persistence(format!("write parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| IDFError::Persistence(format!("close parquet writer: {e}")))?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| IDFError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, IDFError> {
        use arrow::array::{
            Array, Float64Array, Int8Array, Int32Array, Int64Array, ListArray, StructArray,
        };

        let root = path.as_ref();
        let (uid, params) =
            crate::spark_ml_read_metadata(root, "org.apache.spark.ml.feature.IDFModel")
                .map_err(IDFError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);

        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| IDFError::Persistence(format!("read data dir: {e}")))?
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
            .ok_or_else(|| IDFError::Persistence("no data part file found".to_string()))?;
        let file = std::fs::File::open(data_path)
            .map_err(|e| IDFError::Persistence(format!("open data file: {e}")))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| IDFError::Persistence(format!("open parquet: {e}")))?;
        let batch = reader
            .build()
            .map_err(|e| IDFError::Persistence(format!("build parquet reader: {e}")))?
            .next()
            .ok_or_else(|| IDFError::Persistence("no data rows".to_string()))?
            .map_err(|e| IDFError::Persistence(format!("read parquet: {e}")))?;
        if batch.num_rows() == 0 {
            return Err(IDFError::Persistence("no data rows".to_string()));
        }
        let column = |name: &str| -> Result<arrow::array::ArrayRef, IDFError> {
            let index = batch
                .schema()
                .index_of(name)
                .map_err(|e| IDFError::Persistence(format!("missing {name} column: {e}")))?;
            Ok(batch.column(index).clone())
        };
        let idf_struct = column("idf")?;
        let idf_struct = idf_struct
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                IDFError::Persistence("idf column is not a VectorUDT struct".to_string())
            })?;
        let kind = idf_struct
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .ok_or_else(|| IDFError::Persistence("idf type field is not Int8".to_string()))?
            .value(0);
        let values_list = idf_struct
            .column(3)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| IDFError::Persistence("idf values is not a list".to_string()))?;
        let values = values_list
            .value(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| IDFError::Persistence("idf values are not Float64".to_string()))?
            .values()
            .to_vec();
        let idf = if kind == 1 {
            values
        } else {
            let size = idf_struct
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| IDFError::Persistence("idf size is not Int32".to_string()))?
                .value(0) as usize;
            let indices_list = idf_struct
                .column(2)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| IDFError::Persistence("idf indices is not a list".to_string()))?;
            let indices = indices_list.value(0);
            let indices = indices
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| IDFError::Persistence("idf indices are not Int32".to_string()))?;
            let mut dense = vec![0.0_f64; size];
            for (position, &value) in values.iter().enumerate() {
                dense[indices.value(position) as usize] = value;
            }
            dense
        };
        let doc_freq_list = column("docFreq")?;
        let doc_freq_list = doc_freq_list
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| IDFError::Persistence("docFreq is not a list".to_string()))?;
        let doc_freq = doc_freq_list
            .value(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| IDFError::Persistence("docFreq values are not Int64".to_string()))?
            .values()
            .iter()
            .map(|value| *value as u64)
            .collect::<Vec<_>>();
        let num_docs = column("numDocs")?;
        let num_docs = num_docs
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| IDFError::Persistence("numDocs is not Int64".to_string()))?
            .value(0) as u64;
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("IDF")
            } else {
                uid
            },
            idf,
            doc_freq,
            num_docs,
            input_col: text("inputCol").unwrap_or_else(|| "featuresTF".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "featuresIDF".to_string()),
        })
    }

    /// Applies the fitted weights, preserving the dense/sparse input form.
    pub fn transform(&self, vector: &MlVector) -> Result<MlVector, IDFError> {
        Self::transform_with_weights(&self.idf, vector)
    }

    /// Apply already fitted IDF weights, including minDocFreq filtering, on a worker.
    pub fn transform_with_weights(weights: &[f64], vector: &MlVector) -> Result<MlVector, IDFError> {
        let actual = vector.size();
        // Spark indexes only the coordinates physically visited: dense values
        // must fit the weights; sparse vectors may declare a larger dimension
        // as long as every stored index has a corresponding weight.
        let out_of_bounds = match vector {
            MlVector::Dense(values) => values.len() > weights.len(),
            MlVector::Sparse(sparse) => sparse.indices().iter().any(|&index| index >= weights.len()),
        };
        if out_of_bounds {
            return Err(IDFError::TransformDimensionMismatch {
                expected: weights.len(),
                actual,
            });
        }
        match vector {
            MlVector::Dense(values) => Ok(MlVector::Dense(
                values
                    .iter()
                    .zip(weights)
                    .map(|(value, weight)| value * weight)
                    .collect(),
            )),
            MlVector::Sparse(vector) => {
                let values = vector
                    .indices()
                    .iter()
                    .zip(vector.values())
                    .map(|(&index, &value)| value * weights[index])
                    .collect();
                Ok(MlVector::Sparse(SparseVector::new(
                    vector.size(),
                    vector.indices().to_vec(),
                    values,
                )?))
            }
        }
    }
}
