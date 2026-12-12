//! Local Rust core for Spark ML PCA.
//!
//! Fitting builds a centered sample covariance matrix and extracts its largest
//! eigenvectors with a symmetric Jacobi solver. The fitted model projects the
//! original (un-centered) input vector, matching Spark's `PCAModel` transform.
//! This is a local dense covariance implementation; DataFrame integration,
//! persistence, distributed SVD and exact numerical parity with Breeze remain
//! outside this module.

use std::fmt;

use crate::{MlVector, VectorError};

const MAX_LOCAL_DIMENSION: usize = 128;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PCAError {
    EmptyInput,
    TooFewSamples(usize),
    NoFeatures,
    InvalidComponentCount(usize),
    TooManyComponents {
        components: usize,
        features: usize,
    },
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    NonFiniteInput {
        sample: usize,
        feature: usize,
    },
    FeatureDimensionTooLarge {
        actual: usize,
        maximum: usize,
    },
    EigensolverDidNotConverge,
    InvalidColumnName(&'static str),
    TransformDimensionMismatch {
        expected: usize,
        actual: usize,
    },
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for PCAError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "PCA requires at least one input vector"),
            Self::TooFewSamples(n) => write!(f, "PCA requires at least two samples, got {n}"),
            Self::NoFeatures => write!(f, "PCA requires vectors with at least one feature"),
            Self::InvalidComponentCount(k) => write!(f, "PCA k must be positive, got {k}"),
            Self::TooManyComponents {
                components,
                features,
            } => write!(f, "PCA k={components} exceeds input dimension {features}"),
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "PCA sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::NonFiniteInput { sample, feature } => {
                write!(f, "PCA sample {sample}, feature {feature} is not finite")
            }
            Self::FeatureDimensionTooLarge { actual, maximum } => write!(
                f,
                "local PCA supports at most {maximum} features, got {actual}"
            ),
            Self::EigensolverDidNotConverge => {
                write!(f, "PCA covariance eigensolver did not converge")
            }
            Self::InvalidColumnName(param) => {
                write!(f, "PCA {param} must be a non-empty column name")
            }
            Self::TransformDimensionMismatch { expected, actual } => write!(
                f,
                "PCA transform vector has dimension {actual}, expected {expected}"
            ),
            Self::Vector(error) => write!(f, "PCA vector operation failed: {error}"),
            Self::Persistence(detail) => write!(f, "PCA persistence failed: {detail}"),
        }
    }
}

impl std::error::Error for PCAError {}

impl From<VectorError> for PCAError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PCA {
    k: usize,
    input_col: String,
    output_col: String,
}

impl Default for PCA {
    fn default() -> Self {
        Self {
            k: 2,
            input_col: String::new(),
            output_col: String::new(),
        }
    }
}

impl PCA {
    pub fn new(k: usize) -> Result<Self, PCAError> {
        if k == 0 {
            return Err(PCAError::InvalidComponentCount(k));
        }
        Ok(Self {
            k,
            ..Self::default()
        })
    }
    pub fn with_k(mut self, k: usize) -> Result<Self, PCAError> {
        if k == 0 {
            return Err(PCAError::InvalidComponentCount(k));
        }
        self.k = k;
        Ok(self)
    }
    pub fn with_input_col(mut self, value: impl Into<String>) -> Self {
        self.input_col = value.into();
        self
    }
    pub fn with_output_col(mut self, value: impl Into<String>) -> Self {
        self.output_col = value.into();
        self
    }
    pub fn k(&self) -> usize {
        self.k
    }
    pub fn input_col(&self) -> &str {
        &self.input_col
    }
    pub fn output_col(&self) -> &str {
        &self.output_col
    }
    pub fn validate_columns(
        &self,
        vector_columns: &[&str],
        existing_columns: &[&str],
    ) -> Result<(), PCAError> {
        if self.input_col.is_empty() || !vector_columns.contains(&self.input_col.as_str()) {
            return Err(PCAError::InvalidColumnName("inputCol"));
        }
        if self.output_col.is_empty() || existing_columns.contains(&self.output_col.as_str()) {
            return Err(PCAError::InvalidColumnName("outputCol"));
        }
        Ok(())
    }

    /// Fits PCA on local vectors. Sparse vectors are densified for covariance
    /// computation; centering is performed only while fitting, as in Spark.
    pub fn fit(&self, vectors: &[MlVector]) -> Result<PCAModel, PCAError> {
        if self.k == 0 {
            return Err(PCAError::InvalidComponentCount(self.k));
        }
        let first = vectors.first().ok_or(PCAError::EmptyInput)?;
        let dimension = first.size();
        if dimension == 0 {
            return Err(PCAError::NoFeatures);
        }
        if dimension > MAX_LOCAL_DIMENSION {
            return Err(PCAError::FeatureDimensionTooLarge {
                actual: dimension,
                maximum: MAX_LOCAL_DIMENSION,
            });
        }
        if self.k > dimension {
            return Err(PCAError::TooManyComponents {
                components: self.k,
                features: dimension,
            });
        }
        if vectors.len() < 2 {
            return Err(PCAError::TooFewSamples(vectors.len()));
        }

        // Welford's online covariance update is more stable than E[x*x'] - mean*mean'.
        let mut mean = vec![0.0; dimension];
        let mut scatter = vec![0.0; dimension * dimension];
        let mut count = 0.0;
        for (sample, vector) in vectors.iter().enumerate() {
            if vector.size() != dimension {
                return Err(PCAError::DimensionMismatch {
                    sample,
                    expected: dimension,
                    actual: vector.size(),
                });
            }
            let dense = vector.to_dense();
            if let Some(feature) = dense.iter().position(|value| !value.is_finite()) {
                return Err(PCAError::NonFiniteInput { sample, feature });
            }
            count += 1.0;
            let delta: Vec<f64> = dense.iter().zip(&mean).map(|(x, m)| x - m).collect();
            for (m, d) in mean.iter_mut().zip(&delta) {
                *m += *d / count;
            }
            for row in 0..dimension {
                for col in 0..dimension {
                    scatter[row * dimension + col] += delta[row] * (dense[col] - mean[col]);
                }
            }
        }
        let divisor = count - 1.0;
        let mut covariance = vec![0.0; dimension * dimension];
        for row in 0..dimension {
            for col in 0..dimension {
                let a = scatter[row * dimension + col] / divisor;
                let b = scatter[col * dimension + row] / divisor;
                covariance[row * dimension + col] = (a + b) * 0.5;
            }
        }

        let (eigenvalues, eigenvectors) = symmetric_eigen(covariance, dimension)?;
        let mut order: Vec<usize> = (0..dimension).collect();
        order.sort_by(|&a, &b| eigenvalues[b].total_cmp(&eigenvalues[a]));
        let total_variance: f64 = eigenvalues.iter().map(|v| v.max(0.0)).sum();
        let components: Vec<Vec<f64>> = order
            .iter()
            .take(self.k)
            .map(|&index| {
                (0..dimension)
                    .map(|row| eigenvectors[row * dimension + index])
                    .collect()
            })
            .collect();
        let explained_variance = order
            .iter()
            .take(self.k)
            .map(|&index| {
                if total_variance == 0.0 {
                    0.0
                } else {
                    eigenvalues[index].max(0.0) / total_variance
                }
            })
            .collect();
        Ok(PCAModel {
            uid: crate::string_indexer::generate_ml_uid("PCA"),
            input_dimension: dimension,
            components,
            explained_variance,
            input_col: self.input_col.clone(),
            output_col: self.output_col.clone(),
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct PCAModel {
    uid: String,
    input_dimension: usize,
    /// Principal axes as rows; each row corresponds to a column of Spark's `pc` matrix.
    components: Vec<Vec<f64>>,
    explained_variance: Vec<f64>,
    input_col: String,
    output_col: String,
}

impl PCAModel {
    pub fn uid(&self) -> &str {
        &self.uid
    }

    pub fn k(&self) -> usize {
        self.components.len()
    }
    pub fn input_dimension(&self) -> usize {
        self.input_dimension
    }
    pub fn components(&self) -> &[Vec<f64>] {
        &self.components
    }
    pub fn explained_variance(&self) -> &[f64] {
        &self.explained_variance
    }
    pub fn input_col(&self) -> &str {
        &self.input_col
    }
    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    /// Write in Spark 4.3.0's `PCAModel` layout: a `pc` MatrixUDT column
    /// (dense, column-major) plus an `explainedVariance` VectorUDT column.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), PCAError> {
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
        let default_output = format!("{}__output", self.uid);
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "inputCol".to_string(),
            serde_json::Value::String(self.input_col.clone()),
        );
        param_map.insert("k".to_string(), serde_json::json!(self.k() as i64));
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
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.feature.PCAModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(PCAError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| PCAError::Persistence(format!("create data dir: {e}")))?;

        let list_f64 = |values: &[f64]| {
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
        let null_i32_list = || {
            ListArray::new(
                Arc::new(Field::new("element", DataType::Int32, false)),
                OffsetBuffer::new(ScalarBuffer::new(vec![0_i32, 0_i32].into(), 0, 2)),
                Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
                Some(NullBuffer::new(BooleanBuffer::from(vec![false]))),
            )
        };

        // Dense pc values in column-major order: each component is a column.
        let mut pc_values: Vec<f64> = Vec::with_capacity(self.input_dimension * self.k());
        for component in &self.components {
            pc_values.extend_from_slice(component);
        }

        let pc_fields: Vec<Field> = vec![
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
            Field::new("pc", DataType::Struct(pc_fields.clone().into()), true),
            Field::new(
                "explainedVariance",
                DataType::Struct(vector_fields.clone().into()),
                true,
            ),
        ];
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {
                    "name": "pc",
                    "type": {
                        "type": "udt",
                        "class": "org.apache.spark.ml.linalg.MatrixUDT",
                        "pyClass": "pyspark.ml.linalg.MatrixUDT",
                        "sqlType": {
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
                        }
                    },
                    "nullable": true,
                    "metadata": {}
                },
                {
                    "name": "explainedVariance",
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
        let schema = Schema::new_with_metadata(fields, schema_metadata);

        let pc_array = StructArray::new(
            pc_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8])) as ArrayRef,
                Arc::new(Int32Array::from(vec![self.input_dimension as i32])) as ArrayRef,
                Arc::new(Int32Array::from(vec![self.k() as i32])) as ArrayRef,
                Arc::new(null_i32_list()) as ArrayRef,
                Arc::new(null_i32_list()) as ArrayRef,
                Arc::new(list_f64(&pc_values)) as ArrayRef,
                Arc::new(BooleanArray::from(vec![false])) as ArrayRef,
            ],
            None,
        );
        let ev_array = StructArray::new(
            vector_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8])) as ArrayRef,
                Arc::new(Int32Array::new_null(1)) as ArrayRef,
                Arc::new(null_i32_list()) as ArrayRef,
                Arc::new(list_f64(&self.explained_variance)) as ArrayRef,
            ],
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(pc_array) as ArrayRef,
                Arc::new(ev_array) as ArrayRef,
            ],
        )
        .map_err(|e| PCAError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| PCAError::Persistence(format!("create data file: {e}")))?;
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
            .map_err(|e| PCAError::Persistence(format!("create parquet writer: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| PCAError::Persistence(format!("write parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| PCAError::Persistence(format!("close parquet writer: {e}")))?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| PCAError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, PCAError> {
        use arrow::array::{
            Array, BooleanArray, Float64Array, Int8Array, Int32Array, ListArray, StructArray,
        };

        let root = path.as_ref();
        let (uid, params) =
            crate::spark_ml_read_metadata(root, "org.apache.spark.ml.feature.PCAModel")
                .map_err(PCAError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);

        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| PCAError::Persistence(format!("read data dir: {e}")))?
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
            .ok_or_else(|| PCAError::Persistence("no data part file found".to_string()))?;
        let file = std::fs::File::open(data_path)
            .map_err(|e| PCAError::Persistence(format!("open data file: {e}")))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| PCAError::Persistence(format!("open parquet: {e}")))?;
        let batch = reader
            .build()
            .map_err(|e| PCAError::Persistence(format!("build parquet reader: {e}")))?
            .next()
            .ok_or_else(|| PCAError::Persistence("no data rows".to_string()))?
            .map_err(|e| PCAError::Persistence(format!("read parquet: {e}")))?;
        if batch.num_rows() == 0 {
            return Err(PCAError::Persistence("no data rows".to_string()));
        }
        let column = |name: &str| -> Result<arrow::array::ArrayRef, PCAError> {
            let index = batch
                .schema()
                .index_of(name)
                .map_err(|e| PCAError::Persistence(format!("missing {name} column: {e}")))?;
            Ok(batch.column(index).clone())
        };
        let pc = column("pc")?;
        let pc_struct = pc.as_any().downcast_ref::<StructArray>().ok_or_else(|| {
            PCAError::Persistence("pc column is not a MatrixUDT struct".to_string())
        })?;
        let pc_type = pc_struct
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .ok_or_else(|| PCAError::Persistence("pc type field is not Int8".to_string()))?
            .value(0);
        let num_rows = pc_struct
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| PCAError::Persistence("pc numRows is not Int32".to_string()))?
            .value(0) as usize;
        let num_cols = pc_struct
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| PCAError::Persistence("pc numCols is not Int32".to_string()))?
            .value(0) as usize;
        let transposed = pc_struct
            .column(6)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| PCAError::Persistence("pc isTransposed is not Boolean".to_string()))?
            .value(0);
        if transposed {
            return Err(PCAError::Persistence(
                "transposed pc matrix is not supported".to_string(),
            ));
        }
        let pc_values_list = pc_struct
            .column(5)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| PCAError::Persistence("pc values is not a list".to_string()))?;
        let pc_values = pc_values_list
            .value(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| PCAError::Persistence("pc values are not Float64".to_string()))?
            .values()
            .to_vec();
        // Decode columns: dense (type 1) is column-major; sparse (type 0) is CSC.
        let mut components: Vec<Vec<f64>> = Vec::with_capacity(num_cols);
        if pc_type == 1 {
            if pc_values.len() != num_rows * num_cols {
                return Err(PCAError::Persistence(format!(
                    "dense pc has {} values for {num_rows}x{num_cols}",
                    pc_values.len()
                )));
            }
            for col in 0..num_cols {
                components.push(pc_values[col * num_rows..(col + 1) * num_rows].to_vec());
            }
        } else if pc_type == 0 {
            let col_ptrs_list = pc_struct
                .column(3)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| PCAError::Persistence("pc colPtrs is not a list".to_string()))?;
            let row_indices_list = pc_struct
                .column(4)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| PCAError::Persistence("pc rowIndices is not a list".to_string()))?;
            let col_ptrs = col_ptrs_list
                .value(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| PCAError::Persistence("pc colPtrs are not Int32".to_string()))?
                .values()
                .to_vec();
            let row_indices = row_indices_list
                .value(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| PCAError::Persistence("pc rowIndices are not Int32".to_string()))?
                .values()
                .to_vec();
            for col in 0..num_cols {
                let mut column_values = vec![0.0_f64; num_rows];
                let start = col_ptrs[col] as usize;
                let end = col_ptrs[col + 1] as usize;
                for position in start..end {
                    column_values[row_indices[position] as usize] = pc_values[position];
                }
                components.push(column_values);
            }
        } else {
            return Err(PCAError::Persistence(format!(
                "unsupported pc matrix type {pc_type}"
            )));
        }
        let ev = column("explainedVariance")?;
        let ev_struct = ev.as_any().downcast_ref::<StructArray>().ok_or_else(|| {
            PCAError::Persistence("explainedVariance is not a VectorUDT struct".to_string())
        })?;
        let ev_values_list = ev_struct
            .column(3)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                PCAError::Persistence("explainedVariance values is not a list".to_string())
            })?;
        let explained_variance = ev_values_list
            .value(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                PCAError::Persistence("explainedVariance values are not Float64".to_string())
            })?
            .values()
            .to_vec();
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("PCA")
            } else {
                uid
            },
            input_dimension: num_rows,
            components,
            explained_variance,
            input_col: text("inputCol").unwrap_or_else(|| "features".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "pcaFeatures".to_string()),
        })
    }

    /// Spark's PCAModel multiplies the original vector by `pc.transpose`; it
    /// does not subtract the fit-time mean during transform.
    pub fn transform(&self, vector: &MlVector) -> Result<MlVector, PCAError> {
        if vector.size() != self.input_dimension {
            return Err(PCAError::TransformDimensionMismatch {
                expected: self.input_dimension,
                actual: vector.size(),
            });
        }
        let mut output = Vec::with_capacity(self.k());
        for component in &self.components {
            let mut value = 0.0;
            match vector {
                MlVector::Dense(values) => {
                    for (axis, x) in component.iter().zip(values) {
                        value += axis * x;
                    }
                }
                MlVector::Sparse(sparse) => {
                    for (&index, &x) in sparse.indices().iter().zip(sparse.values()) {
                        value += component[index] * x;
                    }
                }
            }
            output.push(value);
        }
        Ok(MlVector::Dense(output))
    }
}

/// Jacobi rotations for a symmetric matrix, returning eigenvalues and a
/// row-major matrix whose columns are the corresponding eigenvectors.
fn symmetric_eigen(mut matrix: Vec<f64>, n: usize) -> Result<(Vec<f64>, Vec<f64>), PCAError> {
    let mut vectors = vec![0.0; n * n];
    for i in 0..n {
        vectors[i * n + i] = 1.0;
    }
    let max_sweeps = 64usize;
    for _ in 0..max_sweeps {
        let scale = (0..n)
            .map(|i| matrix[i * n + i].abs())
            .fold(1.0_f64, f64::max);
        let tolerance = f64::EPSILON * scale * n as f64 * 8.0;
        let mut changed = false;
        for p in 0..n {
            for q in (p + 1)..n {
                let apq = matrix[p * n + q];
                if apq.abs() <= tolerance {
                    continue;
                }
                changed = true;
                let tau = (matrix[q * n + q] - matrix[p * n + p]) / (2.0 * apq);
                let sign = if tau >= 0.0 { 1.0 } else { -1.0 };
                let t = sign / (tau.abs() + (1.0 + tau * tau).sqrt());
                let c = 1.0 / (1.0 + t * t).sqrt();
                let s = t * c;
                let app = matrix[p * n + p];
                let aqq = matrix[q * n + q];
                matrix[p * n + p] = app - t * apq;
                matrix[q * n + q] = aqq + t * apq;
                matrix[p * n + q] = 0.0;
                matrix[q * n + p] = 0.0;
                for r in 0..n {
                    if r != p && r != q {
                        let arp = matrix[r * n + p];
                        let arq = matrix[r * n + q];
                        matrix[r * n + p] = c * arp - s * arq;
                        matrix[p * n + r] = matrix[r * n + p];
                        matrix[r * n + q] = s * arp + c * arq;
                        matrix[q * n + r] = matrix[r * n + q];
                    }
                    let vrp = vectors[r * n + p];
                    let vrq = vectors[r * n + q];
                    vectors[r * n + p] = c * vrp - s * vrq;
                    vectors[r * n + q] = s * vrp + c * vrq;
                }
            }
        }
        if !changed {
            return Ok(((0..n).map(|i| matrix[i * n + i]).collect(), vectors));
        }
    }
    Err(PCAError::EigensolverDidNotConverge)
}
