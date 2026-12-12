//! Local Rust core for Spark ML `VectorIndexer`.
//!
//! Features with at most `maxCategories` distinct values are indexed in
//! ascending numeric order, with zero reserved as category index zero when it
//! occurs. Continuous features pass through unchanged. Spark DataFrame schema
//! metadata, distributed fitting and persistence are outside this local core.

use std::collections::{HashMap, HashSet};
use std::fmt;

use crate::{MlVector, SparseVector, VectorError};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum VectorIndexerHandleInvalid {
    #[default]
    Error,
    Skip,
    Keep,
}

#[derive(Clone, Debug, PartialEq)]
pub struct VectorIndexer {
    max_categories: usize,
    input_col: String,
    output_col: String,
    handle_invalid: VectorIndexerHandleInvalid,
}

#[derive(Clone, Debug, PartialEq)]
struct CategoryMap {
    values: Vec<f64>,
    index_by_bits: HashMap<u64, usize>,
}

impl CategoryMap {
    fn from_sorted_values(values: Vec<f64>) -> Self {
        let index_by_bits = values
            .iter()
            .copied()
            .enumerate()
            .map(|(index, value)| (value_key(value), index))
            .collect();
        Self {
            values,
            index_by_bits,
        }
    }

    fn index(&self, value: f64) -> Option<usize> {
        self.index_by_bits.get(&value_key(value)).copied()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct VectorIndexerModel {
    uid: String,
    max_categories: usize,
    category_maps: Vec<Option<CategoryMap>>,
    input_col: String,
    output_col: String,
    handle_invalid: VectorIndexerHandleInvalid,
}

#[derive(Clone, Debug, PartialEq)]
pub enum VectorIndexerError {
    InvalidMaxCategories(usize),
    EmptyInput,
    NoFeatures,
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    TransformDimensionMismatch {
        expected: usize,
        actual: usize,
    },
    InvalidValue {
        feature: usize,
        value: f64,
    },
    EmptyColumnName(&'static str),
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for VectorIndexerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidMaxCategories(value) => write!(
                f,
                "maxCategories must be between 2 and {}, got {value}",
                i32::MAX
            ),
            Self::EmptyInput => write!(f, "VectorIndexer requires at least one input vector"),
            Self::NoFeatures => write!(f, "VectorIndexer requires vectors with features"),
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "VectorIndexer sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::TransformDimensionMismatch { expected, actual } => write!(
                f,
                "VectorIndexer transform vector has dimension {actual}, expected {expected}"
            ),
            Self::InvalidValue { feature, value } => write!(
                f,
                "VectorIndexer encountered unseen value {value} at feature index {feature}"
            ),
            Self::EmptyColumnName(param) => write!(f, "VectorIndexer {param} must not be empty"),
            Self::Vector(error) => write!(f, "VectorIndexer vector operation failed: {error}"),
            Self::Persistence(detail) => {
                write!(f, "VectorIndexer persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for VectorIndexerError {}

impl From<VectorError> for VectorIndexerError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

impl Default for VectorIndexer {
    fn default() -> Self {
        Self {
            max_categories: 20,
            input_col: String::new(),
            output_col: String::new(),
            handle_invalid: VectorIndexerHandleInvalid::Error,
        }
    }
}

impl VectorIndexer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_categories(mut self, value: usize) -> Result<Self, VectorIndexerError> {
        if !(2..=i32::MAX as usize).contains(&value) {
            return Err(VectorIndexerError::InvalidMaxCategories(value));
        }
        self.max_categories = value;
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

    pub fn with_handle_invalid(mut self, value: VectorIndexerHandleInvalid) -> Self {
        self.handle_invalid = value;
        self
    }

    pub fn max_categories(&self) -> usize {
        self.max_categories
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn handle_invalid(&self) -> VectorIndexerHandleInvalid {
        self.handle_invalid
    }

    pub fn validate_columns(
        &self,
        vector_columns: &[&str],
        existing_columns: &[&str],
    ) -> Result<(), VectorIndexerError> {
        if self.input_col.is_empty() || !vector_columns.contains(&self.input_col.as_str()) {
            return Err(VectorIndexerError::EmptyColumnName("inputCol"));
        }
        if self.output_col.is_empty() || existing_columns.contains(&self.output_col.as_str()) {
            return Err(VectorIndexerError::EmptyColumnName("outputCol"));
        }
        Ok(())
    }

    /// Fits category maps locally. A feature becomes continuous after the
    /// `(maxCategories + 1)`th distinct value is observed. Sparse implicit
    /// zeros are included in fitting, as they are in Spark's `CategoryStats`.
    pub fn fit(&self, vectors: &[MlVector]) -> Result<VectorIndexerModel, VectorIndexerError> {
        if !(2..=i32::MAX as usize).contains(&self.max_categories) {
            return Err(VectorIndexerError::InvalidMaxCategories(
                self.max_categories,
            ));
        }
        let first = vectors.first().ok_or(VectorIndexerError::EmptyInput)?;
        let dimension = first.size();
        if dimension == 0 {
            return Err(VectorIndexerError::NoFeatures);
        }

        // Retain at most maxCategories + 1 values per feature: the extra value
        // proves that the feature is continuous and further collection is not
        // needed. Hashes canonicalize signed zero and NaN like Spark's map keys.
        let mut values = vec![Vec::<f64>::new(); dimension];
        let mut seen = vec![HashSet::<u64>::new(); dimension];
        for (sample, vector) in vectors.iter().enumerate() {
            if vector.size() != dimension {
                return Err(VectorIndexerError::DimensionMismatch {
                    sample,
                    expected: dimension,
                    actual: vector.size(),
                });
            }
            for (feature, value) in vector.to_dense().into_iter().enumerate() {
                if values[feature].len() <= self.max_categories {
                    let value = canonical_value(value);
                    if seen[feature].insert(value.to_bits()) {
                        values[feature].push(value);
                    }
                }
            }
        }

        let category_maps = values
            .into_iter()
            .map(|mut feature_values| {
                if feature_values.len() > self.max_categories {
                    return None;
                }
                let contains_zero = feature_values.iter().any(|value| *value == 0.0);
                feature_values.retain(|value| *value != 0.0);
                feature_values.sort_by(f64::total_cmp);
                if contains_zero {
                    feature_values.insert(0, 0.0);
                }
                Some(CategoryMap::from_sorted_values(feature_values))
            })
            .collect();

        Ok(VectorIndexerModel {
            uid: crate::string_indexer::generate_ml_uid("VectorIndexer"),
            max_categories: self.max_categories,
            category_maps,
            input_col: self.input_col.clone(),
            output_col: self.output_col.clone(),
            handle_invalid: self.handle_invalid,
        })
    }
}

impl VectorIndexerModel {
    /// Returns sorted category values per feature; `None` marks a continuous feature.
    pub fn category_values(&self) -> Vec<Option<&[f64]>> {
        self.category_maps
            .iter()
            .map(|map| map.as_ref().map(|map| map.values.as_slice()))
            .collect()
    }

    pub fn num_features(&self) -> usize {
        self.category_maps.len()
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn handle_invalid(&self) -> VectorIndexerHandleInvalid {
        self.handle_invalid
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    pub fn max_categories(&self) -> usize {
        self.max_categories
    }

    fn handle_invalid_name(&self) -> &'static str {
        match self.handle_invalid {
            VectorIndexerHandleInvalid::Error => "error",
            VectorIndexerHandleInvalid::Skip => "skip",
            VectorIndexerHandleInvalid::Keep => "keep",
        }
    }

    /// Write in Spark 4.3.0's `VectorIndexerModel` layout: `numFeatures`
    /// int column and `categoryMaps` map<int, map<double, int>> column.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), VectorIndexerError> {
        use arrow::array::{ArrayRef, Float64Array, Int32Array, MapArray, StructArray};
        use arrow::buffer::OffsetBuffer;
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
        if self.max_categories != 20 {
            param_map.insert(
                "maxCategories".to_string(),
                serde_json::json!(self.max_categories as i64),
            );
        }
        if self.output_col != default_output {
            param_map.insert(
                "outputCol".to_string(),
                serde_json::Value::String(self.output_col.clone()),
            );
        }
        if self.handle_invalid != VectorIndexerHandleInvalid::Error {
            param_map.insert(
                "handleInvalid".to_string(),
                serde_json::Value::String(self.handle_invalid_name().to_string()),
            );
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert(
            "handleInvalid".to_string(),
            serde_json::Value::String("error".to_string()),
        );
        default_map.insert("maxCategories".to_string(), serde_json::json!(20_i64));
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.feature.VectorIndexerModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(VectorIndexerError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| VectorIndexerError::Persistence(format!("create data dir: {e}")))?;

        // Inner maps (value -> index) concatenated across categorical features.
        let mut inner_keys: Vec<f64> = Vec::new();
        let mut inner_values: Vec<i32> = Vec::new();
        let mut inner_offsets: Vec<i32> = vec![0];
        let mut feature_ids: Vec<i32> = Vec::new();
        for (feature, category_map) in self.category_maps.iter().enumerate() {
            let Some(category_map) = category_map else {
                continue;
            };
            feature_ids.push(feature as i32);
            for (index, value) in category_map.values.iter().enumerate() {
                inner_keys.push(*value);
                inner_values.push(index as i32);
            }
            inner_offsets.push(inner_values.len() as i32);
        }
        let inner_entry_fields: Vec<Field> = vec![
            Field::new("key", DataType::Float64, false),
            Field::new("value", DataType::Int32, false),
        ];
        let inner_entries = StructArray::new(
            inner_entry_fields.clone().into(),
            vec![
                Arc::new(Float64Array::from(inner_keys)) as ArrayRef,
                Arc::new(Int32Array::from(inner_values)) as ArrayRef,
            ],
            None,
        );
        let inner_type = DataType::Map(
            Arc::new(Field::new(
                "value",
                DataType::Struct(inner_entry_fields.clone().into()),
                false,
            )),
            false,
        );
        let inner_map = MapArray::new(
            Arc::new(Field::new(
                "value",
                DataType::Struct(inner_entry_fields.into()),
                false,
            )),
            OffsetBuffer::new(inner_offsets.into()),
            inner_entries,
            None,
            false,
        );
        let outer_entry_fields: Vec<Field> = vec![
            Field::new("key", DataType::Int32, false),
            Field::new("value", inner_type.clone(), true),
        ];
        let outer_entries = StructArray::new(
            outer_entry_fields.clone().into(),
            vec![
                Arc::new(Int32Array::from(feature_ids.clone())) as ArrayRef,
                Arc::new(inner_map) as ArrayRef,
            ],
            None,
        );
        let category_maps = MapArray::new(
            Arc::new(Field::new(
                "categoryMaps",
                DataType::Struct(outer_entry_fields.clone().into()),
                false,
            )),
            OffsetBuffer::new(vec![0_i32, feature_ids.len() as i32].into()),
            outer_entries,
            None,
            false,
        );
        let fields = vec![
            Field::new("numFeatures", DataType::Int32, false),
            Field::new(
                "categoryMaps",
                DataType::Map(
                    Arc::new(Field::new(
                        "categoryMaps",
                        DataType::Struct(outer_entry_fields.into()),
                        false,
                    )),
                    false,
                ),
                true,
            ),
        ];
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {"name": "numFeatures", "type": "integer", "nullable": false, "metadata": {}},
                {
                    "name": "categoryMaps",
                    "type": {
                        "type": "map",
                        "keyType": "integer",
                        "valueType": {"type": "map", "keyType": "double", "valueType": "integer", "valueContainsNull": false},
                        "valueContainsNull": true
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
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Int32Array::from(vec![self.category_maps.len() as i32])) as ArrayRef,
                Arc::new(category_maps) as ArrayRef,
            ],
        )
        .map_err(|e| VectorIndexerError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| VectorIndexerError::Persistence(format!("create data file: {e}")))?;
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
            .map_err(|e| VectorIndexerError::Persistence(format!("create parquet writer: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| VectorIndexerError::Persistence(format!("write parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| VectorIndexerError::Persistence(format!("close parquet writer: {e}")))?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| VectorIndexerError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, VectorIndexerError> {
        use arrow::array::{Array, Float64Array, Int32Array, MapArray};

        let root = path.as_ref();
        let (uid, params) =
            crate::spark_ml_read_metadata(root, "org.apache.spark.ml.feature.VectorIndexerModel")
                .map_err(VectorIndexerError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);

        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| VectorIndexerError::Persistence(format!("read data dir: {e}")))?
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
            VectorIndexerError::Persistence("no data part file found".to_string())
        })?;
        let file = std::fs::File::open(data_path)
            .map_err(|e| VectorIndexerError::Persistence(format!("open data file: {e}")))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| VectorIndexerError::Persistence(format!("open parquet: {e}")))?;
        let batch = reader
            .build()
            .map_err(|e| VectorIndexerError::Persistence(format!("build parquet reader: {e}")))?
            .next()
            .ok_or_else(|| VectorIndexerError::Persistence("no data rows".to_string()))?
            .map_err(|e| VectorIndexerError::Persistence(format!("read parquet: {e}")))?;
        if batch.num_rows() == 0 {
            return Err(VectorIndexerError::Persistence("no data rows".to_string()));
        }
        let num_features_index = batch
            .schema()
            .index_of("numFeatures")
            .map_err(|e| VectorIndexerError::Persistence(format!("missing numFeatures: {e}")))?;
        let num_features = batch
            .column(num_features_index)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| VectorIndexerError::Persistence("numFeatures is not Int32".to_string()))?
            .value(0) as usize;
        let maps_index = batch
            .schema()
            .index_of("categoryMaps")
            .map_err(|e| VectorIndexerError::Persistence(format!("missing categoryMaps: {e}")))?;
        let outer = batch
            .column(maps_index)
            .as_any()
            .downcast_ref::<MapArray>()
            .ok_or_else(|| {
                VectorIndexerError::Persistence("categoryMaps is not a map".to_string())
            })?;
        let outer_entries = outer.entries();
        let feature_keys = outer_entries
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| {
                VectorIndexerError::Persistence("categoryMaps keys are not Int32".to_string())
            })?;
        let inner_maps = outer_entries
            .column(1)
            .as_any()
            .downcast_ref::<MapArray>()
            .ok_or_else(|| {
                VectorIndexerError::Persistence("inner category maps are not maps".to_string())
            })?;
        let inner_entries = inner_maps.entries();
        let inner_keys = inner_entries
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                VectorIndexerError::Persistence("inner category keys are not Float64".to_string())
            })?;
        let inner_indices = inner_entries
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| {
                VectorIndexerError::Persistence("inner category values are not Int32".to_string())
            })?;
        let mut category_maps: Vec<Option<CategoryMap>> = vec![None; num_features];
        let outer_offsets = outer.value_offsets();
        let outer_start = outer_offsets.first().copied().unwrap_or(0) as usize;
        let outer_end = outer_offsets.get(1).copied().unwrap_or(0) as usize;
        for position in outer_start..outer_end {
            if inner_maps.is_null(position) {
                continue;
            }
            let feature = feature_keys.value(position) as usize;
            let start = inner_maps.value_offsets()[position] as usize;
            let end = inner_maps.value_offsets()[position + 1] as usize;
            let mut pairs: Vec<(i32, f64)> = (start..end)
                .map(|entry| (inner_indices.value(entry), inner_keys.value(entry)))
                .collect();
            pairs.sort_by_key(|(index, _)| *index);
            let values: Vec<f64> = pairs.into_iter().map(|(_, value)| value).collect();
            if feature < num_features {
                category_maps[feature] = Some(CategoryMap::from_sorted_values(values));
            }
        }
        let handle_invalid = match text("handleInvalid").as_deref() {
            Some("skip") => VectorIndexerHandleInvalid::Skip,
            Some("keep") => VectorIndexerHandleInvalid::Keep,
            _ => VectorIndexerHandleInvalid::Error,
        };
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("VectorIndexer")
            } else {
                uid
            },
            max_categories: params
                .get("maxCategories")
                .and_then(|v| v.as_i64())
                .map(|v| v.max(0) as usize)
                .unwrap_or(20),
            category_maps,
            input_col: text("inputCol").unwrap_or_else(|| "features".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "indexedFeatures".to_string()),
            handle_invalid,
        })
    }

    /// Indexes known categorical values. For sparse vectors, implicit zeros
    /// remain zero; Spark likewise only inspects explicitly stored values at
    /// transform time, even if zero was not observed during fitting.
    /// Returns `None` when `handleInvalid=skip` rejects this row.
    pub fn transform(&self, vector: &MlVector) -> Result<Option<MlVector>, VectorIndexerError> {
        if vector.size() != self.num_features() {
            return Err(VectorIndexerError::TransformDimensionMismatch {
                expected: self.num_features(),
                actual: vector.size(),
            });
        }
        match vector {
            MlVector::Dense(values) => {
                let mut output = values.clone();
                for (feature, category_map) in self.category_maps.iter().enumerate() {
                    let Some(category_map) = category_map else {
                        continue;
                    };
                    output[feature] = match category_map.index(values[feature]) {
                        Some(index) => index as f64,
                        None => match self.handle_invalid {
                            VectorIndexerHandleInvalid::Error => {
                                return Err(VectorIndexerError::InvalidValue {
                                    feature,
                                    value: values[feature],
                                });
                            }
                            VectorIndexerHandleInvalid::Skip => return Ok(None),
                            VectorIndexerHandleInvalid::Keep => category_map.values.len() as f64,
                        },
                    };
                }
                Ok(Some(MlVector::Dense(output)))
            }
            MlVector::Sparse(sparse) => {
                let mut output_values = sparse.values().to_vec();
                for (&feature, value) in sparse.indices().iter().zip(&mut output_values) {
                    let Some(category_map) = &self.category_maps[feature] else {
                        continue;
                    };
                    *value = match category_map.index(*value) {
                        Some(index) => index as f64,
                        None => match self.handle_invalid {
                            VectorIndexerHandleInvalid::Error => {
                                return Err(VectorIndexerError::InvalidValue {
                                    feature,
                                    value: *value,
                                });
                            }
                            VectorIndexerHandleInvalid::Skip => return Ok(None),
                            VectorIndexerHandleInvalid::Keep => category_map.values.len() as f64,
                        },
                    };
                }
                Ok(Some(MlVector::Sparse(SparseVector::new(
                    sparse.size(),
                    sparse.indices().to_vec(),
                    output_values,
                )?)))
            }
        }
    }

    pub fn transform_column(
        &self,
        vectors: &[MlVector],
    ) -> Result<Vec<Option<MlVector>>, VectorIndexerError> {
        vectors
            .iter()
            .map(|vector| self.transform(vector))
            .collect()
    }
}

fn canonical_value(value: f64) -> f64 {
    if value == 0.0 {
        0.0
    } else if value.is_nan() {
        f64::NAN
    } else {
        value
    }
}

fn value_key(value: f64) -> u64 {
    canonical_value(value).to_bits()
}
