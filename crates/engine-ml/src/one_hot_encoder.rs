//! Local Rust core for Spark's `OneHotEncoder` and `OneHotEncoderModel`.
//!
//! This module covers one input column at a time. Spark's DataFrame schema,
//! attribute metadata, multi-column parameters, and persistence are outside
//! this local algorithm API.

use std::fmt;

use crate::{MlVector, SparseVector, VectorError};

/// Spark's `handleInvalid` policy for one-hot encoding.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OneHotEncoderHandleInvalid {
    /// Throw when a category is negative or was not observed at fit time.
    #[default]
    Error,
    /// Encode invalid values in the extra category after the fitted categories.
    Keep,
}

/// Local Spark `OneHotEncoder` configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OneHotEncoder {
    drop_last: bool,
    handle_invalid: OneHotEncoderHandleInvalid,
    input_col: String,
    output_col: String,
}

impl OneHotEncoder {
    /// Creates an encoder with Spark defaults: `dropLast=true`, `handleInvalid="error"`.
    pub fn new() -> Self {
        Self {
            drop_last: true,
            handle_invalid: OneHotEncoderHandleInvalid::Error,
            input_col: String::new(),
            output_col: String::new(),
        }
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

    pub fn with_drop_last(mut self, drop_last: bool) -> Self {
        self.drop_last = drop_last;
        self
    }

    pub fn with_handle_invalid(mut self, handle_invalid: OneHotEncoderHandleInvalid) -> Self {
        self.handle_invalid = handle_invalid;
        self
    }

    pub fn drop_last(&self) -> bool {
        self.drop_last
    }

    pub fn handle_invalid(&self) -> OneHotEncoderHandleInvalid {
        self.handle_invalid
    }

    /// Infers the category size as `max(index) + 1` and returns a fitted model.
    ///
    /// As in Spark, indices must be finite, non-negative integers representable
    /// by a signed 32-bit integer. Missing values are rejected during fitting.
    pub fn fit<I>(self, categories: I) -> Result<OneHotEncoderModel, OneHotEncoderError>
    where
        I: IntoIterator<Item = Option<f64>>,
    {
        let mut max_index = 0_i32;
        for (row, category) in categories.into_iter().enumerate() {
            let category = category.ok_or(OneHotEncoderError::NullDuringFit { row })?;
            let index = checked_fit_index(category, row)?;
            max_index = max_index.max(index);
        }
        // Spark's distributed aggregation starts from 0, so an empty input
        // produces one category after adding one to the maximum.
        let category_size = usize::try_from(
            max_index
                .checked_add(1)
                .ok_or(OneHotEncoderError::CategorySizeOverflow)?,
        )
        .map_err(|_| OneHotEncoderError::CategorySizeOverflow)?;
        let mut model =
            OneHotEncoderModel::new(category_size, self.drop_last, self.handle_invalid)?;
        model.input_col = self.input_col.clone();
        model.output_col = self.output_col.clone();
        Ok(model)
    }
}

impl Default for OneHotEncoder {
    fn default() -> Self {
        Self::new()
    }
}

/// Fitted local model retaining the original number of categories.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OneHotEncoderModel {
    uid: String,
    category_size: usize,
    drop_last: bool,
    handle_invalid: OneHotEncoderHandleInvalid,
    input_col: String,
    output_col: String,
}

impl OneHotEncoderModel {
    /// Builds a model from a known category size, as when restoring fitted state.
    pub fn new(
        category_size: usize,
        drop_last: bool,
        handle_invalid: OneHotEncoderHandleInvalid,
    ) -> Result<Self, OneHotEncoderError> {
        if category_size == 0 {
            return Err(OneHotEncoderError::ZeroCategorySize);
        }
        if category_size > i32::MAX as usize {
            return Err(OneHotEncoderError::CategorySizeOverflow);
        }
        Ok(Self {
            uid: crate::string_indexer::generate_ml_uid("OneHotEncoder"),
            category_size,
            drop_last,
            handle_invalid,
            input_col: String::new(),
            output_col: String::new(),
        })
    }

    pub fn category_size(&self) -> usize {
        self.category_size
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

    pub fn drop_last(&self) -> bool {
        self.drop_last
    }

    pub fn handle_invalid(&self) -> OneHotEncoderHandleInvalid {
        self.handle_invalid
    }

    pub fn with_columns(
        mut self,
        input_col: impl Into<String>,
        output_col: impl Into<String>,
    ) -> Self {
        self.input_col = input_col.into();
        self.output_col = output_col.into();
        self
    }

    /// Write in Spark 4.3.0's `OneHotEncoderModel` layout: a single
    /// `categorySizes` array<int> column.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), OneHotEncoderError> {
        use arrow::array::{ArrayRef, Int32Array, ListArray};
        use arrow::buffer::{OffsetBuffer, ScalarBuffer};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;
        use std::sync::Arc;

        let root = path.as_ref();
        let default_output = format!("{}__output", self.uid);
        let mut param_map = serde_json::Map::new();
        if !self.drop_last {
            param_map.insert("dropLast".to_string(), serde_json::Value::Bool(false));
        }
        if self.handle_invalid != OneHotEncoderHandleInvalid::Error {
            param_map.insert(
                "handleInvalid".to_string(),
                serde_json::Value::String("keep".to_string()),
            );
        }
        if !self.input_col.is_empty() {
            param_map.insert(
                "inputCols".to_string(),
                serde_json::json!([self.input_col.clone()]),
            );
        }
        if !self.output_col.is_empty() {
            param_map.insert(
                "outputCols".to_string(),
                serde_json::json!([self.output_col.clone()]),
            );
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert("dropLast".to_string(), serde_json::Value::Bool(true));
        default_map.insert(
            "handleInvalid".to_string(),
            serde_json::Value::String("error".to_string()),
        );
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.feature.OneHotEncoderModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(OneHotEncoderError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| OneHotEncoderError::Persistence(format!("create data dir: {e}")))?;
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {"name": "categorySizes", "type": {"type": "array", "elementType": "integer", "containsNull": false}, "nullable": true, "metadata": {}}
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
                "categorySizes",
                DataType::List(Arc::new(Field::new("element", DataType::Int32, false))),
                true,
            )],
            schema_metadata,
        );
        let sizes = ListArray::new(
            Arc::new(Field::new("element", DataType::Int32, false)),
            OffsetBuffer::new(ScalarBuffer::new(vec![0_i32, 1_i32].into(), 0, 2)),
            Arc::new(Int32Array::from(vec![self.category_size as i32])) as ArrayRef,
            None,
        );
        let batch =
            RecordBatch::try_new(Arc::new(schema.clone()), vec![Arc::new(sizes) as ArrayRef])
                .map_err(|e| OneHotEncoderError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| OneHotEncoderError::Persistence(format!("create data file: {e}")))?;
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
            .map_err(|e| OneHotEncoderError::Persistence(format!("create parquet writer: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| OneHotEncoderError::Persistence(format!("write parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| OneHotEncoderError::Persistence(format!("close parquet writer: {e}")))?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| OneHotEncoderError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above). Only the
    /// single-feature case is represented by this local core.
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, OneHotEncoderError> {
        use arrow::array::{Array, Int32Array, ListArray};

        let root = path.as_ref();
        let (uid, params) =
            crate::spark_ml_read_metadata(root, "org.apache.spark.ml.feature.OneHotEncoderModel")
                .map_err(OneHotEncoderError::Persistence)?;
        let first_col = |key: &str| -> String {
            params
                .get(key)
                .and_then(|v| v.as_array())
                .and_then(|items| items.first())
                .and_then(|item| item.as_str())
                .map(str::to_owned)
                .unwrap_or_default()
        };
        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| OneHotEncoderError::Persistence(format!("read data dir: {e}")))?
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
            OneHotEncoderError::Persistence("no data part file found".to_string())
        })?;
        let file = std::fs::File::open(data_path)
            .map_err(|e| OneHotEncoderError::Persistence(format!("open data file: {e}")))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| OneHotEncoderError::Persistence(format!("open parquet: {e}")))?;
        let batch = reader
            .build()
            .map_err(|e| OneHotEncoderError::Persistence(format!("build parquet reader: {e}")))?
            .next()
            .ok_or_else(|| OneHotEncoderError::Persistence("no data rows".to_string()))?
            .map_err(|e| OneHotEncoderError::Persistence(format!("read parquet: {e}")))?;
        if batch.num_rows() == 0 {
            return Err(OneHotEncoderError::Persistence("no data rows".to_string()));
        }
        let index = batch
            .schema()
            .index_of("categorySizes")
            .map_err(|e| OneHotEncoderError::Persistence(format!("missing categorySizes: {e}")))?;
        let list = batch
            .column(index)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                OneHotEncoderError::Persistence("categorySizes is not a list".to_string())
            })?;
        let values = list.value(0);
        let sizes = values
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| {
                OneHotEncoderError::Persistence("categorySizes entries are not Int32".to_string())
            })?;
        let category_size = sizes.values().first().copied().ok_or_else(|| {
            OneHotEncoderError::Persistence("empty categorySizes in model data".to_string())
        })? as usize;
        let mut model = Self::new(
            category_size,
            params
                .get("dropLast")
                .and_then(|v| v.as_bool())
                .unwrap_or(true),
            if params.get("handleInvalid").and_then(|v| v.as_str()) == Some("keep") {
                OneHotEncoderHandleInvalid::Keep
            } else {
                OneHotEncoderHandleInvalid::Error
            },
        )?;
        model.uid = if uid.is_empty() {
            crate::string_indexer::generate_ml_uid("OneHotEncoder")
        } else {
            uid
        };
        model.input_col = first_col("inputCols");
        model.output_col = first_col("outputCols");
        Ok(model)
    }

    /// Number of output features after applying Spark's `dropLast`/`keep` rules.
    pub fn output_size(&self) -> usize {
        match (self.drop_last, self.handle_invalid) {
            (false, OneHotEncoderHandleInvalid::Keep) => self.category_size + 1,
            (true, OneHotEncoderHandleInvalid::Error) => self.category_size - 1,
            _ => self.category_size,
        }
    }

    pub fn transform(&self, category: f64) -> Result<MlVector, OneHotEncoderError> {
        self.transform_nullable(Some(category))?
            .ok_or(OneHotEncoderError::UnexpectedNullOutput)
    }

    /// Transforms one numeric category index into a sparse binary vector.
    /// Null input propagates as null, matching Spark SQL UDF null propagation.
    pub fn transform_nullable(
        &self,
        category: Option<f64>,
    ) -> Result<Option<MlVector>, OneHotEncoderError> {
        let Some(category) = category else {
            return Ok(None);
        };
        let (index, valid) = checked_transform_index(category, self.category_size);
        let index = match (valid, self.handle_invalid) {
            (true, _) => index,
            (false, OneHotEncoderHandleInvalid::Keep) => self.category_size,
            (false, OneHotEncoderHandleInvalid::Error) => {
                if category < 0.0 {
                    return Err(OneHotEncoderError::NegativeCategory(category));
                }
                return Err(OneHotEncoderError::UnseenCategory(category));
            }
        };

        let output_size = self.output_size();
        let (indices, values) = if index < output_size {
            (vec![index], vec![1.0])
        } else {
            (Vec::new(), Vec::new())
        };
        let vector = SparseVector::new(output_size, indices, values)?;
        Ok(Some(MlVector::Sparse(vector)))
    }
}

fn checked_fit_index(category: f64, row: usize) -> Result<i32, OneHotEncoderError> {
    if !category.is_finite() || category < 0.0 || category.fract() != 0.0 {
        return Err(OneHotEncoderError::InvalidFitCategory { row, category });
    }
    if category > i32::MAX as f64 {
        return Err(OneHotEncoderError::CategoryIndexOverflow { row, category });
    }
    Ok(category as i32)
}

fn checked_transform_index(category: f64, category_size: usize) -> (usize, bool) {
    if category.is_finite()
        && category >= 0.0
        && category.fract() == 0.0
        && category < category_size as f64
        && category <= usize::MAX as f64
    {
        (category as usize, true)
    } else {
        (0, false)
    }
}

/// Errors surfaced by the local one-hot encoder core.
#[derive(Clone, Debug, PartialEq)]
pub enum OneHotEncoderError {
    NullDuringFit { row: usize },
    InvalidFitCategory { row: usize, category: f64 },
    CategoryIndexOverflow { row: usize, category: f64 },
    CategorySizeOverflow,
    ZeroCategorySize,
    NegativeCategory(f64),
    UnseenCategory(f64),
    UnexpectedNullOutput,
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for OneHotEncoderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NullDuringFit { row } => write!(f, "null category at row {row} during fit"),
            Self::InvalidFitCategory { row, category } => write!(
                f,
                "category at row {row} must be a non-negative integer index, got {category}"
            ),
            Self::CategoryIndexOverflow { row, category } => write!(
                f,
                "category at row {row} exceeds the maximum supported index: {category}"
            ),
            Self::CategorySizeOverflow => write!(f, "category size exceeds the supported range"),
            Self::ZeroCategorySize => write!(f, "OneHotEncoder requires at least one category"),
            Self::NegativeCategory(category) => write!(
                f,
                "Negative value: {category}. Input can't be negative. To handle invalid values, set Param handleInvalid to keep"
            ),
            Self::UnseenCategory(category) => write!(
                f,
                "Unseen value: {category}. To handle unseen values, set Param handleInvalid to keep"
            ),
            Self::UnexpectedNullOutput => write!(f, "unexpected null result for non-null input"),
            Self::Vector(error) => write!(f, "{error}"),
            Self::Persistence(detail) => {
                write!(f, "OneHotEncoder persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for OneHotEncoderError {}

impl From<VectorError> for OneHotEncoderError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}
