//! Local Rust core for Spark ML `TargetEncoder` (Spark 4.3 streaming
//! target encoder). Categories are numeric column values; each category
//! is replaced by its smoothed target mean (continuous) or smoothed
//! positive-class rate (binary), with a reserved index 0 for the
//! global mean (unseen/null categories when `handleInvalid=keep`).

use std::collections::BTreeMap;
use std::fmt;

/// How unseen categories are handled at transform time.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TargetEncoderHandleInvalid {
    /// Throw an error for unseen categories.
    #[default]
    Error,
    /// Encode unseen categories with the global target mean.
    Keep,
}

/// Target type: continuous regression target or binary classification.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TargetType {
    #[default]
    Binary,
    Continuous,
}

/// Local TargetEncoder estimator configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct TargetEncoder {
    input_cols: Vec<String>,
    output_cols: Vec<String>,
    target_type: TargetType,
    smoothing: f64,
    handle_invalid: TargetEncoderHandleInvalid,
    label_col: String,
}

impl Default for TargetEncoder {
    fn default() -> Self {
        Self {
            input_cols: Vec::new(),
            output_cols: Vec::new(),
            target_type: TargetType::Binary,
            smoothing: 0.0,
            handle_invalid: TargetEncoderHandleInvalid::Error,
            label_col: "label".to_string(),
        }
    }
}

/// Fitted per-column encodings: index 0 is the global statistic;
/// categories[i] / counts[i] / stats[i] align for i >= 1.
#[derive(Clone, Debug, PartialEq)]
pub struct TargetEncoderModel {
    uid: String,
    input_cols: Vec<String>,
    output_cols: Vec<String>,
    target_type: TargetType,
    smoothing: f64,
    handle_invalid: TargetEncoderHandleInvalid,
    label_col: String,
    columns: Vec<ColumnEncoding>,
}

#[derive(Clone, Debug, PartialEq)]
struct ColumnEncoding {
    categories: Vec<f64>,
    counts: Vec<f64>,
    stats: Vec<f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum TargetEncoderError {
    EmptyInput,
    DimensionMismatch { expected: usize, actual: usize },
    InvalidSmoothing(f64),
    InvalidColumnName(&'static str),
    UnseenCategory { column: usize, value: f64 },
    NonFiniteValue { index: usize },
    Persistence(String),
}

impl fmt::Display for TargetEncoderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "TargetEncoder requires at least one row"),
            Self::DimensionMismatch { expected, actual } => write!(
                f,
                "TargetEncoder row has {actual} values, expected {expected}"
            ),
            Self::InvalidSmoothing(value) => {
                write!(
                    f,
                    "TargetEncoder smoothing must be finite and non-negative, got {value}"
                )
            }
            Self::InvalidColumnName(param) => {
                write!(f, "TargetEncoder {param} must be a non-empty column name")
            }
            Self::UnseenCategory { column, value } => {
                write!(
                    f,
                    "TargetEncoder column {column} has unseen category {value}"
                )
            }
            Self::NonFiniteValue { index } => {
                write!(f, "TargetEncoder row {index} has a non-finite value")
            }
            Self::Persistence(detail) => {
                write!(f, "TargetEncoder persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for TargetEncoderError {}

impl TargetEncoder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_input_cols(mut self, cols: Vec<String>) -> Self {
        self.input_cols = cols;
        self
    }

    pub fn with_output_cols(mut self, cols: Vec<String>) -> Self {
        self.output_cols = cols;
        self
    }

    pub fn with_target_type(mut self, target_type: TargetType) -> Self {
        self.target_type = target_type;
        self
    }

    pub fn with_smoothing(mut self, smoothing: f64) -> Result<Self, TargetEncoderError> {
        if !smoothing.is_finite() || smoothing < 0.0 {
            return Err(TargetEncoderError::InvalidSmoothing(smoothing));
        }
        self.smoothing = smoothing;
        Ok(self)
    }

    pub fn with_handle_invalid(mut self, handle_invalid: TargetEncoderHandleInvalid) -> Self {
        self.handle_invalid = handle_invalid;
        self
    }

    pub fn with_label_col(mut self, col: impl Into<String>) -> Self {
        self.label_col = col.into();
        self
    }

    /// Fit on `(category values per input column, label)` rows.
    pub fn fit(&self, rows: &[(Vec<f64>, f64)]) -> Result<TargetEncoderModel, TargetEncoderError> {
        if rows.is_empty() {
            return Err(TargetEncoderError::EmptyInput);
        }
        let width = rows[0].0.len();
        if width == 0 {
            return Err(TargetEncoderError::EmptyInput);
        }
        for (index, (categories, label)) in rows.iter().enumerate() {
            if categories.len() != width {
                return Err(TargetEncoderError::DimensionMismatch {
                    expected: width,
                    actual: categories.len(),
                });
            }
            if !label.is_finite() || categories.iter().any(|v| !v.is_finite()) {
                return Err(TargetEncoderError::NonFiniteValue { index });
            }
        }
        let global_mean = rows.iter().map(|(_, label)| label).sum::<f64>() / rows.len() as f64;
        let mut columns = Vec::with_capacity(width);
        for column in 0..width {
            let mut ordered: Vec<(f64, f64, f64)> = Vec::new();
            for (categories, label) in rows {
                let category = categories[column];
                match ordered.iter_mut().find(|(existing, _, _)| {
                    existing.total_cmp(&category) == std::cmp::Ordering::Equal
                }) {
                    Some((_, count, sum)) => {
                        *count += 1.0;
                        *sum += label;
                    }
                    None => ordered.push((category, 1.0, *label)),
                }
            }
            ordered.sort_by(|a, b| a.0.total_cmp(&b.0));
            let mut categories_out = vec![2147483647.0_f64];
            let mut counts_out = vec![rows.len() as f64];
            let mut stats_out = vec![global_mean];
            for (category, count, sum) in ordered {
                // Spark stores raw category means; smoothing is applied
                // at transform time.
                let mean = sum / count;
                categories_out.push(category);
                counts_out.push(count);
                stats_out.push(mean);
            }
            columns.push(ColumnEncoding {
                categories: categories_out,
                counts: counts_out,
                stats: stats_out,
            });
        }
        Ok(TargetEncoderModel {
            uid: crate::string_indexer::generate_ml_uid("TargetEncoder"),
            input_cols: self.input_cols.clone(),
            output_cols: self.output_cols.clone(),
            target_type: self.target_type,
            smoothing: self.smoothing,
            handle_invalid: self.handle_invalid,
            label_col: self.label_col.clone(),
            columns,
        })
    }
}

impl TargetEncoderModel {
    pub fn uid(&self) -> &str {
        &self.uid
    }
    pub fn input_cols(&self) -> &[String] {
        &self.input_cols
    }
    pub fn output_cols(&self) -> &[String] {
        &self.output_cols
    }
    pub fn target_type(&self) -> TargetType {
        self.target_type
    }
    pub fn smoothing(&self) -> f64 {
        self.smoothing
    }
    pub fn handle_invalid(&self) -> TargetEncoderHandleInvalid {
        self.handle_invalid
    }
    pub fn label_col(&self) -> &str {
        &self.label_col
    }

    pub fn with_columns(mut self, input_cols: Vec<String>, output_cols: Vec<String>) -> Self {
        self.input_cols = input_cols;
        self.output_cols = output_cols;
        self
    }

    /// Encode one row of category values; unseen categories use the
    /// global statistic (index 0) under `keep`, or error under `error`.
    pub fn transform(&self, categories: &[f64]) -> Result<Vec<f64>, TargetEncoderError> {
        if categories.len() != self.columns.len() {
            return Err(TargetEncoderError::DimensionMismatch {
                expected: self.columns.len(),
                actual: categories.len(),
            });
        }
        let mut output = Vec::with_capacity(categories.len());
        for (column_index, (encoding, category)) in
            self.columns.iter().zip(categories.iter()).enumerate()
        {
            match encoding
                .categories
                .iter()
                .position(|v| v.total_cmp(category) == std::cmp::Ordering::Equal)
            {
                Some(position) => {
                    let count = encoding.counts[position];
                    let smoothed = (count * encoding.stats[position]
                        + self.smoothing * encoding.stats[0])
                        / (count + self.smoothing);
                    output.push(smoothed);
                }
                None => match self.handle_invalid {
                    TargetEncoderHandleInvalid::Keep => output.push(encoding.stats[0]),
                    TargetEncoderHandleInvalid::Error => {
                        return Err(TargetEncoderError::UnseenCategory {
                            column: column_index,
                            value: *category,
                        });
                    }
                },
            }
        }
        Ok(output)
    }

    /// Write in Spark 4.3.0's `TargetEncoderModel` layout: one
    /// `(index, categories, counts, stats)` row per input column.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), TargetEncoderError> {
        use arrow::array::{ArrayRef, Float64Array, Int32Array, ListArray};
        use arrow::buffer::{OffsetBuffer, ScalarBuffer};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;
        use std::sync::Arc;

        let root = path.as_ref();
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "inputCols".to_string(),
            serde_json::Value::Array(
                self.input_cols
                    .iter()
                    .map(|c| serde_json::Value::String(c.clone()))
                    .collect(),
            ),
        );
        param_map.insert(
            "outputCols".to_string(),
            serde_json::Value::Array(
                self.output_cols
                    .iter()
                    .map(|c| serde_json::Value::String(c.clone()))
                    .collect(),
            ),
        );
        param_map.insert(
            "targetType".to_string(),
            serde_json::Value::String(
                match self.target_type {
                    TargetType::Binary => "binary",
                    TargetType::Continuous => "continuous",
                }
                .to_string(),
            ),
        );
        if self.handle_invalid != TargetEncoderHandleInvalid::Error {
            param_map.insert(
                "handleInvalid".to_string(),
                serde_json::Value::String("keep".to_string()),
            );
        }
        if self.smoothing != 0.0 {
            param_map.insert("smoothing".to_string(), serde_json::json!(self.smoothing));
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert(
            "handleInvalid".to_string(),
            serde_json::Value::String("error".to_string()),
        );
        default_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String(self.label_col.clone()),
        );
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(format!("{}__output", self.uid)),
        );
        default_map.insert("smoothing".to_string(), serde_json::json!(0.0_f64));
        default_map.insert(
            "targetType".to_string(),
            serde_json::Value::String("binary".to_string()),
        );
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.feature.TargetEncoderModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(TargetEncoderError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| TargetEncoderError::Persistence(format!("create data dir: {e}")))?;
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {"name": "index", "type": "integer", "nullable": false, "metadata": {}},
                {"name": "categories", "type": {"type": "array", "elementType": "double", "containsNull": false}, "nullable": true, "metadata": {}},
                {"name": "counts", "type": {"type": "array", "elementType": "double", "containsNull": false}, "nullable": true, "metadata": {}},
                {"name": "stats", "type": {"type": "array", "elementType": "double", "containsNull": false}, "nullable": true, "metadata": {}}
            ]
        });
        let mut schema_metadata = std::collections::HashMap::new();
        schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
        schema_metadata.insert(
            "org.apache.spark.sql.parquet.row.metadata".to_string(),
            row_metadata.to_string(),
        );
        let double_list_field = || Field::new("element", DataType::Float64, false);
        let schema = Schema::new_with_metadata(
            vec![
                Field::new("index", DataType::Int32, false),
                Field::new(
                    "categories",
                    DataType::List(Arc::new(double_list_field())),
                    true,
                ),
                Field::new(
                    "counts",
                    DataType::List(Arc::new(double_list_field())),
                    true,
                ),
                Field::new("stats", DataType::List(Arc::new(double_list_field())), true),
            ],
            schema_metadata,
        );
        let make_lists = |rows: &[Vec<f64>]| {
            let mut flat: Vec<f64> = Vec::new();
            let mut offsets: Vec<i32> = vec![0];
            for row in rows {
                flat.extend_from_slice(row);
                offsets.push(flat.len() as i32);
            }
            ListArray::new(
                Arc::new(double_list_field()),
                OffsetBuffer::new(ScalarBuffer::new(offsets.into(), 0, rows.len() + 1)),
                Arc::new(Float64Array::from(flat)) as ArrayRef,
                None,
            )
        };
        let categories_rows: Vec<Vec<f64>> =
            self.columns.iter().map(|c| c.categories.clone()).collect();
        let counts_rows: Vec<Vec<f64>> = self.columns.iter().map(|c| c.counts.clone()).collect();
        let stats_rows: Vec<Vec<f64>> = self.columns.iter().map(|c| c.stats.clone()).collect();
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Int32Array::from(
                    (0..self.columns.len() as i32).collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(make_lists(&categories_rows)) as ArrayRef,
                Arc::new(make_lists(&counts_rows)) as ArrayRef,
                Arc::new(make_lists(&stats_rows)) as ArrayRef,
            ],
        )
        .map_err(|e| TargetEncoderError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| TargetEncoderError::Persistence(format!("create data file: {e}")))?;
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
            .map_err(|e| TargetEncoderError::Persistence(format!("create parquet writer: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| TargetEncoderError::Persistence(format!("write parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| TargetEncoderError::Persistence(format!("close parquet writer: {e}")))?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| TargetEncoderError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, TargetEncoderError> {
        use arrow::array::{Array, Float64Array, Int32Array, ListArray};

        let root = path.as_ref();
        let (uid, params) =
            crate::spark_ml_read_metadata(root, "org.apache.spark.ml.feature.TargetEncoderModel")
                .map_err(TargetEncoderError::Persistence)?;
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
        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| TargetEncoderError::Persistence(format!("read data dir: {e}")))?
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
        let mut rows: Vec<(i32, Vec<f64>, Vec<f64>, Vec<f64>)> = Vec::new();
        for data_path in &data_files {
            let file = std::fs::File::open(data_path)
                .map_err(|e| TargetEncoderError::Persistence(format!("open data file: {e}")))?;
            let reader =
                parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
                    .map_err(|e| TargetEncoderError::Persistence(format!("open parquet: {e}")))?;
            for batch in reader.build().map_err(|e| {
                TargetEncoderError::Persistence(format!("build parquet reader: {e}"))
            })? {
                let batch = batch
                    .map_err(|e| TargetEncoderError::Persistence(format!("read parquet: {e}")))?;
                let double_list = |name: &str| -> Result<Vec<Vec<f64>>, TargetEncoderError> {
                    let index = batch.schema().index_of(name).map_err(|e| {
                        TargetEncoderError::Persistence(format!("missing {name} column: {e}"))
                    })?;
                    let list = batch
                        .column(index)
                        .as_any()
                        .downcast_ref::<ListArray>()
                        .ok_or_else(|| {
                            TargetEncoderError::Persistence(format!("{name} is not a list"))
                        })?;
                    let mut out = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let values = list.value(row);
                        out.push(
                            values
                                .as_any()
                                .downcast_ref::<Float64Array>()
                                .ok_or_else(|| {
                                    TargetEncoderError::Persistence(format!(
                                        "{name} entries are not Float64"
                                    ))
                                })?
                                .values()
                                .to_vec(),
                        );
                    }
                    Ok(out)
                };
                let indices = {
                    let index = batch.schema().index_of("index").map_err(|e| {
                        TargetEncoderError::Persistence(format!("missing index column: {e}"))
                    })?;
                    batch
                        .column(index)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .ok_or_else(|| {
                            TargetEncoderError::Persistence("index column is not Int32".to_string())
                        })?
                        .values()
                        .to_vec()
                };
                let categories = double_list("categories")?;
                let counts = double_list("counts")?;
                let stats = double_list("stats")?;
                for row in 0..batch.num_rows() {
                    rows.push((
                        indices[row],
                        categories[row].clone(),
                        counts[row].clone(),
                        stats[row].clone(),
                    ));
                }
            }
        }
        rows.sort_by_key(|(index, _, _, _)| *index);
        let columns: Vec<ColumnEncoding> = rows
            .into_iter()
            .map(|(_, categories, counts, stats)| ColumnEncoding {
                categories,
                counts,
                stats,
            })
            .collect();
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("TargetEncoder")
            } else {
                uid
            },
            input_cols: string_list("inputCols"),
            output_cols: string_list("outputCols"),
            target_type: if params.get("targetType").and_then(|v| v.as_str()) == Some("continuous")
            {
                TargetType::Continuous
            } else {
                TargetType::Binary
            },
            smoothing: params
                .get("smoothing")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0),
            handle_invalid: if params.get("handleInvalid").and_then(|v| v.as_str()) == Some("keep")
            {
                TargetEncoderHandleInvalid::Keep
            } else {
                TargetEncoderHandleInvalid::Error
            },
            label_col: params
                .get("labelCol")
                .and_then(|v| v.as_str())
                .map(str::to_owned)
                .unwrap_or_else(|| "label".to_string()),
            columns,
        })
    }
}
