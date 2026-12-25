//! Local Rust core for Spark ML `StringIndexer` / `StringIndexerModel`.
//!
//! This models one string input column over in-memory nullable values. It does
//! not implement Spark's Dataset/schema or casting of non-string SQL values.
//! `StringIndexerModel` save/load use Spark's on-disk layout (a `metadata`
//! JSON part file plus a `data` parquet part with `labelsArray`), readable
//! by Spark 4.3.0 itself.

use std::collections::HashMap;
use std::fmt;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, ListArray, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;

/// Spark's invalid-value handling modes for `StringIndexer`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StringIndexerHandleInvalid {
    /// Fail on null or a label not present during fitting.
    #[default]
    Error,
    /// Drop rows containing null or unknown labels.
    Skip,
    /// Map null and unknown labels to the extra index `num_labels`.
    Keep,
}

/// Spark's label ordering choices.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StringIndexerOrder {
    /// Most frequent label first; ties sort alphabetically ascending.
    #[default]
    FrequencyDesc,
    /// Least frequent label first; ties sort alphabetically ascending.
    FrequencyAsc,
    AlphabetAsc,
    AlphabetDesc,
}

/// Local configuration for fitting a single-column `StringIndexer`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StringIndexer {
    uid: String,
    input_col: String,
    output_col: String,
    handle_invalid: StringIndexerHandleInvalid,
    order: StringIndexerOrder,
}

/// Fitted labels and local transform configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StringIndexerModel {
    uid: String,
    labels: Vec<String>,
    input_col: String,
    output_col: String,
    handle_invalid: StringIndexerHandleInvalid,
    /// Multi-column models (`inputCols`): columns after the first as
    /// `(input, output, labels)`; `multi` selects the param names.
    others: Vec<(String, String, Vec<String>)>,
    multi: bool,
}

pub(crate) fn generate_ml_uid(prefix: &str) -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or(0)
        ^ (u64::from(std::process::id())).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let alphabet = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    let mut state = seed;
    let mut suffix = String::with_capacity(12);
    for _ in 0..12 {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        suffix.push(alphabet[(z % 62) as usize] as char);
    }
    format!("{prefix}_{suffix}")
}

/// Errors from the local StringIndexer core.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StringIndexerError {
    EmptyColumnName(&'static str),
    SameInputOutputColumn,
    InvalidValue { row: usize, value: Option<String> },
    IndexOutOfRange(usize),
    Persistence(String),
}

fn persistence_error(context: &str, error: impl fmt::Display) -> StringIndexerError {
    StringIndexerError::Persistence(format!("{context}: {error}"))
}

impl fmt::Display for StringIndexerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyColumnName(which) => write!(f, "StringIndexer {which} column name is empty"),
            Self::SameInputOutputColumn => {
                write!(f, "StringIndexer input and output columns must differ")
            }
            Self::InvalidValue {
                row,
                value: Some(value),
            } => write!(
                f,
                "StringIndexer encountered unseen label {value:?} at row {row}"
            ),
            Self::InvalidValue { row, value: None } => {
                write!(f, "StringIndexer encountered NULL value at row {row}")
            }
            Self::IndexOutOfRange(index) => write!(
                f,
                "StringIndexer label index {index} cannot be represented as f64"
            ),
            Self::Persistence(detail) => write!(f, "StringIndexer persistence failed: {detail}"),
        }
    }
}

impl std::error::Error for StringIndexerError {}

impl Default for StringIndexer {
    fn default() -> Self {
        Self::new("input", "indexed").expect("static default names are valid")
    }
}

impl StringIndexer {
    /// Create a single-column indexer. Spark defaults are `frequencyDesc` and `error`.
    pub fn new(
        input_col: impl Into<String>,
        output_col: impl Into<String>,
    ) -> Result<Self, StringIndexerError> {
        let input_col = input_col.into();
        let output_col = output_col.into();
        validate_columns(&input_col, &output_col)?;
        Ok(Self {
            uid: generate_ml_uid("StringIndexer"),
            input_col,
            output_col,
            handle_invalid: StringIndexerHandleInvalid::default(),
            order: StringIndexerOrder::default(),
        })
    }

    pub fn with_handle_invalid(mut self, handle_invalid: StringIndexerHandleInvalid) -> Self {
        self.handle_invalid = handle_invalid;
        self
    }

    pub fn with_order(mut self, order: StringIndexerOrder) -> Self {
        self.order = order;
        self
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }
    pub fn output_col(&self) -> &str {
        &self.output_col
    }
    pub fn handle_invalid(&self) -> StringIndexerHandleInvalid {
        self.handle_invalid
    }
    pub fn order(&self) -> StringIndexerOrder {
        self.order
    }

    /// Fit ordered labels. Nulls do not contribute to label counts, matching Spark.
    pub fn fit(&self, values: &[Option<String>]) -> StringIndexerModel {
        let mut frequencies: HashMap<String, u64> = HashMap::new();
        for label in values.iter().flatten() {
            *frequencies.entry(label.clone()).or_default() += 1;
        }
        let frequencies = frequencies.into_iter().collect::<Vec<_>>();
        self.fit_from_frequencies(&frequencies)
    }

    /// Fit from per-label counts, such as a distributed `GROUP BY` result.
    /// Repeated keys are combined so callers may pass partial counts from
    /// multiple partitions without collecting the original rows.
    pub fn fit_from_frequencies(&self, counts: &[(String, u64)]) -> StringIndexerModel {
        let mut frequencies: HashMap<&str, u64> = HashMap::new();
        for (label, count) in counts {
            let frequency = frequencies.entry(label.as_str()).or_default();
            *frequency = frequency.saturating_add(*count);
        }
        let mut labels: Vec<String> = frequencies
            .keys()
            .map(|label| (*label).to_owned())
            .collect();
        match self.order {
            StringIndexerOrder::FrequencyDesc | StringIndexerOrder::FrequencyAsc => {
                let ascending = self.order == StringIndexerOrder::FrequencyAsc;
                labels.sort_by(|left, right| {
                    let left_count = frequencies[left.as_str()];
                    let right_count = frequencies[right.as_str()];
                    (if ascending {
                        left_count.cmp(&right_count)
                    } else {
                        right_count.cmp(&left_count)
                    })
                    .then_with(|| left.cmp(right))
                });
            }
            StringIndexerOrder::AlphabetAsc => labels.sort(),
            StringIndexerOrder::AlphabetDesc => labels.sort_by(|a, b| b.cmp(a)),
        }
        StringIndexerModel {
            uid: self.uid.clone(),
            labels,
            input_col: self.input_col.clone(),
            output_col: self.output_col.clone(),
            handle_invalid: self.handle_invalid,
            others: Vec::new(),
            multi: false,
        }
    }
}

impl StringIndexerModel {
    /// Rebuild a fitted model from persisted labels (used by RFormula).
    pub(crate) fn spark_from_labels(
        input_col: String,
        output_col: String,
        labels: Vec<String>,
    ) -> Self {
        Self {
            uid: generate_ml_uid("StringIndexer"),
            labels,
            input_col,
            output_col,
            handle_invalid: StringIndexerHandleInvalid::default(),
            others: Vec::new(),
            multi: false,
        }
    }

    /// Model over `(input, output, labels)` columns, as Spark's
    /// `StringIndexerModel(labelsArray)`; `multi` writes `inputCols`/`outputCols`.
    pub fn from_columns(
        uid: Option<String>,
        mut columns: Vec<(String, String, Vec<String>)>,
        handle_invalid: StringIndexerHandleInvalid,
        multi: bool,
    ) -> Result<Self, StringIndexerError> {
        if columns.is_empty() {
            return Err(StringIndexerError::EmptyColumnName("input"));
        }
        let (input_col, output_col, labels) = columns.remove(0);
        Ok(Self {
            uid: uid.unwrap_or_else(|| generate_ml_uid("strIdx")),
            labels,
            input_col,
            output_col,
            handle_invalid,
            others: columns,
            multi,
        })
    }

    /// Every column as `(input, output, labels)`, first column included.
    pub fn columns(&self) -> Vec<(&str, &str, &[String])> {
        std::iter::once((self.input_col.as_str(), self.output_col.as_str(), self.labels.as_slice()))
            .chain(self.others.iter().map(|(i, o, l)| (i.as_str(), o.as_str(), l.as_slice())))
            .collect()
    }

    pub fn is_multi(&self) -> bool {
        self.multi
    }

    /// Single-column model for column `index` (same uid and handleInvalid).
    pub fn column_model(&self, index: usize) -> Option<Self> {
        let (input, output, labels) = *self.columns().get(index)?;
        Some(Self {
            uid: self.uid.clone(),
            labels: labels.to_vec(),
            input_col: input.to_string(),
            output_col: output.to_string(),
            handle_invalid: self.handle_invalid,
            others: Vec::new(),
            multi: false,
        })
    }

    pub fn with_handle_invalid(mut self, handle_invalid: StringIndexerHandleInvalid) -> Self {
        self.handle_invalid = handle_invalid;
        self
    }

    pub fn labels(&self) -> &[String] {
        &self.labels
    }
    pub fn input_col(&self) -> &str {
        &self.input_col
    }
    pub fn output_col(&self) -> &str {
        &self.output_col
    }
    pub fn handle_invalid(&self) -> StringIndexerHandleInvalid {
        self.handle_invalid
    }

    /// Transform nullable strings to Spark-compatible zero-based `DoubleType` indexes.
    /// In `Skip` mode invalid rows are omitted, so output length may be shorter than input.
    /// In `Keep` mode the final index is `labels.len()` (the metadata label is `__unknown`).
    pub fn transform(&self, values: &[Option<String>]) -> Result<Vec<f64>, StringIndexerError> {
        let indices: HashMap<&str, usize> = self
            .labels
            .iter()
            .enumerate()
            .map(|(index, label)| (label.as_str(), index))
            .collect();
        let mut output = Vec::with_capacity(values.len());
        for (row, value) in values.iter().enumerate() {
            let index = value
                .as_deref()
                .and_then(|label| indices.get(label).copied());
            let index = match (index, value, self.handle_invalid) {
                (Some(index), _, _) => Some(index),
                (None, _, StringIndexerHandleInvalid::Keep) => Some(self.labels.len()),
                (None, _, StringIndexerHandleInvalid::Skip) => None,
                (None, value, StringIndexerHandleInvalid::Error) => {
                    return Err(StringIndexerError::InvalidValue {
                        row,
                        value: value.clone(),
                    });
                }
            };
            if let Some(index) = index {
                output.push(index as f64);
            }
        }
        Ok(output)
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    fn handle_invalid_name(&self) -> &'static str {
        match self.handle_invalid {
            StringIndexerHandleInvalid::Error => "error",
            StringIndexerHandleInvalid::Skip => "skip",
            StringIndexerHandleInvalid::Keep => "keep",
        }
    }

    /// Write this model in Spark 4.3.0's layout: `metadata/part-*.txt`
    /// (one JSON line) and `data/part-*.parquet` with a single
    /// `labelsArray: array<array<string>>` row.
    pub fn save(&self, path: impl AsRef<Path>) -> Result<(), StringIndexerError> {
        let root = path.as_ref();
        let metadata_dir = root.join("metadata");
        let data_dir = root.join("data");
        std::fs::create_dir_all(&metadata_dir)
            .map_err(|error| persistence_error("create metadata dir", error))?;
        std::fs::create_dir_all(&data_dir)
            .map_err(|error| persistence_error("create data dir", error))?;

        let mut param_map = serde_json::Map::new();
        let columns = self.columns();
        if self.multi {
            param_map.insert("inputCols".to_string(), serde_json::json!(columns.iter().map(|c| c.0).collect::<Vec<_>>()));
            param_map.insert("outputCols".to_string(), serde_json::json!(columns.iter().map(|c| c.1).collect::<Vec<_>>()));
        } else {
            param_map.insert(
                "inputCol".to_string(),
                serde_json::Value::String(self.input_col.clone()),
            );
            param_map.insert(
                "outputCol".to_string(),
                serde_json::Value::String(self.output_col.clone()),
            );
        }
        if self.handle_invalid != StringIndexerHandleInvalid::Error {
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
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(format!("{}__output", self.uid)),
        );
        default_map.insert(
            "stringOrderType".to_string(),
            serde_json::Value::String("frequencyDesc".to_string()),
        );
        let timestamp_millis = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_millis() as u64)
            .unwrap_or(0);
        let metadata = serde_json::json!({
            "class": "org.apache.spark.ml.feature.StringIndexerModel",
            "timestamp": timestamp_millis,
            "sparkVersion": "4.3.0",
            "uid": self.uid,
            "paramMap": param_map,
            "defaultParamMap": default_map,
        });
        let metadata_path =
            metadata_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.txt");
        std::fs::write(&metadata_path, format!("{}\n", metadata.to_string()))
            .map_err(|error| persistence_error("write metadata", error))?;
        std::fs::write(metadata_dir.join("_SUCCESS"), [])
            .map_err(|error| persistence_error("write metadata _SUCCESS", error))?;

        let inner_field = Field::new(
            "element",
            DataType::List(Arc::new(Field::new("element", DataType::Utf8, true))),
            true,
        );
        let mut schema_metadata = std::collections::HashMap::new();
        schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
        schema_metadata.insert(
            "org.apache.spark.sql.parquet.row.metadata".to_string(),
            "{\"type\":\"struct\",\"fields\":[{\"name\":\"labelsArray\",\"type\":{\"type\":\"array\",\"elementType\":{\"type\":\"array\",\"elementType\":\"string\",\"containsNull\":true},\"containsNull\":true},\"nullable\":true,\"metadata\":{}}]}".to_string(),
        );
        let row_metadata_json = schema_metadata
            .get("org.apache.spark.sql.parquet.row.metadata")
            .cloned()
            .unwrap_or_default();
        let schema = Schema::new_with_metadata(
            vec![Field::new(
                "labelsArray",
                DataType::List(Arc::new(inner_field.clone())),
                true,
            )],
            schema_metadata,
        );
        let inner_offsets =
            arrow::buffer::OffsetBuffer::from_lengths(columns.iter().map(|c| c.2.len()));
        let inner_array = ListArray::new(
            Arc::new(Field::new("element", DataType::Utf8, true)),
            inner_offsets,
            Arc::new(StringArray::from(
                columns
                    .iter()
                    .flat_map(|c| c.2.iter().map(|label| Some(label.as_str())))
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            None,
        );
        let outer_offsets = arrow::buffer::OffsetBuffer::from_lengths([columns.len()]);
        let outer_field = Arc::new(Field::new(
            "element",
            DataType::List(Arc::new(Field::new("element", DataType::Utf8, true))),
            true,
        ));
        let outer_array = ListArray::new(
            outer_field,
            outer_offsets,
            Arc::new(inner_array) as ArrayRef,
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![Arc::new(outer_array) as ArrayRef],
        )
        .map_err(|error| persistence_error("build data batch", error))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|error| persistence_error("create data file", error))?;
        let writer_properties = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![
                parquet::file::metadata::KeyValue::new(
                    "org.apache.spark.version".to_string(),
                    Some("4.3.0".to_string()),
                ),
                parquet::file::metadata::KeyValue::new(
                    "org.apache.spark.sql.parquet.row.metadata".to_string(),
                    Some(row_metadata_json),
                ),
            ]))
            .build();
        let mut writer = ArrowWriter::try_new(file, Arc::new(schema), Some(writer_properties))
            .map_err(|error| persistence_error("create parquet writer", error))?;
        writer
            .write(&batch)
            .map_err(|error| persistence_error("write parquet", error))?;
        writer
            .close()
            .map_err(|error| persistence_error("close parquet writer", error))?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|error| persistence_error("write data _SUCCESS", error))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<Path>) -> Result<Self, StringIndexerError> {
        let root = path.as_ref();
        let metadata_dir = root.join("metadata");
        let mut metadata_files: Vec<_> = std::fs::read_dir(&metadata_dir)
            .map_err(|error| persistence_error("read metadata dir", error))?
            .filter_map(|entry| entry.ok())
            .map(|entry| entry.path())
            .filter(|path| {
                path.extension().is_some_and(|ext| ext == "txt")
                    && path
                        .file_name()
                        .is_some_and(|name| name.to_string_lossy().starts_with("part-"))
            })
            .collect();
        metadata_files.sort();
        let metadata_path = metadata_files
            .first()
            .ok_or_else(|| persistence_error("load", "no metadata part file found"))?;
        let metadata_text = std::fs::read_to_string(metadata_path)
            .map_err(|error| persistence_error("read metadata", error))?;
        let first_line = metadata_text
            .lines()
            .find(|line| !line.trim().is_empty())
            .ok_or_else(|| persistence_error("load", "empty metadata"))?;
        let metadata: serde_json::Value = serde_json::from_str(first_line)
            .map_err(|error| persistence_error("parse metadata", error))?;
        if metadata.get("class").and_then(|c| c.as_str())
            != Some("org.apache.spark.ml.feature.StringIndexerModel")
        {
            return Err(persistence_error(
                "load",
                format!("unexpected model class in {}", metadata_path.display()),
            ));
        }
        let param = |key: &str| {
            metadata
                .get("paramMap")
                .and_then(|map| map.get(key))
                .or_else(|| metadata.get("defaultParamMap").and_then(|map| map.get(key)))
                .and_then(|value| value.as_str())
                .map(str::to_owned)
        };
        let uid = metadata
            .get("uid")
            .and_then(|value| value.as_str())
            .map(str::to_owned)
            .unwrap_or_else(|| generate_ml_uid("StringIndexer"));
        let list_param = |key: &str| -> Option<Vec<String>> {
            metadata
                .get("paramMap")
                .and_then(|map| map.get(key))
                .and_then(|value| value.as_array())
                .map(|items| items.iter().filter_map(|v| v.as_str().map(str::to_owned)).collect())
        };
        let multi_cols = list_param("inputCols").zip(list_param("outputCols"));
        let (input_col, output_col) = match &multi_cols {
            Some((inputs, outputs)) if !inputs.is_empty() && inputs.len() == outputs.len() => {
                (inputs[0].clone(), outputs[0].clone())
            }
            _ => (
                param("inputCol").ok_or_else(|| persistence_error("load", "missing inputCol param"))?,
                param("outputCol").unwrap_or_else(|| format!("{uid}__output")),
            ),
        };
        let handle_invalid = match param("handleInvalid").as_deref() {
            Some("skip") => StringIndexerHandleInvalid::Skip,
            Some("keep") => StringIndexerHandleInvalid::Keep,
            _ => StringIndexerHandleInvalid::Error,
        };

        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|error| persistence_error("read data dir", error))?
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
            .ok_or_else(|| persistence_error("load", "no data part file found"))?;
        let file = std::fs::File::open(data_path)
            .map_err(|error| persistence_error("open data file", error))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|error| persistence_error("open parquet", error))?;
        let mut labels: Option<Vec<Vec<String>>> = None;
        for batch in reader
            .build()
            .map_err(|error| persistence_error("build parquet reader", error))?
        {
            let batch = batch.map_err(|error| persistence_error("read parquet", error))?;
            if batch.num_rows() == 0 {
                continue;
            }
            let column = batch.column(0);
            let outer = column
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| persistence_error("load", "labelsArray is not a list column"))?;
            if outer.is_null(0) {
                return Err(persistence_error("load", "labelsArray row is null"));
            }
            let inner = outer.value(0);
            let label_lists = inner
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| persistence_error("load", "labelsArray element is not a list"))?;
            let mut all = Vec::with_capacity(label_lists.len());
            for column in 0..label_lists.len() {
                let strings = label_lists
                    .value(column)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .cloned()
                    .ok_or_else(|| persistence_error("load", "labels are not strings"))?;
                let mut row_labels = Vec::with_capacity(strings.len());
                for index in 0..strings.len() {
                    if strings.is_null(index) {
                        return Err(persistence_error("load", "label is null"));
                    }
                    row_labels.push(strings.value(index).to_owned());
                }
                all.push(row_labels);
            }
            labels = Some(all);
            break;
        }
        let mut labels = labels.ok_or_else(|| persistence_error("load", "no data rows"))?.into_iter();
        let first = labels.next().ok_or_else(|| persistence_error("load", "labelsArray is empty"))?;
        let others = match &multi_cols {
            Some((inputs, outputs)) => inputs
                .iter()
                .zip(outputs)
                .skip(1)
                .zip(labels)
                .map(|((i, o), l)| (i.clone(), o.clone(), l))
                .collect(),
            None => Vec::new(),
        };
        Ok(Self {
            uid,
            labels: first,
            input_col,
            output_col,
            handle_invalid,
            others,
            multi: multi_cols.is_some(),
        })
    }

    /// Spark appends this label to output nominal metadata in `keep` mode.
    pub fn output_labels(&self) -> Vec<String> {
        let mut labels = self.labels.clone();
        if self.handle_invalid == StringIndexerHandleInvalid::Keep {
            labels.push("__unknown".to_owned());
        }
        labels
    }
}

fn validate_columns(input_col: &str, output_col: &str) -> Result<(), StringIndexerError> {
    if input_col.is_empty() {
        return Err(StringIndexerError::EmptyColumnName("input"));
    }
    if output_col.is_empty() {
        return Err(StringIndexerError::EmptyColumnName("output"));
    }
    if input_col == output_col {
        return Err(StringIndexerError::SameInputOutputColumn);
    }
    Ok(())
}
