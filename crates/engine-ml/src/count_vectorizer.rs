//! Local Rust core for Spark ML `CountVectorizer` and `CountVectorizerModel`.
//!
//! The core fits one in-memory corpus of token arrays and transforms one
//! document into a sparse count vector. DataFrame schema, attribute metadata,
//! distributed counting, null-token behavior, and Spark persistence are outside
//! this API.

use std::collections::{HashMap, HashSet};
use std::fmt;

use crate::{MlVector, SparseVector, VectorError};

/// Local CountVectorizer configuration for one input column.
#[derive(Clone, Debug, PartialEq)]
pub struct CountVectorizer {
    input_col: String,
    output_col: String,
    vocab_size: usize,
    min_df: f64,
    max_df: f64,
    min_tf: f64,
    binary: bool,
}

/// Fitted vocabulary and per-document transformation settings.
#[derive(Clone, Debug, PartialEq)]
pub struct CountVectorizerModel {
    uid: String,
    vocabulary: Vec<String>,
    input_col: String,
    output_col: String,
    min_tf: f64,
    binary: bool,
}

/// Errors from local CountVectorizer fitting or transformation.
#[derive(Clone, Debug, PartialEq)]
pub enum CountVectorizerError {
    EmptyColumnName(&'static str),
    InvalidVocabSize(usize),
    InvalidParameter(&'static str, f64),
    MaxDfLessThanMinDf { min_df: f64, max_df: f64 },
    CountOverflow,
    IndexOverflow,
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for CountVectorizerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyColumnName(name) => write!(f, "CountVectorizer {name} must not be empty"),
            Self::InvalidVocabSize(size) => {
                write!(f, "CountVectorizer vocabSize must be positive, got {size}")
            }
            Self::InvalidParameter(name, value) => {
                write!(
                    f,
                    "CountVectorizer {name} must be non-negative, got {value}"
                )
            }
            Self::MaxDfLessThanMinDf { min_df, max_df } => {
                write!(
                    f,
                    "CountVectorizer maxDF {max_df} is less than minDF {min_df}"
                )
            }
            Self::CountOverflow => write!(f, "CountVectorizer token/document count overflowed"),
            Self::IndexOverflow => write!(f, "CountVectorizer vocabulary index exceeds INT range"),
            Self::Vector(error) => write!(f, "CountVectorizer vector creation failed: {error}"),
            Self::Persistence(detail) => {
                write!(f, "CountVectorizer persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for CountVectorizerError {}

impl From<VectorError> for CountVectorizerError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

impl Default for CountVectorizer {
    fn default() -> Self {
        Self::new("input", "features").expect("static CountVectorizer defaults are valid")
    }
}

impl CountVectorizer {
    /// Creates an estimator with Spark defaults: vocabSize 2^18, minDF 1,
    /// maxDF Long.MaxValue, minTF 1, and binary false.
    pub fn new(
        input_col: impl Into<String>,
        output_col: impl Into<String>,
    ) -> Result<Self, CountVectorizerError> {
        let input_col = input_col.into();
        let output_col = output_col.into();
        if input_col.is_empty() {
            return Err(CountVectorizerError::EmptyColumnName("inputCol"));
        }
        if output_col.is_empty() {
            return Err(CountVectorizerError::EmptyColumnName("outputCol"));
        }
        Ok(Self {
            input_col,
            output_col,
            vocab_size: 1 << 18,
            min_df: 1.0,
            max_df: i64::MAX as f64,
            min_tf: 1.0,
            binary: false,
        })
    }

    pub fn with_vocab_size(mut self, vocab_size: usize) -> Result<Self, CountVectorizerError> {
        if vocab_size == 0 || vocab_size > i32::MAX as usize {
            return Err(CountVectorizerError::InvalidVocabSize(vocab_size));
        }
        self.vocab_size = vocab_size;
        Ok(self)
    }

    pub fn with_min_df(mut self, min_df: f64) -> Result<Self, CountVectorizerError> {
        validate_non_negative("minDF", min_df)?;
        self.min_df = min_df;
        Ok(self)
    }

    pub fn with_max_df(mut self, max_df: f64) -> Result<Self, CountVectorizerError> {
        validate_non_negative("maxDF", max_df)?;
        self.max_df = max_df;
        Ok(self)
    }

    pub fn with_min_tf(mut self, min_tf: f64) -> Result<Self, CountVectorizerError> {
        validate_non_negative("minTF", min_tf)?;
        self.min_tf = min_tf;
        Ok(self)
    }

    pub fn with_binary(mut self, binary: bool) -> Self {
        self.binary = binary;
        self
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn vocab_size(&self) -> usize {
        self.vocab_size
    }

    pub fn min_df(&self) -> f64 {
        self.min_df
    }

    pub fn max_df(&self) -> f64 {
        self.max_df
    }

    pub fn min_tf(&self) -> f64 {
        self.min_tf
    }

    pub fn binary(&self) -> bool {
        self.binary
    }

    /// Fits the vocabulary over tokenized documents.
    ///
    /// Document frequency counts a term once per document; vocabulary order is
    /// corpus term frequency descending, then Unicode string order ascending.
    pub fn fit(
        &self,
        documents: &[Vec<String>],
    ) -> Result<CountVectorizerModel, CountVectorizerError> {
        let mut counts = HashMap::<String, (u64, u64)>::new();
        for document in documents {
            let mut seen = HashSet::<&str>::with_capacity(document.len());
            for token in document {
                let entry = counts.entry(token.clone()).or_default();
                entry.0 = entry
                    .0
                    .checked_add(1)
                    .ok_or(CountVectorizerError::CountOverflow)?;
                if seen.insert(token) {
                    entry.1 = entry
                        .1
                        .checked_add(1)
                        .ok_or(CountVectorizerError::CountOverflow)?;
                }
            }
        }
        let document_count =
            u64::try_from(documents.len()).map_err(|_| CountVectorizerError::CountOverflow)?;
        let counts = counts
            .into_iter()
            .map(|(term, (term_frequency, document_frequency))| {
                (term, term_frequency, document_frequency)
            })
            .collect::<Vec<_>>();
        self.fit_from_counts(document_count, &counts)
    }

    /// Fits from mergeable per-term statistics, such as distributed partial
    /// aggregations. Repeated terms are combined before Spark's `minDF`,
    /// `maxDF`, and vocabulary ordering rules are applied.
    pub fn fit_from_counts(
        &self,
        document_count: u64,
        term_counts: &[(String, u64, u64)],
    ) -> Result<CountVectorizerModel, CountVectorizerError> {
        if (self.min_df >= 1.0 && self.max_df >= 1.0) || (self.min_df < 1.0 && self.max_df < 1.0) {
            if self.max_df < self.min_df {
                return Err(CountVectorizerError::MaxDfLessThanMinDf {
                    min_df: self.min_df,
                    max_df: self.max_df,
                });
            }
        }

        let document_count_f64 = document_count as f64;
        let min_df = if self.min_df < 1.0 {
            self.min_df * document_count_f64
        } else {
            self.min_df
        };
        let max_df = if self.max_df < 1.0 {
            self.max_df * document_count_f64
        } else {
            self.max_df
        };
        if max_df < min_df {
            return Err(CountVectorizerError::MaxDfLessThanMinDf { min_df, max_df });
        }

        let mut counts = HashMap::<String, (u64, u64)>::new();
        for (term, term_frequency, document_frequency) in term_counts {
            let counts = counts.entry(term.clone()).or_default();
            counts.0 = counts
                .0
                .checked_add(*term_frequency)
                .ok_or(CountVectorizerError::CountOverflow)?;
            counts.1 = counts
                .1
                .checked_add(*document_frequency)
                .ok_or(CountVectorizerError::CountOverflow)?;
        }

        let mut terms = counts
            .into_iter()
            .filter(|(_, (_, df))| (*df as f64) >= min_df && (*df as f64) <= max_df)
            .collect::<Vec<_>>();
        terms.sort_by(
            |(left_word, (left_count, _)), (right_word, (right_count, _))| {
                right_count
                    .cmp(left_count)
                    .then_with(|| left_word.cmp(right_word))
            },
        );
        terms.truncate(self.vocab_size);
        if terms.len() > i32::MAX as usize {
            return Err(CountVectorizerError::IndexOverflow);
        }
        let vocabulary = terms.into_iter().map(|(word, _)| word).collect();

        Ok(CountVectorizerModel {
            uid: crate::string_indexer::generate_ml_uid("CountVectorizer"),
            vocabulary,
            input_col: self.input_col.clone(),
            output_col: self.output_col.clone(),
            min_tf: self.min_tf,
            binary: self.binary,
        })
    }
}

impl CountVectorizerModel {
    /// Creates a local model from an explicit vocabulary. `minTF=1` and
    /// `binary=false` match Spark defaults.
    pub fn new(vocabulary: Vec<String>) -> Result<Self, CountVectorizerError> {
        if vocabulary.len() > i32::MAX as usize {
            return Err(CountVectorizerError::IndexOverflow);
        }
        Ok(Self {
            uid: crate::string_indexer::generate_ml_uid("CountVectorizer"),
            vocabulary,
            input_col: "input".into(),
            output_col: "features".into(),
            min_tf: 1.0,
            binary: false,
        })
    }

    pub fn with_columns(
        mut self,
        input_col: impl Into<String>,
        output_col: impl Into<String>,
    ) -> Result<Self, CountVectorizerError> {
        let input_col = input_col.into();
        let output_col = output_col.into();
        if input_col.is_empty() {
            return Err(CountVectorizerError::EmptyColumnName("inputCol"));
        }
        if output_col.is_empty() {
            return Err(CountVectorizerError::EmptyColumnName("outputCol"));
        }
        self.input_col = input_col;
        self.output_col = output_col;
        Ok(self)
    }

    pub fn with_min_tf(mut self, min_tf: f64) -> Result<Self, CountVectorizerError> {
        validate_non_negative("minTF", min_tf)?;
        self.min_tf = min_tf;
        Ok(self)
    }

    pub fn with_binary(mut self, binary: bool) -> Self {
        self.binary = binary;
        self
    }

    pub fn vocabulary(&self) -> &[String] {
        &self.vocabulary
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn min_tf(&self) -> f64 {
        self.min_tf
    }

    pub fn binary(&self) -> bool {
        self.binary
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    /// Write in Spark 4.3.0's `CountVectorizerModel` layout: a single
    /// `vocabulary` array<string> column.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), CountVectorizerError> {
        use arrow::array::{ArrayRef, ListArray, StringArray};
        use arrow::buffer::{OffsetBuffer, ScalarBuffer};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;
        use std::sync::Arc;

        let root = path.as_ref();
        let default_output = format!("{}__output", self.uid);
        let mut param_map = serde_json::Map::new();
        if self.binary {
            param_map.insert("binary".to_string(), serde_json::Value::Bool(true));
        }
        param_map.insert(
            "inputCol".to_string(),
            serde_json::Value::String(self.input_col.clone()),
        );
        if self.min_tf != 1.0 {
            param_map.insert("minTF".to_string(), serde_json::json!(self.min_tf));
        }
        if self.output_col != default_output {
            param_map.insert(
                "outputCol".to_string(),
                serde_json::Value::String(self.output_col.clone()),
            );
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert("binary".to_string(), serde_json::Value::Bool(false));
        default_map.insert("maxDF".to_string(), serde_json::json!(i64::MAX as f64));
        default_map.insert("minDF".to_string(), serde_json::json!(1.0_f64));
        default_map.insert("minTF".to_string(), serde_json::json!(1.0_f64));
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        default_map.insert("vocabSize".to_string(), serde_json::json!(262144_i64));
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.feature.CountVectorizerModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(CountVectorizerError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| CountVectorizerError::Persistence(format!("create data dir: {e}")))?;
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {"name": "vocabulary", "type": {"type": "array", "elementType": "string", "containsNull": true}, "nullable": true, "metadata": {}}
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
                "vocabulary",
                DataType::List(Arc::new(Field::new("element", DataType::Utf8, true))),
                true,
            )],
            schema_metadata,
        );
        let vocabulary = ListArray::new(
            Arc::new(Field::new("element", DataType::Utf8, true)),
            OffsetBuffer::new(ScalarBuffer::new(
                vec![0_i32, self.vocabulary.len() as i32].into(),
                0,
                2,
            )),
            Arc::new(StringArray::from(self.vocabulary.clone())) as ArrayRef,
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![Arc::new(vocabulary) as ArrayRef],
        )
        .map_err(|e| CountVectorizerError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| CountVectorizerError::Persistence(format!("create data file: {e}")))?;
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
            .map_err(|e| {
                CountVectorizerError::Persistence(format!("create parquet writer: {e}"))
            })?;
        writer
            .write(&batch)
            .map_err(|e| CountVectorizerError::Persistence(format!("write parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| CountVectorizerError::Persistence(format!("close parquet writer: {e}")))?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| CountVectorizerError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, CountVectorizerError> {
        use arrow::array::{Array, ListArray, StringArray};

        let root = path.as_ref();
        let (uid, params) =
            crate::spark_ml_read_metadata(root, "org.apache.spark.ml.feature.CountVectorizerModel")
                .map_err(CountVectorizerError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| CountVectorizerError::Persistence(format!("read data dir: {e}")))?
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
            CountVectorizerError::Persistence("no data part file found".to_string())
        })?;
        let file = std::fs::File::open(data_path)
            .map_err(|e| CountVectorizerError::Persistence(format!("open data file: {e}")))?;
        let reader =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
                .map_err(|e| CountVectorizerError::Persistence(format!("open parquet: {e}")))?;
        let batch = reader
            .build()
            .map_err(|e| CountVectorizerError::Persistence(format!("build parquet reader: {e}")))?
            .next()
            .ok_or_else(|| CountVectorizerError::Persistence("no data rows".to_string()))?
            .map_err(|e| CountVectorizerError::Persistence(format!("read parquet: {e}")))?;
        if batch.num_rows() == 0 {
            return Err(CountVectorizerError::Persistence(
                "no data rows".to_string(),
            ));
        }
        let index = batch
            .schema()
            .index_of("vocabulary")
            .map_err(|e| CountVectorizerError::Persistence(format!("missing vocabulary: {e}")))?;
        let list = batch
            .column(index)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                CountVectorizerError::Persistence("vocabulary is not a list".to_string())
            })?;
        let values = list.value(0);
        let strings = values
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                CountVectorizerError::Persistence("vocabulary entries are not strings".to_string())
            })?;
        let vocabulary: Vec<String> = strings
            .iter()
            .map(|v| v.unwrap_or_default().to_string())
            .collect();
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("CountVectorizer")
            } else {
                uid
            },
            vocabulary,
            input_col: text("inputCol").unwrap_or_else(|| "input".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "features".to_string()),
            min_tf: params.get("minTF").and_then(|v| v.as_f64()).unwrap_or(1.0),
            binary: params
                .get("binary")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
        })
    }

    /// Counts vocabulary terms in one document and returns Spark's sparse
    /// vector representation. `minTF` is measured against all document tokens,
    /// including tokens outside the fitted vocabulary, when less than one.
    pub fn transform(&self, document: &[String]) -> Result<MlVector, CountVectorizerError> {
        let index = self.vocabulary.iter().enumerate().map(|(i, word)| (word.as_str(), i)).collect();
        self.transform_indexed(document.iter().map(|token| Some(token.as_str())), document.len(), &index)
    }

    /// Transform nullable-token documents, building the vocabulary index once per batch.
    /// Null tokens are unknown terms and still count toward relative minTF.
    pub fn transform_nullable_batch(&self, documents: &[Vec<Option<String>>]) -> Result<Vec<MlVector>, CountVectorizerError> {
        let index = self.vocabulary.iter().enumerate().map(|(i, word)| (word.as_str(), i)).collect();
        documents.iter().map(|document| self.transform_indexed(document.iter().map(|token| token.as_deref()), document.len(), &index)).collect()
    }

    fn transform_indexed<'a>(&self, tokens: impl Iterator<Item = Option<&'a str>>, token_count: usize, word_to_index: &HashMap<&str, usize>) -> Result<MlVector, CountVectorizerError> {
        let vocabulary_size = self.vocabulary.len();
        let mut counts = HashMap::<usize, u64>::new();
        for token in tokens.flatten() {
            if let Some(&index) = word_to_index.get(token) {
                let count = counts.entry(index).or_default();
                *count = count
                    .checked_add(1)
                    .ok_or(CountVectorizerError::CountOverflow)?;
            }
        }
        let token_count = token_count as f64;
        let effective_min_tf = if self.min_tf >= 1.0 {
            self.min_tf
        } else {
            token_count * self.min_tf
        };
        let mut entries = counts
            .into_iter()
            .filter(|(_, count)| (*count as f64) >= effective_min_tf)
            .map(|(index, count)| (index, if self.binary { 1.0 } else { count as f64 }))
            .collect::<Vec<_>>();
        entries.sort_unstable_by_key(|(index, _)| *index);
        let (indices, values): (Vec<_>, Vec<_>) = entries.into_iter().unzip();
        Ok(MlVector::Sparse(SparseVector::new(
            vocabulary_size,
            indices,
            values,
        )?))
    }
}

fn validate_non_negative(name: &'static str, value: f64) -> Result<(), CountVectorizerError> {
    if value.is_nan() || value < 0.0 {
        return Err(CountVectorizerError::InvalidParameter(name, value));
    }
    Ok(())
}
