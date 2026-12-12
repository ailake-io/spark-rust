//! Local Word2Vec core for Spark MLlib / spark.ml.
//!
//! This implementation follows Spark's skip-gram with hierarchical softmax
//! and supports deterministic, single-process training. It does not implement
//! Spark's RDD partition/reduction scheme, Spark's exact XORShift stream, SQL
//! schema/metadata handling, distributed aggregation, or Spark persistence.
//! Each local training matrix is limited to 32M `f32` elements to bound peak
//! memory; this practical local limit is lower than Spark's integer-index cap.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::fmt;

const MAX_LOCAL_VECTOR_FLOATS: usize = 32 * 1024 * 1024;

/// Local Word2Vec training configuration with Spark 4.3.0 defaults.
#[derive(Clone, Debug, PartialEq)]
pub struct Word2Vec {
    vector_size: usize,
    window_size: usize,
    min_count: usize,
    max_sentence_length: usize,
    num_iterations: usize,
    step_size: f64,
    seed: u64,
}

/// Trained word vectors, ordered by descending corpus frequency then token.
#[derive(Clone, Debug, PartialEq)]
pub struct Word2VecModel {
    uid: String,
    input_col: String,
    output_col: String,
    words: Vec<String>,
    vectors: Vec<Vec<f32>>,
    word_indices: HashMap<String, usize>,
    vector_size: usize,
}

/// Configuration, training, and model query errors.
#[derive(Clone, Debug, PartialEq)]
pub enum Word2VecError {
    InvalidParameter {
        name: &'static str,
        value: String,
    },
    EmptyVocabulary,
    ModelTooLarge {
        vocabulary: usize,
        vector_size: usize,
    },
    UnknownWord(String),
    InvalidVectorSize {
        expected: usize,
        actual: usize,
    },
    Persistence(String),
}

impl fmt::Display for Word2VecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidParameter { name, value } => {
                write!(f, "Word2Vec {name} is invalid: {value}")
            }
            Self::EmptyVocabulary => write!(
                f,
                "Word2Vec vocabulary is empty; lower minCount or provide more frequent tokens"
            ),
            Self::ModelTooLarge {
                vocabulary,
                vector_size,
            } => write!(
                f,
                "Word2Vec model is too large: vocabulary {vocabulary} x vectorSize {vector_size}"
            ),
            Self::UnknownWord(word) => write!(f, "Word2Vec word {word:?} is not in vocabulary"),
            Self::InvalidVectorSize { expected, actual } => write!(
                f,
                "Word2Vec query vector has size {actual}; expected {expected}"
            ),
            Self::Persistence(detail) => write!(f, "Word2Vec persistence failed: {detail}"),
        }
    }
}

impl std::error::Error for Word2VecError {}

impl Default for Word2Vec {
    fn default() -> Self {
        Self {
            vector_size: 100,
            window_size: 5,
            min_count: 5,
            max_sentence_length: 1000,
            num_iterations: 1,
            step_size: 0.025,
            seed: 0,
        }
    }
}

impl Word2Vec {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_vector_size(mut self, value: usize) -> Result<Self, Word2VecError> {
        self.vector_size = positive("vectorSize", value)?;
        Ok(self)
    }

    pub fn with_window_size(mut self, value: usize) -> Result<Self, Word2VecError> {
        self.window_size = positive("windowSize", value)?;
        if value > isize::MAX as usize {
            return Err(Word2VecError::InvalidParameter {
                name: "windowSize",
                value: value.to_string(),
            });
        }
        Ok(self)
    }

    pub fn with_min_count(mut self, value: usize) -> Self {
        self.min_count = value;
        self
    }

    pub fn with_max_sentence_length(mut self, value: usize) -> Result<Self, Word2VecError> {
        self.max_sentence_length = positive("maxSentenceLength", value)?;
        Ok(self)
    }

    pub fn with_num_iterations(mut self, value: usize) -> Self {
        self.num_iterations = value;
        self
    }

    pub fn with_step_size(mut self, value: f64) -> Result<Self, Word2VecError> {
        if !value.is_finite() || value <= 0.0 {
            return Err(Word2VecError::InvalidParameter {
                name: "stepSize",
                value: value.to_string(),
            });
        }
        self.step_size = value;
        Ok(self)
    }

    pub fn with_seed(mut self, value: u64) -> Self {
        self.seed = value;
        self
    }

    pub fn vector_size(&self) -> usize {
        self.vector_size
    }
    pub fn window_size(&self) -> usize {
        self.window_size
    }
    pub fn min_count(&self) -> usize {
        self.min_count
    }
    pub fn max_sentence_length(&self) -> usize {
        self.max_sentence_length
    }
    pub fn num_iterations(&self) -> usize {
        self.num_iterations
    }
    pub fn step_size(&self) -> f64 {
        self.step_size
    }
    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// Fits a local corpus of tokenized sentences.
    pub fn fit(&self, sentences: &[Vec<String>]) -> Result<Word2VecModel, Word2VecError> {
        let mut frequencies = HashMap::<String, u64>::new();
        for sentence in sentences {
            for token in sentence {
                *frequencies.entry(token.clone()).or_default() += 1;
            }
        }
        let mut words: Vec<(String, u64)> = frequencies
            .into_iter()
            .filter(|(_, count)| *count >= self.min_count as u64)
            .collect();
        words.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        if words.is_empty() {
            return Err(Word2VecError::EmptyVocabulary);
        }
        let vocabulary_size = words.len();
        if vocabulary_size
            .checked_mul(self.vector_size)
            .is_none_or(|size| size >= i32::MAX as usize || size > MAX_LOCAL_VECTOR_FLOATS)
        {
            return Err(Word2VecError::ModelTooLarge {
                vocabulary: vocabulary_size,
                vector_size: self.vector_size,
            });
        }
        let retained_frequencies: Vec<u64> = words.iter().map(|(_, count)| *count).collect();
        let words: Vec<String> = words.into_iter().map(|(word, _)| word).collect();
        let word_indices: HashMap<String, usize> = words
            .iter()
            .enumerate()
            .map(|(index, word)| (word.clone(), index))
            .collect();
        let encoded_sentences =
            encode_sentences(sentences, &word_indices, self.max_sentence_length);
        let tree = HuffmanTree::new(&retained_frequencies);
        let mut random = SplitMix64::new(self.seed);
        let scale = self.vector_size as f32;
        let mut input_vectors = (0..vocabulary_size)
            .map(|_| {
                (0..self.vector_size)
                    .map(|_| (random.next_f32() - 0.5) / scale)
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let mut output_vectors =
            vec![vec![0.0_f32; self.vector_size]; vocabulary_size.saturating_sub(1)];
        let total_words: usize = encoded_sentences.iter().map(Vec::len).sum();
        for iteration in 0..self.num_iterations {
            let mut processed = 0_usize;
            for sentence in &encoded_sentences {
                for position in 0..sentence.len() {
                    let remaining_fraction = if total_words == 0 {
                        0.0
                    } else {
                        (iteration as f64 * total_words as f64 + processed as f64)
                            / (self.num_iterations.max(1) as f64 * total_words as f64)
                    };
                    let alpha = (self.step_size * (1.0 - remaining_fraction.max(0.0)))
                        .max(self.step_size * 0.0001) as f32;
                    let word = sentence[position];
                    let shrink = random.next_usize(self.window_size);
                    for offset in -(self.window_size as isize)..=(self.window_size as isize) {
                        if offset == 0 || offset.unsigned_abs() > self.window_size - shrink {
                            continue;
                        }
                        let context_position = position as isize + offset;
                        if !(0..sentence.len() as isize).contains(&context_position) {
                            continue;
                        }
                        let context = sentence[context_position as usize];
                        let mut error = vec![0.0_f32; self.vector_size];
                        for &(node, code) in &tree.paths[word] {
                            let dot = dot_product(&input_vectors[context], &output_vectors[node]);
                            if !(-6.0..6.0).contains(&dot) {
                                continue;
                            }
                            let sigmoid = 1.0 / (1.0 + (-dot).exp());
                            let gradient = (1.0 - code as f32 - sigmoid) * alpha;
                            for (dimension, value) in error.iter_mut().enumerate() {
                                *value += gradient * output_vectors[node][dimension];
                            }
                            for dimension in 0..self.vector_size {
                                output_vectors[node][dimension] +=
                                    gradient * input_vectors[context][dimension];
                            }
                        }
                        for (value, delta) in input_vectors[context].iter_mut().zip(error) {
                            *value += delta;
                        }
                    }
                    processed += 1;
                }
            }
        }
        // `tree` owns only path indices and is dropped here; final vectors are
        // the input-side syn0 vectors, as in Spark's mllib Word2VecModel.
        let _ = tree;
        Ok(Word2VecModel {
            uid: crate::string_indexer::generate_ml_uid("Word2Vec"),
            input_col: "sentence".to_string(),
            output_col: "features".to_string(),
            words,
            vectors: input_vectors,
            word_indices,
            vector_size: self.vector_size,
        })
    }
}

impl Word2VecModel {
    pub fn vector_size(&self) -> usize {
        self.vector_size
    }
    pub fn vocabulary_size(&self) -> usize {
        self.words.len()
    }
    pub fn vocabulary(&self) -> &[String] {
        &self.words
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

    pub fn with_columns(
        mut self,
        input_col: impl Into<String>,
        output_col: impl Into<String>,
    ) -> Self {
        self.input_col = input_col.into();
        self.output_col = output_col.into();
        self
    }

    /// Write in Spark 4.3.0's `Word2VecModel` layout: `(word string,
    /// vector array<float>)` rows in the data parquet.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), Word2VecError> {
        use arrow::array::{ArrayRef, Float32Array, ListArray, StringArray};
        use arrow::buffer::{OffsetBuffer, ScalarBuffer};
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
        param_map.insert(
            "vectorSize".to_string(),
            serde_json::json!(self.vector_size as i64),
        );
        let mut default_map = serde_json::Map::new();
        default_map.insert("maxIter".to_string(), serde_json::json!(1_i64));
        default_map.insert("maxSentenceLength".to_string(), serde_json::json!(1000_i64));
        default_map.insert("minCount".to_string(), serde_json::json!(5_i64));
        default_map.insert("numPartitions".to_string(), serde_json::json!(1_i64));
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        default_map.insert("seed".to_string(), serde_json::json!(0_i64));
        default_map.insert("stepSize".to_string(), serde_json::json!(0.025_f64));
        default_map.insert("vectorSize".to_string(), serde_json::json!(100_i64));
        default_map.insert("windowSize".to_string(), serde_json::json!(5_i64));
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.feature.Word2VecModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(Word2VecError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| Word2VecError::Persistence(format!("create data dir: {e}")))?;
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {"name": "word", "type": "string", "nullable": true, "metadata": {}},
                {"name": "vector", "type": {"type": "array", "elementType": "float", "containsNull": false}, "nullable": true, "metadata": {}}
            ]
        });
        let mut schema_metadata = std::collections::HashMap::new();
        schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
        schema_metadata.insert(
            "org.apache.spark.sql.parquet.row.metadata".to_string(),
            row_metadata.to_string(),
        );
        let schema = Schema::new_with_metadata(
            vec![
                Field::new("word", DataType::Utf8, true),
                Field::new(
                    "vector",
                    DataType::List(Arc::new(Field::new("element", DataType::Float32, false))),
                    true,
                ),
            ],
            schema_metadata,
        );
        let mut flat: Vec<f32> = Vec::new();
        let mut offsets: Vec<i32> = vec![0];
        for values in &self.vectors {
            flat.extend_from_slice(values);
            offsets.push(flat.len() as i32);
        }
        let vectors = ListArray::new(
            Arc::new(Field::new("element", DataType::Float32, false)),
            OffsetBuffer::new(ScalarBuffer::new(offsets.into(), 0, self.vectors.len() + 1)),
            Arc::new(Float32Array::from(flat)) as ArrayRef,
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(StringArray::from(self.words.clone())) as ArrayRef,
                Arc::new(vectors) as ArrayRef,
            ],
        )
        .map_err(|e| Word2VecError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| Word2VecError::Persistence(format!("create data file: {e}")))?;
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
            .map_err(|e| Word2VecError::Persistence(format!("create parquet writer: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| Word2VecError::Persistence(format!("write parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| Word2VecError::Persistence(format!("close parquet writer: {e}")))?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| Word2VecError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, Word2VecError> {
        use arrow::array::{Array, Float32Array, ListArray, StringArray};

        let root = path.as_ref();
        let (uid, params) =
            crate::spark_ml_read_metadata(root, "org.apache.spark.ml.feature.Word2VecModel")
                .map_err(Word2VecError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| Word2VecError::Persistence(format!("read data dir: {e}")))?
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
        if data_files.is_empty() {
            return Err(Word2VecError::Persistence(
                "no data part file found".to_string(),
            ));
        }
        let mut words: Vec<String> = Vec::new();
        let mut vectors: Vec<Vec<f32>> = Vec::new();
        for data_path in &data_files {
            let file = std::fs::File::open(data_path)
                .map_err(|e| Word2VecError::Persistence(format!("open data file: {e}")))?;
            let reader =
                parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
                    .map_err(|e| Word2VecError::Persistence(format!("open parquet: {e}")))?;
            for batch in reader
                .build()
                .map_err(|e| Word2VecError::Persistence(format!("build parquet reader: {e}")))?
            {
                let batch =
                    batch.map_err(|e| Word2VecError::Persistence(format!("read parquet: {e}")))?;
                let word_index = batch
                    .schema()
                    .index_of("word")
                    .map_err(|e| Word2VecError::Persistence(format!("missing word column: {e}")))?;
                let words_array = batch
                    .column(word_index)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| {
                        Word2VecError::Persistence("word column is not a string array".to_string())
                    })?;
                let vector_index = batch.schema().index_of("vector").map_err(|e| {
                    Word2VecError::Persistence(format!("missing vector column: {e}"))
                })?;
                let vectors_list = batch
                    .column(vector_index)
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| {
                        Word2VecError::Persistence("vector column is not a list".to_string())
                    })?;
                for row in 0..batch.num_rows() {
                    words.push(words_array.value(row).to_string());
                    let values_array = vectors_list.value(row);
                    vectors.push(
                        values_array
                            .as_any()
                            .downcast_ref::<Float32Array>()
                            .ok_or_else(|| {
                                Word2VecError::Persistence(
                                    "vector entries are not Float32".to_string(),
                                )
                            })?
                            .values()
                            .to_vec(),
                    );
                }
            }
        }
        let vector_size = params
            .get("vectorSize")
            .and_then(|v| v.as_i64())
            .map(|v| v.max(0) as usize)
            .filter(|v| *v > 0)
            .unwrap_or_else(|| vectors.first().map(|v| v.len()).unwrap_or(0));
        let word_indices = words
            .iter()
            .enumerate()
            .map(|(index, word)| (word.clone(), index))
            .collect();
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("Word2Vec")
            } else {
                uid
            },
            input_col: text("inputCol").unwrap_or_else(|| "sentence".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "features".to_string()),
            words,
            vectors,
            word_indices,
            vector_size,
        })
    }

    pub fn transform_word(&self, word: &str) -> Result<Vec<f64>, Word2VecError> {
        let index = self
            .word_indices
            .get(word)
            .copied()
            .ok_or_else(|| Word2VecError::UnknownWord(word.to_owned()))?;
        Ok(self.vectors[index]
            .iter()
            .map(|&value| value as f64)
            .collect())
    }

    /// Averages known token vectors, dividing by the full sentence length as Spark does.
    pub fn transform(&self, sentence: &[String]) -> Vec<f64> {
        let mut result = vec![0.0_f64; self.vector_size];
        if sentence.is_empty() {
            return result;
        }
        for token in sentence {
            if let Some(&index) = self.word_indices.get(token) {
                for (sum, &value) in result.iter_mut().zip(&self.vectors[index]) {
                    *sum += value as f64;
                }
            }
        }
        let count = sentence.len() as f64;
        result.iter_mut().for_each(|value| *value /= count);
        result
    }

    pub fn find_synonyms(
        &self,
        word: &str,
        count: usize,
    ) -> Result<Vec<(String, f64)>, Word2VecError> {
        if count == 0 {
            return Err(Word2VecError::InvalidParameter {
                name: "num",
                value: count.to_string(),
            });
        }
        let query = self
            .word_indices
            .get(word)
            .copied()
            .ok_or_else(|| Word2VecError::UnknownWord(word.to_owned()))?;
        let values: Vec<f64> = self.vectors[query].iter().map(|&x| x as f64).collect();
        Ok(self
            .find_synonyms_vector(&values, count.saturating_add(1))?
            .into_iter()
            .filter(|(candidate, _)| candidate != word)
            .take(count)
            .collect())
    }

    pub fn find_synonyms_vector(
        &self,
        vector: &[f64],
        count: usize,
    ) -> Result<Vec<(String, f64)>, Word2VecError> {
        if count == 0 {
            return Err(Word2VecError::InvalidParameter {
                name: "num",
                value: count.to_string(),
            });
        }
        if vector.len() != self.vector_size {
            return Err(Word2VecError::InvalidVectorSize {
                expected: self.vector_size,
                actual: vector.len(),
            });
        }
        let query_norm = vector.iter().map(|x| x * x).sum::<f64>().sqrt();
        let mut ranked = self
            .words
            .iter()
            .enumerate()
            .map(|(index, word)| {
                let candidate = &self.vectors[index];
                let denominator = query_norm * norm(candidate);
                let similarity = if denominator == 0.0 {
                    0.0
                } else {
                    vector
                        .iter()
                        .zip(candidate)
                        .map(|(a, b)| a * f64::from(*b))
                        .sum::<f64>()
                        / denominator
                };
                (word.clone(), similarity)
            })
            .collect::<Vec<_>>();
        ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        ranked.truncate(count.min(ranked.len()));
        Ok(ranked)
    }
}

fn positive(name: &'static str, value: usize) -> Result<usize, Word2VecError> {
    if value == 0 {
        Err(Word2VecError::InvalidParameter {
            name,
            value: value.to_string(),
        })
    } else {
        Ok(value)
    }
}

fn encode_sentences(
    sentences: &[Vec<String>],
    indices: &HashMap<String, usize>,
    max_sentence_length: usize,
) -> Vec<Vec<usize>> {
    let mut encoded = Vec::new();
    for sentence in sentences {
        let mut current = Vec::new();
        for token in sentence {
            if let Some(&index) = indices.get(token) {
                current.push(index);
                if current.len() == max_sentence_length {
                    encoded.push(std::mem::take(&mut current));
                }
            }
        }
        if !current.is_empty() {
            encoded.push(current);
        }
    }
    encoded
}

struct HuffmanTree {
    paths: Vec<Vec<(usize, u8)>>,
}

impl HuffmanTree {
    fn new(frequencies: &[u64]) -> Self {
        if frequencies.len() <= 1 {
            return Self {
                paths: vec![Vec::new(); frequencies.len()],
            };
        }
        let leaves = frequencies.len();
        let mut heap = BinaryHeap::new();
        for (index, &frequency) in frequencies.iter().enumerate() {
            heap.push(Reverse((frequency, index)));
        }
        let mut parents = vec![None; leaves * 2 - 1];
        let mut branches = vec![0_u8; leaves * 2 - 1];
        let mut next_node = leaves;
        while heap.len() > 1 {
            let Reverse((left_weight, left)) = heap.pop().expect("heap has at least two nodes");
            let Reverse((right_weight, right)) = heap.pop().expect("heap has at least two nodes");
            parents[left] = Some(next_node);
            parents[right] = Some(next_node);
            branches[left] = 0;
            branches[right] = 1;
            heap.push(Reverse((
                left_weight.saturating_add(right_weight),
                next_node,
            )));
            next_node += 1;
        }
        let mut paths = Vec::with_capacity(leaves);
        for leaf in 0..leaves {
            let mut path = Vec::new();
            let mut node = leaf;
            while let Some(parent) = parents[node] {
                path.push((parent - leaves, branches[node]));
                node = parent;
            }
            path.reverse();
            paths.push(path);
        }
        Self { paths }
    }
}

fn dot_product(left: &[f32], right: &[f32]) -> f32 {
    left.iter().zip(right).map(|(a, b)| a * b).sum()
}

fn norm(vector: &[f32]) -> f64 {
    dot_product(vector, vector).sqrt() as f64
}

struct SplitMix64(u64);

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self(seed)
    }
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        value ^ (value >> 31)
    }
    fn next_f32(&mut self) -> f32 {
        ((self.next_u64() >> 40) as u32) as f32 / (1_u32 << 24) as f32
    }
    fn next_usize(&mut self, upper: usize) -> usize {
        if upper <= 1 {
            0
        } else {
            (self.next_u64() % upper as u64) as usize
        }
    }
}
