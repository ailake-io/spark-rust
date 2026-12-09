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
        if (self.min_df >= 1.0 && self.max_df >= 1.0) || (self.min_df < 1.0 && self.max_df < 1.0) {
            if self.max_df < self.min_df {
                return Err(CountVectorizerError::MaxDfLessThanMinDf {
                    min_df: self.min_df,
                    max_df: self.max_df,
                });
            }
        }

        let document_count = documents.len() as f64;
        let min_df = if self.min_df < 1.0 {
            self.min_df * document_count
        } else {
            self.min_df
        };
        let max_df = if self.max_df < 1.0 {
            self.max_df * document_count
        } else {
            self.max_df
        };
        if max_df < min_df {
            return Err(CountVectorizerError::MaxDfLessThanMinDf { min_df, max_df });
        }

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

    /// Counts vocabulary terms in one document and returns Spark's sparse
    /// vector representation. `minTF` is measured against all document tokens,
    /// including tokens outside the fitted vocabulary, when less than one.
    pub fn transform(&self, document: &[String]) -> Result<MlVector, CountVectorizerError> {
        let vocabulary_size = self.vocabulary.len();
        let word_to_index = self
            .vocabulary
            .iter()
            .enumerate()
            .map(|(index, word)| (word.as_str(), index))
            .collect::<HashMap<_, _>>();
        let mut counts = HashMap::<usize, u64>::new();
        for token in document {
            if let Some(&index) = word_to_index.get(token.as_str()) {
                let count = counts.entry(index).or_default();
                *count = count
                    .checked_add(1)
                    .ok_or(CountVectorizerError::CountOverflow)?;
            }
        }
        let token_count = document.len() as f64;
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
