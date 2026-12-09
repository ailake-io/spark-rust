//! Local Rust core for Spark ML `IDF` and `IDFModel`.
//!
//! Fits inverse document frequencies over dense or sparse term-frequency
//! vectors. DataFrame integration, schema metadata, distributed fitting, and
//! Spark persistence are outside this local API.

use std::fmt;

use crate::{MlVector, SparseVector, VectorError};

/// Local IDF estimator configuration.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IDF {
    min_doc_freq: i32,
}

/// Fitted inverse document frequency data.
#[derive(Clone, Debug, PartialEq)]
pub struct IDFModel {
    idf: Vec<f64>,
    doc_freq: Vec<u64>,
    num_docs: u64,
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
    TransformDimensionMismatch {
        expected: usize,
        actual: usize,
    },
    CountOverflow,
    Vector(VectorError),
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
            Self::TransformDimensionMismatch { expected, actual } => write!(
                f,
                "IDF transform vector has size {actual}, expected {expected}"
            ),
            Self::CountOverflow => write!(f, "IDF document frequency count overflowed"),
            Self::Vector(error) => write!(f, "IDF vector operation failed: {error}"),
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
        let mut idf = vec![0.0; size];
        let mut filtered_doc_freq = vec![0; size];
        for (index, &frequency) in doc_freq.iter().enumerate() {
            if frequency >= self.min_doc_freq as u64 {
                idf[index] = (((num_docs as f64) + 1.0) / ((frequency as f64) + 1.0)).ln();
                filtered_doc_freq[index] = frequency;
            }
        }

        Ok(IDFModel {
            idf,
            doc_freq: filtered_doc_freq,
            num_docs,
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

    /// Applies the fitted weights, preserving the dense/sparse input form.
    pub fn transform(&self, vector: &MlVector) -> Result<MlVector, IDFError> {
        let actual = vector.size();
        if actual != self.idf.len() {
            return Err(IDFError::TransformDimensionMismatch {
                expected: self.idf.len(),
                actual,
            });
        }
        match vector {
            MlVector::Dense(values) => Ok(MlVector::Dense(
                values
                    .iter()
                    .zip(&self.idf)
                    .map(|(value, weight)| value * weight)
                    .collect(),
            )),
            MlVector::Sparse(vector) => {
                let weights = &self.idf;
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
