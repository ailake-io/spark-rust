//! Local Rust core for Spark ML's `HashingTF`.
//!
//! Uses Spark 3's Murmur3 hash variant (the Spark ML default), UTF-8 hashing
//! for strings, seed 42, and non-negative modulo. Spark DataFrame schema,
//! VectorUDT metadata, null-array handling, and persistence are outside this
//! token-slice API.

use std::collections::HashMap;
use std::fmt;

use crate::{MlVector, SparseVector, VectorError};

const SPARK_HASH_SEED: i32 = 42;

/// Term types handled by Spark ML HashingTF's Murmur3 implementation.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum HashingTerm<'a> {
    Null,
    Boolean(bool),
    Byte(i8),
    Short(i16),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    String(&'a str),
}

/// Errors from local HashingTF configuration or vector creation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HashingTFError {
    InvalidNumFeatures(usize),
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for HashingTFError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidNumFeatures(size) => write!(
                f,
                "HashingTF numFeatures must be in 1..=INT_MAX, got {size}"
            ),
            Self::Vector(error) => write!(f, "HashingTF vector creation failed: {error}"),
            Self::Persistence(detail) => {
                write!(f, "HashingTF persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for HashingTFError {}

impl From<VectorError> for HashingTFError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

/// Spark ML HashingTF configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HashingTF {
    uid: String,
    num_features: usize,
    binary: bool,
    input_col: String,
    output_col: String,
}

impl HashingTF {
    /// Creates the Spark ML defaults: 2^18 features and `binary=false`.
    pub fn new() -> Self {
        Self {
            uid: crate::string_indexer::generate_ml_uid("HashingTF"),
            num_features: 1 << 18,
            binary: false,
            input_col: String::new(),
            output_col: String::new(),
        }
    }

    pub fn with_num_features(mut self, num_features: usize) -> Result<Self, HashingTFError> {
        if num_features == 0 || num_features > i32::MAX as usize {
            return Err(HashingTFError::InvalidNumFeatures(num_features));
        }
        self.num_features = num_features;
        Ok(self)
    }

    pub fn with_binary(mut self, binary: bool) -> Self {
        self.binary = binary;
        self
    }

    pub fn num_features(&self) -> usize {
        self.num_features
    }

    pub fn binary(&self) -> bool {
        self.binary
    }

    pub fn uid(&self) -> &str {
        &self.uid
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

    /// Write in Spark 4.3.0's `HashingTF` transformer layout
    /// (metadata only, no data dir).
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), HashingTFError> {
        let default_output = format!("{}__output", self.uid);
        let mut param_map = serde_json::Map::new();
        if self.binary {
            param_map.insert("binary".to_string(), serde_json::Value::Bool(true));
        }
        param_map.insert(
            "inputCol".to_string(),
            serde_json::Value::String(self.input_col.clone()),
        );
        if self.num_features != 262144 {
            param_map.insert(
                "numFeatures".to_string(),
                serde_json::json!(self.num_features as i64),
            );
        }
        if self.output_col != default_output {
            param_map.insert(
                "outputCol".to_string(),
                serde_json::Value::String(self.output_col.clone()),
            );
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert("binary".to_string(), serde_json::Value::Bool(false));
        default_map.insert("numFeatures".to_string(), serde_json::json!(262144_i64));
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        crate::spark_ml_write_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.HashingTF",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(HashingTFError::Persistence)
    }

    /// Load a transformer written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, HashingTFError> {
        let (uid, params) = crate::spark_ml_load_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.HashingTF",
        )
        .map_err(HashingTFError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("HashingTF")
            } else {
                uid
            },
            num_features: params
                .get("numFeatures")
                .and_then(|v| v.as_i64())
                .map(|v| v.max(0) as usize)
                .unwrap_or(1 << 18),
            binary: params
                .get("binary")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
            input_col: text("inputCol").unwrap_or_else(|| "words".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "featuresTF".to_string()),
        })
    }

    /// Returns Spark's non-negative feature index for a term.
    pub fn index_of(&self, term: HashingTerm<'_>) -> usize {
        (murmur3_hash(term) as i64).rem_euclid(self.num_features as i64) as usize
    }

    /// Converts one token sequence into a sparse term-frequency vector.
    /// Hash collisions are accumulated; `binary=true` makes each bucket one.
    pub fn transform(&self, terms: &[HashingTerm<'_>]) -> Result<MlVector, HashingTFError> {
        let mut counts = HashMap::<usize, f64>::new();
        for &term in terms {
            let index = self.index_of(term);
            if self.binary {
                counts.insert(index, 1.0);
            } else {
                *counts.entry(index).or_default() += 1.0;
            }
        }
        let mut entries = counts.into_iter().collect::<Vec<_>>();
        entries.sort_unstable_by_key(|(index, _)| *index);
        let (indices, values): (Vec<_>, Vec<_>) = entries.into_iter().unzip();
        Ok(MlVector::Sparse(SparseVector::new(
            self.num_features,
            indices,
            values,
        )?))
    }
}

impl Default for HashingTF {
    fn default() -> Self {
        Self::new()
    }
}

/// Spark FeatureHasher's Murmur3 x86 32-bit variant, used by spark.ml.HashingTF.
pub fn murmur3_hash(term: HashingTerm<'_>) -> i32 {
    match term {
        HashingTerm::Null => SPARK_HASH_SEED,
        HashingTerm::Boolean(value) => hash_int(i32::from(value)),
        HashingTerm::Byte(value) => hash_int(i32::from(value)),
        HashingTerm::Short(value) => hash_int(i32::from(value)),
        HashingTerm::Int(value) => hash_int(value),
        HashingTerm::Long(value) => hash_long(value),
        HashingTerm::Float(value) => {
            let bits = if value.is_nan() {
                0x7fc0_0000
            } else {
                value.to_bits()
            };
            hash_int(bits as i32)
        }
        HashingTerm::Double(value) => {
            let bits = if value.is_nan() {
                0x7ff8_0000_0000_0000
            } else {
                value.to_bits()
            };
            hash_long(bits as i64)
        }
        HashingTerm::String(value) => hash_utf8(value.as_bytes()),
    }
}

fn hash_int(value: i32) -> i32 {
    let mixed = mix_k1(value);
    let hash = mix_h1(SPARK_HASH_SEED, mixed);
    fmix(hash, 4)
}

fn hash_long(value: i64) -> i32 {
    let mut hash = mix_h1(SPARK_HASH_SEED, mix_k1(value as u32 as i32));
    hash = mix_h1(hash, mix_k1((value >> 32) as i32));
    fmix(hash, 8)
}

/// Mirrors Spark's `hashUnsafeBytes2`, including its little-endian tail bytes.
fn hash_utf8(bytes: &[u8]) -> i32 {
    let aligned_len = bytes.len() - bytes.len() % 4;
    let mut hash = SPARK_HASH_SEED;
    for chunk in bytes[..aligned_len].chunks_exact(4) {
        let word = i32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        hash = mix_h1(hash, mix_k1(word));
    }

    let mut tail = 0_i32;
    for (shift, byte) in bytes[aligned_len..].iter().enumerate() {
        tail |= i32::from(*byte) << (shift * 8);
    }
    hash ^= mix_k1(tail);
    fmix(hash, bytes.len() as i32)
}

fn mix_k1(mut value: i32) -> i32 {
    value = value.wrapping_mul(0xcc9e_2d51_u32 as i32);
    value = value.rotate_left(15);
    value.wrapping_mul(0x1b87_3593)
}

fn mix_h1(mut hash: i32, value: i32) -> i32 {
    hash ^= value;
    hash = hash.rotate_left(13);
    hash.wrapping_mul(5).wrapping_add(0xe654_6b64_u32 as i32)
}

fn fmix(mut hash: i32, length: i32) -> i32 {
    hash ^= length;
    hash ^= ((hash as u32) >> 16) as i32;
    hash = hash.wrapping_mul(0x85eb_ca6b_u32 as i32);
    hash ^= ((hash as u32) >> 13) as i32;
    hash = hash.wrapping_mul(0xc2b2_ae35_u32 as i32);
    hash ^= ((hash as u32) >> 16) as i32;
    hash
}
