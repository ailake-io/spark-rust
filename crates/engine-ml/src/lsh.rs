//! Local Rust cores for Spark ML LSH transformers: `MinHashLSH` and
//! `BucketedRandomProjectionLSH`, including Spark-compatible random
//! generation (java.util.Random LCG) and persistence layouts.

use std::fmt;

use crate::{MlVector, VectorError};

const HASH_PRIME: i64 = 2_038_074_743;

/// java.util.Random-compatible generator (48-bit LCG), reproducing
/// Spark's seeded coefficient/projection generation exactly.
#[derive(Clone, Debug)]
pub(crate) struct JavaRandom {
    seed: u64,
    spare_gaussian: Option<f64>,
}

impl JavaRandom {
    pub(crate) fn new(seed: i64) -> Self {
        Self {
            seed: ((seed as u64) ^ 0x5DEECE66D) & ((1u64 << 48) - 1),
            spare_gaussian: None,
        }
    }

    fn next(&mut self, bits: u32) -> u64 {
        self.seed = self.seed.wrapping_mul(25214903917).wrapping_add(11) & ((1u64 << 48) - 1);
        self.seed >> (48 - bits)
    }

    pub(crate) fn next_int_bound(&mut self, bound: i64) -> i64 {
        debug_assert!(bound > 0);
        if bound & -bound == bound {
            return (bound * self.next(31) as i64) >> 31;
        }
        loop {
            let bits = self.next(31) as i64;
            let value = bits % bound;
            // Java int32 overflow semantics in the rejection condition.
            let check = (bits - value + (bound - 1)) as i32;
            if check >= 0 {
                return value;
            }
        }
    }

    /// `java.util.Random.nextInt()`.
    pub(crate) fn next_int(&mut self) -> i32 {
        self.next(32) as u32 as i32
    }

    #[allow(dead_code)]
    pub(crate) fn next_double(&mut self) -> f64 {
        ((self.next(26) << 27) + self.next(27)) as f64 / (1u64 << 53) as f64
    }

    pub(crate) fn next_gaussian(&mut self) -> f64 {
        if let Some(spare) = self.spare_gaussian.take() {
            return spare;
        }
        loop {
            let u1 = 2.0 * self.next_double() - 1.0;
            let u2 = 2.0 * self.next_double() - 1.0;
            let s = u1 * u1 + u2 * u2;
            if s < 1.0 && s != 0.0 {
                let multiplier = (-2.0 * s.ln() / s).sqrt();
                self.spare_gaussian = Some(u2 * multiplier);
                return u1 * multiplier;
            }
        }
    }
}

/// Errors from LSH fitting, transformation, or persistence.
#[derive(Clone, Debug, PartialEq)]
pub enum LshError {
    EmptyInput,
    InvalidNumHashTables(usize),
    InvalidBucketLength(f64),
    DimensionMismatch { expected: usize, actual: usize },
    InvalidColumnName(&'static str),
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for LshError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "LSH requires at least one input vector"),
            Self::InvalidNumHashTables(n) => {
                write!(f, "LSH numHashTables must be at least 1, got {n}")
            }
            Self::InvalidBucketLength(value) => {
                write!(
                    f,
                    "BucketedRandomProjectionLSH bucketLength must be positive, got {value}"
                )
            }
            Self::DimensionMismatch { expected, actual } => {
                write!(f, "LSH vector has dimension {actual}, expected {expected}")
            }
            Self::InvalidColumnName(param) => {
                write!(f, "LSH {param} must be a non-empty column name")
            }
            Self::Vector(error) => write!(f, "LSH vector operation failed: {error}"),
            Self::Persistence(detail) => write!(f, "LSH persistence failed: {detail}"),
        }
    }
}

impl std::error::Error for LshError {}

impl From<VectorError> for LshError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

fn nonzero_indices(vector: &MlVector) -> Vec<usize> {
    match vector {
        MlVector::Dense(values) => values
            .iter()
            .enumerate()
            .filter(|(_, v)| **v != 0.0)
            .map(|(i, _)| i)
            .collect(),
        MlVector::Sparse(sparse) => sparse
            .indices()
            .iter()
            .zip(sparse.values())
            .filter(|(_, v)| **v != 0.0)
            .map(|(i, _)| *i)
            .collect(),
    }
}

/// Spark `MinHashLSH` estimator configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MinHashLSH {
    input_col: String,
    output_col: String,
    num_hash_tables: usize,
    seed: i64,
}

impl Default for MinHashLSH {
    fn default() -> Self {
        Self {
            input_col: "features".to_string(),
            output_col: "hashes".to_string(),
            num_hash_tables: 1,
            seed: 0,
        }
    }
}

impl MinHashLSH {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_input_col(mut self, col: impl Into<String>) -> Self {
        self.input_col = col.into();
        self
    }

    pub fn with_output_col(mut self, col: impl Into<String>) -> Self {
        self.output_col = col.into();
        self
    }

    pub fn with_num_hash_tables(mut self, value: usize) -> Result<Self, LshError> {
        if value == 0 {
            return Err(LshError::InvalidNumHashTables(value));
        }
        self.num_hash_tables = value;
        Ok(self)
    }

    pub fn with_seed(mut self, seed: i64) -> Self {
        self.seed = seed;
        self
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }
    pub fn output_col(&self) -> &str {
        &self.output_col
    }
    pub fn num_hash_tables(&self) -> usize {
        self.num_hash_tables
    }
    pub fn seed(&self) -> i64 {
        self.seed
    }

    pub fn fit(&self, vectors: &[MlVector]) -> Result<MinHashLSHModel, LshError> {
        if vectors.is_empty() {
            return Err(LshError::EmptyInput);
        }
        // Spark generates two coefficients per hash table from the seed:
        // a = nextInt(HASH_PRIME) + 1, b = nextInt(HASH_PRIME).
        let mut rng = JavaRandom::new(self.seed);
        let mut rand_coefficients = Vec::with_capacity(self.num_hash_tables * 2);
        for _ in 0..self.num_hash_tables {
            let a = rng.next_int_bound(HASH_PRIME) + 1;
            let b = rng.next_int_bound(HASH_PRIME);
            rand_coefficients.push(a);
            rand_coefficients.push(b);
        }
        Ok(MinHashLSHModel {
            uid: crate::string_indexer::generate_ml_uid("MinHashLSH"),
            input_col: self.input_col.clone(),
            output_col: self.output_col.clone(),
            num_hash_tables: self.num_hash_tables,
            rand_coefficients,
        })
    }
}

/// Fitted MinHashLSH model: `(a, b)` coefficient pairs per hash table.
#[derive(Clone, Debug, PartialEq)]
pub struct MinHashLSHModel {
    uid: String,
    input_col: String,
    output_col: String,
    num_hash_tables: usize,
    rand_coefficients: Vec<i64>,
}

impl MinHashLSHModel {
    pub fn uid(&self) -> &str {
        &self.uid
    }
    pub fn input_col(&self) -> &str {
        &self.input_col
    }
    pub fn output_col(&self) -> &str {
        &self.output_col
    }
    pub fn num_hash_tables(&self) -> usize {
        self.num_hash_tables
    }
    /// Flattened `[a1, b1, a2, b2, ...]` coefficients as Spark persists them.
    pub fn rand_coefficients(&self) -> &[i64] {
        &self.rand_coefficients
    }

    /// MinHash signature: one single-element vector per hash table with
    /// `min_i(((1 + i) * a + b) % HASH_PRIME)` over nonzero indices.
    pub fn hash_function(&self, vector: &MlVector) -> Vec<MlVector> {
        let indices = nonzero_indices(vector);
        let mut hashes = Vec::with_capacity(self.num_hash_tables);
        for table in 0..self.num_hash_tables {
            let a = self.rand_coefficients[2 * table] as i128;
            let b = self.rand_coefficients[2 * table + 1] as i128;
            let mut min_hash = i64::MAX;
            for index in &indices {
                let hashed = (((1 + *index as i128) * a + b) % HASH_PRIME as i128) as i64;
                if hashed < min_hash {
                    min_hash = hashed;
                }
            }
            hashes.push(MlVector::Dense(vec![min_hash as f64]));
        }
        hashes
    }

    pub fn transform(&self, vector: &MlVector) -> Vec<MlVector> {
        self.hash_function(vector)
    }

    /// Jaccard-style distance estimate: fraction of tables whose
    /// signatures differ (Spark `keyDistance` for MinHashLSH).
    pub fn key_distance(&self, a: &[MlVector], b: &[MlVector]) -> f64 {
        if a.is_empty() || b.is_empty() {
            return 1.0;
        }
        let mut mismatches = 0usize;
        for (x, y) in a.iter().zip(b.iter()) {
            if x.to_dense() != y.to_dense() {
                mismatches += 1;
            }
        }
        mismatches as f64 / a.len().max(b.len()) as f64
    }

    /// Write in Spark 4.3.0's `MinHashLSHModel` layout: a single
    /// `randCoefficients` array<int> row.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), LshError> {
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
        param_map.insert(
            "inputCol".to_string(),
            serde_json::Value::String(self.input_col.clone()),
        );
        if self.num_hash_tables != 1 {
            param_map.insert(
                "numHashTables".to_string(),
                serde_json::json!(self.num_hash_tables as i64),
            );
        }
        if self.output_col != default_output {
            param_map.insert(
                "outputCol".to_string(),
                serde_json::Value::String(self.output_col.clone()),
            );
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert("numHashTables".to_string(), serde_json::json!(1_i64));
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.feature.MinHashLSHModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(LshError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| LshError::Persistence(format!("create data dir: {e}")))?;
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {"name": "randCoefficients", "type": {"type": "array", "elementType": "integer", "containsNull": false}, "nullable": true, "metadata": {}}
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
                "randCoefficients",
                DataType::List(Arc::new(Field::new("element", DataType::Int32, false))),
                true,
            )],
            schema_metadata,
        );
        let coefficients: Vec<i32> = self.rand_coefficients.iter().map(|v| *v as i32).collect();
        let list = ListArray::new(
            Arc::new(Field::new("element", DataType::Int32, false)),
            OffsetBuffer::new(ScalarBuffer::new(
                vec![0_i32, coefficients.len() as i32].into(),
                0,
                2,
            )),
            Arc::new(Int32Array::from(coefficients)) as ArrayRef,
            None,
        );
        let batch =
            RecordBatch::try_new(Arc::new(schema.clone()), vec![Arc::new(list) as ArrayRef])
                .map_err(|e| LshError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| LshError::Persistence(format!("create data file: {e}")))?;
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
            .map_err(|e| LshError::Persistence(format!("create parquet writer: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| LshError::Persistence(format!("write parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| LshError::Persistence(format!("close parquet writer: {e}")))?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| LshError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, LshError> {
        use arrow::array::{Array, Int32Array, ListArray};

        let root = path.as_ref();
        let (uid, params) =
            crate::spark_ml_read_metadata(root, "org.apache.spark.ml.feature.MinHashLSHModel")
                .map_err(LshError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| LshError::Persistence(format!("read data dir: {e}")))?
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
            .ok_or_else(|| LshError::Persistence("no data part file found".to_string()))?;
        let file = std::fs::File::open(data_path)
            .map_err(|e| LshError::Persistence(format!("open data file: {e}")))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| LshError::Persistence(format!("open parquet: {e}")))?;
        let batch = reader
            .build()
            .map_err(|e| LshError::Persistence(format!("build parquet reader: {e}")))?
            .next()
            .ok_or_else(|| LshError::Persistence("no data rows".to_string()))?
            .map_err(|e| LshError::Persistence(format!("read parquet: {e}")))?;
        if batch.num_rows() == 0 {
            return Err(LshError::Persistence("no data rows".to_string()));
        }
        let index = batch
            .schema()
            .index_of("randCoefficients")
            .map_err(|e| LshError::Persistence(format!("missing randCoefficients column: {e}")))?;
        let list = batch
            .column(index)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| LshError::Persistence("randCoefficients is not a list".to_string()))?;
        let values = list.value(0);
        let rand_coefficients: Vec<i64> = values
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| {
                LshError::Persistence("randCoefficients entries are not Int32".to_string())
            })?
            .values()
            .iter()
            .map(|v| *v as i64)
            .collect();
        let num_hash_tables = params
            .get("numHashTables")
            .and_then(|v| v.as_i64())
            .map(|v| v.max(0) as usize)
            .filter(|v| *v > 0)
            .unwrap_or(rand_coefficients.len() / 2);
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("MinHashLSH")
            } else {
                uid
            },
            input_col: text("inputCol").unwrap_or_else(|| "features".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "hashes".to_string()),
            num_hash_tables,
            rand_coefficients,
        })
    }
}

/// Spark `BucketedRandomProjectionLSH` estimator configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct BucketedRandomProjectionLSH {
    input_col: String,
    output_col: String,
    bucket_length: f64,
    num_hash_tables: usize,
    seed: i64,
}

impl Default for BucketedRandomProjectionLSH {
    fn default() -> Self {
        Self {
            input_col: "features".to_string(),
            output_col: "hashes".to_string(),
            bucket_length: 1.0,
            num_hash_tables: 1,
            seed: 0,
        }
    }
}

impl BucketedRandomProjectionLSH {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_input_col(mut self, col: impl Into<String>) -> Self {
        self.input_col = col.into();
        self
    }

    pub fn with_output_col(mut self, col: impl Into<String>) -> Self {
        self.output_col = col.into();
        self
    }

    pub fn with_bucket_length(mut self, value: f64) -> Result<Self, LshError> {
        if !value.is_finite() || value <= 0.0 {
            return Err(LshError::InvalidBucketLength(value));
        }
        self.bucket_length = value;
        Ok(self)
    }

    pub fn with_num_hash_tables(mut self, value: usize) -> Result<Self, LshError> {
        if value == 0 {
            return Err(LshError::InvalidNumHashTables(value));
        }
        self.num_hash_tables = value;
        Ok(self)
    }

    pub fn with_seed(mut self, seed: i64) -> Self {
        self.seed = seed;
        self
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }
    pub fn output_col(&self) -> &str {
        &self.output_col
    }
    pub fn bucket_length(&self) -> f64 {
        self.bucket_length
    }
    pub fn num_hash_tables(&self) -> usize {
        self.num_hash_tables
    }
    pub fn seed(&self) -> i64 {
        self.seed
    }

    pub fn fit(&self, vectors: &[MlVector]) -> Result<BucketedRandomProjectionLSHModel, LshError> {
        let first = vectors.first().ok_or(LshError::EmptyInput)?;
        let dimension = first.size();
        if dimension == 0 {
            return Err(LshError::EmptyInput);
        }
        // Spark generates Gaussian random unit vectors row by row from
        // a seeded java.util.Random and normalizes each row.
        let mut rng = JavaRandom::new(self.seed);
        let mut unit_vectors = Vec::with_capacity(self.num_hash_tables);
        for _ in 0..self.num_hash_tables {
            let mut row: Vec<f64> = (0..dimension).map(|_| rng.next_gaussian()).collect();
            let norm = row.iter().map(|v| v * v).sum::<f64>().sqrt();
            if norm > 0.0 {
                for value in &mut row {
                    *value /= norm;
                }
            }
            unit_vectors.push(row);
        }
        Ok(BucketedRandomProjectionLSHModel {
            uid: crate::string_indexer::generate_ml_uid("BucketedRandomProjectionLSH"),
            input_col: self.input_col.clone(),
            output_col: self.output_col.clone(),
            bucket_length: self.bucket_length,
            num_hash_tables: self.num_hash_tables,
            rand_unit_vectors: unit_vectors,
        })
    }
}

/// Fitted BucketedRandomProjectionLSH model: one unit projection
/// vector per hash table.
#[derive(Clone, Debug, PartialEq)]
pub struct BucketedRandomProjectionLSHModel {
    uid: String,
    input_col: String,
    output_col: String,
    bucket_length: f64,
    num_hash_tables: usize,
    rand_unit_vectors: Vec<Vec<f64>>,
}

impl BucketedRandomProjectionLSHModel {
    pub fn uid(&self) -> &str {
        &self.uid
    }
    pub fn input_col(&self) -> &str {
        &self.input_col
    }
    pub fn output_col(&self) -> &str {
        &self.output_col
    }
    pub fn bucket_length(&self) -> f64 {
        self.bucket_length
    }
    pub fn num_hash_tables(&self) -> usize {
        self.num_hash_tables
    }
    /// Projection matrix rows (one unit vector per hash table).
    pub fn rand_unit_vectors(&self) -> &[Vec<f64>] {
        &self.rand_unit_vectors
    }

    /// Bucketed hash signatures: `floor(dot(projection, x) / bucketLength)`
    /// per table, as single-element vectors.
    pub fn hash_function(&self, vector: &MlVector) -> Result<Vec<MlVector>, LshError> {
        let dimension = self
            .rand_unit_vectors
            .first()
            .map(|row| row.len())
            .unwrap_or(0);
        if vector.size() != dimension {
            return Err(LshError::DimensionMismatch {
                expected: dimension,
                actual: vector.size(),
            });
        }
        let dense = vector.to_dense();
        let mut hashes = Vec::with_capacity(self.rand_unit_vectors.len());
        for row in &self.rand_unit_vectors {
            let dot: f64 = row.iter().zip(&dense).map(|(a, b)| a * b).sum();
            hashes.push(MlVector::Dense(vec![(dot / self.bucket_length).floor()]));
        }
        Ok(hashes)
    }

    pub fn transform(&self, vector: &MlVector) -> Result<Vec<MlVector>, LshError> {
        self.hash_function(vector)
    }

    /// Euclidean distance between hash vectors scaled by bucket length
    /// (Spark's BRP `keyDistance` approximation).
    pub fn key_distance(&self, a: &[MlVector], b: &[MlVector]) -> f64 {
        let mut sum = 0.0_f64;
        for (x, y) in a.iter().zip(b.iter()) {
            let dx = x.to_dense();
            let dy = y.to_dense();
            for (u, v) in dx.iter().zip(dy.iter()) {
                sum += (u - v) * (u - v);
            }
        }
        sum.sqrt() * self.bucket_length
    }

    /// Write in Spark 4.3.0's `BucketedRandomProjectionLSHModel`
    /// layout: a single `randUnitVectors` MatrixUDT row (row-major
    /// values, transposed storage).
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), LshError> {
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
        if self.bucket_length != 1.0 {
            param_map.insert(
                "bucketLength".to_string(),
                serde_json::json!(self.bucket_length),
            );
        }
        param_map.insert(
            "inputCol".to_string(),
            serde_json::Value::String(self.input_col.clone()),
        );
        if self.num_hash_tables != 1 {
            param_map.insert(
                "numHashTables".to_string(),
                serde_json::json!(self.num_hash_tables as i64),
            );
        }
        if self.output_col != default_output {
            param_map.insert(
                "outputCol".to_string(),
                serde_json::Value::String(self.output_col.clone()),
            );
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert("numHashTables".to_string(), serde_json::json!(1_i64));
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.feature.BucketedRandomProjectionLSHModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(LshError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| LshError::Persistence(format!("create data dir: {e}")))?;
        let dimension = self
            .rand_unit_vectors
            .first()
            .map(|row| row.len())
            .unwrap_or(0);
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {
                    "name": "randUnitVectors",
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
                }
            ]
        });
        let mut schema_metadata = std::collections::HashMap::new();
        schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
        schema_metadata.insert(
            "org.apache.spark.sql.parquet.row.metadata".to_string(),
            row_metadata.to_string(),
        );
        let matrix_fields: Vec<Field> = vec![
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
        let schema = Schema::new_with_metadata(
            vec![Field::new(
                "randUnitVectors",
                DataType::Struct(matrix_fields.clone().into()),
                true,
            )],
            schema_metadata,
        );
        let flat_values: Vec<f64> = self
            .rand_unit_vectors
            .iter()
            .flat_map(|row| row.iter().copied())
            .collect();
        let values_list = ListArray::new(
            Arc::new(Field::new("element", DataType::Float64, false)),
            OffsetBuffer::new(ScalarBuffer::new(
                vec![0_i32, flat_values.len() as i32].into(),
                0,
                2,
            )),
            Arc::new(Float64Array::from(flat_values)) as ArrayRef,
            None,
        );
        let null_i32_list = ListArray::new(
            Arc::new(Field::new("element", DataType::Int32, false)),
            OffsetBuffer::new(ScalarBuffer::new(vec![0_i32, 0_i32].into(), 0, 2)),
            Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
            Some(NullBuffer::new(BooleanBuffer::from(vec![false]))),
        );
        let matrix_array = StructArray::new(
            matrix_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8])) as ArrayRef,
                Arc::new(Int32Array::from(vec![self.rand_unit_vectors.len() as i32])) as ArrayRef,
                Arc::new(Int32Array::from(vec![dimension as i32])) as ArrayRef,
                Arc::new(null_i32_list.clone()) as ArrayRef,
                Arc::new(null_i32_list) as ArrayRef,
                Arc::new(values_list) as ArrayRef,
                Arc::new(BooleanArray::from(vec![true])) as ArrayRef,
            ],
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![Arc::new(matrix_array) as ArrayRef],
        )
        .map_err(|e| LshError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| LshError::Persistence(format!("create data file: {e}")))?;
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
            .map_err(|e| LshError::Persistence(format!("create parquet writer: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| LshError::Persistence(format!("write parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| LshError::Persistence(format!("close parquet writer: {e}")))?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| LshError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, LshError> {
        use arrow::array::{
            Array, BooleanArray, Float64Array, Int8Array, Int32Array, ListArray, StructArray,
        };

        let root = path.as_ref();
        let (uid, params) = crate::spark_ml_read_metadata(
            root,
            "org.apache.spark.ml.feature.BucketedRandomProjectionLSHModel",
        )
        .map_err(LshError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| LshError::Persistence(format!("read data dir: {e}")))?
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
            .ok_or_else(|| LshError::Persistence("no data part file found".to_string()))?;
        let file = std::fs::File::open(data_path)
            .map_err(|e| LshError::Persistence(format!("open data file: {e}")))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| LshError::Persistence(format!("open parquet: {e}")))?;
        let batch = reader
            .build()
            .map_err(|e| LshError::Persistence(format!("build parquet reader: {e}")))?
            .next()
            .ok_or_else(|| LshError::Persistence("no data rows".to_string()))?
            .map_err(|e| LshError::Persistence(format!("read parquet: {e}")))?;
        if batch.num_rows() == 0 {
            return Err(LshError::Persistence("no data rows".to_string()));
        }
        let index = batch
            .schema()
            .index_of("randUnitVectors")
            .map_err(|e| LshError::Persistence(format!("missing randUnitVectors column: {e}")))?;
        let matrix_struct = batch
            .column(index)
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                LshError::Persistence("randUnitVectors is not a MatrixUDT struct".to_string())
            })?;
        let matrix_type = matrix_struct
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .ok_or_else(|| LshError::Persistence("matrix type is not Int8".to_string()))?
            .value(0);
        let num_rows = matrix_struct
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| LshError::Persistence("matrix numRows is not Int32".to_string()))?
            .value(0) as usize;
        let num_cols = matrix_struct
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| LshError::Persistence("matrix numCols is not Int32".to_string()))?
            .value(0) as usize;
        let transposed = matrix_struct
            .column(6)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| LshError::Persistence("matrix isTransposed is not Boolean".to_string()))?
            .value(0);
        let values_list = matrix_struct
            .column(5)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| LshError::Persistence("matrix values is not a list".to_string()))?;
        let values_array = values_list.value(0);
        let values = values_array
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| LshError::Persistence("matrix values are not Float64".to_string()))?
            .values()
            .to_vec();
        // Stored values are the logical matrix in row-major order when
        // transposed (Spark's breeze storage), column-major otherwise;
        // CSC sparse matrices are decoded generically.
        let rand_unit_vectors: Vec<Vec<f64>> = if matrix_type == 1 {
            if values.len() != num_rows * num_cols {
                return Err(LshError::Persistence(format!(
                    "dense matrix has {} values for {num_rows}x{num_cols}",
                    values.len()
                )));
            }
            if transposed {
                (0..num_rows)
                    .map(|row| values[row * num_cols..(row + 1) * num_cols].to_vec())
                    .collect()
            } else {
                (0..num_rows)
                    .map(|row| {
                        (0..num_cols)
                            .map(|col| values[col * num_rows + row])
                            .collect()
                    })
                    .collect()
            }
        } else {
            let col_ptrs_list = matrix_struct
                .column(3)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| LshError::Persistence("matrix colPtrs is not a list".to_string()))?;
            let row_indices_list = matrix_struct
                .column(4)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    LshError::Persistence("matrix rowIndices is not a list".to_string())
                })?;
            let col_ptrs_array = col_ptrs_list.value(0);
            let col_ptrs = col_ptrs_array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| LshError::Persistence("matrix colPtrs are not Int32".to_string()))?
                .values()
                .to_vec();
            let row_indices_array = row_indices_list.value(0);
            let row_indices = row_indices_array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    LshError::Persistence("matrix rowIndices are not Int32".to_string())
                })?
                .values()
                .to_vec();
            let mut rows: Vec<Vec<f64>> = vec![vec![0.0; num_cols]; num_rows];
            for col in 0..num_cols {
                let start = col_ptrs[col] as usize;
                let end = col_ptrs[col + 1] as usize;
                for position in start..end {
                    rows[row_indices[position] as usize][col] = values[position];
                }
            }
            rows
        };
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("BucketedRandomProjectionLSH")
            } else {
                uid
            },
            input_col: text("inputCol").unwrap_or_else(|| "features".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "hashes".to_string()),
            bucket_length: params
                .get("bucketLength")
                .and_then(|v| v.as_f64())
                .unwrap_or(1.0),
            num_hash_tables: params
                .get("numHashTables")
                .and_then(|v| v.as_i64())
                .map(|v| v.max(0) as usize)
                .filter(|v| *v > 0)
                .unwrap_or(num_rows),
            rand_unit_vectors,
        })
    }
}

/// One approximate-similarity pair: indices into the two datasets and the
/// exact distance (Spark's `distCol`).
#[derive(Clone, Debug, PartialEq)]
pub struct LshNeighborPair {
    pub first: usize,
    pub second: usize,
    pub distance: f64,
}

/// One approximate nearest neighbor: dataset index and exact distance.
#[derive(Clone, Debug, PartialEq)]
pub struct LshNearestNeighbor {
    pub index: usize,
    pub distance: f64,
}

fn bucket_key(hash: &MlVector) -> Vec<u64> {
    hash.to_dense().iter().map(|v| v.to_bits()).collect()
}

/// Candidate pairs sharing at least one hash bucket in any table.
fn candidate_pairs(a_hashes: &[Vec<MlVector>], b_hashes: &[Vec<MlVector>]) -> Vec<(usize, usize)> {
    use std::collections::{BTreeMap, BTreeSet};
    let mut pairs: BTreeSet<(usize, usize)> = BTreeSet::new();
    if a_hashes.is_empty() || b_hashes.is_empty() {
        return Vec::new();
    }
    let num_tables = a_hashes[0].len().min(b_hashes[0].len());
    for table in 0..num_tables {
        let mut buckets: BTreeMap<Vec<u64>, Vec<usize>> = BTreeMap::new();
        for (index, hashes) in b_hashes.iter().enumerate() {
            if let Some(hash) = hashes.get(table) {
                buckets.entry(bucket_key(hash)).or_default().push(index);
            }
        }
        for (index, hashes) in a_hashes.iter().enumerate() {
            if let Some(hash) = hashes.get(table) {
                if let Some(matches) = buckets.get(&bucket_key(hash)) {
                    for &other in matches {
                        pairs.insert((index, other));
                    }
                }
            }
        }
    }
    pairs.into_iter().collect()
}

fn jaccard_distance(a: &MlVector, b: &MlVector) -> f64 {
    let set_a: std::collections::BTreeSet<usize> = nonzero_indices(a).into_iter().collect();
    let set_b: std::collections::BTreeSet<usize> = nonzero_indices(b).into_iter().collect();
    let union = set_a.union(&set_b).count();
    if union == 0 {
        return 0.0;
    }
    let intersection = set_a.intersection(&set_b).count();
    1.0 - intersection as f64 / union as f64
}

fn euclidean_distance(a: &MlVector, b: &MlVector) -> f64 {
    let dense_a = a.to_dense();
    let dense_b = b.to_dense();
    dense_a
        .iter()
        .zip(&dense_b)
        .map(|(x, y)| (x - y) * (x - y))
        .sum::<f64>()
        .sqrt()
}

impl MinHashLSHModel {
    /// Spark `approxSimilarityJoin`: pairs sharing a bucket whose exact
    /// Jaccard distance is `<= threshold`. Results are ordered by
    /// `(first, second)` index for determinism.
    pub fn approx_similarity_join(
        &self,
        dataset_a: &[MlVector],
        dataset_b: &[MlVector],
        threshold: f64,
    ) -> Vec<LshNeighborPair> {
        let a_hashes: Vec<Vec<MlVector>> =
            dataset_a.iter().map(|v| self.hash_function(v)).collect();
        let b_hashes: Vec<Vec<MlVector>> =
            dataset_b.iter().map(|v| self.hash_function(v)).collect();
        candidate_pairs(&a_hashes, &b_hashes)
            .into_iter()
            .filter_map(|(first, second)| {
                let distance = jaccard_distance(&dataset_a[first], &dataset_b[second]);
                (distance <= threshold).then_some(LshNeighborPair {
                    first,
                    second,
                    distance,
                })
            })
            .collect()
    }

    /// Self-join variant: Spark returns ordered pairs including the
    /// diagonal `(i, i)` and both `(i, j)` / `(j, i)` directions.
    pub fn approx_self_similarity_join(
        &self,
        dataset: &[MlVector],
        threshold: f64,
    ) -> Vec<LshNeighborPair> {
        self.approx_similarity_join(dataset, dataset, threshold)
    }

    /// Spark `approxNearestNeighbors`: bucket candidates for the query
    /// ranked by exact Jaccard distance (ties by dataset index).
    pub fn approx_nearest_neighbors(
        &self,
        dataset: &[MlVector],
        query: &MlVector,
        k: usize,
    ) -> Vec<LshNearestNeighbor> {
        let query_hashes = self.hash_function(query);
        let dataset_hashes: Vec<Vec<MlVector>> =
            dataset.iter().map(|v| self.hash_function(v)).collect();
        let mut neighbors: Vec<LshNearestNeighbor> =
            candidate_pairs(std::slice::from_ref(&query_hashes), &dataset_hashes)
                .into_iter()
                .map(|(_, index)| LshNearestNeighbor {
                    index,
                    distance: jaccard_distance(&dataset[index], query),
                })
                .collect();
        neighbors.sort_by(|x, y| {
            x.distance
                .total_cmp(&y.distance)
                .then_with(|| x.index.cmp(&y.index))
        });
        neighbors.truncate(k);
        neighbors
    }
}

impl BucketedRandomProjectionLSHModel {
    /// Spark `approxSimilarityJoin` for BRP: bucket candidates filtered
    /// by exact Euclidean distance `<= threshold`.
    pub fn approx_similarity_join(
        &self,
        dataset_a: &[MlVector],
        dataset_b: &[MlVector],
        threshold: f64,
    ) -> Result<Vec<LshNeighborPair>, LshError> {
        let mut a_hashes = Vec::with_capacity(dataset_a.len());
        for vector in dataset_a {
            a_hashes.push(self.hash_function(vector)?);
        }
        let mut b_hashes = Vec::with_capacity(dataset_b.len());
        for vector in dataset_b {
            b_hashes.push(self.hash_function(vector)?);
        }
        Ok(candidate_pairs(&a_hashes, &b_hashes)
            .into_iter()
            .filter_map(|(first, second)| {
                let distance = euclidean_distance(&dataset_a[first], &dataset_b[second]);
                (distance <= threshold).then_some(LshNeighborPair {
                    first,
                    second,
                    distance,
                })
            })
            .collect())
    }

    /// Self-join variant returning ordered pairs including the diagonal.
    pub fn approx_self_similarity_join(
        &self,
        dataset: &[MlVector],
        threshold: f64,
    ) -> Result<Vec<LshNeighborPair>, LshError> {
        self.approx_similarity_join(dataset, dataset, threshold)
    }

    /// Spark `approxNearestNeighbors` for BRP (exact Euclidean ranking).
    pub fn approx_nearest_neighbors(
        &self,
        dataset: &[MlVector],
        query: &MlVector,
        k: usize,
    ) -> Result<Vec<LshNearestNeighbor>, LshError> {
        let query_hashes = self.hash_function(query)?;
        let mut dataset_hashes = Vec::with_capacity(dataset.len());
        for vector in dataset {
            dataset_hashes.push(self.hash_function(vector)?);
        }
        let mut neighbors: Vec<LshNearestNeighbor> =
            candidate_pairs(std::slice::from_ref(&query_hashes), &dataset_hashes)
                .into_iter()
                .map(|(_, index)| LshNearestNeighbor {
                    index,
                    distance: euclidean_distance(&dataset[index], query),
                })
                .collect();
        neighbors.sort_by(|x, y| {
            x.distance
                .total_cmp(&y.distance)
                .then_with(|| x.index.cmp(&y.index))
        });
        neighbors.truncate(k);
        Ok(neighbors)
    }
}
