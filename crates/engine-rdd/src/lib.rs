//! API RDD nativa em Rust, sem JNI ou dependência da JVM.
//!
//! Este primeiro executor preserva a avaliação preguiçosa e a ordem das
//! partições, mas executa localmente. Serialização de closures, scheduler
//! distribuído e shuffle remoto são camadas posteriores do motor.

mod spark_hll;

use serde::Serialize;
use serde::de::DeserializeOwned;
use statrs::distribution::{ContinuousCDF, Normal, StudentsT};
use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

type Compute<T> = dyn Fn(usize) -> Result<Vec<T>, RddError> + Send + Sync;
type CacheClear = dyn Fn() -> Result<(), RddError> + Send + Sync;

/// Estratégia Rust para distribuir chaves entre partições. APIs explícitas
/// podem usar [`HashPartitioner`] (hash JVM); as variantes PySpark padrão usam
/// o hash portátil do Python.
pub trait RddPartitioner<K>: Send + Sync + 'static {
    fn num_partitions(&self) -> usize;
    fn get_partition(&self, key: &K) -> usize;

    /// Fallible path for partitioners that cannot map every Rust value to a
    /// stable Spark/Python partition. Existing custom partitioners stay
    /// infallible by default.
    fn try_get_partition(&self, key: &K) -> Result<usize, RddError> {
        Ok(self.get_partition(key))
    }
}

/// PySpark-compatible hash for values used by `countByValue`, `distinct`,
/// `intersection` and default pair-key shuffles. Implement this trait for
/// custom Rust values that have a stable Python-compatible portable hash.
/// Floating NaN and `None` are intentionally unsupported because CPython 3.10
/// hashes them from object identity.
pub trait RddSparkValueKey: Clone + PartialEq + Send + Sync + 'static {
    fn spark_portable_hash(&self) -> Option<i64>;

    /// Hash for a 64-bit little-endian CPython worker using SipHash-1-3
    /// and PYTHONHASHSEED=0. Custom keys can override this for strings.
    fn spark_portable_hash_siphash13(&self) -> Option<i64> {
        self.spark_portable_hash()
    }
}

macro_rules! impl_rdd_spark_value_key {
    ($($value_type:ty),+ $(,)?) => {
        $(
            impl RddSparkValueKey for $value_type {
                fn spark_portable_hash(&self) -> Option<i64> {
                    spark_hll::portable_hash(self)
                }
            }
        )+
    };
}

impl_rdd_spark_value_key!(
    bool, i8, i16, i32, i64, i128, isize, u8, u16, u32, u64, u128, usize, f32, f64
);

impl RddSparkValueKey for String {
    fn spark_portable_hash(&self) -> Option<i64> {
        spark_hll::portable_hash(self)
    }

    fn spark_portable_hash_siphash13(&self) -> Option<i64> {
        Some(spark_hll::cpython_siphash13_string_hash(self))
    }
}

impl RddSparkValueKey for char {
    fn spark_portable_hash(&self) -> Option<i64> {
        spark_hll::portable_hash(&self.to_string())
    }

    fn spark_portable_hash_siphash13(&self) -> Option<i64> {
        Some(spark_hll::cpython_siphash13_string_hash(&self.to_string()))
    }
}

impl RddSparkValueKey for &'static str {
    fn spark_portable_hash(&self) -> Option<i64> {
        spark_hll::portable_hash(&self.to_string())
    }

    fn spark_portable_hash_siphash13(&self) -> Option<i64> {
        Some(spark_hll::cpython_siphash13_string_hash(self))
    }
}

impl<A, B> RddSparkValueKey for (A, B)
where
    A: RddSparkValueKey,
    B: RddSparkValueKey,
{
    fn spark_portable_hash(&self) -> Option<i64> {
        let components = [self.0.spark_portable_hash()?, self.1.spark_portable_hash()?];
        Some(spark_hll::tuple_hash_from_hashes(&components))
    }

    fn spark_portable_hash_siphash13(&self) -> Option<i64> {
        let components = [
            self.0.spark_portable_hash_siphash13()?,
            self.1.spark_portable_hash_siphash13()?,
        ];
        Some(spark_hll::tuple_hash_from_hashes(&components))
    }
}

impl<A, B, C> RddSparkValueKey for (A, B, C)
where
    A: RddSparkValueKey,
    B: RddSparkValueKey,
    C: RddSparkValueKey,
{
    fn spark_portable_hash(&self) -> Option<i64> {
        Some(spark_hll::tuple_hash_from_hashes(&[
            self.0.spark_portable_hash()?,
            self.1.spark_portable_hash()?,
            self.2.spark_portable_hash()?,
        ]))
    }

    fn spark_portable_hash_siphash13(&self) -> Option<i64> {
        Some(spark_hll::tuple_hash_from_hashes(&[
            self.0.spark_portable_hash_siphash13()?,
            self.1.spark_portable_hash_siphash13()?,
            self.2.spark_portable_hash_siphash13()?,
        ]))
    }
}

impl<T> RddSparkValueKey for Option<T>
where
    T: RddSparkValueKey,
{
    fn spark_portable_hash(&self) -> Option<i64> {
        match self {
            Some(value) => value.spark_portable_hash(),
            None => None,
        }
    }

    fn spark_portable_hash_siphash13(&self) -> Option<i64> {
        match self {
            Some(value) => value.spark_portable_hash_siphash13(),
            None => Some(0),
        }
    }
}

/// Local map returned by `Rdd::count_by_value`. It uses PySpark equality and
/// portable hashes while allowing FLOAT/DOUBLE keys, which cannot be keys of
/// Rust's standard `HashMap`.
#[derive(Clone, Debug)]
pub struct RddValueCounts<T> {
    buckets: HashMap<i64, Vec<(T, u64)>>,
    len: usize,
}

impl<T> Default for RddValueCounts<T> {
    fn default() -> Self {
        Self {
            buckets: HashMap::new(),
            len: 0,
        }
    }
}

impl<T: RddSparkValueKey> RddValueCounts<T> {
    fn increment(&mut self, value: T) -> Result<(), RddError> {
        let hash = value
            .spark_portable_hash()
            .ok_or(RddError::UnsupportedSparkValueKey)?;
        let bucket = self.buckets.entry(hash).or_default();
        if let Some((_, count)) = bucket.iter_mut().find(|(key, _)| key == &value) {
            *count = count.checked_add(1).ok_or(RddError::CountOverflow)?;
        } else {
            bucket.push((value, 1));
            self.len += 1;
        }
        Ok(())
    }

    pub fn get(&self, key: &T) -> Option<&u64> {
        let hash = key.spark_portable_hash()?;
        self.buckets
            .get(&hash)?
            .iter()
            .find(|(candidate, _)| candidate == key)
            .map(|(_, count)| count)
    }

    pub fn contains_key(&self, key: &T) -> bool {
        self.get(key).is_some()
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn iter(&self) -> impl Iterator<Item = (&T, &u64)> {
        self.buckets
            .values()
            .flat_map(|bucket| bucket.iter().map(|(key, count)| (key, count)))
    }

    /// Converts the value counts to a standard map for hashable Rust keys.
    pub fn into_hash_map(self) -> HashMap<T, u64>
    where
        T: Eq + std::hash::Hash,
    {
        self.into_iter().collect()
    }
}

impl<T> IntoIterator for RddValueCounts<T> {
    type Item = (T, u64);
    type IntoIter = std::iter::Flatten<std::collections::hash_map::IntoValues<i64, Vec<(T, u64)>>>;

    fn into_iter(self) -> Self::IntoIter {
        self.buckets.into_values().flatten()
    }
}

/// Particionador hash compatível com o `HashPartitioner` JVM do Spark para os
/// tipos escalares JVM suportados por `spark_java_hash_code`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HashPartitioner {
    partitions: usize,
}

#[derive(Clone, Copy, Debug)]
struct PySparkHashPartitioner {
    partitions: usize,
}

#[derive(Clone)]
enum PairSide<L, R> {
    Left(L),
    Right(R),
}

impl HashPartitioner {
    pub fn new(partitions: usize) -> Result<Self, RddError> {
        if partitions == 0 || partitions > i32::MAX as usize {
            return Err(RddError::InvalidPartitionCount);
        }
        Ok(Self { partitions })
    }

    /// Returns the Spark partition for an IEEE-754 Float key. Rust's f32 does
    /// not implement Hash, so this explicit method uses Java Float.hashCode.
    pub fn get_partition_f32(&self, key: f32) -> usize {
        let hash = if key.is_nan() {
            0x7fc0_0000_u32 as i32
        } else {
            key.to_bits() as i32
        };
        partition_from_hash(hash, self.partitions)
    }

    /// Returns the Spark partition for an IEEE-754 Double key. Rust's f64 does
    /// not implement Hash, so this explicit method uses Java Double.hashCode.
    pub fn get_partition_f64(&self, key: f64) -> usize {
        let bits = if key.is_nan() {
            0x7ff8_0000_0000_0000_u64
        } else {
            key.to_bits()
        };
        partition_from_hash((bits ^ (bits >> 32)) as i32, self.partitions)
    }
}

impl<K> RddPartitioner<K> for HashPartitioner
where
    K: std::hash::Hash + 'static,
{
    fn num_partitions(&self) -> usize {
        self.partitions
    }

    fn get_partition(&self, key: &K) -> usize {
        partition_index(key, self.partitions)
    }
}

impl<K: RddSparkValueKey> RddPartitioner<K> for PySparkHashPartitioner {
    fn num_partitions(&self) -> usize {
        self.partitions
    }

    fn get_partition(&self, key: &K) -> usize {
        self.try_get_partition(key).unwrap_or(0)
    }

    fn try_get_partition(&self, key: &K) -> Result<usize, RddError> {
        match PySparkHashProfile::configured() {
            PySparkHashProfile::SipHash24 => rdd_value_partition(key, self.partitions),
            PySparkHashProfile::SipHash13 => {
                let hash = key
                    .spark_portable_hash_siphash13()
                    .ok_or(RddError::UnsupportedSparkValueKey)?;
                Ok(hash.rem_euclid(self.partitions as i64) as usize)
            }
        }
    }
}

/// PySpark portable partitioning for CPython workers using SipHash-1-3
/// with PYTHONHASHSEED=0 on 64-bit little-endian hosts.
#[derive(Clone, Copy, Debug)]
pub struct PySparkSipHash13Partitioner {
    partitions: usize,
}

impl PySparkSipHash13Partitioner {
    pub fn new(partitions: usize) -> Result<Self, RddError> {
        HashPartitioner::new(partitions)?;
        Ok(Self { partitions })
    }
}

impl<K: RddSparkValueKey> RddPartitioner<K> for PySparkSipHash13Partitioner {
    fn num_partitions(&self) -> usize {
        self.partitions
    }

    fn get_partition(&self, key: &K) -> usize {
        self.try_get_partition(key).unwrap_or(0)
    }

    fn try_get_partition(&self, key: &K) -> Result<usize, RddError> {
        let hash = key
            .spark_portable_hash_siphash13()
            .ok_or(RddError::UnsupportedSparkValueKey)?;
        Ok(hash.rem_euclid(self.partitions as i64) as usize)
    }
}

/// CPython string-hash profile for PySpark `portable_hash` parity:
/// CPython <= 3.10 uses SipHash-2-4; CPython >= 3.11 uses SipHash-1-3.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PySparkHashProfile {
    SipHash24,
    SipHash13,
}

impl PySparkHashProfile {
    /// Selects the CPython hash profile from a `(major, minor)` version pair.
    pub fn from_python_version(major: u32, minor: u32) -> Self {
        if major > 3 || (major == 3 && minor >= 11) {
            Self::SipHash13
        } else {
            Self::SipHash24
        }
    }

    /// Parses an explicit profile selector (`"auto"`, `"siphash13"`, `"siphash24"`,
    /// or `"3.10"` / `"3.11"`).
    pub fn from_selector(value: &str) -> Option<Self> {
        let low = value.trim().to_ascii_lowercase();
        match low.as_str() {
            "auto" => Some(Self::detect()),
            "siphash13" | "siphash-1-3" | "13" => Some(Self::SipHash13),
            "siphash24" | "siphash-2-4" | "24" => Some(Self::SipHash24),
            _ => {
                let mut parts = low.split('.');
                let major = parts.next()?.parse::<u32>().ok()?;
                let minor = parts.next()?.parse::<u32>().ok()?;
                Some(Self::from_python_version(major, minor))
            }
        }
    }

    /// Returns the active process profile for default PySpark pair operators.
    /// Honors `SPARK_RUST_PYSPARK_HASH_PROFILE` (`auto`, `siphash13`, `siphash24`,
    /// or `major.minor`); defaults to `SipHash24` for backward compatibility with
    /// Spark 3.x/Python 3.10 fixtures unless configured.
    pub fn configured() -> Self {
        if let Ok(val) = std::env::var("SPARK_RUST_PYSPARK_HASH_PROFILE") {
            if let Some(profile) = Self::from_selector(&val) {
                return profile;
            }
        }
        Self::SipHash24
    }

    /// Detects the active CPython hash profile by probing `SPARK_RUST_PYTHON_EXECUTABLE`
    /// (falling back to `python3`). Defaults to `SipHash13` (Python 3.11+) when unavailable.
    pub fn detect() -> Self {
        let exe = std::env::var_os("SPARK_RUST_PYTHON_EXECUTABLE")
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| std::ffi::OsString::from("python3"));
        let Ok(out) = std::process::Command::new(exe)
            .args([
                "-c",
                "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}')",
            ])
            .output()
        else {
            return Self::SipHash13;
        };
        if !out.status.success() {
            return Self::SipHash13;
        }
        let text = String::from_utf8_lossy(&out.stdout);
        let mut parts = text.trim().split('.');
        match (
            parts.next().and_then(|p| p.parse::<u32>().ok()),
            parts.next().and_then(|p| p.parse::<u32>().ok()),
        ) {
            (Some(major), Some(minor)) => Self::from_python_version(major, minor),
            _ => Self::SipHash13,
        }
    }
}

/// PySpark partitioner that automatically selects SipHash-2-4 (CPython <= 3.10)
/// or SipHash-1-3 (CPython >= 3.11) to match the configured Python runtime.
#[derive(Clone, Copy, Debug)]
pub struct PySparkAutoPartitioner {
    partitions: usize,
    profile: PySparkHashProfile,
}

impl PySparkAutoPartitioner {
    pub fn new(partitions: usize, profile: PySparkHashProfile) -> Result<Self, RddError> {
        HashPartitioner::new(partitions)?;
        Ok(Self {
            partitions,
            profile,
        })
    }

    pub fn detect(partitions: usize) -> Result<Self, RddError> {
        Self::new(partitions, PySparkHashProfile::detect())
    }

    pub fn profile(&self) -> PySparkHashProfile {
        self.profile
    }
}

impl<K: RddSparkValueKey> RddPartitioner<K> for PySparkAutoPartitioner {
    fn num_partitions(&self) -> usize {
        self.partitions
    }

    fn get_partition(&self, key: &K) -> usize {
        self.try_get_partition(key).unwrap_or(0)
    }

    fn try_get_partition(&self, key: &K) -> Result<usize, RddError> {
        match self.profile {
            PySparkHashProfile::SipHash24 => rdd_value_partition(key, self.partitions),
            PySparkHashProfile::SipHash13 => {
                let hash = key
                    .spark_portable_hash_siphash13()
                    .ok_or(RddError::UnsupportedSparkValueKey)?;
                Ok(hash.rem_euclid(self.partitions as i64) as usize)
            }
        }
    }
}

pub struct Rdd<T> {
    partition_count: usize,
    compute: Arc<Compute<T>>,
    cache_clear: Option<Arc<CacheClear>>,
    metadata: Arc<RddMetadata>,
}

struct OrderedHeapEntry<K, T> {
    key: K,
    ordinal: usize,
    value: T,
    ascending: bool,
}

impl<K: PartialOrd + 'static, T> PartialEq for OrderedHeapEntry<K, T> {
    fn eq(&self, other: &Self) -> bool {
        spark_order(&self.key, &other.key).is_eq() && self.ordinal == other.ordinal
    }
}

impl<K: PartialOrd + 'static, T> Eq for OrderedHeapEntry<K, T> {}

impl<K: PartialOrd + 'static, T> PartialOrd for OrderedHeapEntry<K, T> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl<K: PartialOrd + 'static, T> Ord for OrderedHeapEntry<K, T> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        let key_order = spark_order(&self.key, &other.key);
        let key_order = if self.ascending {
            key_order
        } else {
            key_order.reverse()
        };
        key_order.then_with(|| self.ordinal.cmp(&other.ordinal))
    }
}

/// Spark's numeric ordering puts all NaNs after finite values and infinities,
/// and distinguishes negative zero from positive zero. Rust's `f32`/`f64` do
/// not implement `Ord`, so the generic sorting APIs use `PartialOrd` and
/// specialize their comparison for floating-point keys.
fn spark_order<T: PartialOrd + 'static>(left: &T, right: &T) -> std::cmp::Ordering {
    use std::any::Any;

    if let (Some(left), Some(right)) = (
        (left as &dyn Any).downcast_ref::<f64>(),
        (right as &dyn Any).downcast_ref::<f64>(),
    ) {
        return spark_float_order(*left, *right);
    }
    if let (Some(left), Some(right)) = (
        (left as &dyn Any).downcast_ref::<f32>(),
        (right as &dyn Any).downcast_ref::<f32>(),
    ) {
        return spark_float_order(*left, *right);
    }
    left.partial_cmp(right).unwrap_or(std::cmp::Ordering::Equal)
}

fn spark_float_order<T: SparkFloat>(left: T, right: T) -> std::cmp::Ordering {
    match (left.is_nan(), right.is_nan()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Greater,
        (false, true) => std::cmp::Ordering::Less,
        (false, false) => left.total_cmp(&right),
    }
}

trait SparkFloat: Copy {
    fn is_nan(self) -> bool;
    fn total_cmp(&self, other: &Self) -> std::cmp::Ordering;
}

impl SparkFloat for f32 {
    fn is_nan(self) -> bool {
        f32::is_nan(self)
    }

    fn total_cmp(&self, other: &Self) -> std::cmp::Ordering {
        f32::total_cmp(self, other)
    }
}

impl SparkFloat for f64 {
    fn is_nan(self) -> bool {
        f64::is_nan(self)
    }

    fn total_cmp(&self, other: &Self) -> std::cmp::Ordering {
        f64::total_cmp(self, other)
    }
}

/// Níveis de armazenamento disponíveis no executor local Rust.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum RddStorageLevel {
    None = 0,
    MemoryOnly = 1,
    DiskOnly = 2,
}

/// Codifica um Writable Hadoop padrão sem carregar classes Java.
pub trait HadoopWritable: Clone + Send + Sync + 'static {
    fn writable_class_name() -> &'static str;
    fn encode_writable(&self) -> Vec<u8>;
}

macro_rules! impl_hadoop_fixed_writable {
    ($type:ty, $class:literal, $encode:expr) => {
        impl HadoopWritable for $type {
            fn writable_class_name() -> &'static str {
                $class
            }

            fn encode_writable(&self) -> Vec<u8> {
                ($encode)(*self).to_vec()
            }
        }
    };
}

impl_hadoop_fixed_writable!(i32, "org.apache.hadoop.io.IntWritable", i32::to_be_bytes);
impl_hadoop_fixed_writable!(i64, "org.apache.hadoop.io.LongWritable", i64::to_be_bytes);
impl_hadoop_fixed_writable!(f32, "org.apache.hadoop.io.FloatWritable", f32::to_be_bytes);
impl_hadoop_fixed_writable!(f64, "org.apache.hadoop.io.DoubleWritable", f64::to_be_bytes);

impl HadoopWritable for bool {
    fn writable_class_name() -> &'static str {
        "org.apache.hadoop.io.BooleanWritable"
    }

    fn encode_writable(&self) -> Vec<u8> {
        vec![u8::from(*self)]
    }
}

impl HadoopWritable for String {
    fn writable_class_name() -> &'static str {
        "org.apache.hadoop.io.Text"
    }

    fn encode_writable(&self) -> Vec<u8> {
        let bytes = self.as_bytes();
        let mut output = Vec::with_capacity(bytes.len() + 5);
        write_hadoop_vint(bytes.len() as i64, &mut output)
            .expect("writing to a byte vector cannot fail");
        output.extend_from_slice(bytes);
        output
    }
}

impl HadoopWritable for Vec<u8> {
    fn writable_class_name() -> &'static str {
        "org.apache.hadoop.io.BytesWritable"
    }

    fn encode_writable(&self) -> Vec<u8> {
        let mut output = Vec::with_capacity(self.len() + 4);
        output.extend_from_slice(&(self.len() as i32).to_be_bytes());
        output.extend_from_slice(self);
        output
    }
}

impl HadoopWritable for () {
    fn writable_class_name() -> &'static str {
        "org.apache.hadoop.io.NullWritable"
    }

    fn encode_writable(&self) -> Vec<u8> {
        Vec::new()
    }
}

fn write_hadoop_vint(value: i64, output: &mut impl Write) -> Result<(), RddError> {
    if (-112..=127).contains(&value) {
        output
            .write_all(&[value as i8 as u8])
            .map_err(|error| RddError::Io(error.to_string()))?;
        return Ok(());
    }
    let mut encoded = value;
    let marker_base = if value < 0 {
        encoded ^= -1;
        -120
    } else {
        -112
    };
    let mut bytes = 0;
    let mut remaining = encoded;
    while remaining != 0 {
        remaining >>= 8;
        bytes += 1;
    }
    output
        .write_all(&[(marker_base - bytes) as i8 as u8])
        .map_err(|error| RddError::Io(error.to_string()))?;
    for index in (0..bytes).rev() {
        output
            .write_all(&[(encoded >> (index * 8)) as u8])
            .map_err(|error| RddError::Io(error.to_string()))?;
    }
    Ok(())
}

fn write_hadoop_text(value: &str, output: &mut impl Write) -> Result<(), RddError> {
    write_hadoop_vint(value.len() as i64, output)?;
    output
        .write_all(value.as_bytes())
        .map_err(|error| RddError::Io(error.to_string()))
}

/// Estimativa numérica com intervalo de confiança, no formato Spark `BoundedDouble`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct BoundedDouble {
    pub mean: f64,
    pub confidence: f64,
    pub low: f64,
    pub high: f64,
}

static NEXT_RDD_ID: AtomicU64 = AtomicU64::new(0);
static NEXT_DISK_CACHE_ID: AtomicU64 = AtomicU64::new(0);
static CHECKPOINT_DIRECTORY: OnceLock<Mutex<Option<std::path::PathBuf>>> = OnceLock::new();

struct RddMetadata {
    id: u64,
    name: Arc<Mutex<Option<String>>>,
    partitioner: Option<Arc<dyn Any + Send + Sync>>,
    persisted: Arc<AtomicBool>,
    storage_level: Arc<AtomicU8>,
    cached_partitions: Arc<Mutex<Option<Arc<dyn Any + Send + Sync>>>>,
    lineage_parents: Vec<RddLineageParent>,
    locally_checkpointed: Arc<AtomicBool>,
    checkpointed: Arc<AtomicBool>,
    local_checkpoint_progress: Arc<Mutex<LocalCheckpointProgress>>,
    checkpoint_file: Arc<Mutex<Option<String>>>,
}

enum RddCache<T> {
    Memory(Vec<Mutex<Option<Vec<T>>>>),
    Disk(DiskRddCache<T>),
}

#[derive(Default)]
struct LocalCheckpointProgress {
    seen: Vec<bool>,
    seeded: Vec<bool>,
    fully_seeded_before_mark: bool,
    last_partition: Option<usize>,
}

struct DiskRddCache<T> {
    directory: PathBuf,
    materialized: Vec<Mutex<bool>>,
    read_partition: Arc<dyn Fn(&Path) -> Result<Vec<T>, RddError> + Send + Sync>,
    write_partition: Arc<dyn Fn(&Path, &[T]) -> Result<(), RddError> + Send + Sync>,
    _type_marker: std::marker::PhantomData<fn() -> T>,
}

impl<T> DiskRddCache<T> {
    fn new(
        directory: PathBuf,
        partition_count: usize,
        read_partition: Arc<dyn Fn(&Path) -> Result<Vec<T>, RddError> + Send + Sync>,
        write_partition: Arc<dyn Fn(&Path, &[T]) -> Result<(), RddError> + Send + Sync>,
    ) -> Self {
        Self {
            directory,
            materialized: (0..partition_count).map(|_| Mutex::new(false)).collect(),
            read_partition,
            write_partition,
            _type_marker: std::marker::PhantomData,
        }
    }

    fn partition_path(&self, partition: usize) -> PathBuf {
        self.directory.join(format!("part-{partition:020}.bin"))
    }

    fn read_partition(&self, partition: usize) -> Result<Vec<T>, RddError> {
        (self.read_partition)(&self.partition_path(partition))
    }

    fn write_partition(&self, partition: usize, values: &[T]) -> Result<(), RddError> {
        let path = self.partition_path(partition);
        (self.write_partition)(&path, values)
    }

    fn clear(&self) -> Result<(), RddError> {
        match std::fs::remove_dir_all(&self.directory) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(RddError::Io(error.to_string())),
        }
    }
}

impl<T> Drop for DiskRddCache<T> {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

#[derive(Clone)]
struct RddLineageParent {
    metadata: Arc<RddMetadata>,
    partition_count: usize,
}

struct TypedRddPartitioner<K>(Arc<dyn RddPartitioner<K>>);

/// Entrada local para uma etapa RDD que exige que todas as partições executem
/// juntas. O executor Rust coordena threads do mesmo processo; não representa
/// uma barreira distribuída entre workers.
pub struct BarrierRdd<T> {
    parent: Rdd<T>,
}

struct LocalBarrierState {
    waiting: usize,
    departed: usize,
    completed: usize,
    broken: bool,
    messages: Vec<Option<String>>,
    released_messages: Option<Vec<String>>,
}

struct LocalBarrier {
    participants: usize,
    state: Mutex<LocalBarrierState>,
    changed: Condvar,
}

/// Contexto de tarefa para sincronizar partições numa etapa [`BarrierRdd`].
pub struct BarrierTaskContext {
    partition_id: usize,
    num_partitions: usize,
    barrier: Arc<LocalBarrier>,
    finished: bool,
}

impl LocalBarrier {
    fn new(participants: usize) -> Self {
        Self {
            participants,
            state: Mutex::new(LocalBarrierState {
                waiting: 0,
                departed: 0,
                completed: 0,
                broken: false,
                messages: vec![None; participants],
                released_messages: None,
            }),
            changed: Condvar::new(),
        }
    }

    fn break_barrier(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.broken = true;
            self.changed.notify_all();
        }
    }

    fn finish_task(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.completed += 1;
            if state.released_messages.is_none() && state.waiting > 0 {
                state.broken = true;
            }
            self.changed.notify_all();
        }
    }

    fn arrive(&self, partition: usize, message: Option<String>) -> Result<Vec<String>, RddError> {
        let mut state = self.state.lock().map_err(|_| RddError::CachePoisoned)?;
        while state.released_messages.is_some() && !state.broken {
            state = self
                .changed
                .wait(state)
                .map_err(|_| RddError::CachePoisoned)?;
        }
        if state.broken || state.completed > 0 {
            state.broken = true;
            self.changed.notify_all();
            return Err(RddError::BarrierBroken);
        }

        state.messages[partition] = message;
        state.waiting += 1;
        if state.waiting == self.participants {
            let messages = state
                .messages
                .iter_mut()
                .map(|message| message.take().unwrap_or_default())
                .collect::<Vec<_>>();
            state.waiting = 0;
            state.departed = 1;
            state.released_messages = Some(messages.clone());
            if self.participants == 1 {
                state.released_messages = None;
                state.departed = 0;
            }
            self.changed.notify_all();
            return Ok(messages);
        }

        while state.released_messages.is_none() && !state.broken {
            state = self
                .changed
                .wait(state)
                .map_err(|_| RddError::CachePoisoned)?;
        }
        if state.broken {
            return Err(RddError::BarrierBroken);
        }
        let messages = state
            .released_messages
            .as_ref()
            .cloned()
            .ok_or(RddError::BarrierBroken)?;
        state.departed += 1;
        if state.departed == self.participants {
            state.released_messages = None;
            state.departed = 0;
            self.changed.notify_all();
        }
        Ok(messages)
    }
}

impl BarrierTaskContext {
    /// Índice estável da partição nesta etapa.
    pub fn partition_id(&self) -> usize {
        self.partition_id
    }

    /// Quantidade de partições participantes da etapa.
    pub fn num_partitions(&self) -> usize {
        self.num_partitions
    }

    /// Aguarda até todas as partições alcançarem a mesma barreira.
    pub fn sync_barrier(&self) -> Result<(), RddError> {
        self.barrier.arrive(self.partition_id, None).map(|_| ())
    }

    /// Troca uma mensagem por partição e retorna as mensagens na ordem dos IDs.
    pub fn all_gather(&self, message: impl Into<String>) -> Result<Vec<String>, RddError> {
        self.barrier.arrive(self.partition_id, Some(message.into()))
    }

    fn finish(&mut self) {
        self.barrier.finish_task();
        self.finished = true;
    }
}

impl Drop for BarrierTaskContext {
    fn drop(&mut self) {
        if !self.finished {
            self.barrier.break_barrier();
        }
    }
}

fn execute_barrier_partitions<T, U, F>(
    parent: &Rdd<T>,
    function: &F,
) -> Result<Vec<Vec<U>>, RddError>
where
    T: Clone + Send + Sync + 'static,
    U: Clone + Send + Sync + 'static,
    F: Fn(usize, Vec<T>, &BarrierTaskContext) -> Result<Vec<U>, RddError> + Send + Sync,
{
    let partition_count = parent.partition_count;
    let inputs = (0..partition_count)
        .map(|partition| parent.compute_partition(partition))
        .collect::<Result<Vec<_>, _>>()?;
    let barrier = Arc::new(LocalBarrier::new(partition_count));

    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(partition_count);
        let mut spawn_error = None;
        for (partition, input) in inputs.into_iter().enumerate() {
            let task_barrier = Arc::clone(&barrier);
            match std::thread::Builder::new().spawn_scoped(scope, move || {
                let mut context = BarrierTaskContext {
                    partition_id: partition,
                    num_partitions: partition_count,
                    barrier: Arc::clone(&task_barrier),
                    finished: false,
                };
                let result = function(partition, input, &context);
                if result.is_ok() {
                    context.finish();
                } else {
                    task_barrier.break_barrier();
                }
                result
            }) {
                Ok(handle) => handles.push((partition, handle)),
                Err(error) => {
                    barrier.break_barrier();
                    spawn_error = Some(RddError::WorkerSpawn(error.to_string()));
                    break;
                }
            }
        }

        let mut outputs: Vec<Option<Vec<U>>> = (0..partition_count).map(|_| None).collect();
        let mut task_error = None;
        for (partition, handle) in handles {
            match handle.join() {
                Ok(Ok(output)) => outputs[partition] = Some(output),
                Ok(Err(error)) => {
                    barrier.break_barrier();
                    task_error.get_or_insert(error);
                }
                Err(_) => {
                    barrier.break_barrier();
                    task_error.get_or_insert(RddError::WorkerPanicked);
                }
            }
        }

        if let Some(error) = spawn_error.or(task_error) {
            return Err(error);
        }
        outputs
            .into_iter()
            .map(|output| output.ok_or(RddError::BarrierBroken))
            .collect()
    })
}

impl<T> BarrierRdd<T>
where
    T: Clone + Send + Sync + 'static,
{
    /// Executa uma função por partição numa etapa de barreira local e devolve
    /// um RDD lazy. Todas as partições são iniciadas concorrentemente na mesma
    /// materialização; `BarrierTaskContext` oferece `sync_barrier` e
    /// `all_gather` entre essas threads.
    pub fn map_partitions<U, F>(&self, function: F) -> Rdd<U>
    where
        U: Clone + Send + Sync + 'static,
        F: Fn(usize, Vec<T>, &BarrierTaskContext) -> Result<Vec<U>, RddError>
            + Send
            + Sync
            + 'static,
    {
        let parent = self.parent.clone();
        let function = Arc::new(function);
        let result = Arc::new(OnceLock::new());
        let result_for_compute = Arc::clone(&result);
        let function_for_compute = Arc::clone(&function);
        Rdd {
            partition_count: parent.partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived(&parent),
            compute: Arc::new(move |partition| {
                let partitions = result_for_compute
                    .get_or_init(|| {
                        execute_barrier_partitions(&parent, function_for_compute.as_ref())
                    })
                    .clone()?;
                partitions
                    .get(partition)
                    .cloned()
                    .ok_or(RddError::PartitionOutOfBounds(partition))
            }),
        }
    }
}

impl RddMetadata {
    fn new() -> Arc<Self> {
        Self::with_lineage_parents(Vec::new())
    }

    fn derived<T>(parent: &Rdd<T>) -> Arc<Self> {
        Self::derived_from(vec![(Arc::clone(&parent.metadata), parent.partition_count)])
    }

    fn derived_preserving_partitioner<T>(parent: &Rdd<T>) -> Arc<Self> {
        let mut metadata = Self::derived(parent);
        Arc::get_mut(&mut metadata)
            .expect("new RDD metadata has no aliases")
            .partitioner = parent.metadata.partitioner.clone();
        metadata
    }

    fn derived_with_partitioner<T, K: 'static>(
        parent: &Rdd<T>,
        partitioner: Arc<dyn RddPartitioner<K>>,
    ) -> Arc<Self> {
        let mut metadata = Self::derived(parent);
        Arc::get_mut(&mut metadata)
            .expect("new RDD metadata has no aliases")
            .partitioner = Some(Arc::new(TypedRddPartitioner(partitioner)));
        metadata
    }

    fn partitioner<K: 'static>(&self) -> Option<&dyn RddPartitioner<K>> {
        self.partitioner
            .as_ref()?
            .as_ref()
            .downcast_ref::<TypedRddPartitioner<K>>()
            .map(|partitioner| partitioner.0.as_ref())
    }

    fn derived_from(parents: Vec<(Arc<Self>, usize)>) -> Arc<Self> {
        Self::with_lineage_parents(
            parents
                .into_iter()
                .map(|(metadata, partition_count)| RddLineageParent {
                    metadata,
                    partition_count,
                })
                .collect(),
        )
    }

    fn with_lineage_parents(lineage_parents: Vec<RddLineageParent>) -> Arc<Self> {
        Arc::new(Self {
            id: NEXT_RDD_ID.fetch_add(1, Ordering::Relaxed),
            name: Arc::new(Mutex::new(None)),
            partitioner: None,
            persisted: Arc::new(AtomicBool::new(false)),
            storage_level: Arc::new(AtomicU8::new(RddStorageLevel::None as u8)),
            cached_partitions: Arc::new(Mutex::new(None)),
            lineage_parents,
            locally_checkpointed: Arc::new(AtomicBool::new(false)),
            checkpointed: Arc::new(AtomicBool::new(false)),
            local_checkpoint_progress: Arc::new(Mutex::new(LocalCheckpointProgress::default())),
            checkpoint_file: Arc::new(Mutex::new(None)),
        })
    }

    fn cached(&self) -> Arc<Self> {
        Arc::new(Self {
            id: self.id,
            name: Arc::clone(&self.name),
            partitioner: self.partitioner.clone(),
            persisted: Arc::clone(&self.persisted),
            storage_level: Arc::clone(&self.storage_level),
            cached_partitions: Arc::clone(&self.cached_partitions),
            lineage_parents: self.lineage_parents.clone(),
            locally_checkpointed: Arc::clone(&self.locally_checkpointed),
            checkpointed: Arc::clone(&self.checkpointed),
            local_checkpoint_progress: Arc::clone(&self.local_checkpoint_progress),
            checkpoint_file: Arc::clone(&self.checkpoint_file),
        })
    }

    fn durably_checkpointed(&self, path: String) -> Arc<Self> {
        Arc::new(Self {
            id: self.id,
            name: Arc::clone(&self.name),
            partitioner: self.partitioner.clone(),
            persisted: Arc::new(AtomicBool::new(false)),
            storage_level: Arc::new(AtomicU8::new(RddStorageLevel::None as u8)),
            cached_partitions: Arc::new(Mutex::new(None)),
            lineage_parents: self.lineage_parents.clone(),
            locally_checkpointed: Arc::new(AtomicBool::new(false)),
            checkpointed: Arc::new(AtomicBool::new(true)),
            local_checkpoint_progress: Arc::new(Mutex::new(LocalCheckpointProgress::default())),
            checkpoint_file: Arc::new(Mutex::new(Some(path))),
        })
    }
}

fn append_rdd_debug_lineage(
    metadata: &RddMetadata,
    partition_count: usize,
    depth: usize,
    output: &mut String,
) -> Result<(), RddError> {
    let name = metadata
        .name
        .lock()
        .map_err(|_| RddError::CachePoisoned)?
        .clone()
        .unwrap_or_else(|| "RDD".to_owned());
    if depth == 0 {
        output.push_str(&format!(
            "({}): {} [{} partitions]",
            metadata.id, name, partition_count
        ));
    } else {
        output.push_str(&format!(
            "\n{}|  ({}): {} [{} partitions]",
            "   ".repeat(depth - 1),
            metadata.id,
            name,
            partition_count
        ));
    }
    for parent in &metadata.lineage_parents {
        append_rdd_debug_lineage(&parent.metadata, parent.partition_count, depth + 1, output)?;
    }
    Ok(())
}

/// Define o diretório local usado por [`Rdd::checkpoint`].
///
/// Isso corresponde ao `SparkContext.setCheckpointDir` em um executor de
/// processo único. O diretório é configuração global do processo Rust; para
/// escolher um caminho por RDD, use [`Rdd::checkpoint_to`].
pub fn set_checkpoint_dir<P: AsRef<Path>>(path: P) -> Result<(), RddError> {
    let directory = CHECKPOINT_DIRECTORY.get_or_init(|| Mutex::new(None));
    *directory.lock().map_err(|_| RddError::CachePoisoned)? = Some(path.as_ref().to_path_buf());
    Ok(())
}

/// Itera pelo resultado do RDD materializando uma partição por vez.
pub struct LocalRddIterator<T> {
    rdd: Rdd<T>,
    next_partition: usize,
    current_partition: std::vec::IntoIter<T>,
    prefetch_partitions: bool,
    prefetched_partition: Option<std::sync::mpsc::Receiver<Result<Vec<T>, RddError>>>,
    prefetch_error: Option<RddError>,
    failed: bool,
}

impl<T> Iterator for LocalRddIterator<T>
where
    T: Clone + Send + Sync + 'static,
{
    type Item = Result<T, RddError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        if let Some(value) = self.current_partition.next() {
            return Some(Ok(value));
        }
        if let Some(error) = self.prefetch_error.take() {
            self.failed = true;
            return Some(Err(error));
        }
        while self.prefetched_partition.is_some() || self.next_partition < self.rdd.partition_count
        {
            let result = if let Some(receiver) = self.prefetched_partition.take() {
                match receiver.recv() {
                    Ok(result) => result,
                    Err(_) => Err(RddError::WorkerPanicked),
                }
            } else {
                let partition = self.next_partition;
                self.next_partition += 1;
                self.rdd.compute_partition(partition)
            };
            match result {
                Ok(values) => {
                    self.current_partition = values.into_iter();
                    if self.prefetch_partitions {
                        if let Err(error) = self.schedule_prefetch() {
                            self.prefetch_error = Some(error);
                        }
                    }
                    if let Some(value) = self.current_partition.next() {
                        return Some(Ok(value));
                    }
                }
                Err(error) => {
                    self.failed = true;
                    return Some(Err(error));
                }
            }
        }
        None
    }
}

impl<T> LocalRddIterator<T>
where
    T: Clone + Send + Sync + 'static,
{
    fn schedule_prefetch(&mut self) -> Result<(), RddError> {
        if !self.prefetch_partitions
            || self.prefetched_partition.is_some()
            || self.next_partition >= self.rdd.partition_count
        {
            return Ok(());
        }
        let partition = self.next_partition;
        self.next_partition += 1;
        let rdd = self.rdd.clone();
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        std::thread::Builder::new()
            .name(format!("rdd-prefetch-{partition}"))
            .spawn(move || {
                let _ = sender.send(rdd.compute_partition(partition));
            })
            .map_err(|error| RddError::WorkerSpawn(error.to_string()))?;
        self.prefetched_partition = Some(receiver);
        Ok(())
    }
}

impl<T> Clone for Rdd<T> {
    fn clone(&self) -> Self {
        Self {
            partition_count: self.partition_count,
            compute: Arc::clone(&self.compute),
            cache_clear: self.cache_clear.as_ref().map(Arc::clone),
            metadata: Arc::clone(&self.metadata),
        }
    }
}

fn zero_partition_rdd<T>() -> Rdd<T> {
    Rdd {
        partition_count: 0,
        cache_clear: None,
        metadata: RddMetadata::new(),
        compute: Arc::new(|requested| Err(RddError::PartitionOutOfBounds(requested))),
    }
}

fn spark_range_partition<K: PartialOrd + 'static>(
    key: &K,
    sorted_samples: &[K],
    partitions: usize,
    ascending: bool,
) -> usize {
    if sorted_samples.is_empty() {
        return if ascending { 0 } else { partitions - 1 };
    }

    let mut lower = 0_usize;
    let mut upper = partitions - 1;
    while lower < upper {
        let middle = (lower + upper) / 2;
        let boundary_index =
            ((sorted_samples.len() as f64) * (middle + 1) as f64 / partitions as f64) as usize;
        let boundary = &sorted_samples[boundary_index.min(sorted_samples.len() - 1)];
        if spark_order(boundary, key).is_lt() {
            lower = middle + 1;
        } else {
            upper = middle;
        }
    }

    if ascending {
        lower
    } else {
        partitions - 1 - lower
    }
}

impl<T> Rdd<T>
where
    T: Clone + Send + Sync + 'static,
{
    /// Divide os valores em intervalos contíguos com limites `floor(i * N / P)`,
    /// como `SparkContext.parallelize`, e mantém a fonte em memória.
    pub fn parallelize(values: Vec<T>, partitions: usize) -> Result<Self, RddError> {
        // Spark's public RDD APIs represent partition counts as signed 32-bit
        // integers. Reject out-of-range requests before allocating one Vec per
        // partition, which could otherwise attempt an enormous allocation.
        if partitions == 0 || partitions > i32::MAX as usize {
            return Err(RddError::InvalidPartitionCount);
        }

        let value_count = values.len();
        let mut source = Vec::with_capacity(partitions);
        let mut values = values.into_iter();
        for index in 0..partitions {
            let start = (index as u128 * value_count as u128) / partitions as u128;
            let end = ((index + 1) as u128 * value_count as u128) / partitions as u128;
            let length = usize::try_from(end - start).expect("a slice length fits in usize");
            source.push(values.by_ref().take(length).collect());
        }

        let compute = Arc::new(move |partition| {
            source
                .get(partition)
                .cloned()
                .ok_or(RddError::PartitionOutOfBounds(partition))
        });
        Ok(Self {
            partition_count: partitions,
            compute,
            cache_clear: None,
            metadata: RddMetadata::new(),
        })
    }

    /// Identificador local e estável durante a vida deste RDD.
    pub fn id(&self) -> u64 {
        self.metadata.id
    }

    /// Nome opcional associado ao RDD.
    pub fn name(&self) -> Result<Option<String>, RddError> {
        self.metadata
            .name
            .lock()
            .map(|name| name.clone())
            .map_err(|_| RddError::CachePoisoned)
    }

    /// Define o nome visível deste RDD e retorna o próprio RDD para encadeamento.
    pub fn set_name(&self, name: impl Into<String>) -> Result<&Self, RddError> {
        *self
            .metadata
            .name
            .lock()
            .map_err(|_| RddError::CachePoisoned)? = Some(name.into());
        Ok(self)
    }

    /// Representação textual da identidade e da quantidade de partições local.
    pub fn to_debug_string(&self) -> Result<String, RddError> {
        let mut output = String::new();
        append_rdd_debug_lineage(&self.metadata, self.partition_count, 0, &mut output)?;
        Ok(output)
    }

    pub fn num_partitions(&self) -> usize {
        self.partition_count
    }

    /// Cria uma etapa de barreira local. A etapa só é executada quando o RDD
    /// resultante é materializado e inicia uma thread por partição para que as
    /// operações de sincronização sejam reais dentro do processo Rust.
    pub fn barrier(&self) -> BarrierRdd<T> {
        BarrierRdd {
            parent: self.clone(),
        }
    }

    /// Empacota cada partição em um único elemento, preservando suas fronteiras.
    pub fn glom(&self) -> Rdd<Vec<T>> {
        let parent = self.clone();
        Rdd {
            partition_count: self.partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived(&parent),
            compute: Arc::new(move |partition| Ok(vec![parent.compute_partition(partition)?])),
        }
    }

    /// Anexa os IDs estáveis `índice_local * quantidade_de_partições + partição`.
    pub fn zip_with_unique_id(&self) -> Rdd<(T, i64)> {
        let parent = self.clone();
        let partition_count = self.partition_count as i64;
        Rdd {
            partition_count: self.partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived(&parent),
            compute: Arc::new(move |partition| {
                let partition_id = partition as i64;
                parent
                    .compute_partition(partition)?
                    .into_iter()
                    .enumerate()
                    .map(|(index, value)| {
                        let index = index as i64;
                        let id = index
                            .wrapping_mul(partition_count)
                            .wrapping_add(partition_id);
                        Ok((value, id))
                    })
                    .collect()
            }),
        }
    }

    /// Amostra cada partição com RNG compatível com o XORShift do Spark.
    /// Sem reposição, `fraction` é uma probabilidade em `[0, 1]`; com reposição,
    /// é o número esperado de cópias por elemento e pode ser maior que um.
    pub fn sample(
        &self,
        with_replacement: bool,
        fraction: f64,
        seed: i64,
    ) -> Result<Self, RddError> {
        // RDD.sample validates fraction >= 0 before constructing a sampler.
        // BernoulliSampler and PoissonSampler have their own 1e-6 tolerance,
        // but that tolerance cannot make a negative value valid through this
        // public RDD API. The upper tolerance applies only to BernoulliSampler.
        let above_spark_bernoulli_tolerance = !with_replacement && fraction > 1.0 + 1e-6;
        if !fraction.is_finite() || fraction < 0.0 || above_spark_bernoulli_tolerance {
            return Err(RddError::InvalidSamplingFraction);
        }
        let parent = self.clone();
        Ok(Self {
            partition_count: self.partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived(&parent),
            compute: Arc::new(move |partition| {
                let partition_seed = seed.wrapping_add(partition as i64);
                let mut rng = SparkXorShiftRandom::new(partition_seed);
                let mut poisson_rng = CommonsMathPoisson::new(partition_seed);
                let mut bernoulli_gap = (!with_replacement && fraction > 0.0 && fraction <= 0.4)
                    .then(|| GapSampling::new(fraction, &mut rng));
                let mut poisson_gap = (with_replacement && fraction > 0.0 && fraction <= 0.4)
                    .then(|| GapSamplingReplacement::new(fraction, &mut rng));
                let mut output = Vec::new();
                for value in parent.compute_partition(partition)? {
                    let copies = if with_replacement {
                        if let Some(gap) = poisson_gap.as_mut() {
                            gap.sample(&mut rng)?
                        } else {
                            poisson_rng.sample(fraction)?
                        }
                    } else if fraction == 0.0 {
                        0
                    } else if fraction == 1.0 {
                        1
                    } else if let Some(gap) = bernoulli_gap.as_mut() {
                        gap.sample(&mut rng)
                    } else {
                        usize::from(rng.next_double() <= fraction)
                    };
                    output
                        .try_reserve(copies)
                        .map_err(|_| RddError::SampleSizeOverflow)?;
                    output.extend(std::iter::repeat_n(value, copies));
                }
                Ok(output)
            }),
        })
    }

    /// Divide o RDD em amostras disjuntas proporcionais aos pesos.
    /// Os limites cumulativos compartilham o mesmo RNG por partição, como
    /// `RDD.randomSplit` no Spark, de modo que uma linha não entra em duas partes.
    pub fn random_split(&self, weights: &[f64], seed: i64) -> Result<Vec<Self>, RddError> {
        if weights.is_empty()
            || weights
                .iter()
                .any(|weight| !weight.is_finite() || *weight < 0.0)
        {
            return Err(RddError::InvalidSplitWeights);
        }
        let total = weights.iter().sum::<f64>();
        // Spark sums finite weights using f64 arithmetic. Large finite inputs
        // can therefore overflow the sum to +Infinity; Spark accepts that
        // result and the normalized cumulative boundaries collapse to zero.
        if total.is_nan() || total <= 0.0 {
            return Err(RddError::InvalidSplitWeights);
        }

        let mut lower = 0.0;
        let mut splits = Vec::with_capacity(weights.len());
        for weight in weights {
            let upper = lower + *weight / total;
            splits.push(self.sample_in_range(lower, upper, seed));
            lower = upper;
        }
        Ok(splits)
    }

    fn sample_in_range(&self, lower: f64, upper: f64, seed: i64) -> Self {
        let parent = self.clone();
        Self {
            partition_count: self.partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived(&parent),
            compute: Arc::new(move |partition| {
                let partition_seed = seed.wrapping_add(partition as i64);
                let mut rng = SparkXorShiftRandom::new(partition_seed);
                Ok(parent
                    .compute_partition(partition)?
                    .into_iter()
                    .filter(|_| {
                        let value = rng.next_double();
                        value >= lower && value < upper
                    })
                    .collect())
            }),
        }
    }

    /// Ordena globalmente pela chave e distribui faixas ordenadas nas partições.
    /// Para mais de uma partição, conta e amostra durante a construção, como
    /// PySpark; o sort final continua lazy até a primeira leitura.
    pub fn sort_by<K, F>(&self, key: F, ascending: bool) -> Rdd<T>
    where
        K: PartialOrd + Send + 'static,
        F: Fn(&T) -> K + Send + Sync + 'static,
    {
        self.sort_by_with_partitions(self.partition_count, key, ascending)
            .expect("the existing partition count is valid")
    }

    /// Variante de `sort_by` que corresponde ao argumento opcional
    /// `numPartitions` de PySpark. Mantém chaves iguais na mesma partição.
    pub fn sort_by_with_partitions<K, F>(
        &self,
        partition_count: usize,
        key: F,
        ascending: bool,
    ) -> Result<Rdd<T>, RddError>
    where
        K: PartialOrd + Send + 'static,
        F: Fn(&T) -> K + Send + Sync + 'static,
    {
        if partition_count == 0 || partition_count > i32::MAX as usize {
            return Err(RddError::InvalidPartitionCount);
        }

        let (output_partition_count, samples) = if partition_count == 1 {
            (self.partition_count.min(1), None)
        } else {
            let mut count = 0_usize;
            for partition in 0..self.partition_count {
                let values = self.compute_partition(partition)?;
                count = count
                    .checked_add(values.len())
                    .ok_or(RddError::CountOverflow)?;
                for value in values {
                    let _ = key(&value);
                }
            }
            if count == 0 {
                // PySpark's count-then-empty fast path returns the input RDD,
                // retaining its original partition count.
                return Ok(self.clone());
            }

            let fraction = ((partition_count as f64 * 20.0) / count.max(1) as f64).min(1.0);
            let mut samples = Vec::new();
            for partition in 0..self.partition_count {
                let mut rng = PythonRandom::new(1_i64 ^ partition as i64);
                for _ in 0..10 {
                    let _ = rng.randint(0, 1)?;
                }
                for value in self.compute_partition(partition)? {
                    let sampled_key = key(&value);
                    if rng.random() < fraction {
                        samples.push(sampled_key);
                    }
                }
            }
            samples.sort_by(|left, right| spark_order(left, right));
            (partition_count, Some(samples))
        };
        let parent = self.clone();
        let materialized = Arc::new(Mutex::<Option<Result<Vec<Vec<T>>, RddError>>>::new(None));
        let key = Arc::new(key);
        let samples = Arc::new(Mutex::new(samples));
        Ok(Rdd {
            partition_count: output_partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived(&parent),
            compute: Arc::new(move |requested| {
                if requested >= output_partition_count {
                    return Err(RddError::PartitionOutOfBounds(requested));
                }
                let mut cache = materialized.lock().map_err(|_| RddError::CachePoisoned)?;
                if cache.is_none() {
                    let mut values = Vec::new();
                    for partition in 0..parent.partition_count {
                        match parent.compute_partition(partition) {
                            Ok(partition_values) => values.extend(
                                partition_values
                                    .into_iter()
                                    .map(|value| (key(&value), value)),
                            ),
                            Err(error) => {
                                *cache = Some(Err(error));
                                break;
                            }
                        }
                    }
                    if cache.is_none() {
                        values.sort_by(|left, right| {
                            let ordering = spark_order(&left.0, &right.0);
                            if ascending {
                                ordering
                            } else {
                                ordering.reverse()
                            }
                        });
                        let mut sorted_partitions = std::iter::repeat_with(Vec::new)
                            .take(output_partition_count)
                            .collect::<Vec<Vec<T>>>();
                        if output_partition_count == 1 {
                            sorted_partitions[0] =
                                values.into_iter().map(|(_, value)| value).collect();
                        } else {
                            let samples = samples.lock().map_err(|_| RddError::CachePoisoned)?;
                            if let Some(samples) = samples.as_ref() {
                                for (value_key, value) in values {
                                    let partition = spark_range_partition(
                                        &value_key,
                                        samples,
                                        output_partition_count,
                                        ascending,
                                    );
                                    sorted_partitions[partition].push(value);
                                }
                            }
                        }
                        *cache = Some(Ok(sorted_partitions));
                    }
                }
                match cache.as_ref().expect("sort result is cached") {
                    Ok(partitions) => partitions
                        .get(requested)
                        .cloned()
                        .ok_or(RddError::PartitionOutOfBounds(requested)),
                    Err(error) => Err(error.clone()),
                }
            }),
        })
    }

    /// Retorna uma linhagem que mantém os resultados computados em memória,
    /// uma vez por partição e sob demanda.
    pub fn cache(&self) -> Self {
        let metadata = self.metadata.cached();
        if let Ok(mut cached_partitions) = metadata.cached_partitions.lock() {
            if cached_partitions.is_none() {
                let partitions = Arc::new(RddCache::Memory(
                    (0..self.partition_count)
                        .map(|_| Mutex::<Option<Vec<T>>>::new(None))
                        .collect::<Vec<_>>(),
                ));
                let erased: Arc<dyn Any + Send + Sync> = partitions;
                *cached_partitions = Some(erased);
                metadata
                    .storage_level
                    .store(RddStorageLevel::MemoryOnly as u8, Ordering::Release);
            }
        }
        metadata.persisted.store(true, Ordering::Release);
        Self {
            partition_count: self.partition_count,
            compute: Arc::clone(&self.compute),
            cache_clear: None,
            metadata,
        }
    }

    /// Alias de `cache`; o nível atual é memória local do processo Rust.
    pub fn persist(&self) -> Self {
        self.cache()
    }

    /// Persiste cada partição lazily em um arquivo local serializado.
    ///
    /// O cache não usa Hadoop nem replica dados entre processos. Tipos do RDD
    /// precisam implementar serde para o formato interno bincode.
    pub fn persist_disk(&self) -> Result<Self, RddError>
    where
        T: Serialize + DeserializeOwned,
    {
        let metadata = self.metadata.cached();
        let mut cached_partitions = metadata
            .cached_partitions
            .lock()
            .map_err(|_| RddError::CachePoisoned)?;
        if cached_partitions.is_none() {
            let directory = new_disk_cache_directory(self.id())?;
            let read_partition: Arc<dyn Fn(&Path) -> Result<Vec<T>, RddError> + Send + Sync> =
                Arc::new(read_disk_cache_partition::<T>);
            let write_partition: Arc<dyn Fn(&Path, &[T]) -> Result<(), RddError> + Send + Sync> =
                Arc::new(write_disk_cache_partition::<T>);
            let disk_cache = Arc::new(RddCache::Disk(DiskRddCache::new(
                directory,
                self.partition_count,
                read_partition,
                write_partition,
            )));
            let erased: Arc<dyn Any + Send + Sync> = disk_cache;
            *cached_partitions = Some(erased);
            metadata
                .storage_level
                .store(RddStorageLevel::DiskOnly as u8, Ordering::Release);
        }
        metadata.persisted.store(true, Ordering::Release);
        drop(cached_partitions);
        Ok(Self {
            partition_count: self.partition_count,
            compute: Arc::clone(&self.compute),
            cache_clear: None,
            metadata,
        })
    }

    /// Nível de armazenamento ativo nesta instância local do RDD.
    pub fn get_storage_level(&self) -> RddStorageLevel {
        match self.metadata.storage_level.load(Ordering::Acquire) {
            value if value == RddStorageLevel::MemoryOnly as u8 => RddStorageLevel::MemoryOnly,
            value if value == RddStorageLevel::DiskOnly as u8 => RddStorageLevel::DiskOnly,
            _ => RddStorageLevel::None,
        }
    }

    /// Marca o RDD para checkpoint local, mantendo os dados no cache do
    /// processo. O cálculo continua lazy e o checkpoint só fica completo
    /// depois que uma ação percorre todas as partições.
    pub fn local_checkpoint(&self) -> Result<Self, RddError> {
        let checkpoint = self.cache();
        let seeded = checkpoint.cached_partition_flags()?;
        {
            let mut progress = checkpoint
                .metadata
                .local_checkpoint_progress
                .lock()
                .map_err(|_| RddError::CachePoisoned)?;
            progress.seen = vec![false; checkpoint.partition_count];
            progress.fully_seeded_before_mark =
                checkpoint.partition_count > 0 && seeded.iter().all(|cached| *cached);
            progress.seeded = seeded;
            progress.last_partition = None;
        }
        checkpoint
            .metadata
            .locally_checkpointed
            .store(true, Ordering::Release);
        checkpoint
            .metadata
            .checkpointed
            .store(false, Ordering::Release);
        Ok(checkpoint)
    }

    fn cached_partition_flags(&self) -> Result<Vec<bool>, RddError> {
        let mut flags = vec![false; self.partition_count];
        let cached_partitions = self
            .metadata
            .cached_partitions
            .lock()
            .map_err(|_| RddError::CachePoisoned)?
            .clone();
        let Some(cached_partitions) = cached_partitions else {
            return Ok(flags);
        };
        let cache = cached_partitions
            .downcast::<RddCache<T>>()
            .map_err(|_| RddError::CachePoisoned)?;
        match cache.as_ref() {
            RddCache::Memory(partitions) => {
                for (partition, slot) in partitions.iter().enumerate() {
                    flags[partition] = slot.lock().map_err(|_| RddError::CachePoisoned)?.is_some();
                }
            }
            RddCache::Disk(disk) => {
                for (partition, slot) in disk.materialized.iter().enumerate() {
                    flags[partition] = *slot.lock().map_err(|_| RddError::CachePoisoned)?;
                }
            }
        }
        Ok(flags)
    }

    /// Grava um checkpoint confiável em diretório local e retorna uma linhagem
    /// que lê exclusivamente os arquivos de checkpoint. Os registros usam
    /// serde/bincode; o formato é interno a este motor, não intercambiável com
    /// os checkpoints binários da JVM do Apache Spark.
    pub fn checkpoint_to<P: AsRef<Path>>(&self, path: P) -> Result<Self, RddError>
    where
        T: Serialize + DeserializeOwned,
    {
        let path = path.as_ref();
        std::fs::create_dir(path).map_err(|error| RddError::Io(error.to_string()))?;
        let result = (|| {
            for partition in 0..self.partition_count {
                let file_path = checkpoint_partition_path(path, partition);
                let file = std::fs::File::create(file_path)
                    .map_err(|error| RddError::Io(error.to_string()))?;
                let mut writer = BufWriter::new(file);
                writer
                    .write_all(b"SRDDCP\x01")
                    .map_err(|error| RddError::Io(error.to_string()))?;
                for item in self.compute_partition(partition)? {
                    let encoded = bincode::serialize(&item)
                        .map_err(|error| RddError::CheckpointSerialization(error.to_string()))?;
                    let length = u64::try_from(encoded.len())
                        .map_err(|_| RddError::SequenceRecordTooLarge)?;
                    writer
                        .write_all(&length.to_be_bytes())
                        .and_then(|_| writer.write_all(&encoded))
                        .map_err(|error| RddError::Io(error.to_string()))?;
                }
                writer
                    .flush()
                    .map_err(|error| RddError::Io(error.to_string()))?;
            }
            std::fs::File::create(path.join("_SUCCESS"))
                .map_err(|error| RddError::Io(error.to_string()))?;
            Ok(())
        })();
        if let Err(error) = result {
            let _ = std::fs::remove_dir_all(path);
            return Err(error);
        }

        let checkpoint_path =
            std::fs::canonicalize(path).map_err(|error| RddError::Io(error.to_string()))?;
        let compute_path = checkpoint_path.clone();
        let checkpoint_file = checkpoint_path.to_string_lossy().into_owned();
        let partition_count = self.partition_count;
        Ok(Self {
            partition_count,
            compute: Arc::new(move |partition| {
                if partition >= partition_count {
                    return Err(RddError::PartitionOutOfBounds(partition));
                }
                read_checkpoint_partition(&compute_path, partition)
            }),
            cache_clear: None,
            metadata: self.metadata.durably_checkpointed(checkpoint_file),
        })
    }

    /// Grava imediatamente um checkpoint durável no diretório configurado
    /// por [`set_checkpoint_dir`] e retorna um RDD que lê somente esse snapshot.
    ///
    /// O Spark marca o checkpoint e o materializa na próxima ação. Este
    /// executor local materializa durante esta chamada porque ainda não possui
    /// um scheduler que possa anexar a gravação a uma ação posterior.
    pub fn checkpoint(&self) -> Result<Self, RddError>
    where
        T: Serialize + DeserializeOwned,
    {
        let directory = CHECKPOINT_DIRECTORY
            .get_or_init(|| Mutex::new(None))
            .lock()
            .map_err(|_| RddError::CachePoisoned)?
            .clone()
            .ok_or(RddError::CheckpointDirectoryNotConfigured)?;
        std::fs::create_dir_all(&directory).map_err(|error| RddError::Io(error.to_string()))?;
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|error| RddError::Io(error.to_string()))?
            .as_nanos();
        self.checkpoint_to(directory.join(format!("rdd-{}-{nonce}", self.id())))
    }

    /// Informa se este RDD lê de um checkpoint mantido apenas na memória local.
    pub fn is_locally_checkpointed(&self) -> bool {
        self.metadata.locally_checkpointed.load(Ordering::Acquire)
    }

    /// Informa se os dados deste RDD já foram materializados como checkpoint.
    /// Checkpoints locais em memória e checkpoints duráveis do formato interno
    /// Rust podem ser consultados por este estado.
    pub fn is_checkpointed(&self) -> bool {
        self.metadata.checkpointed.load(Ordering::Acquire)
    }

    /// Caminho do checkpoint durável, se houver.
    pub fn get_checkpoint_file(&self) -> Option<String> {
        self.metadata
            .checkpoint_file
            .lock()
            .ok()
            .and_then(|path| path.clone())
    }

    /// Limpa as partições em cache; consultas futuras recalculam a linhagem.
    pub fn unpersist(&self) -> Result<(), RddError> {
        if let Some(clear) = &self.cache_clear {
            clear()?;
        }
        self.metadata.persisted.store(false, Ordering::Release);
        self.metadata
            .storage_level
            .store(RddStorageLevel::None as u8, Ordering::Release);
        let cached_partitions = self
            .metadata
            .cached_partitions
            .lock()
            .map_err(|_| RddError::CachePoisoned)?
            .take();
        if let Some(cached_partitions) = cached_partitions {
            let cache = cached_partitions
                .downcast::<RddCache<T>>()
                .map_err(|_| RddError::CachePoisoned)?;
            match cache.as_ref() {
                RddCache::Memory(partitions) => {
                    for slot in partitions {
                        *slot.lock().map_err(|_| RddError::CachePoisoned)? = None;
                    }
                }
                RddCache::Disk(disk) => disk.clear()?,
            }
        }
        Ok(())
    }

    /// Limpa dependências de shuffle, quando houver alguma no runtime local.
    ///
    /// O executor local não grava arquivos de shuffle; seus operadores mantêm
    /// closures de linhagem necessárias para recalcular partições. Por isso,
    /// não há dependência de shuffle nem arquivo temporário que esta chamada
    /// possa remover com segurança.
    pub fn clean_shuffle_dependencies(&self) {}

    /// Variante que aceita o argumento `blocking` da API PySpark. A limpeza
    /// local é síncrona e atualmente não tem arquivos de shuffle para remover.
    pub fn clean_shuffle_dependencies_with_blocking(&self, _blocking: bool) {
        self.clean_shuffle_dependencies();
    }

    fn pickle_batches<U: Serialize>(
        values: &[U],
        batch_size: i32,
    ) -> Result<Vec<Vec<u8>>, RddError> {
        if batch_size < 0 {
            return Err(RddError::InvalidPickleBatchSize);
        }

        let mut batches = Vec::new();
        let mut offset = 0usize;
        let mut next_batch_size = if batch_size == 0 {
            1usize
        } else {
            batch_size as usize
        };
        const TARGET_PICKLE_BATCH_BYTES: usize = 1 << 16;

        while offset < values.len() {
            let end = offset.saturating_add(next_batch_size).min(values.len());
            let serialized =
                serde_pickle::to_vec(&&values[offset..end], serde_pickle::SerOptions::new())
                    .map_err(|error| RddError::PickleSerialization(error.to_string()))?;
            let serialized_size = serialized.len();
            batches.push(serialized);
            offset = end;

            if batch_size == 0 {
                if serialized_size < TARGET_PICKLE_BATCH_BYTES {
                    next_batch_size = next_batch_size.saturating_mul(2).max(1);
                } else if serialized_size > TARGET_PICKLE_BATCH_BYTES.saturating_mul(10)
                    && next_batch_size > 1
                {
                    next_batch_size = (next_batch_size / 2).max(1);
                }
            }
        }

        Ok(batches)
    }

    fn serialize_pickle_object_batch(pickle_batches: &[Vec<u8>]) -> Result<Vec<u8>, RddError> {
        use serde_java::{ArrayWriter, Class, ObjectWriter};

        // serde-java's generic class_of_array assumes the component has an
        // object class name and turns byte[] into the invalid descriptor
        // `[L[B;`. Java byte[][] uses the primitive-array descriptor `[[B`.
        let class = Class::builder("[[B", 5_475_560_301_672_258_359)
            .signature("[[B")
            .build();
        let mut serialized = Vec::new();
        let mut writer = ObjectWriter::new(&mut serialized)
            .map_err(|error| RddError::PickleSerialization(error.to_string()))?;
        writer
            .begin_array(&class, pickle_batches.len())
            .map_err(|error| RddError::PickleSerialization(error.to_string()))?;
        writer
            .with_dyn(|writer| {
                for batch in pickle_batches {
                    writer.write_all(batch)?;
                }
                Ok::<(), std::io::Error>(())
            })
            .map_err(|error| RddError::PickleSerialization(error.to_string()))?;
        Ok(serialized)
    }

    /// Transforma cada elemento quando uma ação executar a partição.
    pub fn map<U, F>(&self, function: F) -> Rdd<U>
    where
        U: Clone + Send + Sync + 'static,
        F: Fn(T) -> U + Send + Sync + 'static,
    {
        self.map_with_preserves_partitioning(function, false)
    }

    /// Variante de [`Rdd::map`] que permite conservar o particionador quando
    /// a função mantém cada chave na partição de origem.
    pub fn map_with_preserves_partitioning<U, F>(
        &self,
        function: F,
        preserves_partitioning: bool,
    ) -> Rdd<U>
    where
        U: Clone + Send + Sync + 'static,
        F: Fn(T) -> U + Send + Sync + 'static,
    {
        let parent = self.clone();
        Rdd {
            partition_count: self.partition_count,
            cache_clear: None,
            metadata: if preserves_partitioning {
                RddMetadata::derived_preserving_partitioner(&parent)
            } else {
                RddMetadata::derived(&parent)
            },
            compute: Arc::new(move |partition| {
                Ok(parent
                    .compute_partition(partition)?
                    .into_iter()
                    .map(&function)
                    .collect())
            }),
        }
    }

    /// Mantém elementos cujo predicado retorna `true`.
    pub fn filter<F>(&self, predicate: F) -> Self
    where
        F: Fn(&T) -> bool + Send + Sync + 'static,
    {
        let parent = self.clone();
        Self {
            partition_count: self.partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived_preserving_partitioner(&parent),
            compute: Arc::new(move |partition| {
                Ok(parent
                    .compute_partition(partition)?
                    .into_iter()
                    .filter(|value| predicate(value))
                    .collect())
            }),
        }
    }

    /// Expande cada elemento em zero ou mais valores.
    pub fn flat_map<U, I, F>(&self, function: F) -> Rdd<U>
    where
        U: Clone + Send + Sync + 'static,
        I: IntoIterator<Item = U>,
        I::IntoIter: Send,
        F: Fn(T) -> I + Send + Sync + 'static,
    {
        self.flat_map_with_preserves_partitioning(function, false)
    }

    /// Variante de [`Rdd::flat_map`] que permite conservar o particionador
    /// quando todos os resultados continuam associados à chave de origem.
    pub fn flat_map_with_preserves_partitioning<U, I, F>(
        &self,
        function: F,
        preserves_partitioning: bool,
    ) -> Rdd<U>
    where
        U: Clone + Send + Sync + 'static,
        I: IntoIterator<Item = U>,
        I::IntoIter: Send,
        F: Fn(T) -> I + Send + Sync + 'static,
    {
        let parent = self.clone();
        Rdd {
            partition_count: self.partition_count,
            cache_clear: None,
            metadata: if preserves_partitioning {
                RddMetadata::derived_preserving_partitioner(&parent)
            } else {
                RddMetadata::derived(&parent)
            },
            compute: Arc::new(move |partition| {
                Ok(parent
                    .compute_partition(partition)?
                    .into_iter()
                    .flat_map(&function)
                    .collect())
            }),
        }
    }

    /// Processa uma partição inteira por chamada, mantendo a fronteira lazy.
    pub fn map_partitions<U, F>(&self, function: F) -> Rdd<U>
    where
        U: Clone + Send + Sync + 'static,
        F: Fn(Vec<T>) -> Vec<U> + Send + Sync + 'static,
    {
        self.map_partitions_with_preserves_partitioning(function, false)
    }

    /// Variante de [`Rdd::map_partitions`] que permite conservar o particionador.
    pub fn map_partitions_with_preserves_partitioning<U, F>(
        &self,
        function: F,
        preserves_partitioning: bool,
    ) -> Rdd<U>
    where
        U: Clone + Send + Sync + 'static,
        F: Fn(Vec<T>) -> Vec<U> + Send + Sync + 'static,
    {
        let parent = self.clone();
        Rdd {
            partition_count: self.partition_count,
            cache_clear: None,
            metadata: if preserves_partitioning {
                RddMetadata::derived_preserving_partitioner(&parent)
            } else {
                RddMetadata::derived(&parent)
            },
            compute: Arc::new(move |partition| Ok(function(parent.compute_partition(partition)?))),
        }
    }

    /// Processa cada partição com seu índice estável nesta linhagem.
    pub fn map_partitions_with_index<U, F>(&self, function: F) -> Rdd<U>
    where
        U: Clone + Send + Sync + 'static,
        F: Fn(usize, Vec<T>) -> Vec<U> + Send + Sync + 'static,
    {
        self.map_partitions_with_index_and_preserves_partitioning(function, false)
    }

    /// Variante de [`Rdd::map_partitions_with_index`] que permite conservar o
    /// particionador quando a função mantém as chaves na partição de origem.
    pub fn map_partitions_with_index_and_preserves_partitioning<U, F>(
        &self,
        function: F,
        preserves_partitioning: bool,
    ) -> Rdd<U>
    where
        U: Clone + Send + Sync + 'static,
        F: Fn(usize, Vec<T>) -> Vec<U> + Send + Sync + 'static,
    {
        let parent = self.clone();
        Rdd {
            partition_count: self.partition_count,
            cache_clear: None,
            metadata: if preserves_partitioning {
                RddMetadata::derived_preserving_partitioner(&parent)
            } else {
                RddMetadata::derived(&parent)
            },
            compute: Arc::new(move |partition| {
                Ok(function(partition, parent.compute_partition(partition)?))
            }),
        }
    }

    /// Alias legado de `map_partitions_with_index`, mantendo a identificação
    /// da partição local como índice da operação.
    pub fn map_partitions_with_split<U, F>(&self, function: F) -> Rdd<U>
    where
        U: Clone + Send + Sync + 'static,
        F: Fn(usize, Vec<T>) -> Vec<U> + Send + Sync + 'static,
    {
        self.map_partitions_with_index(function)
    }

    /// Une dois RDDs, preservando primeiro as partições da esquerda.
    pub fn union(&self, other: &Self) -> Self {
        let left = self.clone();
        let right = other.clone();
        let left_partitions = self.partition_count;
        let partition_count = left_partitions + other.partition_count;
        Self {
            partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived_from(vec![
                (Arc::clone(&left.metadata), left.partition_count),
                (Arc::clone(&right.metadata), right.partition_count),
            ]),
            compute: Arc::new(move |partition| {
                if partition < left_partitions {
                    left.compute_partition(partition)
                } else {
                    right.compute_partition(partition - left_partitions)
                }
            }),
        }
    }

    /// Emparelha elementos por posição. Spark exige a mesma quantidade de
    /// partições e de elementos em cada partição.
    pub fn zip<U>(&self, other: &Rdd<U>) -> Result<Rdd<(T, U)>, RddError>
    where
        U: Clone + Send + Sync + 'static,
    {
        if self.partition_count != other.partition_count {
            return Err(RddError::PartitionCountMismatch {
                left: self.partition_count,
                right: other.partition_count,
            });
        }
        let left = self.clone();
        let right = other.clone();
        Ok(Rdd {
            partition_count: self.partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived_from(vec![
                (Arc::clone(&left.metadata), left.partition_count),
                (Arc::clone(&right.metadata), right.partition_count),
            ]),
            compute: Arc::new(move |partition| {
                let left_values = left.compute_partition(partition)?;
                let right_values = right.compute_partition(partition)?;
                if left_values.len() != right_values.len() {
                    return Err(RddError::PartitionLengthMismatch {
                        partition,
                        left: left_values.len(),
                        right: right_values.len(),
                    });
                }
                Ok(left_values.into_iter().zip(right_values).collect())
            }),
        })
    }

    /// Combina partições correspondentes sem exigir a mesma quantidade de
    /// elementos em cada lado, seguindo a semântica de `RDD.zipPartitions`.
    pub fn zip_partitions<U, V, I, F>(
        &self,
        other: &Rdd<U>,
        function: F,
    ) -> Result<Rdd<V>, RddError>
    where
        U: Clone + Send + Sync + 'static,
        V: Clone + Send + Sync + 'static,
        I: IntoIterator<Item = V>,
        F: Fn(std::vec::IntoIter<T>, std::vec::IntoIter<U>) -> I + Send + Sync + 'static,
    {
        if self.partition_count != other.partition_count {
            return Err(RddError::PartitionCountMismatch {
                left: self.partition_count,
                right: other.partition_count,
            });
        }

        let left = self.clone();
        let right = other.clone();
        Ok(Rdd {
            partition_count: self.partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived_from(vec![
                (Arc::clone(&left.metadata), left.partition_count),
                (Arc::clone(&right.metadata), right.partition_count),
            ]),
            compute: Arc::new(move |partition| {
                let left_values = left.compute_partition(partition)?.into_iter();
                let right_values = right.compute_partition(partition)?.into_iter();
                Ok(function(left_values, right_values).into_iter().collect())
            }),
        })
    }

    /// Combina cada partição deste RDD com cada partição do outro RDD.
    pub fn cartesian<U>(&self, other: &Rdd<U>) -> Result<Rdd<(T, U)>, RddError>
    where
        U: Clone + Send + Sync + 'static,
    {
        let partition_count = self
            .partition_count
            .checked_mul(other.partition_count)
            .ok_or(RddError::PartitionCountOverflow)?;
        // Spark stores the resulting CartesianRDD partition count in an
        // `Array[Partition]` indexed by signed Int and rejects products above
        // Int.MaxValue before constructing its partitions.
        if partition_count > i32::MAX as usize {
            return Err(RddError::PartitionCountOverflow);
        }
        let left = self.clone();
        let right = other.clone();
        let right_partitions = other.partition_count;
        Ok(Rdd {
            partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived_from(vec![
                (Arc::clone(&left.metadata), left.partition_count),
                (Arc::clone(&right.metadata), right.partition_count),
            ]),
            compute: Arc::new(move |requested| {
                let left_partition = requested / right_partitions;
                let right_partition = requested % right_partitions;
                let left_values = left.compute_partition(left_partition)?;
                let mut output = Vec::new();
                for left_value in left_values {
                    // Spark CartesianRDD opens the right-side iterator once
                    // for each left value. Besides preserving pair order, this
                    // controls the observable evaluation/accumulator behavior
                    // and avoids touching the right lineage for empty left
                    // partitions.
                    let right_values = right.compute_partition(right_partition)?;
                    for right_value in &right_values {
                        output.push((left_value.clone(), right_value.clone()));
                    }
                }
                Ok(output)
            }),
        })
    }

    /// Redistribui todos os elementos em exatamente `partitions` partições,
    /// iniciando uma sequência round-robin seeded separada em cada partição
    /// de origem, como o shuffle de `RDD.repartition` no Spark.
    pub fn repartition(&self, partitions: usize) -> Result<Self, RddError> {
        if partitions == 0 || partitions > i32::MAX as usize {
            return Err(RddError::InvalidPartitionCount);
        }
        let parent = self.clone();
        let materialized = Arc::new(Mutex::<Option<Result<Vec<Vec<T>>, RddError>>>::new(None));
        Ok(Self {
            partition_count: partitions,
            cache_clear: None,
            metadata: RddMetadata::derived(&parent),
            compute: Arc::new(move |requested| {
                let mut cache = materialized.lock().map_err(|_| RddError::CachePoisoned)?;
                if cache.is_none() {
                    let result = (|| {
                        let mut output = vec![Vec::new(); partitions];
                        for partition in 0..parent.partition_count {
                            let mut rng = SparkXorShiftRandom::new(partition as i64);
                            let mut position = rng.next_int(partitions);
                            for value in parent.compute_partition(partition)? {
                                position = position.wrapping_add(1);
                                output[position % partitions].push(value);
                            }
                        }
                        Ok(output)
                    })();
                    match result {
                        Ok(output) => *cache = Some(Ok(output)),
                        Err(error) => return Err(error),
                    }
                }
                match cache.as_ref().expect("repartition result is materialized") {
                    Ok(output) => output
                        .get(requested)
                        .cloned()
                        .ok_or(RddError::PartitionOutOfBounds(requested)),
                    Err(error) => Err(error.clone()),
                }
            }),
        })
    }

    /// Reduz o número de partições agrupando partições adjacentes sem shuffle.
    /// Se o pedido for maior que o número atual, mantém as partições existentes.
    pub fn coalesce(&self, partitions: usize) -> Result<Self, RddError> {
        if partitions == 0 {
            return Err(RddError::InvalidPartitionCount);
        }
        let output_partitions = partitions.min(self.partition_count);
        let parent = self.clone();
        Ok(Self {
            partition_count: output_partitions,
            cache_clear: None,
            metadata: RddMetadata::derived(&parent),
            compute: Arc::new(move |requested| {
                let (start, end) =
                    partition_range(parent.partition_count, requested, output_partitions);
                let mut output = Vec::new();
                for partition in start..end {
                    output.extend(parent.compute_partition(partition)?);
                }
                Ok(output)
            }),
        })
    }

    /// Coalesces this RDD with Spark's `shuffle` option exposed. Without a
    /// shuffle, adjacent source partitions are grouped and a larger requested
    /// count is capped at the current count. With a shuffle, values are
    /// redistributed round-robin and the requested partition count is kept,
    /// including when it is larger than the source count.
    ///
    /// The per-source-partition assignments match Spark's seeded round-robin
    /// shuffle. The local engine keeps deterministic source iteration order;
    /// Spark's shuffle output ordering is not guaranteed.
    pub fn coalesce_with_shuffle(
        &self,
        partitions: usize,
        shuffle: bool,
    ) -> Result<Self, RddError> {
        if shuffle {
            self.repartition(partitions)
        } else {
            self.coalesce(partitions)
        }
    }

    /// Retorna os elementos na ordem de partição e de entrada.
    pub fn collect(&self) -> Result<Vec<T>, RddError> {
        let mut output = Vec::new();
        for partition in self.collect_partitions()? {
            output.extend(partition);
        }
        Ok(output)
    }

    /// Coleta todos os valores preservando as fronteiras das partições.
    pub fn collect_partitions(&self) -> Result<Vec<Vec<T>>, RddError> {
        (0..self.partition_count)
            .map(|partition| self.compute_partition(partition))
            .collect()
    }

    /// Itera em ordem pelas partições, mantendo somente uma partição carregada
    /// por vez. Erros de avaliação são emitidos como item e encerram o iterator.
    pub fn to_local_iterator(&self) -> LocalRddIterator<T> {
        LocalRddIterator {
            rdd: self.clone(),
            next_partition: 0,
            current_partition: Vec::new().into_iter(),
            prefetch_partitions: false,
            prefetched_partition: None,
            prefetch_error: None,
            failed: false,
        }
    }

    /// Itera em ordem pelas partições e, quando solicitado, calcula uma única
    /// partição seguinte em paralelo. O prefetch mantém no máximo a partição
    /// atual e uma partição futura em memória.
    pub fn to_local_iterator_with_prefetch(
        &self,
        prefetch_partitions: bool,
    ) -> Result<LocalRddIterator<T>, RddError> {
        let mut iterator = self.to_local_iterator();
        iterator.prefetch_partitions = prefetch_partitions;
        Ok(iterator)
    }

    /// Grava um arquivo de texto por partição em um diretório local novo.
    /// Cada item é formatado com `Display` e terminado por newline. A escrita
    /// é uma ação: todas as partições são avaliadas antes de retornar.
    pub fn save_as_text_file<P>(&self, path: P) -> Result<(), RddError>
    where
        T: fmt::Display,
        P: AsRef<Path>,
    {
        self.save_as_text_file_with_compression(path.as_ref(), false)
    }

    /// Writes one gzip stream per local partition, using Spark's part filenames.
    pub fn save_as_text_file_gzip<P: AsRef<Path>>(&self, path: P) -> Result<(), RddError>
    where
        T: fmt::Display,
    {
        self.save_as_text_file_with_compression(path.as_ref(), true)
    }

    fn save_as_text_file_with_compression(&self, path: &Path, gzip: bool) -> Result<(), RddError>
    where
        T: fmt::Display,
    {
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            std::fs::create_dir_all(parent).map_err(|error| RddError::Io(error.to_string()))?;
        }
        std::fs::create_dir(path).map_err(|error| RddError::Io(error.to_string()))?;
        let result = (|| {
            for partition in 0..self.partition_count {
                let suffix = if gzip { ".gz" } else { "" };
                let file_path = path.join(format!("part-{partition:05}{suffix}"));
                let file = std::fs::File::create(file_path)
                    .map_err(|error| RddError::Io(error.to_string()))?;
                let writer = BufWriter::new(file);
                let mut writer = if gzip {
                    let mut compressed = flate2::write::GzEncoder::new(
                        writer,
                        flate2::Compression::default(),
                    );
                    self.write_text_partition(partition, &mut compressed)?;
                    compressed.finish().map_err(|error| RddError::Io(error.to_string()))?
                } else {
                    let mut writer = writer;
                    self.write_text_partition(partition, &mut writer)?;
                    writer
                };
                writer.flush().map_err(|error| RddError::Io(error.to_string()))?;
            }
            std::fs::File::create(path.join("_SUCCESS"))
                .map_err(|error| RddError::Io(error.to_string()))?;
            Ok(())
        })();
        if result.is_err() {
            let _ = std::fs::remove_dir_all(path);
        }
        result
    }

    fn write_text_partition(
        &self,
        partition: usize,
        writer: &mut impl Write,
    ) -> Result<(), RddError>
    where
        T: fmt::Display,
    {
        for value in self.compute_partition(partition)? {
            writeln!(writer, "{value}").map_err(|error| RddError::Io(error.to_string()))?;
        }
        Ok(())
    }

    /// Grava um SequenceFile local que PySpark `pickleFile` consegue ler para
    /// valores representáveis por Serde. O formato segue o agrupamento de
    /// `saveAsPickleFile`: CPickle de batches, batches em grupos de dez dentro
    /// do objeto Java serializado e valores `BytesWritable` com chave
    /// `NullWritable`.
    ///
    /// O codec Pickle Rust escreve o protocolo 3 (aceito por `pickle.loads`),
    /// portanto os bytes não são idênticos ao protocolo mais recente gerado
    /// por CPython. Tipos arbitrários específicos de Python, subclasses e
    /// objetos com `__reduce__` continuam fora deste caminho nativo.
    pub fn save_as_pickle_file<P>(&self, path: P, batch_size: i32) -> Result<(), RddError>
    where
        T: Serialize,
        P: AsRef<Path>,
    {
        if batch_size < 0 {
            return Err(RddError::InvalidPickleBatchSize);
        }

        let parent = self.clone();
        let pickle_rdd = Rdd {
            partition_count: self.partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived(&parent),
            compute: Arc::new(move |partition| {
                let values = parent.compute_partition(partition)?;
                let batches = Self::pickle_batches(&values, batch_size)?;
                batches
                    .chunks(10)
                    .map(|object_batch| {
                        Self::serialize_pickle_object_batch(object_batch).map(|bytes| ((), bytes))
                    })
                    .collect()
            }),
        };
        pickle_rdd.save_as_sequence_file(path)
    }

    /// Executa um comando de sistema por partição, enviando cada elemento como
    /// uma linha UTF-8 pela entrada padrão e lendo a saída padrão como linhas.
    ///
    /// A execução é local e sem JVM. `command` é interpretado pelo shell do
    /// sistema operacional, portanto seus argumentos seguem as regras desse
    /// shell. A saída de cada processo permanece na partição correspondente.
    pub fn pipe(&self, command: impl Into<String>) -> Rdd<String>
    where
        T: fmt::Display,
    {
        self.pipe_with_env(command, HashMap::new(), false)
    }

    /// Versão configurável de [`Rdd::pipe`], equivalente às opções `env` e
    /// `checkCode` da API PySpark. Com `check_code = false`, linhas produzidas
    /// são mantidas mesmo se o processo terminar com código diferente de zero.
    pub fn pipe_with_env(
        &self,
        command: impl Into<String>,
        environment: HashMap<String, String>,
        check_code: bool,
    ) -> Rdd<String>
    where
        T: fmt::Display,
    {
        let parent = self.clone();
        let command = command.into();
        Rdd {
            partition_count: self.partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived(&parent),
            compute: Arc::new(move |partition| {
                let input = parent.compute_partition(partition)?;
                #[cfg(windows)]
                let mut process = {
                    let mut process = Command::new("cmd");
                    process.arg("/C").arg(&command);
                    process
                };
                #[cfg(not(windows))]
                let mut process = {
                    let mut process = Command::new("sh");
                    process.arg("-c").arg(&command);
                    process
                };

                let mut child = process
                    .envs(&environment)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .spawn()
                    .map_err(|error| RddError::Process(error.to_string()))?;
                let stdin = child.stdin.take().ok_or_else(|| {
                    RddError::Process("child process has no standard input".into())
                })?;
                let stdout = child.stdout.take().ok_or_else(|| {
                    RddError::Process("child process has no standard output".into())
                })?;
                let stderr = child.stderr.take().ok_or_else(|| {
                    RddError::Process("child process has no standard error".into())
                })?;

                let writer = std::thread::spawn(move || -> Result<(), RddError> {
                    let mut stdin = stdin;
                    for value in input {
                        writeln!(stdin, "{value}")
                            .map_err(|error| RddError::Process(error.to_string()))?;
                    }
                    Ok(())
                });
                let reader = std::thread::spawn(move || {
                    BufReader::new(stdout)
                        .lines()
                        .collect::<std::io::Result<Vec<_>>>()
                        .map_err(|error| RddError::Process(error.to_string()))
                });
                let error_reader = std::thread::spawn(move || {
                    let mut bytes = Vec::new();
                    BufReader::new(stderr)
                        .read_to_end(&mut bytes)
                        .map_err(|error| RddError::Process(error.to_string()))?;
                    Ok(String::from_utf8_lossy(&bytes).into_owned())
                });

                writer
                    .join()
                    .map_err(|_| RddError::Process("stdin writer thread panicked".into()))??;
                let output = reader
                    .join()
                    .map_err(|_| RddError::Process("stdout reader thread panicked".into()))??;
                let error_output = error_reader
                    .join()
                    .map_err(|_| RddError::Process("stderr reader thread panicked".into()))??;
                let status = child
                    .wait()
                    .map_err(|error| RddError::Process(error.to_string()))?;
                if check_code && !status.success() {
                    return Err(RddError::Process(format!(
                        "command exited with status {status}: {}",
                        error_output.trim_end()
                    )));
                }
                Ok(output)
            }),
        }
    }

    pub fn count(&self) -> Result<u64, RddError> {
        let mut count = 0_u64;
        for partition in 0..self.partition_count {
            let partition_len = u64::try_from(self.compute_partition(partition)?.len())
                .map_err(|_| RddError::CountOverflow)?;
            count = count
                .checked_add(partition_len)
                .ok_or(RddError::CountOverflow)?;
        }
        Ok(count)
    }

    /// Conta partições em paralelo até a conclusão ou o timeout.
    ///
    /// Se todas terminarem, o resultado tem intervalo exato. Se o prazo
    /// expirar, retorna uma estimativa escalada pela fração concluída e um
    /// limite conservador `[observado, +∞]`.
    pub fn count_approx(
        &self,
        timeout_ms: u64,
        confidence: f64,
    ) -> Result<BoundedDouble, RddError> {
        validate_confidence(confidence)?;
        let (partials, completed) = self.compute_approximate_partitions(timeout_ms, |values| {
            let count = u64::try_from(values.len()).map_err(|_| RddError::CountOverflow)?;
            Ok(count as f64)
        })?;
        sum_approximate_partition_summaries(partials, completed, self.partition_count, confidence)
    }

    fn compute_approximate_partitions<R, F>(
        &self,
        timeout_ms: u64,
        map_partition: F,
    ) -> Result<(Vec<Option<R>>, usize), RddError>
    where
        T: Clone + Send + Sync + 'static,
        R: Send + 'static,
        F: Fn(Vec<T>) -> Result<R, RddError> + Send + Sync + 'static,
    {
        let start = Instant::now();
        let timeout = Duration::from_millis(timeout_ms);
        let deadline = start.checked_add(timeout);
        let (sender, receiver) = mpsc::channel();
        let map_partition = Arc::new(map_partition);
        let next_partition = Arc::new(AtomicUsize::new(0));
        let cancelled = Arc::new(AtomicBool::new(false));
        let worker_count = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1)
            .min(self.partition_count);
        let mut workers = Vec::with_capacity(worker_count);
        for worker_index in 0..worker_count {
            let parent = self.clone();
            let sender = sender.clone();
            let map_partition = Arc::clone(&map_partition);
            let next_partition = Arc::clone(&next_partition);
            let cancelled = Arc::clone(&cancelled);
            let worker = std::thread::Builder::new()
                .name(format!("rdd-approx-{worker_index}"))
                .spawn(move || {
                    loop {
                        if cancelled.load(Ordering::Acquire) {
                            break;
                        }
                        let partition = next_partition.fetch_add(1, Ordering::Relaxed);
                        if partition >= parent.partition_count || cancelled.load(Ordering::Acquire)
                        {
                            break;
                        }
                        let result = parent
                            .compute_partition(partition)
                            .and_then(|values| map_partition(values));
                        if sender.send((partition, result)).is_err() {
                            break;
                        }
                    }
                })
                .map_err(|error| RddError::WorkerSpawn(error.to_string()))?;
            workers.push(worker);
        }
        drop(sender);

        let mut partials = (0..self.partition_count)
            .map(|_| None)
            .collect::<Vec<Option<R>>>();
        let mut completed = 0;
        let mut disconnected = false;
        while completed < self.partition_count {
            let remaining = deadline
                .map(|deadline| deadline.saturating_duration_since(Instant::now()))
                .unwrap_or(timeout);
            match receiver.recv_timeout(remaining) {
                Ok((partition, result)) => {
                    partials[partition] = Some(result?);
                    completed += 1;
                }
                Err(RecvTimeoutError::Timeout) => break,
                Err(RecvTimeoutError::Disconnected) => {
                    disconnected = true;
                    break;
                }
            }
        }

        if disconnected {
            cancelled.store(true, Ordering::Release);
            for worker in workers {
                worker.join().map_err(|_| RddError::WorkerPanicked)?;
            }
            return Err(RddError::ApproximationTasksIncomplete);
        }
        if completed == self.partition_count {
            for worker in workers {
                worker.join().map_err(|_| RddError::WorkerPanicked)?;
            }
        } else {
            // Do not start queued partitions after the action's deadline. A
            // partition already computing cannot be safely interrupted, so
            // its worker is detached and will stop before taking more work.
            cancelled.store(true, Ordering::Release);
        }
        Ok((partials, completed))
    }

    pub fn count_by_value(&self) -> Result<RddValueCounts<T>, RddError>
    where
        T: RddSparkValueKey,
    {
        let mut counts = RddValueCounts::default();
        for partition in 0..self.partition_count {
            for value in self.compute_partition(partition)? {
                counts.increment(value)?;
            }
        }
        Ok(counts)
    }

    /// Estima a cardinalidade distinta com erro relativo padrão de 5%.
    pub fn count_approx_distinct(&self) -> Result<u64, RddError> {
        self.count_approx_distinct_with_relative_sd(0.05)
    }

    /// Estima a cardinalidade distinta com o hash portable de PySpark 3.10 e
    /// o HyperLogLogPlus do Spark 4.3.0. Strings e formatos de tupla suportados
    /// usam o seed zero dos workers PySpark.
    pub fn count_approx_distinct_with_relative_sd(
        &self,
        relative_sd: f64,
    ) -> Result<u64, RddError> {
        self.count_approx_distinct_with_hash(relative_sd, |value| spark_hll::spark_hash(value))
    }

    /// Estimates distinct values using the PySpark worker profile with
    /// SipHash-1-3 and PYTHONHASHSEED=0.
    pub fn count_approx_distinct_with_siphash13(
        &self,
        relative_sd: f64,
    ) -> Result<u64, RddError>
    where
        T: RddSparkValueKey,
    {
        self.count_approx_distinct_with_hash(relative_sd, |value| {
            value
                .spark_portable_hash_siphash13()
                .map(spark_hll::streamlib_hash_from_portable)
        })
    }

    fn count_approx_distinct_with_hash(
        &self,
        relative_sd: f64,
        hash_value: impl Fn(&T) -> Option<u64>,
    ) -> Result<u64, RddError> {
        let precision = spark_hll::precision_for_relative_sd(relative_sd)
            .ok_or(RddError::InvalidApproximationError)?;
        let mut summary = spark_hll::SparkHllPlus::with_precision(precision)
            .ok_or(RddError::InvalidApproximationError)?;
        for partition in 0..self.partition_count {
            let mut partial = spark_hll::SparkHllPlus::with_precision(precision)
                .ok_or(RddError::InvalidApproximationError)?;
            for value in self.compute_partition(partition)? {
                let hash = hash_value(&value).ok_or(RddError::UnsupportedApproximationType)?;
                partial.offer_hash(hash);
            }
            if !summary.merge(&partial) {
                return Err(RddError::InvalidApproximationError);
            }
        }
        Ok(summary.cardinality())
    }

    pub fn foreach<F>(&self, function: F) -> Result<(), RddError>
    where
        F: Fn(T),
    {
        for partition in 0..self.partition_count {
            for value in self.compute_partition(partition)? {
                function(value);
            }
        }
        Ok(())
    }

    pub fn foreach_partition<F>(&self, function: F) -> Result<(), RddError>
    where
        F: Fn(usize, Vec<T>),
    {
        for partition in 0..self.partition_count {
            function(partition, self.compute_partition(partition)?);
        }
        Ok(())
    }

    pub fn take(&self, count: usize) -> Result<Vec<T>, RddError> {
        let mut output = Vec::with_capacity(count.min(1024));
        for partition in 0..self.partition_count {
            let remaining = count.saturating_sub(output.len());
            if remaining == 0 {
                break;
            }
            output.extend(
                self.compute_partition(partition)?
                    .into_iter()
                    .take(remaining),
            );
        }
        Ok(output)
    }

    /// Retorna os menores elementos em ordem crescente usando memória O(count).
    pub fn take_ordered(&self, count: usize) -> Result<Vec<T>, RddError>
    where
        T: PartialOrd + 'static,
    {
        use std::collections::BinaryHeap;

        if count == 0 {
            return Ok(Vec::new());
        }
        let mut smallest = BinaryHeap::<OrderedHeapEntry<T, T>>::with_capacity(count);
        let mut ordinal = 0usize;
        for partition in 0..self.partition_count {
            for value in self.compute_partition(partition)? {
                let entry = OrderedHeapEntry {
                    key: value.clone(),
                    ordinal,
                    value,
                    ascending: true,
                };
                ordinal = ordinal.saturating_add(1);
                if smallest.len() < count {
                    smallest.push(entry);
                } else if smallest
                    .peek()
                    .is_some_and(|current| entry.cmp(current).is_lt())
                {
                    smallest.pop();
                    smallest.push(entry);
                }
            }
        }
        let mut output = smallest
            .into_iter()
            .map(|entry| entry.value)
            .collect::<Vec<_>>();
        output.sort_by(|left, right| spark_order(left, right));
        Ok(output)
    }

    /// Retorna os `count` elementos com as menores chaves, em ordem crescente.
    /// A função de chave é avaliada uma vez por elemento e o heap guarda no
    /// máximo `count` elementos, como a variante PySpark com argumento `key`.
    pub fn take_ordered_by<K, F>(&self, count: usize, key: F) -> Result<Vec<T>, RddError>
    where
        K: PartialOrd + 'static,
        F: Fn(&T) -> K,
    {
        self.take_ordered_by_direction(count, key, true)
    }

    fn take_ordered_by_direction<K, F>(
        &self,
        count: usize,
        key: F,
        ascending: bool,
    ) -> Result<Vec<T>, RddError>
    where
        K: PartialOrd + 'static,
        F: Fn(&T) -> K,
    {
        use std::collections::BinaryHeap;

        if count == 0 {
            return Ok(Vec::new());
        }
        let mut smallest = BinaryHeap::<OrderedHeapEntry<K, T>>::new();
        let mut ordinal = 0usize;
        for partition in 0..self.partition_count {
            for value in self.compute_partition(partition)? {
                let entry = OrderedHeapEntry {
                    key: key(&value),
                    ordinal,
                    value,
                    ascending,
                };
                ordinal = ordinal.saturating_add(1);
                if smallest.len() < count {
                    smallest.push(entry);
                } else if smallest
                    .peek()
                    .is_some_and(|current| entry.cmp(current).is_lt())
                {
                    smallest.pop();
                    smallest.push(entry);
                }
            }
        }
        let mut output = smallest.into_vec();
        output.sort();
        Ok(output.into_iter().map(|entry| entry.value).collect())
    }

    /// Retorna até `count` elementos aleatórios, com tamanho fixo quando há
    /// dados suficientes (ou com reposição em um RDD não vazio).
    pub fn take_sample(
        &self,
        with_replacement: bool,
        count: usize,
        seed: i64,
    ) -> Result<Vec<T>, RddError>
    where
        T: Clone,
    {
        // PySpark 4.3 validates against sys.maxsize and uses Python's Mersenne
        // Twister for both driver shuffling and partition sampling.
        let python_max_sample_size = i64::MAX as usize - (10.0 * (i64::MAX as f64).sqrt()) as usize;
        if count > python_max_sample_size {
            return Err(RddError::SampleSizeOverflow);
        }
        if count == 0 || self.partition_count == 0 {
            return Ok(Vec::new());
        }
        let initial_count = self.count()?;
        if initial_count == 0 {
            return Ok(Vec::new());
        }
        if !with_replacement && count as u64 >= initial_count {
            let mut values = self.collect()?;
            PythonRandom::new(seed).shuffle(&mut values)?;
            return Ok(values);
        }

        const MAX_TAKE_SAMPLE_OUTPUT_ROWS: usize = 10_000_000;
        if with_replacement && count > MAX_TAKE_SAMPLE_OUTPUT_ROWS {
            return Err(RddError::SampleSizeOverflow);
        }

        let mut driver_rng = PythonRandom::new(seed);
        let fraction = take_sample_fraction(count, initial_count, with_replacement);
        // PySpark's first sample uses the caller seed directly. Only retries
        // draw a new seed from the driver Random instance.
        let mut sample_seed = seed;
        let mut samples = python_rdd_sample(self, with_replacement, fraction, sample_seed)?;
        while samples.len() < count {
            sample_seed = driver_rng.randint(0, i64::MAX as u64)? as i64;
            samples = python_rdd_sample(self, with_replacement, fraction, sample_seed)?;
        }

        driver_rng.shuffle(&mut samples)?;
        samples.truncate(count);
        Ok(samples)
    }

    /// Retorna os maiores elementos em ordem decrescente usando memória O(count).
    pub fn top(&self, count: usize) -> Result<Vec<T>, RddError>
    where
        T: PartialOrd + 'static,
    {
        self.take_ordered_by_direction(count, Clone::clone, false)
    }

    /// Retorna os `count` elementos com as maiores chaves, em ordem
    /// decrescente, como a variante PySpark `top(num, key=...)`.
    pub fn top_by<K, F>(&self, count: usize, key: F) -> Result<Vec<T>, RddError>
    where
        K: PartialOrd + 'static,
        F: Fn(&T) -> K,
    {
        self.take_ordered_by_direction(count, key, false)
    }

    pub fn is_empty(&self) -> Result<bool, RddError> {
        Ok(self.take(1)?.is_empty())
    }

    pub fn first(&self) -> Result<T, RddError> {
        self.take(1)?.into_iter().next().ok_or(RddError::EmptyRdd)
    }

    /// Agrega valores com identidade, aplicando o operador dentro das
    /// partições e depois combinando os resultados.
    pub fn fold<F>(&self, zero: T, function: F) -> Result<T, RddError>
    where
        F: Fn(T, T) -> T,
    {
        let mut result = zero.clone();
        for partition in 0..self.partition_count {
            let mut partial = zero.clone();
            for value in self.compute_partition(partition)? {
                partial = function(partial, value);
            }
            result = function(result, partial);
        }
        Ok(result)
    }

    /// Agrega cada partição com `sequence` e combina os acumuladores com
    /// `combine`, seguindo o contrato associativo de Spark `aggregate`.
    pub fn aggregate<A, S, C>(&self, zero: A, sequence: S, combine: C) -> Result<A, RddError>
    where
        A: Clone,
        S: Fn(A, T) -> A,
        C: Fn(A, A) -> A,
    {
        let mut result = zero.clone();
        for partition in 0..self.partition_count {
            let partial = self
                .compute_partition(partition)?
                .into_iter()
                .fold(zero.clone(), &sequence);
            result = combine(result, partial);
        }
        Ok(result)
    }

    /// Agrega por partição e combina os acumuladores em uma árvore local.
    /// `depth` positivo define a profundidade-alvo da árvore; como em Spark,
    /// `sequence` e `combine` devem ser associativas e `zero` deve ser neutro.
    pub fn tree_aggregate<A, S, C>(
        &self,
        zero: A,
        sequence: S,
        combine: C,
        depth: usize,
    ) -> Result<A, RddError>
    where
        A: Clone,
        S: Fn(A, T) -> A,
        C: Fn(A, A) -> A,
    {
        if depth == 0 {
            return Err(RddError::InvalidTreeDepth);
        }
        let mut partials = Vec::with_capacity(self.partition_count);
        for partition in 0..self.partition_count {
            let partial = self
                .compute_partition(partition)?
                .into_iter()
                .fold(zero.clone(), &sequence);
            partials.push(partial);
        }
        combine_in_tree(partials, depth, combine)
    }

    /// Reduz cada partição não vazia e combina os resultados em uma árvore.
    /// Falha com `EmptyReduce` se todas as partições estiverem vazias.
    pub fn tree_reduce<F>(&self, function: F, depth: usize) -> Result<T, RddError>
    where
        F: Fn(T, T) -> T,
    {
        if depth == 0 {
            return Err(RddError::InvalidTreeDepth);
        }
        let mut partials = Vec::with_capacity(self.partition_count);
        for partition in 0..self.partition_count {
            let mut values = self.compute_partition(partition)?.into_iter();
            if let Some(first) = values.next() {
                partials.push(values.fold(first, &function));
            }
        }
        if partials.is_empty() {
            return Err(RddError::EmptyReduce);
        }
        combine_in_tree(partials, depth, function)
    }

    /// Associa índices globais em ordem de partição e de elemento.
    ///
    /// Como em PySpark, a construção conta todas as partições quando há mais
    /// de uma para calcular os prefixos, inclusive a última e as vazias. Com
    /// uma única partição, nenhum passe de contagem é necessário. A saída
    /// reavalia cada partição ao ser materializada; portanto, a linhagem deve
    /// ser determinística entre os passes.
    pub fn zip_with_index(&self) -> Result<Rdd<(T, i64)>, RddError> {
        let parent = self.clone();
        let mut start_indices = Vec::with_capacity(parent.partition_count);
        let mut offset = 0_i64;
        for partition in 0..parent.partition_count {
            start_indices.push(offset);
            if parent.partition_count > 1 {
                let partition_len = parent.compute_partition(partition)?.len();
                offset = offset.wrapping_add(partition_len as i64);
            }
        }
        let start_indices = Arc::new(start_indices);
        Ok(Rdd {
            partition_count: self.partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived(&parent),
            compute: Arc::new(move |requested| {
                if requested >= parent.partition_count {
                    return Err(RddError::PartitionOutOfBounds(requested));
                }
                let offset = start_indices[requested];
                parent
                    .compute_partition(requested)?
                    .into_iter()
                    .enumerate()
                    .map(|(index, value)| {
                        let index = offset.wrapping_add(index as i64);
                        Ok((value, index))
                    })
                    .collect()
            }),
        })
    }

    /// Cria pares `(chave, elemento)` aplicando a função sem materializar o RDD.
    pub fn key_by<K, F>(&self, function: F) -> Rdd<(K, T)>
    where
        K: Clone + Send + Sync + 'static,
        F: Fn(&T) -> K + Send + Sync + 'static,
    {
        self.map(move |value| (function(&value), value))
    }

    pub fn group_by<K, F>(&self, function: F) -> Rdd<(K, Vec<T>)>
    where
        K: RddSparkValueKey + Eq + std::hash::Hash,
        F: Fn(&T) -> K + Send + Sync + 'static,
    {
        self.group_by_with_partitions(self.partition_count, function)
            .expect("the source partition count is valid")
    }

    /// `group_by` com número explícito de partições, como `RDD.groupBy`.
    pub fn group_by_with_partitions<K, F>(
        &self,
        output_partitions: usize,
        function: F,
    ) -> Result<Rdd<(K, Vec<T>)>, RddError>
    where
        K: RddSparkValueKey + Eq + std::hash::Hash,
        F: Fn(&T) -> K + Send + Sync + 'static,
    {
        self.key_by(function)
            .group_by_key_with_partitions(output_partitions)
    }

    /// `group_by` com particionador customizado, equivalente ao `partitionFunc`
    /// de PySpark para tipos de chave suportados pelo particionador Rust.
    pub fn group_by_with_partitioner<K, P, F>(
        &self,
        partitioner: P,
        function: F,
    ) -> Result<Rdd<(K, Vec<T>)>, RddError>
    where
        K: Clone + Eq + std::hash::Hash + Send + Sync + 'static,
        P: RddPartitioner<K>,
        F: Fn(&T) -> K + Send + Sync + 'static,
    {
        self.key_by(function)
            .group_by_key_with_partitioner(partitioner)
    }

    /// Reduz todos os elementos; um RDD vazio retorna `EmptyReduce`.
    pub fn reduce<F>(&self, function: F) -> Result<T, RddError>
    where
        F: Fn(T, T) -> T,
    {
        let mut accumulator = None;
        for partition in 0..self.partition_count {
            for value in self.compute_partition(partition)? {
                accumulator = Some(match accumulator {
                    Some(previous) => function(previous, value),
                    None => value,
                });
            }
        }
        accumulator.ok_or(RddError::EmptyReduce)
    }

    pub fn min(&self) -> Result<T, RddError>
    where
        T: PartialOrd,
    {
        self.reduce(|left, right| {
            if right.partial_cmp(&left) == Some(std::cmp::Ordering::Less) {
                right
            } else {
                left
            }
        })
    }

    pub fn max(&self) -> Result<T, RddError>
    where
        T: PartialOrd,
    {
        self.reduce(|left, right| {
            if right.partial_cmp(&left) == Some(std::cmp::Ordering::Greater) {
                right
            } else {
                left
            }
        })
    }

    /// Retorna o maior item pela chave, mantendo o primeiro item em empate.
    pub fn max_by<K, F>(&self, key: F) -> Result<T, RddError>
    where
        K: PartialOrd,
        F: Fn(&T) -> K,
    {
        self.reduce(|left, right| {
            let left_key = key(&left);
            let right_key = key(&right);
            if right_key.partial_cmp(&left_key) == Some(std::cmp::Ordering::Greater) {
                right
            } else {
                left
            }
        })
    }

    /// Retorna o menor item pela chave, mantendo o primeiro item em empate.
    pub fn min_by<K, F>(&self, key: F) -> Result<T, RddError>
    where
        K: PartialOrd,
        F: Fn(&T) -> K,
    {
        self.reduce(|left, right| {
            let left_key = key(&left);
            let right_key = key(&right);
            if right_key.partial_cmp(&left_key) == Some(std::cmp::Ordering::Less) {
                right
            } else {
                left
            }
        })
    }

    /// Remove duplicatas mantendo a primeira ocorrência observada.
    pub fn distinct(&self) -> Self
    where
        T: RddSparkValueKey,
    {
        self.distinct_with_partitions(self.partition_count)
            .expect("the existing partition count is valid")
    }

    /// Remove duplicatas e redistribui os valores em uma contagem explícita
    /// de partições, como o argumento opcional `numPartitions` de PySpark.
    pub fn distinct_with_partitions(&self, partition_count: usize) -> Result<Self, RddError>
    where
        T: RddSparkValueKey,
    {
        self.distinct_with_hash(partition_count, RddSparkValueKey::spark_portable_hash)
    }

    /// Deduplicates and partitions values with the CPython SipHash-1-3 profile.
    pub fn distinct_with_siphash13(&self, partition_count: usize) -> Result<Self, RddError>
    where
        T: RddSparkValueKey,
    {
        self.distinct_with_hash(partition_count, RddSparkValueKey::spark_portable_hash_siphash13)
    }

    fn distinct_with_hash(
        &self,
        partition_count: usize,
        hash_value: fn(&T) -> Option<i64>,
    ) -> Result<Self, RddError>
    where
        T: RddSparkValueKey,
    {
        HashPartitioner::new(partition_count)?;
        let parent = self.clone();
        let materialized = Arc::new(Mutex::<Option<Result<Vec<Vec<T>>, RddError>>>::new(None));
        Ok(Self {
            partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived(&parent),
            compute: Arc::new(move |requested| {
                let mut cache = materialized.lock().map_err(|_| RddError::CachePoisoned)?;
                if cache.is_none() {
                    let result = (|| {
                        let mut partitions = vec![Vec::new(); partition_count];
                        let mut seen = HashMap::<i64, Vec<T>>::new();
                        for partition in 0..parent.partition_count {
                            for value in parent.compute_partition(partition)? {
                                let hash = hash_value(&value).ok_or(RddError::UnsupportedSparkValueKey)?;
                                if insert_rdd_value_key(&mut seen, hash, &value) {
                                    let target = hash.rem_euclid(partition_count as i64) as usize;
                                    partitions[target].push(value);
                                }
                            }
                        }
                        Ok(partitions)
                    })();
                    *cache = Some(result);
                }
                match cache.as_ref().expect("distinct result is materialized") {
                    Ok(partitions) => partitions
                        .get(requested)
                        .cloned()
                        .ok_or(RddError::PartitionOutOfBounds(requested)),
                    Err(error) => Err(error.clone()),
                }
            }),
        })
    }

    /// Retorna os valores presentes nos dois RDDs, removendo duplicatas.
    pub fn intersection(&self, other: &Self) -> Self
    where
        T: RddSparkValueKey,
    {
        self.intersection_with_hash(other, RddSparkValueKey::spark_portable_hash)
    }

    /// Intersects and partitions values with the CPython SipHash-1-3 profile.
    pub fn intersection_with_siphash13(&self, other: &Self) -> Self
    where
        T: RddSparkValueKey,
    {
        self.intersection_with_hash(other, RddSparkValueKey::spark_portable_hash_siphash13)
    }

    fn intersection_with_hash(&self, other: &Self, hash_value: fn(&T) -> Option<i64>) -> Self
    where
        T: RddSparkValueKey,
    {
        let partition_count = self
            .partition_count
            .checked_add(other.partition_count)
            .filter(|count| *count <= i32::MAX as usize)
            .expect("the default intersection partition count fits Spark's i32 limit");
        let left = self.clone();
        let right = other.clone();
        let materialized = Arc::new(Mutex::<Option<Result<Vec<Vec<T>>, RddError>>>::new(None));
        Self {
            partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived_from(vec![
                (Arc::clone(&left.metadata), left.partition_count),
                (Arc::clone(&right.metadata), right.partition_count),
            ]),
            compute: Arc::new(move |requested| {
                let mut cache = materialized.lock().map_err(|_| RddError::CachePoisoned)?;
                if cache.is_none() {
                    let result = (|| {
                        let mut right_values = HashMap::<i64, Vec<T>>::new();
                        for partition in 0..right.partition_count {
                            for value in right.compute_partition(partition)? {
                                let hash = hash_value(&value).ok_or(RddError::UnsupportedSparkValueKey)?;
                                insert_rdd_value_key(&mut right_values, hash, &value);
                            }
                        }
                        let mut output = vec![Vec::new(); partition_count];
                        let mut emitted = HashMap::<i64, Vec<T>>::new();
                        for partition in 0..left.partition_count {
                            for value in left.compute_partition(partition)? {
                                let hash = hash_value(&value).ok_or(RddError::UnsupportedSparkValueKey)?;
                                if contains_rdd_value_key(&right_values, hash, &value)
                                    && insert_rdd_value_key(&mut emitted, hash, &value)
                                {
                                    let target = hash.rem_euclid(partition_count as i64) as usize;
                                    output[target].push(value);
                                }
                            }
                        }
                        Ok(output)
                    })();
                    *cache = Some(result);
                }
                match cache.as_ref().expect("intersection result is materialized") {
                    Ok(partitions) => partitions
                        .get(requested)
                        .cloned()
                        .ok_or(RddError::PartitionOutOfBounds(requested)),
                    Err(error) => Err(error.clone()),
                }
            }),
        }
    }

    /// Remove do primeiro RDD todos os valores presentes no segundo, preservando
    /// a multiplicidade dos valores restantes.
    pub fn subtract(&self, other: &Self) -> Self
    where
        T: Eq + std::hash::Hash,
    {
        let partition_count = self.partition_count + other.partition_count;
        self.subtract_with_partitions(other, partition_count)
            .expect("the default subtract partition count is valid")
    }

    /// Remove do primeiro RDD todos os valores presentes no segundo e os
    /// distribui em uma contagem explícita de partições como PySpark.
    pub fn subtract_with_partitions(
        &self,
        other: &Self,
        partition_count: usize,
    ) -> Result<Self, RddError>
    where
        T: Eq + std::hash::Hash,
    {
        let partitioner: Arc<dyn RddPartitioner<T>> =
            Arc::new(HashPartitioner::new(partition_count)?);
        let left = self.clone();
        let right = other.clone();
        let mut metadata = RddMetadata::derived_from(vec![
            (Arc::clone(&left.metadata), left.partition_count),
            (Arc::clone(&right.metadata), right.partition_count),
        ]);
        Arc::get_mut(&mut metadata)
            .expect("new RDD metadata has no aliases")
            .partitioner = Some(Arc::new(TypedRddPartitioner(Arc::clone(&partitioner))));
        let shuffled = Mutex::new(None::<Vec<Vec<T>>>);
        Ok(Self {
            partition_count,
            cache_clear: None,
            metadata,
            compute: Arc::new(move |requested| {
                let mut shuffled = shuffled.lock().map_err(|_| RddError::CachePoisoned)?;
                if shuffled.is_none() {
                    let mut right_values = HashSet::new();
                    for partition in 0..right.partition_count {
                        right_values.extend(right.compute_partition(partition)?);
                    }
                    let mut buckets = vec![Vec::new(); partition_count];
                    for partition in 0..left.partition_count {
                        for value in left.compute_partition(partition)? {
                            if !right_values.contains(&value) {
                                let target = partitioner.get_partition(&value);
                                buckets
                                    .get_mut(target)
                                    .ok_or(RddError::PartitionOutOfBounds(target))?
                                    .push(value);
                            }
                        }
                    }
                    *shuffled = Some(buckets);
                }
                shuffled
                    .as_ref()
                    .and_then(|buckets| buckets.get(requested))
                    .cloned()
                    .ok_or(RddError::PartitionOutOfBounds(requested))
            }),
        })
    }

    /// Subtracts values and routes the survivors using the CPython SipHash-1-3 profile.
    pub fn subtract_with_siphash13(
        &self,
        other: &Self,
        partition_count: usize,
    ) -> Result<Self, RddError>
    where
        T: Eq + std::hash::Hash + RddSparkValueKey,
    {
        let left = self.map(|value| (value, ()));
        let right = other.map(|value| (value, ()));
        Ok(left.subtract_by_key_with_partitioner(
            &right,
            PySparkSipHash13Partitioner::new(partition_count)?,
        )?.keys())
    }

    fn compute_partition(&self, partition: usize) -> Result<Vec<T>, RddError> {
        if partition >= self.partition_count {
            return Err(RddError::PartitionOutOfBounds(partition));
        }
        if self.metadata.locally_checkpointed.load(Ordering::Acquire)
            && !self.metadata.checkpointed.load(Ordering::Acquire)
        {
            return self.compute_local_checkpoint_partition(partition);
        }
        if self.metadata.locally_checkpointed.load(Ordering::Acquire)
            && self.metadata.checkpointed.load(Ordering::Acquire)
            && !self.metadata.persisted.load(Ordering::Acquire)
        {
            return Err(RddError::CheckpointDataUnavailable);
        }
        self.compute_cached_partition(partition)
    }

    fn compute_local_checkpoint_partition(&self, partition: usize) -> Result<Vec<T>, RddError> {
        // Spark's local checkpoint keeps incomplete actions on the original
        // lineage. A complete pass over all partitions replaces it with cached
        // values. Starting again at partition zero discards candidates from a
        // prior partial action, so `take(1)` does not count as a checkpoint.
        // A fully materialized cache that predates the checkpoint is reused;
        // Spark does not report that cache as checkpoint data.
        let _cache = self.cache();
        let mut progress = self
            .metadata
            .local_checkpoint_progress
            .lock()
            .map_err(|_| RddError::CachePoisoned)?;
        if self.metadata.checkpointed.load(Ordering::Acquire) {
            drop(progress);
            return self.compute_cached_partition(partition);
        }
        if progress.seen.len() != self.partition_count {
            progress.seen = vec![false; self.partition_count];
            progress.last_partition = None;
        } else if progress
            .last_partition
            .is_some_and(|last_partition| partition <= last_partition)
        {
            progress.seen.fill(false);
            progress.last_partition = None;
        }

        let values = if progress.seeded.get(partition).copied().unwrap_or(false) {
            match self.cached_partition_value(partition)? {
                Some(values) => values,
                None => (self.compute)(partition)?,
            }
        } else {
            (self.compute)(partition)?
        };
        if self.metadata.persisted.load(Ordering::Acquire) {
            let cached_partitions = self
                .metadata
                .cached_partitions
                .lock()
                .map_err(|_| RddError::CachePoisoned)?
                .clone();
            if let Some(cached_partitions) = cached_partitions {
                let cache = cached_partitions
                    .downcast::<RddCache<T>>()
                    .map_err(|_| RddError::CachePoisoned)?;
                match cache.as_ref() {
                    RddCache::Memory(partitions) => {
                        let slot = partitions
                            .get(partition)
                            .ok_or(RddError::PartitionOutOfBounds(partition))?;
                        *slot.lock().map_err(|_| RddError::CachePoisoned)? = Some(values.clone());
                    }
                    RddCache::Disk(disk) => {
                        let slot = disk
                            .materialized
                            .get(partition)
                            .ok_or(RddError::PartitionOutOfBounds(partition))?;
                        let mut materialized = slot.lock().map_err(|_| RddError::CachePoisoned)?;
                        disk.write_partition(partition, &values)?;
                        *materialized = true;
                    }
                }
            }
        }
        progress.seen[partition] = true;
        progress.last_partition = Some(partition);
        if progress.seen.iter().all(|seen| *seen) && !progress.fully_seeded_before_mark {
            self.metadata.checkpointed.store(true, Ordering::Release);
            progress.last_partition = None;
        }
        Ok(values)
    }

    fn cached_partition_value(&self, partition: usize) -> Result<Option<Vec<T>>, RddError> {
        if !self.metadata.persisted.load(Ordering::Acquire) {
            return Ok(None);
        }
        let cached_partitions = self
            .metadata
            .cached_partitions
            .lock()
            .map_err(|_| RddError::CachePoisoned)?
            .clone();
        let Some(cached_partitions) = cached_partitions else {
            return Ok(None);
        };
        let cache = cached_partitions
            .downcast::<RddCache<T>>()
            .map_err(|_| RddError::CachePoisoned)?;
        match cache.as_ref() {
            RddCache::Memory(partitions) => partitions
                .get(partition)
                .ok_or(RddError::PartitionOutOfBounds(partition))?
                .lock()
                .map(|values| values.clone())
                .map_err(|_| RddError::CachePoisoned),
            RddCache::Disk(disk) => {
                let materialized = disk
                    .materialized
                    .get(partition)
                    .ok_or(RddError::PartitionOutOfBounds(partition))?
                    .lock()
                    .map_err(|_| RddError::CachePoisoned)?;
                if *materialized {
                    disk.read_partition(partition).map(Some)
                } else {
                    Ok(None)
                }
            }
        }
    }

    fn compute_cached_partition(&self, partition: usize) -> Result<Vec<T>, RddError> {
        if self.metadata.persisted.load(Ordering::Acquire) {
            let cached_partitions = self
                .metadata
                .cached_partitions
                .lock()
                .map_err(|_| RddError::CachePoisoned)?
                .clone();
            if let Some(cached_partitions) = cached_partitions {
                let cache = cached_partitions
                    .downcast::<RddCache<T>>()
                    .map_err(|_| RddError::CachePoisoned)?;
                match cache.as_ref() {
                    RddCache::Memory(partitions) => {
                        let slot = partitions
                            .get(partition)
                            .ok_or(RddError::PartitionOutOfBounds(partition))?;
                        let mut cached = slot.lock().map_err(|_| RddError::CachePoisoned)?;
                        if let Some(values) = cached.as_ref() {
                            return Ok(values.clone());
                        }
                        let values = (self.compute)(partition)?;
                        if self.metadata.persisted.load(Ordering::Acquire) {
                            *cached = Some(values.clone());
                        }
                        return Ok(values);
                    }
                    RddCache::Disk(disk) => {
                        let slot = disk
                            .materialized
                            .get(partition)
                            .ok_or(RddError::PartitionOutOfBounds(partition))?;
                        let mut materialized = slot.lock().map_err(|_| RddError::CachePoisoned)?;
                        if *materialized {
                            return disk.read_partition(partition);
                        }
                        let values = (self.compute)(partition)?;
                        if self.metadata.persisted.load(Ordering::Acquire) {
                            disk.write_partition(partition, &values)?;
                            *materialized = true;
                        }
                        return Ok(values);
                    }
                }
            }
        }
        (self.compute)(partition)
    }
}

fn checkpoint_partition_path(path: &Path, partition: usize) -> std::path::PathBuf {
    path.join(format!("part-{partition:05}.bin"))
}

fn new_disk_cache_directory(rdd_id: u64) -> Result<PathBuf, RddError> {
    let root = std::env::temp_dir();
    for _ in 0..32 {
        let cache_id = NEXT_DISK_CACHE_ID.fetch_add(1, Ordering::Relaxed);
        let directory = root.join(format!(
            "spark-rust-rdd-disk-cache-{}-{rdd_id}-{cache_id}",
            std::process::id()
        ));
        match std::fs::create_dir(&directory) {
            Ok(()) => return Ok(directory),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(RddError::Io(error.to_string())),
        }
    }
    Err(RddError::Io(
        "could not allocate a unique local RDD disk-cache directory".into(),
    ))
}

fn read_disk_cache_partition<T: DeserializeOwned>(path: &Path) -> Result<Vec<T>, RddError> {
    let file = std::fs::File::open(path).map_err(|error| RddError::Io(error.to_string()))?;
    let mut reader = BufReader::new(file);
    let mut header = [0_u8; 7];
    reader
        .read_exact(&mut header)
        .map_err(|_| RddError::DiskCacheDataUnavailable)?;
    if &header != b"SRDDCA\x01" {
        return Err(RddError::DiskCacheDataUnavailable);
    }
    bincode::deserialize_from(reader)
        .map_err(|error| RddError::DiskCacheSerialization(error.to_string()))
}

fn write_disk_cache_partition<T: Serialize>(path: &Path, values: &[T]) -> Result<(), RddError> {
    let temporary = path.with_extension("tmp");
    let result = (|| {
        let file =
            std::fs::File::create(&temporary).map_err(|error| RddError::Io(error.to_string()))?;
        let mut writer = BufWriter::new(file);
        writer
            .write_all(b"SRDDCA\x01")
            .map_err(|error| RddError::Io(error.to_string()))?;
        bincode::serialize_into(&mut writer, values)
            .map_err(|error| RddError::DiskCacheSerialization(error.to_string()))?;
        writer
            .flush()
            .map_err(|error| RddError::Io(error.to_string()))?;
        std::fs::rename(&temporary, path).map_err(|error| RddError::Io(error.to_string()))
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    result
}

fn read_checkpoint_partition<T: DeserializeOwned>(
    path: &Path,
    partition: usize,
) -> Result<Vec<T>, RddError> {
    let file = std::fs::File::open(checkpoint_partition_path(path, partition))
        .map_err(|error| RddError::Io(error.to_string()))?;
    let file_length = file
        .metadata()
        .map_err(|error| RddError::Io(error.to_string()))?
        .len();
    let mut reader = BufReader::new(file);
    let mut magic = [0; 7];
    reader
        .read_exact(&mut magic)
        .map_err(|error| RddError::Io(error.to_string()))?;
    if &magic != b"SRDDCP\x01" {
        return Err(RddError::CheckpointDataUnavailable);
    }
    let mut output = Vec::new();
    loop {
        let mut length = [0; 8];
        match reader.read(&mut length[..1]) {
            Ok(0) => break,
            Ok(1) => reader
                .read_exact(&mut length[1..])
                .map_err(|_| RddError::CheckpointDataUnavailable)?,
            Ok(_) => unreachable!("one-byte read returned more than one byte"),
            Err(error) => return Err(RddError::Io(error.to_string())),
        }
        let length = usize::try_from(u64::from_be_bytes(length))
            .map_err(|_| RddError::CheckpointDataUnavailable)?;
        if length as u64 > file_length {
            return Err(RddError::CheckpointDataUnavailable);
        }
        let mut encoded = Vec::new();
        encoded
            .try_reserve_exact(length)
            .map_err(|_| RddError::CheckpointDataUnavailable)?;
        encoded.resize(length, 0);
        reader
            .read_exact(&mut encoded)
            .map_err(|error| RddError::Io(error.to_string()))?;
        output
            .try_reserve(1)
            .map_err(|_| RddError::CheckpointDataUnavailable)?;
        output.push(
            bincode::deserialize(&encoded)
                .map_err(|error| RddError::CheckpointSerialization(error.to_string()))?,
        );
    }
    Ok(output)
}

impl<K, V> Rdd<(K, V)>
where
    K: Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    pub fn keys(&self) -> Rdd<K> {
        self.map(|(key, _)| key)
    }

    pub fn values(&self) -> Rdd<V> {
        self.map(|(_, value)| value)
    }

    /// Redistribui pares com o `portable_hash` padrão do PySpark.
    pub fn partition_by(&self, partitions: usize) -> Result<Self, RddError>
    where
        K: RddSparkValueKey,
    {
        if partitions == 0 || partitions > i32::MAX as usize {
            return Err(RddError::InvalidPartitionCount);
        }
        partition_pairs_with_partitioner(self, PySparkHashPartitioner { partitions })
    }

    pub fn map_values<U, F>(&self, function: F) -> Rdd<(K, U)>
    where
        U: Clone + Send + Sync + 'static,
        F: Fn(V) -> U + Send + Sync + 'static,
    {
        let parent = self.clone();
        Rdd {
            partition_count: self.partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived_preserving_partitioner(&parent),
            compute: Arc::new(move |partition| {
                Ok(parent
                    .compute_partition(partition)?
                    .into_iter()
                    .map(|(key, value)| (key, function(value)))
                    .collect())
            }),
        }
    }
}

impl<K, V> Rdd<(K, V)>
where
    K: Clone + Eq + std::hash::Hash + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    pub fn flat_map_values<U, I, F>(&self, function: F) -> Rdd<(K, U)>
    where
        U: Clone + Send + Sync + 'static,
        I: IntoIterator<Item = U>,
        I::IntoIter: Send,
        F: Fn(V) -> I + Send + Sync + 'static,
    {
        let parent = self.clone();
        Rdd {
            partition_count: self.partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived_preserving_partitioner(&parent),
            compute: Arc::new(move |partition| {
                let mut output = Vec::new();
                for (key, value) in parent.compute_partition(partition)? {
                    output.extend(
                        function(value)
                            .into_iter()
                            .map(|value| (key.clone(), value)),
                    );
                }
                Ok(output)
            }),
        }
    }

    /// Amostragem estratificada de pares usando a fração definida para cada chave.
    /// Uma chave sem entrada em `fractions` retorna erro quando sua partição for
    /// avaliada, como a consulta direta ao mapa de frações do Spark.
    pub fn sample_by_key(
        &self,
        with_replacement: bool,
        fractions: std::collections::HashMap<K, f64>,
        seed: i64,
    ) -> Result<Self, RddError> {
        // PairRDDFunctions.sampleByKey validates nonnegative rates. In the
        // without-replacement path rates above one naturally accept every
        // item, so do not impose BernoulliSampler's [0, 1] constructor bound.
        if fractions
            .values()
            .any(|fraction| !fraction.is_finite() || *fraction < 0.0)
        {
            return Err(RddError::InvalidSamplingFraction);
        }
        let parent = self.clone();
        let fractions = Arc::new(fractions);
        Ok(Self {
            partition_count: self.partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived_preserving_partitioner(&parent),
            compute: Arc::new(move |partition| {
                // PySpark RDDStratifiedSampler seeds CPython random with
                // seed XOR split, then mixes ten randint(0, 1) draws.
                let mut rng = PythonRandom::new(seed ^ partition as i64);
                for _ in 0..10 {
                    let _ = rng.randint(0, 1)?;
                }
                let mut output = Vec::new();
                for (key, value) in parent.compute_partition(partition)? {
                    let fraction = fractions
                        .get(&key)
                        .copied()
                        .ok_or(RddError::MissingSamplingFraction)?;
                    let copies = if with_replacement {
                        rng.poisson(fraction)?
                    } else {
                        usize::from(rng.random() < fraction)
                    };
                    output
                        .try_reserve(copies)
                        .map_err(|_| RddError::SampleSizeOverflow)?;
                    output.extend(std::iter::repeat_n((key, value), copies));
                }
                Ok(output)
            }),
        })
    }

    /// Amostragem estratificada com tamanho local determinístico por chave.
    /// Com reposição retorna `ceil(contagem * fração)` cópias; sem reposição
    /// limita essa quantidade ao número disponível de registros da chave.
    /// Frações maiores que um são aceitas como no Spark `sampleByKeyExact`.
    /// Com reposição, cópias podem vir do mesmo registro.
    /// A primeira partição solicitada materializa o resultado exato em cache.
    pub fn sample_by_key_exact(
        &self,
        with_replacement: bool,
        fractions: std::collections::HashMap<K, f64>,
        seed: i64,
    ) -> Result<Self, RddError> {
        // Spark PairRDDFunctions.sampleByKeyExact rejects negative fractions.
        // This local API also rejects non-finite rates because its requested
        // sample size must fit in memory. Without replacement, rates above one
        // select every available item; they cannot produce more distinct
        // records than the stratum contains.
        if fractions
            .values()
            .any(|fraction| !fraction.is_finite() || *fraction < 0.0)
        {
            return Err(RddError::InvalidSamplingFraction);
        }
        let parent = self.clone();
        let fractions = Arc::new(fractions);
        let materialized = Arc::new(Mutex::<Option<Result<Vec<Vec<(K, V)>>, RddError>>>::new(
            None,
        ));
        Ok(Self {
            partition_count: self.partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived(&parent),
            compute: Arc::new(move |requested| {
                let mut cache = materialized.lock().map_err(|_| RddError::CachePoisoned)?;
                if cache.is_none() {
                    *cache = Some(exact_sample_by_key_partitions(
                        &parent,
                        &fractions,
                        with_replacement,
                        seed,
                    ));
                }
                match cache.as_ref().expect("exact sample result is cached") {
                    Ok(partitions) => partitions
                        .get(requested)
                        .cloned()
                        .ok_or(RddError::PartitionOutOfBounds(requested)),
                    Err(error) => Err(error.clone()),
                }
            }),
        })
    }

    /// Redistribui pares usando um particionador definido em Rust.
    pub fn partition_by_partitioner<P>(&self, partitioner: P) -> Result<Self, RddError>
    where
        P: RddPartitioner<K>,
    {
        partition_pairs_with_partitioner(self, partitioner)
    }

    /// Mantém pares cujas chaves estão no intervalo inclusivo `[lower, upper]`.
    pub fn filter_by_range(&self, lower: K, upper: K) -> Self
    where
        K: Ord,
    {
        self.filter(move |(key, _)| key >= &lower && key <= &upper)
    }

    /// Reparticiona por hash e ordena as chaves em cada partição resultante.
    pub fn repartition_and_sort_within_partitions(
        &self,
        partitions: usize,
        ascending: bool,
    ) -> Result<Self, RddError>
    where
        K: Ord,
    {
        self.repartition_and_sort_within_partitions_using(
            HashPartitioner::new(partitions)?,
            ascending,
        )
    }

    /// Sorts each output partition after routing keys through the given partitioner.
    pub fn repartition_and_sort_within_partitions_using<P>(
        &self,
        partitioner: P,
        ascending: bool,
    ) -> Result<Self, RddError>
    where
        K: Ord,
        P: RddPartitioner<K>,
    {
        let partitions = partitioner.num_partitions();
        if partitions == 0 || partitions > i32::MAX as usize {
            return Err(RddError::InvalidPartitionCount);
        }
        let partitioner: Arc<dyn RddPartitioner<K>> = Arc::new(partitioner);
        let parent = self.clone();
        Ok(Self {
            partition_count: partitions,
            cache_clear: None,
            metadata: RddMetadata::derived_with_partitioner(&parent, Arc::clone(&partitioner)),
            compute: Arc::new(move |requested| {
                let mut output = Vec::new();
                for partition in 0..parent.partition_count {
                    for pair in parent.compute_partition(partition)? {
                        if partitioner.try_get_partition(&pair.0)? == requested {
                            output.push(pair);
                        }
                    }
                }
                output.sort_by(|(left, _), (right, _)| {
                    let ordering = left.cmp(right);
                    if ascending {
                        ordering
                    } else {
                        ordering.reverse()
                    }
                });
                Ok(output)
            }),
        })
    }

    /// Remove todos os pares cujas chaves aparecem no RDD `other`.
    pub fn subtract_by_key<W>(&self, other: &Rdd<(K, W)>) -> Self
    where
        K: RddSparkValueKey,
        W: Clone + Send + Sync + 'static,
    {
        let partitions = self.partition_count + other.partition_count;
        self.subtract_by_key_with_partitions(other, partitions)
            .expect("the default subtractByKey partition count is valid")
    }

    /// Remove os pares cujas chaves aparecem em `other` e distribui o resultado
    /// pelo particionador hash com uma contagem explícita de partições.
    pub fn subtract_by_key_with_partitions<W>(
        &self,
        other: &Rdd<(K, W)>,
        partitions: usize,
    ) -> Result<Self, RddError>
    where
        K: RddSparkValueKey,
        W: Clone + Send + Sync + 'static,
    {
        self.subtract_by_key_with_partitioner(other, PySparkHashPartitioner { partitions })
    }

    /// Remove chaves presentes em `other` e particiona os pares restantes
    /// com a estratégia escolhida pelo chamador.
    pub fn subtract_by_key_with_partitioner<P, W>(
        &self,
        other: &Rdd<(K, W)>,
        partitioner: P,
    ) -> Result<Self, RddError>
    where
        P: RddPartitioner<K>,
        W: Clone + Send + Sync + 'static,
    {
        let partitions = partitioner.num_partitions();
        if partitions == 0 || partitions > i32::MAX as usize {
            return Err(RddError::InvalidPartitionCount);
        }
        let partitioner: Arc<dyn RddPartitioner<K>> = Arc::new(partitioner);
        let left = self.clone();
        let right = other.clone();
        let mut metadata = RddMetadata::derived_from(vec![
            (Arc::clone(&left.metadata), left.partition_count),
            (Arc::clone(&right.metadata), right.partition_count),
        ]);
        Arc::get_mut(&mut metadata)
            .expect("new RDD metadata has no aliases")
            .partitioner = Some(Arc::new(TypedRddPartitioner(Arc::clone(&partitioner))));
        let shuffled = Mutex::new(None::<Vec<Vec<(K, V)>>>);
        Ok(Self {
            partition_count: partitions,
            cache_clear: None,
            metadata,
            compute: Arc::new(move |requested| {
                let mut shuffled = shuffled.lock().map_err(|_| RddError::CachePoisoned)?;
                if shuffled.is_none() {
                    let mut excluded = HashSet::new();
                    for partition in 0..right.partition_count {
                        for (key, _) in right.compute_partition(partition)? {
                            excluded.insert(key);
                        }
                    }
                    let mut buckets = vec![Vec::new(); partitions];
                    for partition in 0..left.partition_count {
                        for (key, value) in left.compute_partition(partition)? {
                            if !excluded.contains(&key) {
                                let target = partitioner.try_get_partition(&key)?;
                                buckets
                                    .get_mut(target)
                                    .ok_or(RddError::PartitionOutOfBounds(target))?
                                    .push((key, value));
                            }
                        }
                    }
                    *shuffled = Some(buckets);
                }
                shuffled
                    .as_ref()
                    .and_then(|buckets| buckets.get(requested))
                    .cloned()
                    .ok_or(RddError::PartitionOutOfBounds(requested))
            }),
        })
    }

    /// Coleta os pares em um mapa local; valores posteriores substituem valores anteriores.
    pub fn collect_as_map(&self) -> Result<std::collections::HashMap<K, V>, RddError> {
        let mut output = std::collections::HashMap::new();
        for partition in 0..self.partition_count {
            for (key, value) in self.compute_partition(partition)? {
                output.insert(key, value);
            }
        }
        Ok(output)
    }

    /// Agrega valores por chave. O reducer precisa ser associativo e
    /// comutativo para que uma futura execução distribuída preserve o resultado.
    pub fn reduce_by_key<F>(&self, reducer: F) -> Self
    where
        K: RddSparkValueKey,
        F: Fn(V, V) -> V + Send + Sync + 'static,
    {
        let reducer = Arc::new(reducer);
        let merge_value = Arc::clone(&reducer);
        self.combine_by_key(
            |value| value,
            move |left, right| merge_value(left, right),
            move |left, right| reducer(left, right),
        )
    }

    /// Variante de `reduce_by_key` com número explícito de partições de saída.
    pub fn reduce_by_key_with_partitions<F>(
        &self,
        partitions: usize,
        reducer: F,
    ) -> Result<Rdd<(K, V)>, RddError>
    where
        K: RddSparkValueKey,
        F: Fn(V, V) -> V + Send + Sync + 'static,
    {
        let reducer = Arc::new(reducer);
        let merge_value = Arc::clone(&reducer);
        self.combine_by_key_with_partitions(
            partitions,
            |value| value,
            move |left, right| merge_value(left, right),
            move |left, right| reducer(left, right),
        )
    }

    /// `reduce_by_key` com particionador customizado implementado em Rust.
    pub fn reduce_by_key_with_partitioner<P, F>(
        &self,
        partitioner: P,
        reducer: F,
    ) -> Result<Rdd<(K, V)>, RddError>
    where
        P: RddPartitioner<K>,
        F: Fn(V, V) -> V + Send + Sync + 'static,
    {
        let reducer = Arc::new(reducer);
        let merge_value = Arc::clone(&reducer);
        self.combine_by_key_with_partitioner(
            partitioner,
            |value| value,
            move |left, right| merge_value(left, right),
            move |left, right| reducer(left, right),
        )
    }

    /// Reduz valores por chave e retorna o resultado em um mapa local.
    /// Corresponde à ação `reduceByKeyLocally` do Spark: a redução ocorre
    /// antes de coletar os resultados no processo chamador.
    pub fn reduce_by_key_locally<F>(
        &self,
        reducer: F,
    ) -> Result<std::collections::HashMap<K, V>, RddError>
    where
        K: RddSparkValueKey,
        F: Fn(V, V) -> V + Send + Sync + 'static,
    {
        self.reduce_by_key(reducer).collect_as_map()
    }

    /// Agrupa os valores de cada chave, preservando a ordem observada localmente.
    pub fn group_by_key(&self) -> Rdd<(K, Vec<V>)>
    where
        K: RddSparkValueKey,
    {
        self.group_by_key_with_partitions(self.partition_count)
            .expect("an RDD always has at least one partition")
    }

    /// `group_by_key` com número explícito de partições de saída.
    pub fn group_by_key_with_partitions(
        &self,
        output_partitions: usize,
    ) -> Result<Rdd<(K, Vec<V>)>, RddError>
    where
        K: RddSparkValueKey,
    {
        // PySpark's default `portable_hash` determines pair-key placement.
        if output_partitions == 0 {
            return Ok(zero_partition_rdd());
        }
        self.combine_by_key_with_partitions(
            output_partitions,
            |value| vec![value],
            |mut values, value| {
                values.push(value);
                values
            },
            |mut left, right| {
                left.extend(right);
                left
            },
        )
    }

    /// `group_by_key` com particionador customizado implementado em Rust.
    pub fn group_by_key_with_partitioner<P>(
        &self,
        partitioner: P,
    ) -> Result<Rdd<(K, Vec<V>)>, RddError>
    where
        P: RddPartitioner<K>,
    {
        if partitioner.num_partitions() == 0 {
            return Ok(zero_partition_rdd());
        }
        self.combine_by_key_with_partitioner(
            partitioner,
            |value| vec![value],
            |mut values, value| {
                values.push(value);
                values
            },
            |mut left, right| {
                left.extend(right);
                left
            },
        )
    }

    /// Combina valores por chave com agregação local por partição antes da
    /// combinação entre partições, no padrão `combineByKey` do Spark.
    pub fn combine_by_key<C, Create, MergeValue, MergeCombiners>(
        &self,
        create_combiner: Create,
        merge_value: MergeValue,
        merge_combiners: MergeCombiners,
    ) -> Rdd<(K, C)>
    where
        K: RddSparkValueKey,
        C: Clone + Send + Sync + 'static,
        Create: Fn(V) -> C + Send + Sync + 'static,
        MergeValue: Fn(C, V) -> C + Send + Sync + 'static,
        MergeCombiners: Fn(C, C) -> C + Send + Sync + 'static,
    {
        self.combine_by_key_partitioned(
            Arc::new(PySparkHashPartitioner {
                partitions: self.partition_count,
            }),
            create_combiner,
            merge_value,
            merge_combiners,
        )
    }

    /// `combine_by_key` com um número explícito de partições de saída.
    pub fn combine_by_key_with_partitions<C, Create, MergeValue, MergeCombiners>(
        &self,
        partitions: usize,
        create_combiner: Create,
        merge_value: MergeValue,
        merge_combiners: MergeCombiners,
    ) -> Result<Rdd<(K, C)>, RddError>
    where
        K: RddSparkValueKey,
        C: Clone + Send + Sync + 'static,
        Create: Fn(V) -> C + Send + Sync + 'static,
        MergeValue: Fn(C, V) -> C + Send + Sync + 'static,
        MergeCombiners: Fn(C, C) -> C + Send + Sync + 'static,
    {
        if partitions == 0 {
            return Err(RddError::InvalidPartitionCount);
        }
        Ok(self.combine_by_key_partitioned(
            Arc::new(PySparkHashPartitioner { partitions }),
            create_combiner,
            merge_value,
            merge_combiners,
        ))
    }

    /// `combine_by_key` com particionador customizado implementado em Rust.
    pub fn combine_by_key_with_partitioner<P, C, Create, MergeValue, MergeCombiners>(
        &self,
        partitioner: P,
        create_combiner: Create,
        merge_value: MergeValue,
        merge_combiners: MergeCombiners,
    ) -> Result<Rdd<(K, C)>, RddError>
    where
        P: RddPartitioner<K>,
        C: Clone + Send + Sync + 'static,
        Create: Fn(V) -> C + Send + Sync + 'static,
        MergeValue: Fn(C, V) -> C + Send + Sync + 'static,
        MergeCombiners: Fn(C, C) -> C + Send + Sync + 'static,
    {
        let partitions = partitioner.num_partitions();
        if partitions == 0 {
            return Err(RddError::InvalidPartitionCount);
        }
        Ok(self.combine_by_key_partitioned(
            Arc::new(partitioner),
            create_combiner,
            merge_value,
            merge_combiners,
        ))
    }

    fn combine_by_key_partitioned<C, Create, MergeValue, MergeCombiners>(
        &self,
        partitioner: Arc<dyn RddPartitioner<K>>,
        create_combiner: Create,
        merge_value: MergeValue,
        merge_combiners: MergeCombiners,
    ) -> Rdd<(K, C)>
    where
        C: Clone + Send + Sync + 'static,
        Create: Fn(V) -> C + Send + Sync + 'static,
        MergeValue: Fn(C, V) -> C + Send + Sync + 'static,
        MergeCombiners: Fn(C, C) -> C + Send + Sync + 'static,
    {
        let output_partitions = partitioner.num_partitions();
        let parent = self.clone();
        let materialized = Arc::new(Mutex::<Option<Result<Vec<Vec<(K, C)>>, RddError>>>::new(
            None,
        ));
        Rdd {
            partition_count: output_partitions,
            cache_clear: None,
            metadata: RddMetadata::derived_with_partitioner(&parent, Arc::clone(&partitioner)),
            compute: Arc::new(move |requested| {
                let mut cache = materialized.lock().map_err(|_| RddError::CachePoisoned)?;
                if cache.is_none() {
                    let mut result: Result<Vec<Vec<(K, C)>>, RddError> =
                        Ok(vec![Vec::new(); output_partitions]);
                    'source: {
                        let mut global_positions =
                            std::collections::HashMap::<K, (usize, usize)>::new();
                        for partition in 0..parent.partition_count {
                            let values = match parent.compute_partition(partition) {
                                Ok(values) => values,
                                Err(error) => {
                                    result = Err(error);
                                    break 'source;
                                }
                            };
                            let mut local_positions = std::collections::HashMap::<K, usize>::new();
                            let mut local = Vec::<(K, C)>::new();
                            for (key, value) in values {
                                if let Some(index) = local_positions.get(&key).copied() {
                                    let current = local[index].1.clone();
                                    local[index].1 = merge_value(current, value);
                                } else {
                                    local_positions.insert(key.clone(), local.len());
                                    local.push((key, create_combiner(value)));
                                }
                            }

                            for (key, combiner) in local {
                                if let Some((target, index)) = global_positions.get(&key).copied() {
                                    let current = result
                                        .as_mut()
                                        .expect("combine result is available")[target][index]
                                        .1
                                        .clone();
                                    result.as_mut().expect("combine result is available")[target]
                                        [index]
                                        .1 = merge_combiners(current, combiner);
                                } else {
                                    let target = match partitioner.try_get_partition(&key) {
                                        Ok(target) => target,
                                        Err(error) => {
                                            result = Err(error);
                                            break 'source;
                                        }
                                    };
                                    if target >= output_partitions {
                                        result = Err(RddError::InvalidPartitionIndex {
                                            partition: target,
                                            partition_count: output_partitions,
                                        });
                                        break 'source;
                                    }
                                    let output =
                                        result.as_mut().expect("combine result is available");
                                    let index = output[target].len();
                                    output[target].push((key.clone(), combiner));
                                    global_positions.insert(key, (target, index));
                                }
                            }
                        }
                    }
                    *cache = Some(result);
                }
                match cache.as_ref().expect("combine result is materialized") {
                    Ok(partitions) => partitions
                        .get(requested)
                        .cloned()
                        .ok_or(RddError::PartitionOutOfBounds(requested)),
                    Err(error) => Err(error.clone()),
                }
            }),
        }
    }

    /// Agrega por chave com acumulador de tipo possivelmente diferente do valor.
    pub fn aggregate_by_key<A, Sequence, Combine>(
        &self,
        zero: A,
        sequence: Sequence,
        combine: Combine,
    ) -> Rdd<(K, A)>
    where
        K: RddSparkValueKey,
        A: Clone + Send + Sync + 'static,
        Sequence: Fn(A, V) -> A + Send + Sync + 'static,
        Combine: Fn(A, A) -> A + Send + Sync + 'static,
    {
        let sequence = Arc::new(sequence);
        let merge_value = Arc::clone(&sequence);
        self.combine_by_key(
            move |value| sequence(zero.clone(), value),
            move |accumulator, value| merge_value(accumulator, value),
            combine,
        )
    }

    /// Variante de `aggregate_by_key` com número explícito de partições.
    pub fn aggregate_by_key_with_partitions<A, Sequence, Combine>(
        &self,
        partitions: usize,
        zero: A,
        sequence: Sequence,
        combine: Combine,
    ) -> Result<Rdd<(K, A)>, RddError>
    where
        K: RddSparkValueKey,
        A: Clone + Send + Sync + 'static,
        Sequence: Fn(A, V) -> A + Send + Sync + 'static,
        Combine: Fn(A, A) -> A + Send + Sync + 'static,
    {
        let sequence = Arc::new(sequence);
        let merge_value = Arc::clone(&sequence);
        self.combine_by_key_with_partitions(
            partitions,
            move |value| sequence(zero.clone(), value),
            move |accumulator, value| merge_value(accumulator, value),
            combine,
        )
    }

    /// `aggregate_by_key` com particionador customizado implementado em Rust.
    pub fn aggregate_by_key_with_partitioner<P, A, Sequence, Combine>(
        &self,
        partitioner: P,
        zero: A,
        sequence: Sequence,
        combine: Combine,
    ) -> Result<Rdd<(K, A)>, RddError>
    where
        P: RddPartitioner<K>,
        A: Clone + Send + Sync + 'static,
        Sequence: Fn(A, V) -> A + Send + Sync + 'static,
        Combine: Fn(A, A) -> A + Send + Sync + 'static,
    {
        let sequence = Arc::new(sequence);
        let merge_value = Arc::clone(&sequence);
        self.combine_by_key_with_partitioner(
            partitioner,
            move |value| sequence(zero.clone(), value),
            move |accumulator, value| merge_value(accumulator, value),
            combine,
        )
    }

    /// Agrega por chave com um valor neutro do mesmo tipo dos valores.
    pub fn fold_by_key<F>(&self, zero: V, function: F) -> Self
    where
        K: RddSparkValueKey,
        F: Fn(V, V) -> V + Send + Sync + 'static,
    {
        let function = Arc::new(function);
        let sequence = Arc::clone(&function);
        self.aggregate_by_key(
            zero,
            move |left, right| sequence(left, right),
            move |left, right| function(left, right),
        )
    }

    /// Variante de `fold_by_key` com número explícito de partições.
    pub fn fold_by_key_with_partitions<F>(
        &self,
        partitions: usize,
        zero: V,
        function: F,
    ) -> Result<Rdd<(K, V)>, RddError>
    where
        K: RddSparkValueKey,
        F: Fn(V, V) -> V + Send + Sync + 'static,
    {
        let function = Arc::new(function);
        let sequence = Arc::clone(&function);
        self.aggregate_by_key_with_partitions(
            partitions,
            zero,
            move |left, right| sequence(left, right),
            move |left, right| function(left, right),
        )
    }

    /// `fold_by_key` com particionador customizado implementado em Rust.
    pub fn fold_by_key_with_partitioner<P, F>(
        &self,
        partitioner: P,
        zero: V,
        function: F,
    ) -> Result<Rdd<(K, V)>, RddError>
    where
        P: RddPartitioner<K>,
        F: Fn(V, V) -> V + Send + Sync + 'static,
    {
        let function = Arc::new(function);
        let sequence = Arc::clone(&function);
        self.aggregate_by_key_with_partitioner(
            partitioner,
            zero,
            move |left, right| sequence(left, right),
            move |left, right| function(left, right),
        )
    }

    pub fn count_by_key(&self) -> Result<std::collections::HashMap<K, u64>, RddError> {
        let mut counts = std::collections::HashMap::new();
        for partition in 0..self.partition_count {
            for (key, _) in self.compute_partition(partition)? {
                let count = counts.entry(key).or_insert(0_u64);
                *count = count.checked_add(1).ok_or(RddError::CountOverflow)?;
            }
        }
        Ok(counts)
    }

    /// Alias pairwise de `cogroup`, correspondente a `groupWith(other)`.
    /// A API Rust tipada aceita um RDD adicional por chamada.
    pub fn group_with<W>(&self, other: &Rdd<(K, W)>) -> Rdd<(K, (Vec<V>, Vec<W>))>
    where
        K: RddSparkValueKey,
        W: Clone + Send + Sync + 'static,
    {
        self.cogroup(other)
    }

    /// Agrupa um RDD com vários RDDs adicionais pela chave. Cada vetor na
    /// segunda posição corresponde aos valores de um RDD na ordem de `others`.
    /// Como a API é estaticamente tipada, todos os RDDs adicionais usam o mesmo
    /// tipo de valor `W`.
    pub fn group_with_many<W>(&self, others: &[Rdd<(K, W)>]) -> Rdd<(K, (Vec<V>, Vec<Vec<W>>))>
    where
        K: RddSparkValueKey,
        W: Clone + Send + Sync + 'static,
    {
        let output_partitions = others
            .iter()
            .map(Rdd::num_partitions)
            .try_fold(self.partition_count, usize::checked_add)
            .filter(|count| *count <= i32::MAX as usize)
            .expect("the default groupWith partition count fits Spark's i32 limit");
        self.group_with_many_with_partitioner(
            others,
            PySparkHashPartitioner {
                partitions: output_partitions,
            },
        )
        .expect("the default groupWith partition count is valid")
    }

    /// Groups multiple pair RDDs using the given output partitioner.
    pub fn group_with_many_with_partitioner<W, P>(
        &self,
        others: &[Rdd<(K, W)>],
        partitioner: P,
    ) -> Result<Rdd<(K, (Vec<V>, Vec<Vec<W>>))>, RddError>
    where
        W: Clone + Send + Sync + 'static,
        P: RddPartitioner<K>,
    {
        let output_partitions = partitioner.num_partitions();
        if output_partitions > i32::MAX as usize {
            return Err(RddError::InvalidPartitionCount);
        }
        let left = self.clone();
        let others = others.to_vec();
        let partitioner: Arc<dyn RddPartitioner<K>> = Arc::new(partitioner);
        let mut metadata = RddMetadata::derived_from(
            std::iter::once((Arc::clone(&left.metadata), left.partition_count))
                .chain(
                    others
                        .iter()
                        .map(|other| (Arc::clone(&other.metadata), other.partition_count)),
                )
                .collect(),
        );
        Arc::get_mut(&mut metadata)
            .expect("new groupWith metadata has no aliases")
            .partitioner = Some(Arc::new(TypedRddPartitioner(Arc::clone(&partitioner))));
        let other_count = others.len();
        Ok(Rdd {
            partition_count: output_partitions,
            cache_clear: None,
            metadata,
            compute: Arc::new(move |requested| {
                let mut positions = HashMap::<K, usize>::new();
                let mut grouped = Vec::<(K, (Vec<V>, Vec<Vec<W>>))>::new();
                for partition in 0..left.partition_count {
                    for (key, value) in left.compute_partition(partition)? {
                        let index = match positions.get(&key).copied() {
                            Some(index) => index,
                            None => {
                                let index = grouped.len();
                                positions.insert(key.clone(), index);
                                grouped.push((
                                    key.clone(),
                                    (Vec::new(), vec![Vec::new(); other_count]),
                                ));
                                index
                            }
                        };
                        grouped[index].1.0.push(value);
                    }
                }
                for (source, rdd) in others.iter().enumerate() {
                    for partition in 0..rdd.partition_count {
                        for (key, value) in rdd.compute_partition(partition)? {
                            let index = match positions.get(&key).copied() {
                                Some(index) => index,
                                None => {
                                    let index = grouped.len();
                                    positions.insert(key.clone(), index);
                                    grouped.push((
                                        key.clone(),
                                        (Vec::new(), vec![Vec::new(); other_count]),
                                    ));
                                    index
                                }
                            };
                            grouped[index].1.1[source].push(value);
                        }
                    }
                }
                let mut output = Vec::new();
                for (key, values) in grouped {
                    if partitioner.try_get_partition(&key)? == requested {
                        output.push((key, values));
                    }
                }
                Ok(output)
            }),
        })
    }

    /// Agrupa os valores de dois RDDs pelas chaves, incluindo chaves presentes
    /// em apenas um dos lados.
    pub fn cogroup<W>(&self, other: &Rdd<(K, W)>) -> Rdd<(K, (Vec<V>, Vec<W>))>
    where
        K: RddSparkValueKey,
        W: Clone + Send + Sync + 'static,
    {
        let partitions = self
            .partition_count
            .checked_add(other.partition_count)
            .filter(|count| *count <= i32::MAX as usize)
            .expect("the default cogroup partition count fits Spark's i32 limit");
        self.cogroup_with_partitions(other, partitions)
            .expect("the default cogroup partition count is valid")
    }

    /// `cogroup` com número explícito de partições de saída.
    pub fn cogroup_with_partitions<W>(
        &self,
        other: &Rdd<(K, W)>,
        output_partitions: usize,
    ) -> Result<Rdd<(K, (Vec<V>, Vec<W>))>, RddError>
    where
        K: RddSparkValueKey,
        W: Clone + Send + Sync + 'static,
    {
        if output_partitions == 0 {
            return Err(RddError::InvalidPartitionCount);
        }
        let left = self.clone();
        let right = other.clone();
        let partitioner: Arc<dyn RddPartitioner<K>> = Arc::new(PySparkHashPartitioner {
            partitions: output_partitions,
        });
        let mut metadata = RddMetadata::derived_from(vec![
            (Arc::clone(&left.metadata), left.partition_count),
            (Arc::clone(&right.metadata), right.partition_count),
        ]);
        Arc::get_mut(&mut metadata)
            .expect("new cogroup metadata has no aliases")
            .partitioner = Some(Arc::new(TypedRddPartitioner(Arc::clone(&partitioner))));
        Ok(Rdd {
            partition_count: output_partitions,
            cache_clear: None,
            metadata,
            compute: Arc::new(move |requested| {
                let mut positions = std::collections::HashMap::<K, usize>::new();
                let mut grouped = Vec::<(K, (Vec<V>, Vec<W>))>::new();
                for partition in 0..left.partition_count {
                    for (key, value) in left.compute_partition(partition)? {
                        let index = match positions.get(&key).copied() {
                            Some(index) => index,
                            None => {
                                let index = grouped.len();
                                positions.insert(key.clone(), index);
                                grouped.push((key.clone(), (Vec::new(), Vec::new())));
                                index
                            }
                        };
                        grouped[index].1.0.push(value);
                    }
                }
                for partition in 0..right.partition_count {
                    for (key, value) in right.compute_partition(partition)? {
                        let index = match positions.get(&key).copied() {
                            Some(index) => index,
                            None => {
                                let index = grouped.len();
                                positions.insert(key.clone(), index);
                                grouped.push((key.clone(), (Vec::new(), Vec::new())));
                                index
                            }
                        };
                        grouped[index].1.1.push(value);
                    }
                }
                let mut output = Vec::new();
                for (key, values) in grouped {
                    if partitioner.try_get_partition(&key)? == requested {
                        output.push((key, values));
                    }
                }
                Ok(output)
            }),
        })
    }

    /// `cogroup` com particionador customizado implementado em Rust.
    pub fn cogroup_with_partitioner<P, W>(
        &self,
        other: &Rdd<(K, W)>,
        partitioner: P,
    ) -> Result<Rdd<(K, (Vec<V>, Vec<W>))>, RddError>
    where
        P: RddPartitioner<K>,
        W: Clone + Send + Sync + 'static,
    {
        let tagged_left = self.map(|(key, value)| (key, PairSide::<V, W>::Left(value)));
        let tagged_right = other.map(|(key, value)| (key, PairSide::<V, W>::Right(value)));
        tagged_left
            .union(&tagged_right)
            .combine_by_key_with_partitioner(
                partitioner,
                |side| match side {
                    PairSide::Left(value) => (vec![value], Vec::new()),
                    PairSide::Right(value) => (Vec::new(), vec![value]),
                },
                |mut grouped, side| {
                    match side {
                        PairSide::Left(value) => grouped.0.push(value),
                        PairSide::Right(value) => grouped.1.push(value),
                    }
                    grouped
                },
                |mut left, right| {
                    left.0.extend(right.0);
                    left.1.extend(right.1);
                    left
                },
            )
    }

    /// Busca todos os valores associados à chave no driver Rust local.
    pub fn lookup(&self, key: &K) -> Result<Vec<V>, RddError> {
        if self.partition_count == 0 {
            return Ok(Vec::new());
        }
        if let Some(partitioner) = self.metadata.partitioner::<K>() {
            let partition = partitioner.try_get_partition(key)?;
            if partition >= self.partition_count {
                return Err(RddError::InvalidPartitionIndex {
                    partition,
                    partition_count: self.partition_count,
                });
            }
            return Ok(self
                .compute_partition(partition)?
                .into_iter()
                .filter_map(|(candidate, value)| (candidate == *key).then_some(value))
                .collect());
        }

        let mut output = Vec::new();
        for partition in 0..self.partition_count {
            output.extend(
                self.compute_partition(partition)?
                    .into_iter()
                    .filter_map(|(candidate, value)| (candidate == *key).then_some(value)),
            );
        }
        Ok(output)
    }

    /// Junção interna de pares; chaves repetidas produzem o produto cartesiano
    /// dos valores correspondentes, como em `RDD.join`.
    pub fn join<W>(&self, other: &Rdd<(K, W)>) -> Rdd<(K, (V, W))>
    where
        K: RddSparkValueKey,
        W: Clone + Send + Sync + 'static,
    {
        let partitions = self
            .partition_count
            .checked_add(other.partition_count)
            .filter(|count| *count <= i32::MAX as usize)
            .expect("the default join partition count fits Spark's i32 limit");
        self.join_with_partitions(other, partitions)
            .expect("the default join partition count is valid")
    }

    /// Junção interna com número explícito de partições de saída.
    pub fn join_with_partitions<W>(
        &self,
        other: &Rdd<(K, W)>,
        partitions: usize,
    ) -> Result<Rdd<(K, (V, W))>, RddError>
    where
        K: RddSparkValueKey,
        W: Clone + Send + Sync + 'static,
    {
        Ok(self
            .left_outer_join_with_partitions(other, partitions)?
            .flat_map_with_preserves_partitioning(
                |(key, (left, right))| right.map(|right| (key, (left, right))),
                true,
            ))
    }

    pub fn left_outer_join<W>(&self, other: &Rdd<(K, W)>) -> Rdd<(K, (V, Option<W>))>
    where
        K: RddSparkValueKey,
        W: Clone + Send + Sync + 'static,
    {
        let partitions = self
            .partition_count
            .checked_add(other.partition_count)
            .filter(|count| *count <= i32::MAX as usize)
            .expect("the default leftOuterJoin partition count fits Spark's i32 limit");
        self.left_outer_join_with_partitions(other, partitions)
            .expect("the default leftOuterJoin partition count is valid")
    }

    /// Junção externa esquerda com número explícito de partições de saída.
    pub fn left_outer_join_with_partitions<W>(
        &self,
        other: &Rdd<(K, W)>,
        partition_count: usize,
    ) -> Result<Rdd<(K, (V, Option<W>))>, RddError>
    where
        K: RddSparkValueKey,
        W: Clone + Send + Sync + 'static,
    {
        if partition_count == 0 {
            return Err(RddError::InvalidPartitionCount);
        }
        let left = self.clone();
        let right = other.clone();
        let partitioner: Arc<dyn RddPartitioner<K>> = Arc::new(PySparkHashPartitioner {
            partitions: partition_count,
        });
        let mut metadata = RddMetadata::derived_from(vec![
            (Arc::clone(&left.metadata), left.partition_count),
            (Arc::clone(&right.metadata), right.partition_count),
        ]);
        Arc::get_mut(&mut metadata)
            .expect("new leftOuterJoin metadata has no aliases")
            .partitioner = Some(Arc::new(TypedRddPartitioner(Arc::clone(&partitioner))));
        Ok(Rdd {
            partition_count,
            cache_clear: None,
            metadata,
            compute: Arc::new(move |requested| {
                let mut right_by_key = std::collections::HashMap::<K, Vec<W>>::new();
                for partition in 0..right.partition_count {
                    for (key, value) in right.compute_partition(partition)? {
                        right_by_key.entry(key).or_default().push(value);
                    }
                }
                let mut output = Vec::new();
                for partition in 0..left.partition_count {
                    for (key, value) in left.compute_partition(partition)? {
                        if let Some(matches) = right_by_key.get(&key) {
                            for right_value in matches {
                                if partitioner.try_get_partition(&key)? == requested {
                                    output.push((
                                        key.clone(),
                                        (value.clone(), Some(right_value.clone())),
                                    ));
                                }
                            }
                        } else if partitioner.try_get_partition(&key)? == requested {
                            output.push((key, (value, None)));
                        }
                    }
                }
                Ok(output)
            }),
        })
    }

    pub fn right_outer_join<W>(&self, other: &Rdd<(K, W)>) -> Rdd<(K, (Option<V>, W))>
    where
        K: RddSparkValueKey,
        W: Clone + Send + Sync + 'static,
    {
        let partition_count = self
            .partition_count
            .checked_add(other.partition_count)
            .filter(|count| *count <= i32::MAX as usize)
            .expect("the default rightOuterJoin partition count fits Spark's i32 limit");
        self.right_outer_join_with_partitions(other, partition_count)
            .expect("the default rightOuterJoin partition count is valid")
    }

    pub fn right_outer_join_with_partitions<W>(
        &self,
        other: &Rdd<(K, W)>,
        partitions: usize,
    ) -> Result<Rdd<(K, (Option<V>, W))>, RddError>
    where
        K: RddSparkValueKey,
        W: Clone + Send + Sync + 'static,
    {
        if partitions == 0 {
            let mut output = zero_partition_rdd();
            let partitioner: Arc<dyn RddPartitioner<K>> =
                Arc::new(PySparkHashPartitioner { partitions: 0 });
            output.metadata = RddMetadata::derived_with_partitioner(self, partitioner);
            return Ok(output);
        }
        let partitioner: Arc<dyn RddPartitioner<K>> =
            Arc::new(PySparkHashPartitioner { partitions });
        let joined = other.left_outer_join_with_partitions(self, partitions)?;
        let mut output = joined.map(|(key, (right, left))| (key, (left, right)));
        output.metadata = RddMetadata::derived_with_partitioner(&joined, partitioner);
        Ok(output)
    }

    pub fn full_outer_join<W>(&self, other: &Rdd<(K, W)>) -> Rdd<(K, (Option<V>, Option<W>))>
    where
        K: RddSparkValueKey,
        W: Clone + Send + Sync + 'static,
    {
        let partition_count = self
            .partition_count
            .checked_add(other.partition_count)
            .filter(|count| *count <= i32::MAX as usize)
            .expect("the default fullOuterJoin partition count fits Spark's i32 limit");
        self.full_outer_join_with_partitions(other, partition_count)
            .expect("the default fullOuterJoin partition count is valid")
    }

    pub fn full_outer_join_with_partitions<W>(
        &self,
        other: &Rdd<(K, W)>,
        partition_count: usize,
    ) -> Result<Rdd<(K, (Option<V>, Option<W>))>, RddError>
    where
        K: RddSparkValueKey,
        W: Clone + Send + Sync + 'static,
    {
        if partition_count == 0 {
            return Ok(Rdd {
                partition_count: 0,
                cache_clear: None,
                metadata: RddMetadata::new(),
                compute: Arc::new(|requested| Err(RddError::PartitionOutOfBounds(requested))),
            });
        }
        if partition_count > i32::MAX as usize {
            return Err(RddError::InvalidPartitionCount);
        }
        let left = self.clone();
        let right = other.clone();
        let partitioner: Arc<dyn RddPartitioner<K>> = Arc::new(PySparkHashPartitioner {
            partitions: partition_count,
        });
        let mut metadata = RddMetadata::derived_from(vec![
            (Arc::clone(&left.metadata), left.partition_count),
            (Arc::clone(&right.metadata), right.partition_count),
        ]);
        Arc::get_mut(&mut metadata)
            .expect("new fullOuterJoin metadata has no aliases")
            .partitioner = Some(Arc::new(TypedRddPartitioner(Arc::clone(&partitioner))));
        let materialized = Arc::new(Mutex::<
            Option<Result<Vec<Vec<(K, (Option<V>, Option<W>))>>, RddError>>,
        >::new(None));
        Ok(Rdd {
            partition_count,
            cache_clear: None,
            metadata,
            compute: Arc::new(move |requested| {
                let mut cache = materialized.lock().map_err(|_| RddError::CachePoisoned)?;
                if cache.is_none() {
                    let result: Result<Vec<Vec<(K, (Option<V>, Option<W>))>>, RddError> = (|| {
                        let mut right_rows = Vec::<(K, W)>::new();
                        let mut right_positions = std::collections::HashMap::<K, Vec<usize>>::new();
                        for partition in 0..right.partition_count {
                            for (key, value) in right.compute_partition(partition)? {
                                right_positions
                                    .entry(key.clone())
                                    .or_default()
                                    .push(right_rows.len());
                                right_rows.push((key, value));
                            }
                        }

                        let mut matched_right = vec![false; right_rows.len()];
                        let mut output = vec![Vec::new(); partition_count];
                        for partition in 0..left.partition_count {
                            for (key, value) in left.compute_partition(partition)? {
                                let target = partitioner.try_get_partition(&key)?;
                                if let Some(matches) = right_positions.get(&key) {
                                    for index in matches {
                                        matched_right[*index] = true;
                                        output[target].push((
                                            key.clone(),
                                            (
                                                Some(value.clone()),
                                                Some(right_rows[*index].1.clone()),
                                            ),
                                        ));
                                    }
                                } else {
                                    output[target].push((key, (Some(value), None)));
                                }
                            }
                        }

                        for (index, (key, value)) in right_rows.into_iter().enumerate() {
                            if !matched_right[index] {
                                let target = partitioner.try_get_partition(&key)?;
                                output[target].push((key, (None, Some(value))));
                            }
                        }
                        Ok(output)
                    })(
                    );
                    *cache = Some(result);
                }
                match cache
                    .as_ref()
                    .expect("fullOuterJoin result is materialized")
                {
                    Ok(partitions) => partitions
                        .get(requested)
                        .cloned()
                        .ok_or(RddError::PartitionOutOfBounds(requested)),
                    Err(error) => Err(error.clone()),
                }
            }),
        })
    }

    /// Junção interna usando um particionador customizado Rust.
    pub fn join_with_partitioner<P, W>(
        &self,
        other: &Rdd<(K, W)>,
        partitioner: P,
    ) -> Result<Rdd<(K, (V, W))>, RddError>
    where
        P: RddPartitioner<K>,
        W: Clone + Send + Sync + 'static,
    {
        Ok(self
            .cogroup_with_partitioner(other, partitioner)?
            .flat_map_with_preserves_partitioning(
                |(key, (left, right))| {
                    let mut output = Vec::new();
                    for left_value in left {
                        for right_value in &right {
                            output.push((key.clone(), (left_value.clone(), right_value.clone())));
                        }
                    }
                    output
                },
                true,
            ))
    }

    /// Junção externa esquerda usando um particionador customizado Rust.
    pub fn left_outer_join_with_partitioner<P, W>(
        &self,
        other: &Rdd<(K, W)>,
        partitioner: P,
    ) -> Result<Rdd<(K, (V, Option<W>))>, RddError>
    where
        P: RddPartitioner<K>,
        W: Clone + Send + Sync + 'static,
    {
        Ok(self
            .cogroup_with_partitioner(other, partitioner)?
            .flat_map_with_preserves_partitioning(
                |(key, (left, right))| {
                    let mut output = Vec::new();
                    if right.is_empty() {
                        output.extend(left.into_iter().map(|value| (key.clone(), (value, None))));
                    } else {
                        for left_value in left {
                            for right_value in &right {
                                output.push((
                                    key.clone(),
                                    (left_value.clone(), Some(right_value.clone())),
                                ));
                            }
                        }
                    }
                    output
                },
                true,
            ))
    }

    /// Junção externa direita usando um particionador customizado Rust.
    pub fn right_outer_join_with_partitioner<P, W>(
        &self,
        other: &Rdd<(K, W)>,
        partitioner: P,
    ) -> Result<Rdd<(K, (Option<V>, W))>, RddError>
    where
        P: RddPartitioner<K>,
        W: Clone + Send + Sync + 'static,
    {
        Ok(self
            .cogroup_with_partitioner(other, partitioner)?
            .flat_map_with_preserves_partitioning(
                |(key, (left, right))| {
                    let mut output = Vec::new();
                    if left.is_empty() {
                        output.extend(right.into_iter().map(|value| (key.clone(), (None, value))));
                    } else {
                        for left_value in &left {
                            for right_value in &right {
                                output.push((
                                    key.clone(),
                                    (Some(left_value.clone()), right_value.clone()),
                                ));
                            }
                        }
                    }
                    output
                },
                true,
            ))
    }

    /// Junção externa completa usando um particionador customizado Rust.
    pub fn full_outer_join_with_partitioner<P, W>(
        &self,
        other: &Rdd<(K, W)>,
        partitioner: P,
    ) -> Result<Rdd<(K, (Option<V>, Option<W>))>, RddError>
    where
        P: RddPartitioner<K>,
        W: Clone + Send + Sync + 'static,
    {
        Ok(self
            .cogroup_with_partitioner(other, partitioner)?
            .flat_map_with_preserves_partitioning(
                |(key, (left, right))| {
                    let mut output = Vec::new();
                    if left.is_empty() {
                        output.extend(
                            right
                                .into_iter()
                                .map(|value| (key.clone(), (None, Some(value)))),
                        );
                    } else if right.is_empty() {
                        output.extend(
                            left.into_iter()
                                .map(|value| (key.clone(), (Some(value), None))),
                        );
                    } else {
                        for left_value in &left {
                            for right_value in &right {
                                output.push((
                                    key.clone(),
                                    (Some(left_value.clone()), Some(right_value.clone())),
                                ));
                            }
                        }
                    }
                    output
                },
                true,
            ))
    }
}

impl<K, V> Rdd<(K, V)>
where
    K: Clone + PartialOrd + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    /// Ordenação global por chave, mantendo o número de partições.
    pub fn sort_by_key(&self, ascending: bool) -> Self {
        self.sort_by_key_with_partitions(self.partition_count, ascending)
            .expect("an RDD always has at least one partition")
    }

    /// Ordena por chave e divide a saída em faixas sem separar chaves iguais.
    pub fn sort_by_key_with_partitions(
        &self,
        partitions: usize,
        ascending: bool,
    ) -> Result<Self, RddError> {
        if partitions == 0 || partitions > i32::MAX as usize {
            return Err(RddError::InvalidPartitionCount);
        }

        let (output_partition_count, samples) = if partitions == 1 {
            (self.partition_count.min(1), None)
        } else {
            let mut count = 0_usize;
            for partition in 0..self.partition_count {
                count = count
                    .checked_add(self.compute_partition(partition)?.len())
                    .ok_or(RddError::CountOverflow)?;
            }
            if count == 0 {
                return Ok(self.clone());
            }

            let fraction = ((partitions as f64 * 20.0) / count.max(1) as f64).min(1.0);
            let mut samples = Vec::new();
            for partition in 0..self.partition_count {
                let mut rng = PythonRandom::new(1_i64 ^ partition as i64);
                for _ in 0..10 {
                    let _ = rng.randint(0, 1)?;
                }
                for (key, _) in self.compute_partition(partition)? {
                    if rng.random() < fraction {
                        samples.push(key);
                    }
                }
            }
            samples.sort_by(|left, right| spark_order(left, right));
            (partitions, Some(samples))
        };

        let parent = self.clone();
        let materialized = Arc::new(Mutex::<Option<Result<Vec<Vec<(K, V)>>, RddError>>>::new(
            None,
        ));
        Ok(Self {
            partition_count: output_partition_count,
            cache_clear: None,
            metadata: RddMetadata::derived(&parent),
            compute: Arc::new(move |requested| {
                if requested >= output_partition_count {
                    return Err(RddError::PartitionOutOfBounds(requested));
                }

                let mut cache = materialized.lock().map_err(|_| RddError::CachePoisoned)?;
                if cache.is_none() {
                    let mut sorted = Vec::new();
                    for partition in 0..parent.partition_count {
                        match parent.compute_partition(partition) {
                            Ok(values) => sorted.extend(values),
                            Err(error) => {
                                *cache = Some(Err(error));
                                break;
                            }
                        }
                    }
                    if cache.is_none() {
                        sorted.sort_by(|(left, _), (right, _)| {
                            let ordering = spark_order(left, right);
                            if ascending {
                                ordering
                            } else {
                                ordering.reverse()
                            }
                        });
                        let mut output_partitions = std::iter::repeat_with(Vec::new)
                            .take(output_partition_count)
                            .collect::<Vec<Vec<(K, V)>>>();
                        if output_partition_count == 1 {
                            output_partitions[0] = sorted;
                        } else if let Some(samples) = samples.as_ref() {
                            for (key, value) in sorted {
                                let partition = spark_range_partition(
                                    &key,
                                    samples,
                                    output_partition_count,
                                    ascending,
                                );
                                output_partitions[partition].push((key, value));
                            }
                        }
                        *cache = Some(Ok(output_partitions));
                    }
                }

                match cache.as_ref().expect("sort result is cached") {
                    Ok(sorted_partitions) => sorted_partitions
                        .get(requested)
                        .cloned()
                        .ok_or(RddError::PartitionOutOfBounds(requested)),
                    Err(error) => Err(error.clone()),
                }
            }),
        })
    }
}

impl<V> Rdd<(f32, V)>
where
    V: Clone + Send + Sync + 'static,
{
    /// JVM `HashPartitioner` behavior for Float keys. PySpark's default
    /// `partition_by` uses `portable_hash` instead.
    pub fn partition_by_spark_hash(&self, partitions: usize) -> Result<Self, RddError> {
        let hash_partitioner = HashPartitioner::new(partitions)?;
        partition_pairs_by_spark_hash(self, partitions, move |key| {
            hash_partitioner.get_partition_f32(*key)
        })
    }
}

impl<V> Rdd<(f64, V)>
where
    V: Clone + Send + Sync + 'static,
{
    /// JVM `HashPartitioner` behavior for Double keys. PySpark's default
    /// `partition_by` uses `portable_hash` instead.
    pub fn partition_by_spark_hash(&self, partitions: usize) -> Result<Self, RddError> {
        let hash_partitioner = HashPartitioner::new(partitions)?;
        partition_pairs_by_spark_hash(self, partitions, move |key| {
            hash_partitioner.get_partition_f64(*key)
        })
    }
}

fn partition_pairs_by_spark_hash<K, V, F>(
    rdd: &Rdd<(K, V)>,
    partitions: usize,
    partition_for_key: F,
) -> Result<Rdd<(K, V)>, RddError>
where
    K: Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
    F: Fn(&K) -> usize + Send + Sync + 'static,
{
    let parent = rdd.clone();
    let partition_for_key = Arc::new(partition_for_key);
    Ok(Rdd {
        partition_count: partitions,
        cache_clear: None,
        metadata: RddMetadata::derived(&parent),
        compute: Arc::new(move |requested| {
            if requested >= partitions {
                return Err(RddError::PartitionOutOfBounds(requested));
            }
            let mut output = Vec::new();
            for source in 0..parent.partition_count {
                for (key, value) in parent.compute_partition(source)? {
                    let target = partition_for_key(&key);
                    if target >= partitions {
                        return Err(RddError::InvalidPartitionIndex {
                            partition: target,
                            partition_count: partitions,
                        });
                    }
                    if target == requested {
                        output.push((key, value));
                    }
                }
            }
            Ok(output)
        }),
    })
}

fn partition_pairs_with_partitioner<K, V, P>(
    rdd: &Rdd<(K, V)>,
    partitioner: P,
) -> Result<Rdd<(K, V)>, RddError>
where
    K: Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
    P: RddPartitioner<K>,
{
    let partitions = partitioner.num_partitions();
    if partitions == 0 {
        return Err(RddError::InvalidPartitionCount);
    }
    let partitioner: Arc<dyn RddPartitioner<K>> = Arc::new(partitioner);
    let parent = rdd.clone();
    Ok(Rdd {
        partition_count: partitions,
        cache_clear: None,
        metadata: RddMetadata::derived_with_partitioner(&parent, Arc::clone(&partitioner)),
        compute: Arc::new(move |requested| {
            if requested >= partitions {
                return Err(RddError::PartitionOutOfBounds(requested));
            }
            let mut output = Vec::new();
            for source in 0..parent.partition_count {
                for (key, value) in parent.compute_partition(source)? {
                    let target = partitioner.try_get_partition(&key)?;
                    if target >= partitions {
                        return Err(RddError::InvalidPartitionIndex {
                            partition: target,
                            partition_count: partitions,
                        });
                    }
                    if target == requested {
                        output.push((key, value));
                    }
                }
            }
            Ok(output)
        }),
    })
}

impl<K, V> Rdd<(K, V)>
where
    K: HadoopWritable,
    V: HadoopWritable,
{
    /// Grava SequenceFiles Hadoop V6 sem compressão, um arquivo por partição.
    /// A implementação local aceita valores que implementam `HadoopWritable`;
    /// não depende de Hadoop, filesystem distribuído ou JVM.
    pub fn save_as_sequence_file<P: AsRef<Path>>(&self, path: P) -> Result<(), RddError> {
        let path = path.as_ref();
        std::fs::create_dir(path).map_err(|error| RddError::Io(error.to_string()))?;
        let result = (|| {
            for partition in 0..self.partition_count {
                let file_path = path.join(format!("part-{partition:05}"));
                let file = std::fs::File::create(file_path)
                    .map_err(|error| RddError::Io(error.to_string()))?;
                let mut writer = BufWriter::new(file);
                writer
                    .write_all(b"SEQ\x06")
                    .map_err(|error| RddError::Io(error.to_string()))?;
                write_hadoop_text(K::writable_class_name(), &mut writer)?;
                write_hadoop_text(V::writable_class_name(), &mut writer)?;
                writer
                    .write_all(&[0, 0]) // no compression; no block compression
                    .map_err(|error| RddError::Io(error.to_string()))?;
                writer
                    .write_all(&0_i32.to_be_bytes())
                    .map_err(|error| RddError::Io(error.to_string()))?; // empty SequenceFile.Metadata

                let time_seed = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos() as u64;
                let mut marker_seed = time_seed ^ self.id().rotate_left(17) ^ partition as u64;
                let mut sync = [0_u8; 16];
                for chunk in sync.chunks_exact_mut(8) {
                    marker_seed ^= marker_seed << 13;
                    marker_seed ^= marker_seed >> 7;
                    marker_seed ^= marker_seed << 17;
                    chunk.copy_from_slice(&marker_seed.to_be_bytes());
                }
                writer
                    .write_all(&sync)
                    .map_err(|error| RddError::Io(error.to_string()))?;

                let mut bytes_since_sync = 0usize;
                for (key, value) in self.compute_partition(partition)? {
                    let key = key.encode_writable();
                    let value = value.encode_writable();
                    let record_length = key
                        .len()
                        .checked_add(value.len())
                        .and_then(|length| i32::try_from(length).ok())
                        .ok_or(RddError::SequenceRecordTooLarge)?;
                    let key_length =
                        i32::try_from(key.len()).map_err(|_| RddError::SequenceRecordTooLarge)?;
                    if bytes_since_sync >= 100 * 1024 {
                        writer
                            .write_all(&(-1_i32).to_be_bytes())
                            .and_then(|_| writer.write_all(&sync))
                            .map_err(|error| RddError::Io(error.to_string()))?;
                        bytes_since_sync = 0;
                    }
                    writer
                        .write_all(&record_length.to_be_bytes())
                        .and_then(|_| writer.write_all(&key_length.to_be_bytes()))
                        .and_then(|_| writer.write_all(&key))
                        .and_then(|_| writer.write_all(&value))
                        .map_err(|error| RddError::Io(error.to_string()))?;
                    bytes_since_sync = bytes_since_sync
                        .saturating_add(8)
                        .saturating_add(record_length as usize);
                }
                writer
                    .flush()
                    .map_err(|error| RddError::Io(error.to_string()))?;
            }
            std::fs::File::create(path.join("_SUCCESS"))
                .map_err(|error| RddError::Io(error.to_string()))?;
            Ok(())
        })();
        if result.is_err() {
            let _ = std::fs::remove_dir_all(path);
        }
        result
    }
}

fn combine_in_tree<T, F>(mut partials: Vec<T>, depth: usize, combine: F) -> Result<T, RddError>
where
    F: Fn(T, T) -> T,
{
    if depth == 0 {
        return Err(RddError::InvalidTreeDepth);
    }
    if partials.is_empty() {
        return Err(RddError::EmptyReduce);
    }

    while partials.len() > 1 {
        let fanout = ((partials.len() as f64).powf(1.0 / depth as f64).ceil() as usize)
            .max(2)
            .min(partials.len());
        let mut next_level = Vec::with_capacity(partials.len().div_ceil(fanout));
        let mut values = partials.into_iter();
        loop {
            let Some(first) = values.next() else {
                break;
            };
            let mut partial = first;
            for _ in 1..fanout {
                let Some(value) = values.next() else {
                    break;
                };
                partial = combine(partial, value);
            }
            next_level.push(partial);
        }
        partials = next_level;
    }

    Ok(partials.pop().expect("tree reduction keeps a result"))
}

fn partition_range(length: usize, partition: usize, partition_count: usize) -> (usize, usize) {
    // Spark's DefaultPartitionCoalescer, when the parent has no locality
    // information, assigns contiguous ranges using floor(i * n / m). This
    // places any uneven remainder at the end rather than the first groups.
    let start = ((partition as u128 * length as u128) / partition_count as u128) as usize;
    let end = (((partition as u128 + 1) * length as u128) / partition_count as u128) as usize;
    (start, end)
}

fn partition_index<T: std::hash::Hash + 'static>(value: &T, partition_count: usize) -> usize {
    use std::hash::Hasher;

    let hash_code = spark_java_hash_code(value).unwrap_or_else(|| {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        value.hash(&mut hasher);
        hasher.finish() as i32
    });
    partition_from_hash(hash_code, partition_count)
}

fn rdd_value_hash<T: RddSparkValueKey>(value: &T) -> Result<i64, RddError> {
    value
        .spark_portable_hash()
        .ok_or(RddError::UnsupportedSparkValueKey)
}

fn rdd_value_partition<T: RddSparkValueKey>(
    value: &T,
    partition_count: usize,
) -> Result<usize, RddError> {
    let hash = rdd_value_hash(value)?;
    Ok(hash.rem_euclid(partition_count as i64) as usize)
}

fn contains_rdd_value_key<T: RddSparkValueKey>(
    values: &HashMap<i64, Vec<T>>,
    hash: i64,
    value: &T,
) -> bool {
    values
        .get(&hash)
        .is_some_and(|bucket| bucket.iter().any(|candidate| candidate == value))
}

fn insert_rdd_value_key<T: RddSparkValueKey>(
    values: &mut HashMap<i64, Vec<T>>,
    hash: i64,
    value: &T,
) -> bool {
    let bucket = values.entry(hash).or_default();
    if bucket.iter().any(|candidate| candidate == value) {
        false
    } else {
        bucket.push(value.clone());
        true
    }
}

fn partition_from_hash(hash_code: i32, partition_count: usize) -> usize {
    let modulus = partition_count as u128;
    let remainder = (i64::from(hash_code).unsigned_abs() as u128) % modulus;
    if hash_code < 0 && remainder != 0 {
        partition_count - remainder as usize
    } else {
        remainder as usize
    }
}

/// Java/Scala wrapper hash codes used by Spark's `HashPartitioner` for common
/// primitive keys. Types without a direct JVM scalar representation use the
/// Rust `Hash` fallback in `partition_index`.
fn spark_java_hash_code<T: 'static>(value: &T) -> Option<i32> {
    use std::any::Any;

    let value = value as &dyn Any;
    if let Some(hash) = spark_tuple2_hash_code(value) {
        return Some(hash);
    }
    macro_rules! int_hash {
        ($($ty:ty),* $(,)?) => {
            $(if let Some(value) = value.downcast_ref::<$ty>() {
                return Some(*value as i32);
            })*
        };
    }
    int_hash!(i8, i16, i32, u8, u16, u32, char);

    macro_rules! optional_int_hash {
        ($($ty:ty),* $(,)?) => {
            $(if let Some(value) = value.downcast_ref::<Option<$ty>>() {
                return Some(value.map_or(0, |inner| inner as i32));
            })*
        };
    }
    optional_int_hash!(i8, i16, i32, u8, u16, u32, char);

    macro_rules! long_hash {
        ($($ty:ty),* $(,)?) => {
            $(if let Some(value) = value.downcast_ref::<$ty>() {
                let bits = *value as u64;
                return Some((bits ^ (bits >> 32)) as i32);
            })*
        };
    }
    long_hash!(i64, u64, isize, usize);

    macro_rules! optional_long_hash {
        ($($ty:ty),* $(,)?) => {
            $(if let Some(value) = value.downcast_ref::<Option<$ty>>() {
                return Some(value.map_or(0, |inner| {
                    let bits = inner as u64;
                    (bits ^ (bits >> 32)) as i32
                }));
            })*
        };
    }
    optional_long_hash!(i64, u64, isize, usize);

    if let Some(value) = value.downcast_ref::<bool>() {
        return Some(if *value { 1231 } else { 1237 });
    }
    if let Some(value) = value.downcast_ref::<Option<bool>>() {
        return Some(value.map_or(0, |inner| if inner { 1231 } else { 1237 }));
    }
    if let Some(value) = value.downcast_ref::<String>() {
        return Some(java_string_hash(value));
    }
    if let Some(value) = value.downcast_ref::<&'static str>() {
        return Some(java_string_hash(value));
    }
    if let Some(value) = value.downcast_ref::<Option<String>>() {
        return Some(value.as_ref().map_or(0, |inner| java_string_hash(inner)));
    }
    if let Some(value) = value.downcast_ref::<Option<&'static str>>() {
        return Some(value.map_or(0, java_string_hash));
    }
    None
}

/// Scala 2.13 Tuple2 hashes supported scalar pairs with MurmurHash3 product
/// hashing: seed, "Tuple2".hashCode, then each element's universal hash.
/// Keep this list explicit; unknown/nested values retain the Rust fallback.
fn spark_tuple2_hash_code(value: &dyn std::any::Any) -> Option<i32> {
    macro_rules! tuple_hashes {
        ($(($left:ty, $right:ty)),* $(,)?) => {
            $(
                if let Some((left, right)) = value.downcast_ref::<($left, $right)>() {
                    return Some(scala_tuple2_hash(
                        spark_java_hash_code(left)?,
                        spark_java_hash_code(right)?,
                    ));
                }
            )*
        };
    }

    tuple_hashes!(
        (i32, i32),
        (i32, i64),
        (i64, i32),
        (i64, i64),
        (i32, String),
        (String, i32),
        (i64, String),
        (String, i64),
        (String, String),
        (i32, &'static str),
        (&'static str, i32),
        (i64, &'static str),
        (&'static str, i64),
        (&'static str, &'static str),
        (bool, i32),
        (i32, bool),
        (bool, String),
        (String, bool),
        (char, i32),
        (i32, char),
        (char, String),
        (String, char)
    );
    None
}

fn scala_tuple2_hash(left_hash: i32, right_hash: i32) -> i32 {
    let mut hash = 0xcafebabe_u32 as i32;
    hash = scala_murmur_mix(hash, java_string_hash("Tuple2"));
    hash = scala_murmur_mix(hash, left_hash);
    hash = scala_murmur_mix(hash, right_hash);
    scala_murmur_finalize(hash, 2)
}

fn scala_murmur_mix(hash: i32, data: i32) -> i32 {
    let mut key = (data as u32).wrapping_mul(0xcc9e2d51);
    key = key.rotate_left(15).wrapping_mul(0x1b873593);
    (hash ^ key as i32)
        .rotate_left(13)
        .wrapping_mul(5)
        .wrapping_add(0xe6546b64_u32 as i32)
}

fn scala_murmur_finalize(hash: i32, length: i32) -> i32 {
    let mut hash = (hash ^ length) as u32;
    hash ^= hash >> 16;
    hash = hash.wrapping_mul(0x85ebca6b);
    hash ^= hash >> 13;
    hash = hash.wrapping_mul(0xc2b2ae35);
    hash ^= hash >> 16;
    hash as i32
}

fn java_string_hash(value: &str) -> i32 {
    value.encode_utf16().fold(0_i32, |hash, unit| {
        hash.wrapping_mul(31).wrapping_add(i32::from(unit))
    })
}

/// CPython 3.10 `random.Random` compatible MT19937. PySpark's RDD sampling
/// seeds this generator independently in each worker partition and uses the
/// driver instance for retries and final shuffling.
struct PythonRandom {
    state: [u32; 624],
    index: usize,
}

impl PythonRandom {
    fn new(seed: i64) -> Self {
        const N: usize = 624;
        let seed = seed.unsigned_abs();
        let mut key = vec![seed as u32];
        if seed >> 32 != 0 {
            key.push((seed >> 32) as u32);
        }

        let mut rng = Self {
            state: [0; N],
            index: N,
        };
        rng.init_genrand(19_650_218);
        let mut i = 1_usize;
        let mut j = 0_usize;
        for _ in 0..N.max(key.len()) {
            let previous = rng.state[i - 1];
            rng.state[i] = (rng.state[i] ^ ((previous ^ (previous >> 30)).wrapping_mul(1_664_525)))
                .wrapping_add(key[j])
                .wrapping_add(j as u32);
            i += 1;
            j += 1;
            if i >= N {
                rng.state[0] = rng.state[N - 1];
                i = 1;
            }
            if j >= key.len() {
                j = 0;
            }
        }
        for _ in 0..N - 1 {
            let previous = rng.state[i - 1];
            rng.state[i] = (rng.state[i]
                ^ ((previous ^ (previous >> 30)).wrapping_mul(1_566_083_941)))
            .wrapping_sub(i as u32);
            i += 1;
            if i >= N {
                rng.state[0] = rng.state[N - 1];
                i = 1;
            }
        }
        rng.state[0] = 0x8000_0000;
        rng.index = N;
        rng
    }

    fn init_genrand(&mut self, seed: u32) {
        self.state[0] = seed;
        for i in 1..self.state.len() {
            self.state[i] = 1_812_433_253_u32
                .wrapping_mul(self.state[i - 1] ^ (self.state[i - 1] >> 30))
                .wrapping_add(i as u32);
        }
        self.index = self.state.len();
    }

    fn next_u32(&mut self) -> u32 {
        const N: usize = 624;
        const M: usize = 397;
        const MATRIX_A: u32 = 0x9908_b0df;
        const UPPER_MASK: u32 = 0x8000_0000;
        const LOWER_MASK: u32 = 0x7fff_ffff;
        if self.index >= N {
            for i in 0..N - M {
                let y = (self.state[i] & UPPER_MASK) | (self.state[i + 1] & LOWER_MASK);
                self.state[i] =
                    self.state[i + M] ^ (y >> 1) ^ if y & 1 == 0 { 0 } else { MATRIX_A };
            }
            for i in N - M..N - 1 {
                let y = (self.state[i] & UPPER_MASK) | (self.state[i + 1] & LOWER_MASK);
                self.state[i] =
                    self.state[i + M - N] ^ (y >> 1) ^ if y & 1 == 0 { 0 } else { MATRIX_A };
            }
            let y = (self.state[N - 1] & UPPER_MASK) | (self.state[0] & LOWER_MASK);
            self.state[N - 1] =
                self.state[M - 1] ^ (y >> 1) ^ if y & 1 == 0 { 0 } else { MATRIX_A };
            self.index = 0;
        }

        let mut value = self.state[self.index];
        self.index += 1;
        value ^= value >> 11;
        value ^= (value << 7) & 0x9d2c_5680;
        value ^= (value << 15) & 0xefc6_0000;
        value ^= value >> 18;
        value
    }

    fn random(&mut self) -> f64 {
        let high = u64::from(self.next_u32() >> 5);
        let low = u64::from(self.next_u32() >> 6);
        ((high << 26) + low) as f64 / (1_u64 << 53) as f64
    }

    fn getrandbits(&mut self, bits: u32) -> u64 {
        debug_assert!((1..=64).contains(&bits));
        if bits <= 32 {
            return u64::from(self.next_u32() >> (32 - bits));
        }

        let mut result = 0_u64;
        let mut remaining = bits;
        let mut shift = 0_u32;
        while remaining > 0 {
            let take = remaining.min(32);
            let word = if take == 32 {
                self.next_u32()
            } else {
                self.next_u32() >> (32 - take)
            };
            result |= u64::from(word) << shift;
            remaining -= take;
            shift += 32;
        }
        result
    }

    fn randbelow(&mut self, upper: u64) -> Result<u64, RddError> {
        if upper == 0 {
            return Err(RddError::SampleSizeOverflow);
        }
        let bits = 64 - upper.leading_zeros();
        loop {
            let value = self.getrandbits(bits);
            if value < upper {
                return Ok(value);
            }
        }
    }

    fn randint(&mut self, lower: u64, upper: u64) -> Result<u64, RddError> {
        let width = upper
            .checked_sub(lower)
            .and_then(|value| value.checked_add(1))
            .ok_or(RddError::SampleSizeOverflow)?;
        lower
            .checked_add(self.randbelow(width)?)
            .ok_or(RddError::SampleSizeOverflow)
    }

    fn expovariate(&mut self, rate: f64) -> f64 {
        -(1.0 - self.random()).ln() / rate
    }

    fn poisson(&mut self, mean: f64) -> Result<usize, RddError> {
        if mean < 20.0 {
            let limit = (-mean).exp();
            let mut product = self.random();
            let mut count = 0_usize;
            while product > limit {
                count = count.checked_add(1).ok_or(RddError::SampleSizeOverflow)?;
                product *= self.random();
            }
            Ok(count)
        } else {
            let mut sum = self.expovariate(mean);
            let mut count = 0_usize;
            while sum < 1.0 {
                count = count.checked_add(1).ok_or(RddError::SampleSizeOverflow)?;
                sum += self.expovariate(mean);
                if count > 5_000_000 {
                    return Err(RddError::SampleSizeOverflow);
                }
            }
            Ok(count)
        }
    }

    fn shuffle<T>(&mut self, values: &mut [T]) -> Result<(), RddError> {
        for index in (1..values.len()).rev() {
            let swap_with = self.randbelow(index as u64 + 1)? as usize;
            values.swap(index, swap_with);
        }
        Ok(())
    }
}

fn spark_binomial_lower_bound(delta: f64, num_items: u64, fraction: f64) -> f64 {
    let delta_rate = -delta.ln() / num_items as f64;
    let two_thirds_delta_rate = (2.0 / 3.0) * delta_rate;
    fraction + two_thirds_delta_rate
        - (two_thirds_delta_rate * two_thirds_delta_rate + 3.0 * delta_rate * fraction).sqrt()
}

fn spark_binomial_upper_bound(delta: f64, num_items: u64, fraction: f64) -> f64 {
    let delta_rate = -delta.ln() / num_items as f64;
    let upper =
        fraction + delta_rate + (delta_rate * delta_rate + 2.0 * delta_rate * fraction).sqrt();
    // Scala/Java Math.max propagates NaN, while Rust's f64::max ignores it.
    // Spark's first item with fraction zero relies on the NaN being retained.
    if upper.is_nan() {
        upper
    } else {
        upper.max(1e-10).min(1.0)
    }
}

fn take_sample_fraction(sample_size: usize, total: u64, with_replacement: bool) -> f64 {
    let fraction = sample_size as f64 / total as f64;
    if with_replacement {
        let standard_deviations = if sample_size < 12 { 9.0 } else { 5.0 };
        fraction + standard_deviations * (fraction / total as f64).sqrt()
    } else {
        let gamma = -(5e-5_f64).ln() / total as f64;
        (fraction + gamma + (gamma * gamma + 2.0 * gamma * fraction).sqrt()).min(1.0)
    }
}

fn python_rdd_sample<T: Clone + Send + Sync + 'static>(
    rdd: &Rdd<T>,
    with_replacement: bool,
    fraction: f64,
    seed: i64,
) -> Result<Vec<T>, RddError> {
    const MAX_SAMPLE_ROWS: usize = 10_000_000;
    let mut output = Vec::new();
    for partition in 0..rdd.partition_count {
        let mut rng = PythonRandom::new(seed ^ partition as i64);
        // pyspark.rddsampler.RDDSamplerBase.initRandomGenerator mixes close
        // partition seeds with ten randint(0, 1) draws.
        for _ in 0..10 {
            let _ = rng.randint(0, 1)?;
        }
        for value in rdd.compute_partition(partition)? {
            let copies = if with_replacement {
                rng.poisson(fraction)?
            } else if rng.random() < fraction {
                1
            } else {
                0
            };
            let size = output
                .len()
                .checked_add(copies)
                .ok_or(RddError::SampleSizeOverflow)?;
            if size > MAX_SAMPLE_ROWS {
                return Err(RddError::SampleSizeOverflow);
            }
            output
                .try_reserve(copies)
                .map_err(|_| RddError::SampleSizeOverflow)?;
            output.extend(std::iter::repeat_n(value, copies));
        }
    }
    Ok(output)
}

fn exact_sample_by_key_partitions<K, V>(
    parent: &Rdd<(K, V)>,
    fractions: &std::collections::HashMap<K, f64>,
    with_replacement: bool,
    seed: i64,
) -> Result<Vec<Vec<(K, V)>>, RddError>
where
    K: Clone + Eq + std::hash::Hash + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    const MAX_EXACT_SAMPLE_ROWS: usize = 5_000_000;
    const MAX_EXACT_SAMPLE_OUTPUT_COPIES: usize = 5_000_000;
    const MAX_EXACT_SAMPLE_WAITLIST: usize = 5_000_000;

    let mut input_partitions = Vec::with_capacity(parent.partition_count);
    let mut key_indexes_by_partition = Vec::with_capacity(parent.partition_count);
    let mut key_positions = std::collections::HashMap::<K, usize>::new();
    let mut positions_by_key = Vec::<Vec<(usize, usize)>>::new();
    let mut total_rows = 0_usize;
    for partition in 0..parent.partition_count {
        let rows = parent.compute_partition(partition)?;
        let mut key_indexes = Vec::with_capacity(rows.len());
        total_rows = total_rows
            .checked_add(rows.len())
            .ok_or(RddError::SampleSizeOverflow)?;
        if total_rows > MAX_EXACT_SAMPLE_ROWS {
            return Err(RddError::SampleSizeOverflow);
        }
        for (row_index, (key, _)) in rows.iter().enumerate() {
            let key_index = match key_positions.get(key).copied() {
                Some(index) => index,
                None => {
                    let index = positions_by_key.len();
                    key_positions.insert(key.clone(), index);
                    positions_by_key.push(Vec::new());
                    index
                }
            };
            positions_by_key[key_index].push((partition, row_index));
            key_indexes.push(key_index);
        }
        input_partitions.push(rows);
        key_indexes_by_partition.push(key_indexes);
    }

    let mut selected = input_partitions
        .iter()
        .map(|partition| vec![false; partition.len()])
        .collect::<Vec<_>>();
    let mut copies = input_partitions
        .iter()
        .map(|partition| vec![0_usize; partition.len()])
        .collect::<Vec<_>>();

    // Spark 4.3 uses a streaming binomial-bounds pass, gathers a per-key
    // waitlist, computes a threshold, then replays each partition's RNG stream.
    // Keep the first-item NaN behavior from BinomialBounds (numItems == 0),
    // since it can affect the waitlist and the externally visible sample.
    if !with_replacement {
        const BINOMIAL_DELTA: f64 = 5e-5;
        let mut accepted_by_key = vec![0_usize; positions_by_key.len()];
        let mut waitlists_by_key = vec![Vec::<f64>::new(); positions_by_key.len()];
        let mut last_bounds_by_key = vec![(f64::NAN, f64::NAN); positions_by_key.len()];
        let mut total_waitlist = 0_usize;

        for (partition_index, rows) in input_partitions.iter().enumerate() {
            let mut rng = SparkXorShiftRandom::new(seed.wrapping_add(partition_index as i64));
            let mut items_seen_by_key = HashMap::<usize, u64>::new();
            for (row_index, (key, _)) in rows.iter().enumerate() {
                let key_index = key_indexes_by_partition[partition_index][row_index];
                let fraction = fractions
                    .get(key)
                    .copied()
                    .ok_or(RddError::MissingSamplingFraction)?;
                let num_items = items_seen_by_key.entry(key_index).or_default();
                let accept_bound = spark_binomial_lower_bound(BINOMIAL_DELTA, *num_items, fraction);
                let waitlist_bound =
                    spark_binomial_upper_bound(BINOMIAL_DELTA, *num_items, fraction);
                let value = rng.next_double();
                if value < accept_bound {
                    accepted_by_key[key_index] = accepted_by_key[key_index]
                        .checked_add(1)
                        .ok_or(RddError::SampleSizeOverflow)?;
                } else if value < waitlist_bound {
                    total_waitlist = total_waitlist
                        .checked_add(1)
                        .ok_or(RddError::SampleSizeOverflow)?;
                    if total_waitlist > MAX_EXACT_SAMPLE_WAITLIST {
                        return Err(RddError::SampleSizeOverflow);
                    }
                    waitlists_by_key[key_index]
                        .try_reserve(1)
                        .map_err(|_| RddError::SampleSizeOverflow)?;
                    waitlists_by_key[key_index].push(value);
                }
                last_bounds_by_key[key_index] = (accept_bound, waitlist_bound);
                *num_items = num_items
                    .checked_add(1)
                    .ok_or(RddError::SampleSizeOverflow)?;
            }
        }

        let mut thresholds_by_key = vec![f64::NAN; positions_by_key.len()];
        for (key_index, positions) in positions_by_key.iter().enumerate() {
            let key = &input_partitions[positions[0].0][positions[0].1].0;
            let fraction = fractions
                .get(key)
                .copied()
                .ok_or(RddError::MissingSamplingFraction)?;
            let sample_size = ((positions.len() as f64) * fraction).ceil();
            if !sample_size.is_finite() || sample_size > usize::MAX as f64 {
                return Err(RddError::SampleSizeOverflow);
            }
            let sample_size = sample_size as usize;
            let num_accepted = accepted_by_key[key_index];
            let waitlist = &mut waitlists_by_key[key_index];
            let (accept_bound, waitlist_bound) = last_bounds_by_key[key_index];
            thresholds_by_key[key_index] = if num_accepted > sample_size {
                accept_bound
            } else {
                let num_waitlist_accepted = sample_size - num_accepted;
                if num_waitlist_accepted >= waitlist.len() {
                    waitlist_bound
                } else {
                    waitlist.sort_by(f64::total_cmp);
                    waitlist[num_waitlist_accepted]
                }
            }
        }

        for (partition_index, rows) in input_partitions.iter().enumerate() {
            let mut rng = SparkXorShiftRandom::new(seed.wrapping_add(partition_index as i64));
            for (row_index, _) in rows.iter().enumerate() {
                let value = rng.next_double();
                let key_index = key_indexes_by_partition[partition_index][row_index];
                selected[partition_index][row_index] = value < thresholds_by_key[key_index];
            }
        }
    }

    let mut exact_thresholds = std::collections::HashMap::<K, (f64, f64, f64)>::new();
    if with_replacement {
        // Spark's exact replacement sampler first counts each key, then runs
        // the Poisson acceptance/waitlist pass with one task RNG per partition.
        // Commons Math Poisson generators are cached by mean and reseeded with
        // the same task seed, matching StratifiedSamplingUtils.RandomDataGenerator.
        for positions in &positions_by_key {
            let key = &input_partitions[positions[0].0][positions[0].1].0;
            let fraction = fractions
                .get(key)
                .copied()
                .ok_or(RddError::MissingSamplingFraction)?;
            let sample_size = ((positions.len() as f64) * fraction).ceil();
            if !sample_size.is_finite() || sample_size > u64::MAX as f64 {
                return Err(RddError::SampleSizeOverflow);
            }
            let sample_size = sample_size as f64;
            let num_std = if sample_size < 6.0 {
                12.0
            } else if sample_size < 16.0 {
                9.0
            } else {
                6.0
            };
            let lambda_lower = (sample_size - num_std * sample_size.sqrt()).max(1e-15);
            let lambda_upper = (sample_size + num_std * sample_size.sqrt()).max(1e-10);
            let count = positions.len() as f64;
            exact_thresholds.insert(
                key.clone(),
                (
                    fraction,
                    lambda_lower / count,
                    (lambda_upper - lambda_lower) / count,
                ),
            );
        }

        let mut accepted_by_key = std::collections::HashMap::<K, u64>::new();
        let mut waitlist_by_key = std::collections::HashMap::<K, Vec<f64>>::new();
        for (partition_index, rows) in input_partitions.iter().enumerate() {
            let task_seed = seed.wrapping_add(partition_index as i64);
            let mut uniform_rng = SparkXorShiftRandom::new(task_seed);
            let mut poisson_rngs = HashMap::<u64, CommonsMathPoisson>::new();
            for (key, _) in rows {
                let (_, accept_bound, waitlist_bound) = exact_thresholds
                    .get(key)
                    .copied()
                    .ok_or(RddError::MissingSamplingFraction)?;
                let accepted = if accept_bound == 0.0 {
                    0
                } else {
                    poisson_rngs
                        .entry(accept_bound.to_bits())
                        .or_insert_with(|| CommonsMathPoisson::new(task_seed))
                        .sample(accept_bound)? as u64
                };
                let waitlisted = poisson_rngs
                    .entry(waitlist_bound.to_bits())
                    .or_insert_with(|| CommonsMathPoisson::new(task_seed))
                    .sample(waitlist_bound)?;
                let accepted_total = accepted_by_key.entry(key.clone()).or_default();
                *accepted_total = accepted_total
                    .checked_add(accepted)
                    .ok_or(RddError::SampleSizeOverflow)?;
                if waitlisted > 0 {
                    let waitlist = waitlist_by_key.entry(key.clone()).or_default();
                    let new_len = waitlist
                        .len()
                        .checked_add(waitlisted)
                        .ok_or(RddError::SampleSizeOverflow)?;
                    if new_len > MAX_EXACT_SAMPLE_WAITLIST {
                        return Err(RddError::SampleSizeOverflow);
                    }
                    waitlist
                        .try_reserve(waitlisted)
                        .map_err(|_| RddError::SampleSizeOverflow)?;
                    waitlist.extend((0..waitlisted).map(|_| uniform_rng.next_double()));
                }
            }
        }

        let mut thresholds_by_key = std::collections::HashMap::<K, f64>::new();
        for positions in &positions_by_key {
            let key = &input_partitions[positions[0].0][positions[0].1].0;
            let (fraction, accept_bound, waitlist_bound) = exact_thresholds
                .get(key)
                .copied()
                .ok_or(RddError::MissingSamplingFraction)?;
            let desired = ((positions.len() as f64) * fraction).ceil();
            if !desired.is_finite() || desired > u64::MAX as f64 {
                return Err(RddError::SampleSizeOverflow);
            }
            let desired = desired as u64;
            let accepted = accepted_by_key.get(key).copied().unwrap_or(0);
            let waitlist = waitlist_by_key.entry(key.clone()).or_default();
            let threshold = if accepted > desired {
                accept_bound
            } else {
                let waitlist_accepted = usize::try_from(desired - accepted)
                    .map_err(|_| RddError::SampleSizeOverflow)?;
                if waitlist_accepted >= waitlist.len() {
                    waitlist_bound
                } else {
                    waitlist.sort_by(f64::total_cmp);
                    waitlist[waitlist_accepted]
                }
            };
            thresholds_by_key.insert(key.clone(), threshold);
        }

        let mut total_output = 0_usize;
        for (partition_index, rows) in input_partitions.iter().enumerate() {
            let task_seed = seed.wrapping_add(partition_index as i64);
            let mut uniform_rng = SparkXorShiftRandom::new(task_seed);
            let mut poisson_rngs = HashMap::<u64, CommonsMathPoisson>::new();
            for (row_index, (key, _)) in rows.iter().enumerate() {
                let (_, accept_bound, waitlist_bound) = exact_thresholds
                    .get(key)
                    .copied()
                    .ok_or(RddError::MissingSamplingFraction)?;
                let accepted = if accept_bound == 0.0 {
                    0
                } else {
                    poisson_rngs
                        .entry(accept_bound.to_bits())
                        .or_insert_with(|| CommonsMathPoisson::new(task_seed))
                        .sample(accept_bound)?
                };
                let waitlisted = poisson_rngs
                    .entry(waitlist_bound.to_bits())
                    .or_insert_with(|| CommonsMathPoisson::new(task_seed))
                    .sample(waitlist_bound)?;
                let threshold = thresholds_by_key
                    .get(key)
                    .copied()
                    .ok_or(RddError::MissingSamplingFraction)?;
                let accepted_from_waitlist = (0..waitlisted)
                    .filter(|_| uniform_rng.next_double() < threshold)
                    .count();
                let count = accepted
                    .checked_add(accepted_from_waitlist)
                    .ok_or(RddError::SampleSizeOverflow)?;
                total_output = total_output
                    .checked_add(count)
                    .ok_or(RddError::SampleSizeOverflow)?;
                if total_output > MAX_EXACT_SAMPLE_OUTPUT_COPIES {
                    return Err(RddError::SampleSizeOverflow);
                }
                copies[partition_index][row_index] = count;
            }
        }
    }

    let mut output_partitions = Vec::with_capacity(parent.partition_count);
    for (partition_index, rows) in input_partitions.into_iter().enumerate() {
        let mut output = Vec::new();
        for (row_index, (key, value)) in rows.into_iter().enumerate() {
            let count = if with_replacement {
                copies[partition_index][row_index]
            } else {
                usize::from(selected[partition_index][row_index])
            };
            output
                .try_reserve(count)
                .map_err(|_| RddError::SampleSizeOverflow)?;
            output.extend(std::iter::repeat_n((key, value), count));
        }
        output_partitions.push(output);
    }
    Ok(output_partitions)
}

struct SparkXorShiftRandom {
    seed: u64,
}

impl SparkXorShiftRandom {
    fn new(seed: i64) -> Self {
        Self {
            seed: spark_hash_seed(seed),
        }
    }

    fn next(&mut self, bits: u32) -> u32 {
        let mut next_seed = self.seed ^ self.seed.wrapping_shl(21);
        next_seed ^= next_seed >> 35;
        next_seed ^= next_seed.wrapping_shl(4);
        self.seed = next_seed;
        (next_seed & ((1_u64 << bits) - 1)) as u32
    }

    fn next_double(&mut self) -> f64 {
        let high = u64::from(self.next(26));
        let low = u64::from(self.next(27));
        ((high << 27) + low) as f64 / (1_u64 << 53) as f64
    }

    fn next_int(&mut self, bound: usize) -> usize {
        debug_assert!(bound > 0 && bound <= i32::MAX as usize);
        if bound.is_power_of_two() {
            return ((bound as u64 * u64::from(self.next(31))) >> 31) as usize;
        }

        loop {
            let bits = i64::from(self.next(31));
            let value = bits % bound as i64;
            if bits - value + (bound as i64 - 1) <= i64::from(i32::MAX) {
                return value as usize;
            }
        }
    }
}

fn spark_hash_seed(seed: i64) -> u64 {
    let bytes = seed.to_be_bytes();
    let low = scala_bytes_hash(&bytes, 0x3c074a61);
    let high = scala_bytes_hash(&bytes, low);
    (u64::from(high as u32) << 32) | u64::from(low as u32)
}

fn scala_bytes_hash(bytes: &[u8], seed: i32) -> i32 {
    let mut hash = seed;
    let mut offset = 0;
    while offset + 4 <= bytes.len() {
        let block = i32::from_le_bytes([
            bytes[offset],
            bytes[offset + 1],
            bytes[offset + 2],
            bytes[offset + 3],
        ]);
        hash = scala_mix(hash, block);
        offset += 4;
    }
    let remaining = &bytes[offset..];
    if !remaining.is_empty() {
        let mut tail = i32::from(remaining[0]);
        if remaining.len() >= 2 {
            tail ^= i32::from(remaining[1]) << 8;
        }
        if remaining.len() == 3 {
            tail ^= i32::from(remaining[2]) << 16;
        }
        hash = scala_mix_last(hash, tail);
    }
    scala_finalize_hash(hash, bytes.len() as i32)
}

fn scala_mix(hash: i32, data: i32) -> i32 {
    let mixed = data
        .wrapping_mul(0xcc9e2d51_u32 as i32)
        .rotate_left(15)
        .wrapping_mul(0x1b873593);
    (hash ^ mixed)
        .rotate_left(13)
        .wrapping_mul(5)
        .wrapping_add(0xe6546b64_u32 as i32)
}

fn scala_mix_last(hash: i32, data: i32) -> i32 {
    let mixed = data
        .wrapping_mul(0xcc9e2d51_u32 as i32)
        .rotate_left(15)
        .wrapping_mul(0x1b873593);
    hash ^ mixed
}

fn scala_finalize_hash(hash: i32, length: i32) -> i32 {
    let mut value = hash ^ length;
    value ^= (value as u32 >> 16) as i32;
    value = value.wrapping_mul(0x85ebca6b_u32 as i32);
    value ^= (value as u32 >> 13) as i32;
    value = value.wrapping_mul(0xc2b2ae35_u32 as i32);
    value ^ (value as u32 >> 16) as i32
}

struct GapSampling {
    fraction: f64,
    count_for_dropping: usize,
}

impl GapSampling {
    fn new(fraction: f64, rng: &mut SparkXorShiftRandom) -> Self {
        let mut sampling = Self {
            fraction,
            count_for_dropping: 0,
        };
        sampling.advance(rng);
        sampling
    }

    fn sample(&mut self, rng: &mut SparkXorShiftRandom) -> usize {
        if self.count_for_dropping > 0 {
            self.count_for_dropping -= 1;
            0
        } else {
            self.advance(rng);
            1
        }
    }

    fn advance(&mut self, rng: &mut SparkXorShiftRandom) {
        let value = rng.next_double().max(5e-11);
        self.count_for_dropping = (value.ln() / (-self.fraction).ln_1p()).max(0.0) as usize;
    }
}

struct GapSamplingReplacement {
    fraction: f64,
    count_for_dropping: usize,
}

impl GapSamplingReplacement {
    fn new(fraction: f64, rng: &mut SparkXorShiftRandom) -> Self {
        let mut sampling = Self {
            fraction,
            count_for_dropping: 0,
        };
        sampling.advance(rng);
        sampling
    }

    fn sample(&mut self, rng: &mut SparkXorShiftRandom) -> Result<usize, RddError> {
        if self.count_for_dropping > 0 {
            self.count_for_dropping -= 1;
            Ok(0)
        } else {
            let q = (-self.fraction).exp();
            let mut product = q + (1.0 - q) * rng.next_double();
            let mut count = 1_usize;
            product *= rng.next_double();
            while product > q {
                count = count.checked_add(1).ok_or(RddError::SampleSizeOverflow)?;
                product *= rng.next_double();
            }
            self.advance(rng);
            Ok(count)
        }
    }

    fn advance(&mut self, rng: &mut SparkXorShiftRandom) {
        self.count_for_dropping =
            (rng.next_double().max(5e-11).ln() / -self.fraction).max(0.0) as usize;
    }
}

/// WELL19937c and Poisson rejection sampling used by Commons Math 3.6.1.
/// The port follows the Apache Commons Math RNG/distribution algorithms that
/// Spark's `PoissonSampler` and `StratifiedSamplingUtils` use for seeded draws.
struct CommonsMathPoisson {
    state: Vec<u32>,
    index: usize,
    cached_gaussian: Option<f64>,
    exponential_qi: Vec<f64>,
}

impl CommonsMathPoisson {
    fn new(seed: i64) -> Self {
        const STATE_WORDS: usize = 624;
        let mut state = vec![0_u32; STATE_WORDS];
        state[0] = ((seed as u64) >> 32) as u32;
        state[1] = seed as u32;
        for index in 2..STATE_WORDS {
            // AbstractWell sign-extends each int before applying the recurrence.
            let previous = i64::from(state[index - 2] as i32);
            let mixed = previous ^ (previous >> 30);
            let word = 1_812_433_253_i64
                .wrapping_mul(mixed)
                .wrapping_add(index as i64) as u64;
            state[index] = word as u32;
        }

        let ln_two = std::f64::consts::LN_2;
        let mut exponential_qi = Vec::with_capacity(16);
        let mut cumulative = 0.0;
        let mut factorial = 1.0;
        for power in 1..=32 {
            factorial *= power as f64;
            cumulative += ln_two.powi(power) / factorial;
            exponential_qi.push(cumulative);
            if cumulative >= 1.0 {
                break;
            }
        }

        Self {
            state,
            index: 0,
            cached_gaussian: None,
            exponential_qi,
        }
    }

    fn next_u32(&mut self) -> u32 {
        const WORDS: usize = 624;
        const M1: usize = 70;
        const M2: usize = 179;
        const M3: usize = 449;
        let index = self.index;
        let rm1 = (index + WORDS - 1) % WORDS;
        let rm2 = (index + WORDS - 2) % WORDS;
        let v0 = self.state[index];
        let vm1 = self.state[(index + M1) % WORDS];
        let vm2 = self.state[(index + M2) % WORDS];
        let vm3 = self.state[(index + M3) % WORDS];
        let z0 = (self.state[rm1] & 0x8000_0000) ^ (self.state[rm2] & 0x7fff_ffff);
        let z1 = (v0 ^ (v0 << 25)) ^ (vm1 ^ (vm1 >> 27));
        let z2 = (vm2 >> 9) ^ (vm3 ^ (vm3 >> 1));
        let z3 = z1 ^ z2;
        let mut z4 = z0 ^ (z1 ^ (z1 << 9)) ^ (z2 ^ (z2 << 21)) ^ (z3 ^ (z3 >> 21));

        self.state[index] = z3;
        self.state[rm1] = z4;
        self.state[rm2] &= 0x8000_0000;
        self.index = rm1;

        z4 ^= (z4 << 7) & 0xe46e_1700;
        z4 ^= (z4 << 15) & 0x9b86_8000;
        z4
    }

    fn next_bits(&mut self, bits: u32) -> u32 {
        self.next_u32() >> (32 - bits)
    }

    fn next_double(&mut self) -> f64 {
        let high = u64::from(self.next_bits(26)) << 26;
        let low = u64::from(self.next_bits(26));
        (high | low) as f64 * (1.0 / ((1_u64 << 52) as f64))
    }

    fn next_gaussian(&mut self) -> f64 {
        if let Some(value) = self.cached_gaussian.take() {
            return value;
        }
        let x = self.next_double();
        let y = self.next_double();
        let angle = 2.0 * std::f64::consts::PI * x;
        let radius = (-2.0 * y.ln()).sqrt();
        self.cached_gaussian = Some(radius * angle.sin());
        radius * angle.cos()
    }

    fn next_exponential(&mut self) -> f64 {
        let ln_two = std::f64::consts::LN_2;
        let mut a = 0.0;
        let mut u = self.next_double();
        while u < 0.5 {
            a += ln_two;
            u *= 2.0;
        }
        u += u - 1.0;
        if u <= ln_two {
            return a + u;
        }

        let mut index = 0;
        let mut minimum = self.next_double();
        loop {
            index += 1;
            let sample = self.next_double();
            if sample < minimum {
                minimum = sample;
            }
            if u <= self.exponential_qi[index] {
                break;
            }
        }
        a + minimum * ln_two
    }

    fn sample(&mut self, mean: f64) -> Result<usize, RddError> {
        if mean <= 0.0 {
            return Ok(0);
        }
        if mean > u32::MAX as f64 {
            return Err(RddError::SampleSizeOverflow);
        }
        let sample = self.next_poisson(mean)?;
        Ok(sample.min(i32::MAX as u64) as usize)
    }

    fn next_poisson(&mut self, mean: f64) -> Result<u64, RddError> {
        if mean < 40.0 {
            let stop = (-mean).exp();
            let mut count = 0_u64;
            let mut product = 1.0;
            while (count as f64) < 1000.0 * mean {
                product *= self.next_double();
                if product >= stop {
                    count = count.checked_add(1).ok_or(RddError::SampleSizeOverflow)?;
                } else {
                    return Ok(count);
                }
            }
            return Ok(count);
        }

        let lambda = mean.floor();
        let lambda_fractional = mean - lambda;
        let lambda_log = lambda.ln();
        let lambda_log_factorial = log_factorial(lambda as u64);
        let fractional_count = if lambda_fractional < f64::from_bits(1) {
            0
        } else {
            self.next_poisson(lambda_fractional)?
        };
        let delta = (lambda * (32.0 * lambda / std::f64::consts::PI + 1.0).ln()).sqrt();
        let half_delta = delta / 2.0;
        let two_lambda_plus_delta = 2.0 * lambda + delta;
        let a1 =
            (std::f64::consts::PI * two_lambda_plus_delta).sqrt() * (1.0 / (8.0 * lambda)).exp();
        let a2 = (two_lambda_plus_delta / delta)
            * (-delta * (1.0 + delta) / two_lambda_plus_delta).exp();
        let sum = a1 + a2 + 1.0;
        let p1 = a1 / sum;
        let p2 = a2 / sum;
        let c1 = 1.0 / (8.0 * lambda);

        loop {
            let u = self.next_double();
            let x;
            let y;
            let v;
            if u <= p1 {
                let normal = self.next_gaussian();
                x = normal * (lambda + half_delta).sqrt() - 0.5;
                if x > delta || x < -lambda {
                    continue;
                }
                y = if x < 0.0 { x.floor() } else { x.ceil() };
                v = -self.next_exponential() - normal * normal / 2.0 + c1;
            } else if u > p1 + p2 {
                return Ok(fractional_count + lambda as u64);
            } else {
                x = delta + (two_lambda_plus_delta / delta) * self.next_exponential();
                y = x.ceil();
                v = -self.next_exponential() - delta * (x + 1.0) / two_lambda_plus_delta;
            }

            let a = if x < 0.0 { 1.0 } else { 0.0 };
            let t = y * (y + 1.0) / (2.0 * lambda);
            if v < -t && a == 0.0 {
                return Ok(fractional_count + (lambda + y) as u64);
            }
            let qr = t * ((2.0 * y + 1.0) / (6.0 * lambda) - 1.0);
            let qa = qr - (t * t) / (3.0 * (lambda + a * (y + 1.0)));
            if v < qa {
                return Ok(fractional_count + (lambda + y) as u64);
            }
            if v > qr {
                continue;
            }
            if v < y * lambda_log - log_factorial((y + lambda) as u64) + lambda_log_factorial {
                return Ok(fractional_count + (lambda + y) as u64);
            }
        }
    }
}

fn log_factorial(value: u64) -> f64 {
    if value < 256 {
        return (2..=value).map(|number| (number as f64).ln()).sum();
    }
    let x = value as f64;
    let inverse = 1.0 / x;
    let inverse2 = inverse * inverse;
    (x + 0.5) * x.ln() - x + 0.5 * (2.0 * std::f64::consts::PI).ln() + inverse / 12.0
        - inverse * inverse2 / 360.0
        + inverse * inverse2 * inverse2 / 1260.0
        - inverse * inverse2 * inverse2 * inverse2 / 1680.0
        + inverse * inverse2 * inverse2 * inverse2 * inverse2 / 1188.0
}

/// Estatísticas acumuladas para um RDD de `f64`, alinhadas a `StatCounter`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct DoubleStats {
    pub count: u64,
    pub mean: f64,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
    m2: f64,
}

impl DoubleStats {
    fn empty() -> Self {
        Self {
            count: 0,
            mean: 0.0,
            sum: 0.0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            m2: 0.0,
        }
    }

    fn add(&mut self, value: f64) -> Result<(), RddError> {
        self.count = self.count.checked_add(1).ok_or(RddError::CountOverflow)?;
        let delta = value - self.mean;
        self.mean += delta / self.count as f64;
        self.m2 += delta * (value - self.mean);
        if value < self.min {
            self.min = value;
        }
        if value > self.max {
            self.max = value;
        }
        // PySpark StatCounter derives sum from mean * count. This matters for
        // IEEE infinities, where incremental addition can yield a different
        // result from the running-mean update.
        self.sum = self.mean * self.count as f64;
        Ok(())
    }

    /// Combina contadores usando os mesmos casos de tamanho que Spark
    /// `StatCounter.mergeStats`.
    pub fn merge(&mut self, other: Self) -> Result<(), RddError> {
        if other.count == 0 {
            return Ok(());
        }
        if self.count == 0 {
            *self = other;
            return Ok(());
        }

        let total_count = self
            .count
            .checked_add(other.count)
            .ok_or(RddError::CountOverflow)?;
        let delta = other.mean - self.mean;
        let left_count = self.count as f64;
        let right_count = other.count as f64;
        let total = total_count as f64;
        if u128::from(other.count) * 10 < u128::from(self.count) {
            self.mean += delta * right_count / total;
        } else if u128::from(self.count) * 10 < u128::from(other.count) {
            self.mean = other.mean - delta * left_count / total;
        } else {
            self.mean = (self.mean * left_count + other.mean * right_count) / total;
        }
        self.m2 += other.m2 + delta * delta * left_count * right_count / total;
        if other.min < self.min {
            self.min = other.min;
        }
        if other.max > self.max {
            self.max = other.max;
        }
        self.count = total_count;
        self.sum = self.mean * total;
        Ok(())
    }

    /// Variância populacional (divisor `N`).
    pub fn variance(self) -> f64 {
        if self.count == 0 {
            f64::NAN
        } else {
            self.m2 / self.count as f64
        }
    }

    /// Variância amostral (divisor `N - 1`).
    pub fn sample_variance(self) -> f64 {
        if self.count <= 1 {
            f64::NAN
        } else {
            self.m2 / (self.count - 1) as f64
        }
    }

    pub fn stdev(self) -> f64 {
        self.variance().sqrt()
    }

    pub fn sample_stdev(self) -> f64 {
        self.sample_variance().sqrt()
    }
}

impl Rdd<f64> {
    /// Calcula as estatísticas em uma única passagem local pelas partições.
    pub fn stats(&self) -> Result<DoubleStats, RddError> {
        let mut stats = DoubleStats::empty();
        for partition in 0..self.partition_count {
            let mut partial = DoubleStats::empty();
            for value in self.compute_partition(partition)? {
                partial.add(value)?;
            }
            stats.merge(partial)?;
        }
        Ok(stats)
    }

    pub fn mean(&self) -> Result<f64, RddError> {
        Ok(self.stats()?.mean)
    }

    /// Variância populacional; RDD vazio retorna NaN, como Spark.
    pub fn variance(&self) -> Result<f64, RddError> {
        Ok(self.stats()?.variance())
    }

    pub fn pop_variance(&self) -> Result<f64, RddError> {
        self.variance()
    }

    pub fn sample_variance(&self) -> Result<f64, RddError> {
        Ok(self.stats()?.sample_variance())
    }

    pub fn stdev(&self) -> Result<f64, RddError> {
        Ok(self.stats()?.stdev())
    }

    pub fn pop_stdev(&self) -> Result<f64, RddError> {
        self.stdev()
    }

    pub fn sample_stdev(&self) -> Result<f64, RddError> {
        Ok(self.stats()?.sample_stdev())
    }

    /// Soma aproximada com execução paralela local e limite de espera.
    /// Uma execução completa retorna um intervalo exato; timeout retorna
    /// estimativa a partir das partições concluídas e intervalo não limitado.
    pub fn sum_approx(&self, timeout_ms: u64, confidence: f64) -> Result<BoundedDouble, RddError> {
        validate_confidence(confidence)?;
        let (partials, completed) = self.compute_approximate_partitions(timeout_ms, |values| {
            Ok(values.into_iter().sum::<f64>())
        })?;
        sum_approximate_partition_summaries(partials, completed, self.partition_count, confidence)
    }

    /// Média aproximada. Em execução incompleta, o intervalo permanece não
    /// limitado porque valores futuros não têm limites conhecidos.
    pub fn mean_approx(&self, timeout_ms: u64, confidence: f64) -> Result<BoundedDouble, RddError> {
        validate_confidence(confidence)?;
        let (partials, completed) = self.compute_approximate_partitions(timeout_ms, |values| {
            let mut stats = DoubleStats::empty();
            for value in values {
                stats.add(value)?;
            }
            Ok(stats)
        })?;
        let mut observed = DoubleStats::empty();
        for partial in partials.into_iter().flatten() {
            observed.merge(partial)?;
        }

        if completed == self.partition_count {
            Ok(BoundedDouble {
                mean: observed.mean,
                confidence: 1.0,
                low: observed.mean,
                high: observed.mean,
            })
        } else if completed == 0 || observed.count == 0 {
            Ok(BoundedDouble {
                mean: 0.0,
                confidence: 0.0,
                low: f64::NEG_INFINITY,
                high: f64::INFINITY,
            })
        } else if observed.count == 1 {
            Ok(BoundedDouble {
                mean: observed.mean,
                confidence,
                low: f64::NEG_INFINITY,
                high: f64::INFINITY,
            })
        } else {
            let degrees_of_freedom = observed.count - 1;
            let sample_variance = observed.m2 / degrees_of_freedom as f64;
            let standard_error = (sample_variance / observed.count as f64).sqrt();
            let margin = confidence_factor(observed.count, confidence)? * standard_error;
            Ok(BoundedDouble {
                mean: observed.mean,
                confidence,
                low: observed.mean - margin,
                high: observed.mean + margin,
            })
        }
    }
}

/// Values supported by the generic RDD `sum` action.
///
/// Integer implementations report overflow for fixed-width Rust types. Use
/// `num_bigint::BigInt` when the unbounded integer behavior of Python's `int`
/// is required. Floating-point values are added in partition order, matching
/// PySpark 4.3.0 with the Python 3.10.12 runtime used by the Spark Docker oracle.
/// Python 3.14 changed built-in float `sum` to compensated summation, so its
/// result can differ for cancellation-sensitive inputs.
pub trait RddSumValue: Clone + Send + Sync + 'static {
    fn zero() -> Self;

    fn add(left: Self, right: Self) -> Result<Self, RddError>;

    fn sum_partition(values: Vec<Self>) -> Result<Self, RddError> {
        values.into_iter().try_fold(Self::zero(), Self::add)
    }
}

macro_rules! impl_rdd_sum_checked_integer {
    ($($value_type:ty),+ $(,)?) => {
        $(
            impl RddSumValue for $value_type {
                fn zero() -> Self {
                    0
                }

                fn add(left: Self, right: Self) -> Result<Self, RddError> {
                    left.checked_add(right).ok_or(RddError::NumericOverflow)
                }
            }
        )+
    };
}

impl_rdd_sum_checked_integer!(
    i8, i16, i32, i64, i128, isize, u8, u16, u32, u64, u128, usize
);

impl RddSumValue for num_bigint::BigInt {
    fn zero() -> Self {
        Self::from(0_u8)
    }

    fn add(left: Self, right: Self) -> Result<Self, RddError> {
        Ok(left + right)
    }
}

impl RddSumValue for f32 {
    fn zero() -> Self {
        0.0
    }

    fn add(left: Self, right: Self) -> Result<Self, RddError> {
        Ok(left + right)
    }
}

impl RddSumValue for f64 {
    fn zero() -> Self {
        0.0
    }

    fn add(left: Self, right: Self) -> Result<Self, RddError> {
        Ok(left + right)
    }
}

impl<T: RddSumValue> Rdd<T> {
    /// Sums each partition and combines the partition totals in order.
    pub fn sum(&self) -> Result<T, RddError> {
        let mut total = T::zero();
        for partition in 0..self.partition_count {
            let partition_total = T::sum_partition(self.compute_partition(partition)?)?;
            total = T::add(total, partition_total)?;
        }
        Ok(total)
    }
}

fn validate_confidence(confidence: f64) -> Result<(), RddError> {
    if confidence.is_finite() && (0.0..=1.0).contains(&confidence) {
        Ok(())
    } else {
        Err(RddError::InvalidConfidence)
    }
}

fn confidence_factor(sample_count: u64, confidence: f64) -> Result<f64, RddError> {
    let probability = (1.0 + confidence) / 2.0;
    if sample_count > 100 {
        Normal::new(0.0, 1.0)
            .map(|distribution| distribution.inverse_cdf(probability))
            .map_err(|error| RddError::Distribution(error.to_string()))
    } else {
        StudentsT::new(0.0, 1.0, (sample_count - 1) as f64)
            .map(|distribution| distribution.inverse_cdf(probability))
            .map_err(|error| RddError::Distribution(error.to_string()))
    }
}

fn sum_approximate_partition_summaries(
    partials: Vec<Option<f64>>,
    completed: usize,
    partition_count: usize,
    confidence: f64,
) -> Result<BoundedDouble, RddError> {
    let mut observed = DoubleStats::empty();
    for partial in partials.into_iter().flatten() {
        observed.add(partial)?;
    }

    if completed == partition_count {
        return Ok(BoundedDouble {
            mean: observed.sum,
            confidence: 1.0,
            low: observed.sum,
            high: observed.sum,
        });
    }
    if completed == 0 || observed.count == 0 {
        return Ok(BoundedDouble {
            mean: 0.0,
            confidence: 0.0,
            low: f64::NEG_INFINITY,
            high: f64::INFINITY,
        });
    }

    let fraction = completed as f64 / partition_count as f64;
    let remaining_count = observed.count as f64 * (1.0 - fraction) / fraction;
    let sum_estimate = observed.mean * remaining_count;
    let estimate = observed.sum + sum_estimate;
    if observed.count == 1 {
        return Ok(BoundedDouble {
            mean: estimate,
            confidence,
            low: f64::NEG_INFINITY,
            high: f64::INFINITY,
        });
    }

    let mean_variance = observed.m2 / (observed.count - 1) as f64 / observed.count as f64;
    if mean_variance.is_nan() {
        return Ok(BoundedDouble {
            mean: estimate,
            confidence,
            low: f64::NEG_INFINITY,
            high: f64::INFINITY,
        });
    }
    let count_variance = observed.count as f64 * (1.0 - fraction) / (fraction * fraction);
    let sum_variance = observed.mean * observed.mean * count_variance
        + remaining_count * remaining_count * mean_variance
        + mean_variance * count_variance;
    let margin = confidence_factor(observed.count, confidence)? * sum_variance.sqrt();
    Ok(BoundedDouble {
        mean: estimate,
        confidence,
        low: estimate - margin,
        high: estimate + margin,
    })
}

/// Conversão para o domínio `Double` utilizado pela API histogram do Spark.
pub trait HistogramValue: Clone + Send + Sync + 'static {
    fn to_histogram_f64(&self) -> f64;
}

macro_rules! impl_histogram_value {
    ($($ty:ty),* $(,)?) => {
        $(impl HistogramValue for $ty {
            fn to_histogram_f64(&self) -> f64 {
                *self as f64
            }
        })*
    };
}

impl_histogram_value!(i8, i16, i32, i64, isize, u8, u16, u32, u64, usize, f32, f64);

impl<T> Rdd<T>
where
    T: HistogramValue,
{
    /// Conta valores em intervalos `buckets[i] <= x < buckets[i + 1]`,
    /// exceto o último intervalo, que inclui o limite superior.
    pub fn histogram_by_buckets(
        &self,
        buckets: &[f64],
        even_buckets: bool,
    ) -> Result<Vec<u64>, RddError> {
        let equal_single_bucket =
            even_buckets && buckets.len() == 2 && spark_double_cmp(buckets[0], buckets[1]).is_eq();
        if buckets.len() < 2
            || buckets.windows(2).any(|pair| {
                let ordering = spark_double_cmp(pair[0], pair[1]);
                ordering.is_gt() || (ordering.is_eq() && !equal_single_bucket)
            })
            || buckets.iter().any(|value| value.is_nan())
        {
            return Err(RddError::InvalidHistogramBuckets);
        }

        let mut counts = vec![0_u64; buckets.len() - 1];
        for partition in 0..self.partition_count {
            for value in self.compute_partition(partition)? {
                if let Some(index) =
                    histogram_bucket(buckets, value.to_histogram_f64(), even_buckets)
                {
                    counts[index] = counts[index]
                        .checked_add(1)
                        .ok_or(RddError::CountOverflow)?;
                }
            }
        }
        Ok(counts)
    }

    /// Divide o intervalo observado em faixas uniformes e devolve limites e
    /// contagens. Ignora NaN e rejeita RDD sem valores finitos, como Spark.
    pub fn histogram(&self, bucket_count: usize) -> Result<(Vec<f64>, Vec<u64>), RddError> {
        if bucket_count == 0 || bucket_count > i32::MAX as usize {
            return Err(RddError::InvalidHistogramBucketCount);
        }
        let mut stats = DoubleStats::empty();
        for partition in 0..self.partition_count {
            let mut partial = DoubleStats::empty();
            for value in self.compute_partition(partition)? {
                let value = value.to_histogram_f64();
                if !value.is_nan() {
                    partial.add(value)?;
                }
            }
            stats.merge(partial)?;
        }
        if stats.count == 0
            || stats.min.is_nan()
            || stats.max.is_nan()
            || !stats.min.is_finite()
            || !stats.max.is_finite()
        {
            return Err(RddError::HistogramEmptyOrNonFinite);
        }

        let buckets = if stats.min == stats.max {
            vec![stats.min, stats.max]
        } else {
            let steps = bucket_count as f64;
            let span = stats.max - stats.min;
            let mut limits = Vec::new();
            limits
                .try_reserve_exact(bucket_count.saturating_add(1))
                .map_err(|_| RddError::SampleSizeOverflow)?;
            limits.extend((0..bucket_count).map(|step| stats.min + (step as f64 * span) / steps));
            limits.push(stats.max);
            limits
        };
        let counts = if stats.min == stats.max {
            vec![stats.count]
        } else {
            self.histogram_by_buckets(&buckets, true)?
        };
        Ok((buckets, counts))
    }
}

fn histogram_bucket(buckets: &[f64], value: f64, even_buckets: bool) -> Option<usize> {
    let last = buckets.len() - 1;
    if even_buckets {
        if value.is_nan() || value < buckets[0] || value > buckets[last] {
            return None;
        }
        if buckets[0] == buckets[last] {
            return Some(0);
        }
        let scaled = ((value - buckets[0]) / (buckets[last] - buckets[0])) * last as f64;
        return Some((scaled as usize).min(last - 1));
    }

    if value.is_nan() {
        return None;
    }
    match buckets.binary_search_by(|bucket| spark_double_cmp(*bucket, value)) {
        Ok(index) if index < last => Some(index),
        Ok(_) => Some(last - 1),
        Err(index) if index > 0 && index < buckets.len() => Some(index - 1),
        Err(_) => None,
    }
}

fn spark_double_cmp(left: f64, right: f64) -> std::cmp::Ordering {
    match (left.is_nan(), right.is_nan()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Greater,
        (false, true) => std::cmp::Ordering::Less,
        (false, false) => left.total_cmp(&right),
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RddError {
    InvalidPartitionCount,
    InvalidPartitionIndex {
        partition: usize,
        partition_count: usize,
    },
    InvalidSamplingFraction,
    InvalidSplitWeights,
    MissingSamplingFraction,
    PartitionCountOverflow,
    PartitionOutOfBounds(usize),
    EmptyRdd,
    PartitionCountMismatch {
        left: usize,
        right: usize,
    },
    PartitionLengthMismatch {
        partition: usize,
        left: usize,
        right: usize,
    },
    EmptyReduce,
    InvalidTreeDepth,
    CountOverflow,
    NumericOverflow,
    SampleSizeOverflow,
    CachePoisoned,
    DiskCacheDataUnavailable,
    DiskCacheSerialization(String),
    CheckpointDataUnavailable,
    CheckpointDirectoryNotConfigured,
    CheckpointSerialization(String),
    InvalidConfidence,
    WorkerSpawn(String),
    WorkerPanicked,
    BarrierBroken,
    ApproximationTasksIncomplete,
    Distribution(String),
    Io(String),
    Process(String),
    InvalidApproximationError,
    UnsupportedApproximationType,
    UnsupportedSparkValueKey,
    InvalidHistogramBuckets,
    InvalidHistogramBucketCount,
    HistogramEmptyOrNonFinite,
    SequenceRecordTooLarge,
    InvalidPickleBatchSize,
    PickleSerialization(String),
}

impl fmt::Display for RddError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPartitionCount => write!(formatter, "partition count must be positive"),
            Self::InvalidPartitionIndex {
                partition,
                partition_count,
            } => write!(
                formatter,
                "partitioner returned index {partition} for {partition_count} partitions"
            ),
            Self::InvalidSamplingFraction => write!(formatter, "sampling fraction is invalid"),
            Self::InvalidSplitWeights => write!(
                formatter,
                "split weights must be finite, nonnegative, and have a positive sum"
            ),
            Self::MissingSamplingFraction => write!(
                formatter,
                "no sampling fraction was provided for an RDD key"
            ),
            Self::PartitionCountOverflow => write!(formatter, "RDD partition count overflow"),
            Self::PartitionOutOfBounds(partition) => {
                write!(formatter, "partition {partition} does not exist")
            }
            Self::EmptyRdd => write!(formatter, "RDD has no elements"),
            Self::PartitionCountMismatch { left, right } => write!(
                formatter,
                "zip requires equal partition counts, got {left} and {right}"
            ),
            Self::PartitionLengthMismatch {
                partition,
                left,
                right,
            } => write!(
                formatter,
                "zip partition {partition} has {left} and {right} elements"
            ),
            Self::EmptyReduce => write!(formatter, "cannot reduce an empty RDD"),
            Self::InvalidTreeDepth => write!(formatter, "tree aggregation depth must be positive"),
            Self::CountOverflow => write!(formatter, "RDD element count overflow"),
            Self::NumericOverflow => write!(formatter, "RDD numeric sum overflow"),
            Self::SampleSizeOverflow => write!(
                formatter,
                "RDD sample size overflowed the local address space"
            ),
            Self::CachePoisoned => write!(formatter, "RDD cache lock was poisoned"),
            Self::DiskCacheDataUnavailable => {
                write!(
                    formatter,
                    "persisted RDD partition is unavailable or corrupt"
                )
            }
            Self::DiskCacheSerialization(message) => {
                write!(formatter, "RDD disk-cache serialization failed: {message}")
            }
            Self::CheckpointDataUnavailable => {
                write!(formatter, "checkpoint data is unavailable or corrupt")
            }
            Self::CheckpointDirectoryNotConfigured => {
                write!(
                    formatter,
                    "RDD checkpoint directory has not been configured"
                )
            }
            Self::CheckpointSerialization(message) => {
                write!(formatter, "RDD checkpoint serialization failed: {message}")
            }
            Self::InvalidConfidence => write!(formatter, "confidence must be finite and in [0, 1]"),
            Self::WorkerSpawn(message) => {
                write!(formatter, "RDD local task could not start: {message}")
            }
            Self::WorkerPanicked => write!(formatter, "RDD approximate task panicked"),
            Self::BarrierBroken => write!(formatter, "RDD barrier stage was interrupted"),
            Self::ApproximationTasksIncomplete => {
                write!(
                    formatter,
                    "RDD approximate tasks ended before completing all partitions"
                )
            }
            Self::Distribution(message) => {
                write!(formatter, "RDD approximate statistics failed: {message}")
            }
            Self::Io(message) => write!(formatter, "RDD text output failed: {message}"),
            Self::Process(message) => write!(formatter, "RDD pipe command failed: {message}"),
            Self::InvalidApproximationError => write!(
                formatter,
                "relative standard deviation must be finite, greater than 0.000017, and supported by this runtime"
            ),
            Self::UnsupportedApproximationType => write!(
                formatter,
                "countApproxDistinct does not support Spark portable hashing for this Rust type"
            ),
            Self::UnsupportedSparkValueKey => write!(
                formatter,
                "this RDD value does not have a portable Spark/Python hash"
            ),
            Self::InvalidHistogramBuckets => write!(
                formatter,
                "histogram buckets must be sorted, unique, and contain at least two limits"
            ),
            Self::InvalidHistogramBucketCount => {
                write!(formatter, "histogram bucket count must be positive")
            }
            Self::HistogramEmptyOrNonFinite => {
                write!(
                    formatter,
                    "histogram requires a non-empty RDD of finite values"
                )
            }
            Self::SequenceRecordTooLarge => {
                write!(
                    formatter,
                    "SequenceFile record exceeds Hadoop's 32-bit record size"
                )
            }
            Self::InvalidPickleBatchSize => {
                write!(formatter, "pickle batch size must be nonnegative")
            }
            Self::PickleSerialization(message) => {
                write!(formatter, "pickle serialization failed: {message}")
            }
        }
    }
}

impl std::error::Error for RddError {}

#[cfg(test)]
mod tests {
    use super::{PythonRandom, Rdd, RddError, RddMetadata};
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[test]
    fn zip_with_index_counts_every_partition_when_constructed() {
        let computed = Arc::new(AtomicUsize::new(0));
        let computed_by_partition = Arc::clone(&computed);
        let rdd = Rdd::parallelize((0..7).collect::<Vec<_>>(), 3)
            .expect("RDD creation")
            .map_partitions_with_index(move |partition, values| {
                computed_by_partition.fetch_add(1, Ordering::SeqCst);
                values.into_iter().map(|value| (partition, value)).collect()
            });

        let indexed = rdd.zip_with_index().expect("zipWithIndex count job");
        assert_eq!(computed.load(Ordering::SeqCst), 3);
        assert_eq!(
            indexed.collect().expect("indexed values"),
            vec![
                ((0, 0), 0),
                ((0, 1), 1),
                ((1, 2), 2),
                ((1, 3), 3),
                ((2, 4), 4),
                ((2, 5), 5),
                ((2, 6), 6),
            ]
        );
        assert_eq!(computed.load(Ordering::SeqCst), 6);
    }

    #[test]
    fn zip_with_index_on_zero_partitions_does_no_work() {
        let computed = Arc::new(AtomicUsize::new(0));
        let computed_by_partition = Arc::clone(&computed);
        let rdd = super::zero_partition_rdd::<i32>().map_partitions_with_index(
            move |_partition, values| {
                computed_by_partition.fetch_add(1, Ordering::SeqCst);
                values
            },
        );

        let indexed = rdd.zip_with_index().expect("zipWithIndex");
        assert_eq!(indexed.num_partitions(), 0);
        assert_eq!(
            indexed.collect().expect("collect empty RDD"),
            Vec::<(i32, i64)>::new()
        );
        assert_eq!(computed.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn zip_with_index_on_single_partition_defers_parent_evaluation() {
        let computed = Arc::new(AtomicUsize::new(0));
        let computed_by_partition = Arc::clone(&computed);
        let rdd = Rdd::parallelize(vec![10, 20, 30], 1)
            .expect("RDD creation")
            .map_partitions_with_index(move |partition, values| {
                computed_by_partition.fetch_add(1, Ordering::SeqCst);
                values.into_iter().map(|value| (partition, value)).collect()
            });

        let indexed = rdd.zip_with_index().expect("zipWithIndex");
        assert_eq!(computed.load(Ordering::SeqCst), 0);
        assert_eq!(
            indexed.collect().expect("indexed values"),
            vec![((0, 10), 0), ((0, 20), 1), ((0, 30), 2)]
        );
        assert_eq!(computed.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn zip_with_unique_id_uses_partition_stride_without_counting_parent() {
        let computed = Arc::new(AtomicUsize::new(0));
        let computed_by_partition = Arc::clone(&computed);
        let rdd = Rdd::parallelize((0..7).collect::<Vec<_>>(), 5)
            .expect("RDD creation")
            .map_partitions_with_index(move |partition, values| {
                computed_by_partition.fetch_add(1, Ordering::SeqCst);
                values.into_iter().map(|value| (partition, value)).collect()
            });

        let with_ids = rdd.zip_with_unique_id();
        // Unlike zipWithIndex, unique IDs need no construction-time count job.
        assert_eq!(computed.load(Ordering::SeqCst), 0);
        assert_eq!(
            with_ids.collect().expect("unique IDs"),
            vec![
                ((0, 0), 0),
                ((1, 1), 1),
                ((2, 2), 2),
                ((2, 3), 7),
                ((3, 4), 3),
                ((4, 5), 4),
                ((4, 6), 9),
            ]
        );
        // Every source partition is evaluated once when output is collected.
        assert_eq!(computed.load(Ordering::SeqCst), 5);
    }

    #[test]
    fn zip_with_unique_id_handles_empty_partitions_and_empty_input() {
        let with_empty_partitions = Rdd::parallelize(vec![10, 20], 4)
            .expect("RDD with empty partitions")
            .zip_with_unique_id();
        assert_eq!(
            with_empty_partitions.collect().expect("unique IDs"),
            vec![(10, 1), (20, 3)]
        );

        let empty = Rdd::<i32>::parallelize(Vec::new(), 3)
            .expect("empty RDD")
            .zip_with_unique_id();
        assert!(empty.collect().expect("empty unique IDs").is_empty());
    }

    #[test]
    fn repartition_uses_spark_seeded_round_robin_per_source_partition() {
        let rdd = Rdd::parallelize((0..8).collect::<Vec<_>>(), 2).expect("RDD creation");
        let expected = vec![vec![1, 3, 5, 7], vec![0, 2, 4, 6]];

        assert_eq!(
            rdd.repartition(2)
                .expect("repartition")
                .collect_partitions()
                .expect("repartitioned partitions"),
            expected
        );
        assert_eq!(
            rdd.coalesce_with_shuffle(2, true)
                .expect("shuffle coalesce")
                .collect_partitions()
                .expect("coalesced partitions"),
            expected
        );
    }

    #[test]
    fn repartition_retries_source_after_failed_shuffle_materialization() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_by_partition = Arc::clone(&calls);
        let source = Rdd {
            partition_count: 2,
            compute: Arc::new(move |partition| {
                let call = calls_by_partition.fetch_add(1, Ordering::SeqCst);
                if call == 0 {
                    return Err(RddError::Io("temporary source failure".to_owned()));
                }
                Ok(vec![partition as i32])
            }),
            cache_clear: None,
            metadata: RddMetadata::new(),
        };
        let repartitioned = source.repartition(3).expect("repartition");

        assert!(matches!(
            repartitioned.collect_partitions(),
            Err(RddError::Io(message)) if message == "temporary source failure"
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            repartitioned
                .collect_partitions()
                .expect("retry shuffle")
                .len(),
            3
        );
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn keyed_ordered_actions_select_and_order_by_key() {
        let rdd = Rdd::parallelize(vec![(3, "c"), (1, "a"), (2, "b"), (4, "d")], 3)
            .expect("RDD creation");

        assert_eq!(
            rdd.take_ordered_by(2, |(number, _)| *number)
                .expect("take ordered by key"),
            vec![(1, "a"), (2, "b")]
        );
        assert_eq!(
            rdd.top_by(2, |(number, _)| *number).expect("top by key"),
            vec![(4, "d"), (3, "c")]
        );
    }

    #[test]
    fn keyed_ordered_actions_keep_first_elements_for_tied_keys() {
        let rdd = Rdd::parallelize(vec!["bb", "a", "cc", "ddd"], 2).expect("RDD creation");

        assert_eq!(
            rdd.take_ordered_by(3, |value| value.len())
                .expect("take ordered by key"),
            vec!["a", "bb", "cc"]
        );
        assert_eq!(
            rdd.top_by(3, |value| value.len()).expect("top by key"),
            vec!["ddd", "bb", "cc"]
        );
    }

    #[test]
    fn pair_group_and_reduce_operations_merge_keys_across_local_partitions() {
        let input = Rdd::parallelize(
            vec![("a", 1), ("b", 3), ("a", 2), ("c", 5), ("b", 4), ("a", 6)],
            4,
        )
        .expect("multi-partition pair RDD");

        let grouped = input.group_by_key();
        assert_eq!(grouped.num_partitions(), 4);
        let grouped = grouped
            .collect()
            .expect("groupByKey should merge values across partitions")
            .into_iter()
            .collect::<std::collections::HashMap<_, _>>();
        let mut a_values = grouped["a"].clone();
        let mut b_values = grouped["b"].clone();
        let mut c_values = grouped["c"].clone();
        a_values.sort_unstable();
        b_values.sort_unstable();
        c_values.sort_unstable();
        assert_eq!(a_values, vec![1, 2, 6]);
        assert_eq!(b_values, vec![3, 4]);
        assert_eq!(c_values, vec![5]);

        let reduced = input
            .reduce_by_key(|left, right| left + right)
            .collect()
            .expect("reduceByKey should merge partial sums");
        assert_eq!(
            reduced
                .into_iter()
                .collect::<std::collections::HashMap<_, _>>(),
            HashMap::from([("a", 9), ("b", 7), ("c", 5),])
        );
    }

    #[test]
    fn pair_aggregate_by_key_supports_a_different_accumulator_type() {
        let input = Rdd::parallelize(
            vec![("left", 2_i64), ("right", 7), ("left", 5), ("left", 3)],
            3,
        )
        .expect("multi-partition pair RDD");

        let aggregated = input
            .aggregate_by_key(
                (0_i64, 0_usize),
                |(sum, count), value| (sum + value, count + 1),
                |(left_sum, left_count), (right_sum, right_count)| {
                    (left_sum + right_sum, left_count + right_count)
                },
            )
            .collect()
            .expect("aggregateByKey should combine per-partition accumulators");

        assert_eq!(
            aggregated
                .into_iter()
                .collect::<std::collections::HashMap<_, _>>(),
            HashMap::from([("left", (10, 3)), ("right", (7, 1)),])
        );
    }

    #[test]
    fn pair_group_and_reduce_operations_handle_empty_rdds_and_invalid_partitions() {
        let empty = Rdd::<(&str, i32)>::parallelize(Vec::new(), 3).expect("empty pair RDD");

        assert!(
            empty
                .group_by_key()
                .collect()
                .expect("empty groupByKey")
                .is_empty()
        );
        assert!(
            empty
                .reduce_by_key(|left, right| left + right)
                .collect()
                .expect("empty reduceByKey")
                .is_empty()
        );
        assert!(
            empty
                .aggregate_by_key(
                    0_i64,
                    |sum, value| sum + i64::from(value),
                    |left, right| left + right
                )
                .collect()
                .expect("empty aggregateByKey")
                .is_empty()
        );
        let zero_group_by_key = empty
            .group_by_key_with_partitions(0)
            .expect("zero-partition groupByKey");
        assert_eq!(zero_group_by_key.num_partitions(), 0);
        assert!(
            zero_group_by_key
                .collect()
                .expect("zero-partition groupByKey action")
                .is_empty()
        );
        assert!(matches!(
            empty.reduce_by_key_with_partitions(0, |left, right| left + right),
            Err(RddError::InvalidPartitionCount)
        ));
        assert!(matches!(
            empty.aggregate_by_key_with_partitions(
                0,
                0_i64,
                |sum, value| sum + i64::from(value),
                |left, right| left + right
            ),
            Err(RddError::InvalidPartitionCount)
        ));
    }

    #[test]
    fn pair_joins_and_cogroup_match_duplicate_key_and_partition_semantics() {
        let left = Rdd::parallelize(vec![("a", 1), ("b", 3), ("a", 2), ("d", 4)], 4)
            .expect("left pair RDD");
        let right =
            Rdd::parallelize(vec![("a", 10), ("c", 30), ("a", 20)], 3).expect("right pair RDD");

        let cogrouped = left.cogroup(&right);
        assert_eq!(cogrouped.num_partitions(), 7);
        let groups = cogrouped
            .collect()
            .expect("cogroup should include keys from both RDDs")
            .into_iter()
            .collect::<HashMap<_, _>>();
        let mut a_left = groups["a"].0.clone();
        let mut a_right = groups["a"].1.clone();
        a_left.sort_unstable();
        a_right.sort_unstable();
        assert_eq!(a_left, vec![1, 2]);
        assert_eq!(a_right, vec![10, 20]);
        assert_eq!(groups["b"], (vec![3], Vec::new()));
        assert_eq!(groups["c"], (Vec::new(), vec![30]));
        assert_eq!(groups["d"], (vec![4], Vec::new()));

        let joined = left
            .join(&right)
            .collect()
            .expect("join should form the Cartesian product for duplicate keys");
        assert_eq!(left.join(&right).num_partitions(), 7);
        assert_eq!(joined.len(), 4);
        assert!(joined.iter().all(|(key, _)| *key == "a"));
        let mut pairs = joined.into_iter().map(|(_, pair)| pair).collect::<Vec<_>>();
        pairs.sort_unstable();
        assert_eq!(pairs, vec![(1, 10), (1, 20), (2, 10), (2, 20)]);

        let partitioned = left
            .cogroup_with_partitions(&right, 2)
            .expect("cogroup should accept explicit output partitions");
        assert_eq!(partitioned.num_partitions(), 2);
        assert_eq!(partitioned.collect().expect("cogroup partitions").len(), 4);
        assert!(matches!(
            left.cogroup_with_partitions(&right, 0),
            Err(RddError::InvalidPartitionCount)
        ));
    }

    #[test]
    fn left_outer_join_preserves_unmatched_left_rows_and_empty_right_input() {
        let left = Rdd::parallelize(vec![("matched", 1), ("matched", 2), ("left_only", 3)], 4)
            .expect("left pair RDD");
        let right =
            Rdd::parallelize(vec![("matched", 10), ("matched", 20)], 2).expect("right pair RDD");

        let joined = left
            .left_outer_join(&right)
            .collect()
            .expect("leftOuterJoin should keep unmatched left rows");
        assert_eq!(left.left_outer_join(&right).num_partitions(), 6);
        assert_eq!(joined.len(), 5);
        let mut matched = joined
            .iter()
            .filter_map(|(key, (left_value, right_value))| {
                if *key == "matched" {
                    Some((*left_value, *right_value.as_ref().unwrap()))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        matched.sort_unstable();
        assert_eq!(matched, vec![(1, 10), (1, 20), (2, 10), (2, 20)]);
        assert_eq!(
            joined
                .iter()
                .filter(|(key, (value, right_value))| {
                    *key == "left_only" && *value == 3 && right_value.is_none()
                })
                .count(),
            1
        );

        let empty_right =
            Rdd::<(&str, i32)>::parallelize(Vec::new(), 3).expect("empty right pair RDD");
        let all_left = left
            .left_outer_join(&empty_right)
            .collect()
            .expect("leftOuterJoin with empty right input");
        assert_eq!(left.left_outer_join(&empty_right).num_partitions(), 7);
        assert_eq!(all_left.len(), 3);
        assert!(
            all_left
                .iter()
                .all(|(_, (_, right_value))| right_value.is_none())
        );
        assert!(
            left.join(&empty_right)
                .collect()
                .expect("join empty right")
                .is_empty()
        );
        assert!(matches!(
            left.left_outer_join_with_partitions(&right, 0),
            Err(RddError::InvalidPartitionCount)
        ));
    }

    #[test]
    fn reduce_combines_values_across_empty_and_nonempty_partitions() {
        let input = Rdd::parallelize(vec![3, 5, 7], 5).expect("RDD with empty partitions");
        assert_eq!(input.reduce(|left, right| left + right), Ok(15));

        let empty = Rdd::<i32>::parallelize(Vec::new(), 4).expect("empty RDD");
        assert!(matches!(
            empty.reduce(|left, right| left + right),
            Err(RddError::EmptyReduce)
        ));
    }

    #[test]
    fn fold_and_aggregate_use_independent_mutable_zero_copies() {
        let fold_input = Rdd::parallelize(vec![vec![1], vec![2], vec![3]], 5)
            .expect("RDD with empty partitions");
        let mut folded = fold_input
            .fold(Vec::new(), |mut accumulator, mut values| {
                accumulator.append(&mut values);
                accumulator
            })
            .expect("fold mutable vectors");
        folded.sort_unstable();
        assert_eq!(folded, vec![1, 2, 3]);

        let aggregate_input =
            Rdd::parallelize(vec![1, 2, 3, 4], 6).expect("RDD with empty partitions");
        let mut aggregated = aggregate_input
            .aggregate(
                Vec::new(),
                |mut accumulator, value| {
                    accumulator.push(value);
                    accumulator
                },
                |mut left, mut right| {
                    left.append(&mut right);
                    left
                },
            )
            .expect("aggregate into mutable vector");
        aggregated.sort_unstable();
        assert_eq!(aggregated, vec![1, 2, 3, 4]);

        let empty = Rdd::<i32>::parallelize(Vec::new(), 3).expect("empty RDD");
        assert_eq!(
            empty
                .aggregate(
                    Vec::<i32>::new(),
                    |mut accumulator, value| {
                        accumulator.push(value);
                        accumulator
                    },
                    |mut left, mut right| {
                        left.append(&mut right);
                        left
                    },
                )
                .expect("aggregate empty input"),
            Vec::<i32>::new()
        );
    }

    #[test]
    fn approximate_action_does_not_start_queued_partitions_after_timeout() {
        let rdd = Rdd::parallelize((0..256).collect::<Vec<_>>(), 256).expect("RDD creation");
        let started = Arc::new(AtomicUsize::new(0));
        let started_by_worker = Arc::clone(&started);

        let (partials, completed) = rdd
            .compute_approximate_partitions(5, move |values| {
                started_by_worker.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(50));
                Ok(values.len())
            })
            .expect("approximate partitions");

        assert!(completed < rdd.partition_count);
        assert!(partials.iter().filter(|partial| partial.is_some()).count() < 256);
        std::thread::sleep(Duration::from_millis(75));
        assert!(started.load(Ordering::SeqCst) < 256);
    }

    #[cfg(unix)]
    #[test]
    fn pipe_check_code_includes_stderr_from_failed_command() {
        let rdd = Rdd::parallelize(vec!["input".to_owned()], 1).expect("RDD creation");
        let error = rdd
            .pipe_with_env(
                "cat >/dev/null; printf 'command detail' >&2; exit 7",
                Default::default(),
                true,
            )
            .collect()
            .expect_err("nonzero exit status");

        assert!(matches!(
            error,
            RddError::Process(message)
                if message.contains("status") && message.contains("command detail")
        ));
    }

    #[test]
    fn save_as_text_file_creates_missing_parent_directories() {
        let root = std::env::temp_dir().join(format!(
            "spark-rust-rdd-text-{}-{}-{}",
            std::process::id(),
            super::NEXT_RDD_ID.fetch_add(1, Ordering::Relaxed),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock after epoch")
                .as_nanos()
        ));
        let output = root.join("nested").join("result");
        let rdd = Rdd::parallelize(vec!["first", "second"], 2).expect("RDD creation");

        rdd.save_as_text_file(&output).expect("save text output");

        assert_eq!(
            std::fs::read_to_string(output.join("part-00000")).expect("first part"),
            "first\n"
        );
        assert_eq!(
            std::fs::read_to_string(output.join("part-00001")).expect("second part"),
            "second\n"
        );
        assert!(output.join("_SUCCESS").is_file());

        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn take_sample_rejects_sizes_above_python_sys_max_safety_limit() {
        let rdd = Rdd::<i32>::parallelize(Vec::new(), 1).expect("RDD creation");
        let python_max = i64::MAX as usize - (10.0 * (i64::MAX as f64).sqrt()) as usize;

        assert!(matches!(
            rdd.take_sample(true, python_max + 1, 0),
            Err(RddError::SampleSizeOverflow)
        ));
    }

    #[test]
    fn python_random_matches_cpython_seed_and_shuffle() {
        let mut rng = PythonRandom::new(0);
        assert_eq!(rng.random(), 0.8444218515250481);
        assert_eq!(rng.random(), 0.7579544029403025);
        assert_eq!(rng.random(), 0.420571580830845);

        let mut values: Vec<_> = (0..8).collect();
        PythonRandom::new(0)
            .shuffle(&mut values)
            .expect("Python shuffle");
        assert_eq!(values, [4, 1, 5, 2, 0, 3, 7, 6]);
    }

    #[test]
    fn take_sample_matches_pyspark_seeded_samples_without_replacement_duplicates() {
        let rdd = Rdd::parallelize((0..8).collect::<Vec<_>>(), 3).expect("RDD creation");
        let actual = rdd.take_sample(false, 3, 42).expect("take sample");
        assert_eq!(actual, [3, 4, 6]);
        assert_eq!(actual.iter().copied().collect::<HashSet<_>>().len(), 3);
    }

    #[test]
    fn sort_by_matches_spark_callback_phases_and_keeps_equal_keys_together() {
        let rdd = Rdd::parallelize(
            vec![(0, "a"), (1, "b"), (1, "c"), (1, "d"), (2, "e"), (3, "f")],
            3,
        )
        .expect("RDD creation");
        let key_calls = Arc::new(AtomicUsize::new(0));
        let key_calls_by_sort = Arc::clone(&key_calls);

        let partitions = rdd
            .sort_by(
                move |value| {
                    key_calls_by_sort.fetch_add(1, Ordering::SeqCst);
                    value.0
                },
                true,
            )
            .collect_partitions()
            .expect("sorted partitions");

        assert_eq!(key_calls.load(Ordering::SeqCst), 18);
        let partitions_with_duplicate_key = partitions
            .iter()
            .enumerate()
            .filter(|(_, partition)| partition.iter().any(|value| value.0 == 1))
            .map(|(partition, _)| partition)
            .collect::<Vec<_>>();
        assert_eq!(partitions_with_duplicate_key.len(), 1);
        let flattened = partitions.into_iter().flatten().collect::<Vec<_>>();
        assert_eq!(
            flattened.iter().map(|value| value.0).collect::<Vec<_>>(),
            vec![0, 1, 1, 1, 2, 3]
        );
    }

    #[test]
    fn sort_by_with_partitions_honors_requested_partition_count() {
        let rdd = Rdd::parallelize(vec![5, 1, 4, 2, 3], 3).expect("RDD creation");
        let sorted = rdd
            .sort_by_with_partitions(2, |value| *value, true)
            .expect("positive partition count")
            .collect_partitions()
            .expect("sorted partitions");

        assert_eq!(sorted.len(), 2);
        assert_eq!(
            sorted.into_iter().flatten().collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 5]
        );
        assert!(matches!(
            rdd.sort_by_with_partitions(0, |value| *value, true),
            Err(RddError::InvalidPartitionCount)
        ));
    }

    #[test]
    fn sort_by_key_matches_spark_callback_phases_and_keeps_ties_together() {
        let computed = Arc::new(AtomicUsize::new(0));
        let computed_by_partition = Arc::clone(&computed);
        let rdd = Rdd::parallelize(
            vec![(2, "a"), (1, "b"), (2, "c"), (1, "d"), (2, "e"), (3, "f")],
            3,
        )
        .expect("RDD creation")
        .map_partitions_with_index(move |_, values| {
            computed_by_partition.fetch_add(1, Ordering::SeqCst);
            values
        });

        let sorted = rdd
            .sort_by_key_with_partitions(5, true)
            .expect("positive output partition count")
            .collect_partitions()
            .expect("sorted partitions");

        assert_eq!(computed.load(Ordering::SeqCst), 9);
        assert_eq!(sorted.len(), 5);
        assert!(sorted.iter().any(Vec::is_empty));
        for key in [1, 2, 3] {
            assert_eq!(
                sorted
                    .iter()
                    .filter(|partition| partition.iter().any(|(candidate, _)| *candidate == key))
                    .count(),
                1,
                "equal key {key} must stay in one partition"
            );
        }
        assert_eq!(
            sorted.into_iter().flatten().collect::<Vec<_>>(),
            vec![(1, "b"), (1, "d"), (2, "a"), (2, "c"), (2, "e"), (3, "f")]
        );
    }

    #[test]
    fn sort_by_key_empty_input_preserves_parent_partitions() {
        let rdd = Rdd::<(i32, &str)>::parallelize(Vec::new(), 2).expect("RDD creation");
        let sorted = rdd
            .sort_by_key_with_partitions(4, false)
            .expect("positive output partition count")
            .collect_partitions()
            .expect("sorted empty partitions");

        assert_eq!(sorted, vec![Vec::new(), Vec::new()]);
    }

    #[test]
    fn pyspark_auto_partitioner_selects_profile_by_cpython_version() {
        use crate::{
            PySparkAutoPartitioner, PySparkHashProfile, PySparkSipHash13Partitioner,
            RddPartitioner,
        };
        assert_eq!(
            PySparkHashProfile::from_python_version(3, 10),
            PySparkHashProfile::SipHash24
        );
        assert_eq!(
            PySparkHashProfile::from_python_version(3, 11),
            PySparkHashProfile::SipHash13
        );
        assert_eq!(
            PySparkHashProfile::from_python_version(3, 14),
            PySparkHashProfile::SipHash13
        );
        let p24 = PySparkAutoPartitioner::new(8, PySparkHashProfile::SipHash24).unwrap();
        let p13 = PySparkAutoPartitioner::new(8, PySparkHashProfile::SipHash13).unwrap();
        let modern = PySparkSipHash13Partitioner::new(8).unwrap();
        for key in ["alpha", "beta", "gamma", "delta", "epsilon"] {
            assert_eq!(
                p24.get_partition(&key),
                crate::rdd_value_partition(&key, 8).unwrap()
            );
            assert_eq!(p13.get_partition(&key), modern.get_partition(&key));
        }
        // Detect returns a valid partitioner matching the host python3
        let auto = PySparkAutoPartitioner::detect(4).unwrap();
        assert!(auto.get_partition(&"hello") < 4);
    }
}
