//! Native Spark SQL `randstr(length[, seed])` for local SQL and Connect.
//!
//! Spark chooses each byte uniformly from `0-9`, `a-z`, and `A-Z` using its
//! partition-seeded `XORShiftRandom`. This UDF reproduces the stream for one
//! local partition per DataFusion invocation; persistent per-partition state
//! across batches is outside the ScalarUDF interface.

use datafusion::arrow::array::{ArrayRef, StringArray};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Guard against accidental multi-gigabyte string allocations in a notebook.
pub(crate) const MAX_RANDSTR_LENGTH: usize = 1_000_000;
const MAX_RANDSTR_BATCH_BYTES: usize = 64_000_000;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct RandStrFunction {
    signature: Signature,
}

impl RandStrFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(1), TypeSignature::Any(2)],
                Volatility::Volatile,
            ),
        }
    }
}

impl ScalarUDFImpl for RandStrFunction {
    fn name(&self) -> &str {
        "randstr"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if !(1..=2).contains(&argument_types.len()) {
            return Err(DataFusionError::Plan(format!(
                "randstr expects one or two arguments, got {}",
                argument_types.len()
            )));
        }
        if !matches!(
            argument_types[0],
            // Bare integer literals reach here as BIGINT (see spark_typeof).
            DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::Null
        ) {
            return Err(DataFusionError::Plan(format!(
                "randstr length must be SMALLINT or INT, got {}",
                argument_types[0]
            )));
        }
        if argument_types.len() == 2
            && !matches!(
                argument_types[1],
                DataType::Int32 | DataType::Int64 | DataType::Null
            )
        {
            return Err(DataFusionError::Plan(format!(
                "randstr seed must be INT or BIGINT, got {}",
                argument_types[1]
            )));
        }
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        self.return_type(&types)?;
        if args.scalar_arguments.iter().any(Option::is_none) {
            return Err(DataFusionError::Plan(
                "randstr length and seed must be foldable constants".into(),
            ));
        }
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, false)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        self.return_type(&types)?;
        let (length, seed) = match args.args.as_slice() {
            [length] => (length, None),
            [length, seed] => (length, Some(seed)),
            _ => {
                return Err(DataFusionError::Execution(
                    "randstr expects one or two arguments".into(),
                ));
            }
        };
        let ColumnarValue::Scalar(length) = length else {
            return Err(DataFusionError::Execution(
                "randstr length must be a foldable constant".into(),
            ));
        };
        let length = scalar_length(length)?;
        if length > MAX_RANDSTR_LENGTH {
            return Err(DataFusionError::Execution(format!(
                "randstr length {length} exceeds the local limit {MAX_RANDSTR_LENGTH}"
            )));
        }
        let seed = if let Some(seed) = seed {
            let ColumnarValue::Scalar(seed) = seed else {
                return Err(DataFusionError::Execution(
                    "randstr seed must be a foldable constant".into(),
                ));
            };
            scalar_seed(seed)?.unwrap_or(0)
        } else {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos() as i64
        };

        let rows = args.number_rows;
        let total_bytes = rows.checked_mul(length).ok_or_else(|| {
            DataFusionError::Execution("randstr output size overflowed usize".into())
        })?;
        if total_bytes > MAX_RANDSTR_BATCH_BYTES {
            return Err(DataFusionError::Execution(format!(
                "randstr batch would allocate {total_bytes} bytes; local limit is {MAX_RANDSTR_BATCH_BYTES}"
            )));
        }

        // Catalyst initializes one XORShiftRandom per partition with
        // `seed + partitionIndex`. A local SQL invocation represents partition 0.
        let mut rng = SparkXorShiftRandom::new(seed);
        let mut values = Vec::with_capacity(rows);
        for _ in 0..rows {
            let mut value = String::with_capacity(length);
            for _ in 0..length {
                let digit = (rng.next_int() % 62).unsigned_abs();
                let ch = match digit {
                    0..=9 => b'0' + digit as u8,
                    10..=35 => b'a' + (digit as u8 - 10),
                    _ => b'A' + (digit as u8 - 36),
                };
                value.push(char::from(ch));
            }
            values.push(value);
        }
        let array: ArrayRef = Arc::new(StringArray::from(values));
        Ok(ColumnarValue::Array(array))
    }
}

fn scalar_length(value: &ScalarValue) -> Result<usize> {
    let length = match value {
        // Spark treats a NULL length as zero after coercion to INT.
        ScalarValue::Null
        | ScalarValue::Int16(None)
        | ScalarValue::Int32(None)
        | ScalarValue::Int64(None) => 0,
        ScalarValue::Int64(Some(value)) => *value,
        ScalarValue::Int16(Some(value)) => i64::from(*value),
        ScalarValue::Int32(Some(value)) => i64::from(*value),
        other => {
            return Err(DataFusionError::Plan(format!(
                "randstr length must be SMALLINT or INT, got {}",
                other.data_type()
            )));
        }
    };
    if length < 0 {
        return Err(DataFusionError::Execution(format!(
            "randstr length must be non-negative, got {length}"
        )));
    }
    Ok(length as usize)
}

fn scalar_seed(value: &ScalarValue) -> Result<Option<i64>> {
    match value {
        ScalarValue::Null | ScalarValue::Int32(None) | ScalarValue::Int64(None) => Ok(None),
        ScalarValue::Int32(Some(value)) => Ok(Some(i64::from(*value))),
        ScalarValue::Int64(Some(value)) => Ok(Some(*value)),
        other => Err(DataFusionError::Plan(format!(
            "randstr seed must be INT or BIGINT, got {}",
            other.data_type()
        ))),
    }
}

/// Spark's `XORShiftRandom`, with Java Random's signed `nextInt()` result.
#[derive(Clone)]
pub(crate) struct SparkXorShiftRandom {
    seed: u64,
    next_gaussian: Option<f64>,
}

impl SparkXorShiftRandom {
    pub(crate) fn new(seed: i64) -> Self {
        Self {
            seed: spark_hash_seed(seed),
            next_gaussian: None,
        }
    }

    /// `java.util.Random.nextDouble`.
    pub(crate) fn next_double(&mut self) -> f64 {
        let high = u64::from(self.next(26)) << 27;
        let low = u64::from(self.next(27));
        (high + low) as f64 * (1.0 / (1_u64 << 53) as f64)
    }

    /// `java.util.Random.nextGaussian` (polar method, caches the pair).
    pub(crate) fn next_gaussian(&mut self) -> f64 {
        if let Some(value) = self.next_gaussian.take() {
            return value;
        }
        loop {
            let v1 = 2.0 * self.next_double() - 1.0;
            let v2 = 2.0 * self.next_double() - 1.0;
            let s = v1 * v1 + v2 * v2;
            if s < 1.0 && s != 0.0 {
                let multiplier = (-2.0 * s.ln() / s).sqrt();
                self.next_gaussian = Some(v2 * multiplier);
                return v1 * multiplier;
            }
        }
    }

    fn next(&mut self, bits: u32) -> u32 {
        let mut next_seed = self.seed ^ self.seed.wrapping_shl(21);
        next_seed ^= next_seed >> 35;
        next_seed ^= next_seed.wrapping_shl(4);
        self.seed = next_seed;
        (next_seed & ((1_u64 << bits) - 1)) as u32
    }

    fn next_int(&mut self) -> i32 {
        self.next(32) as i32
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
