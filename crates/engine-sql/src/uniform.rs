//! Native implementation of Spark SQL `uniform(min, max[, seed])`.
//!
//! Spark rewrites this expression to `min + (max - min) * rand(seed)` and
//! casts the result to the common bounds type. This port preserves that
//! calculation and Spark's XORShift sequence for a single local partition.
//! DataFusion's scalar UDF interface does not expose Spark's partition index;
//! seeded output across multiple DataFusion partitions/batches therefore still
//! needs runtime integration for full replay parity.

use datafusion::arrow::array::{Array, ArrayRef, Float64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct UniformFunction {
    signature: Signature,
}

impl UniformFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(2), TypeSignature::Any(3)],
                Volatility::Volatile,
            ),
        }
    }
}

impl ScalarUDFImpl for UniformFunction {
    fn name(&self) -> &str {
        "uniform"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if !(2..=3).contains(&argument_types.len()) {
            return Err(DataFusionError::Plan(format!(
                "uniform expects 2 or 3 arguments, got {}",
                argument_types.len()
            )));
        }
        let [min_type, max_type] = [&argument_types[0], &argument_types[1]];
        if !is_numeric_or_null(min_type) || !is_numeric_or_null(max_type) {
            return Err(DataFusionError::Plan(format!(
                "uniform bounds must be numeric, got {min_type} and {max_type}"
            )));
        }
        if argument_types.len() == 3
            && !matches!(
                argument_types[2],
                DataType::Int32 | DataType::Int64 | DataType::Null
            )
        {
            return Err(DataFusionError::Plan(format!(
                "uniform seed must be INT or BIGINT, got {}",
                argument_types[2]
            )));
        }
        common_numeric_type(min_type, max_type)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if !(2..=3).contains(&args.arg_fields.len()) {
            return Err(DataFusionError::Plan(format!(
                "uniform expects 2 or 3 arguments, got {}",
                args.arg_fields.len()
            )));
        }
        if args.scalar_arguments.iter().take(2).any(Option::is_none)
            || (args.scalar_arguments.len() == 3 && args.scalar_arguments[2].is_none())
        {
            return Err(DataFusionError::Plan(
                "uniform bounds and seed must be foldable constants".into(),
            ));
        }
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(&types)?,
            args.arg_fields[..2].iter().any(|field| field.is_nullable())
                || types[..2].iter().any(|ty| ty == &DataType::Null),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        let output_type = self.return_type(&types)?;
        if args
            .args
            .iter()
            .any(|arg| !matches!(arg, ColumnarValue::Scalar(_)))
        {
            return Err(DataFusionError::Execution(
                "uniform bounds and seed must be foldable constants".into(),
            ));
        }
        let scalar_values = args
            .args
            .iter()
            .map(|arg| match arg {
                ColumnarValue::Scalar(value) => Ok(value),
                ColumnarValue::Array(_) => unreachable!("checked scalar uniform arguments"),
            })
            .collect::<Result<Vec<_>>>()?;
        let rows = args.number_rows;
        if output_type == DataType::Null || scalar_values[..2].iter().any(|value| value.is_null()) {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_null_array(&output_type, rows),
            ));
        }

        let min = scalar_as_f64(scalar_values[0])?.ok_or_else(|| {
            DataFusionError::Internal("non-null uniform minimum converted to NULL".into())
        })?;
        let max = scalar_as_f64(scalar_values[1])?.ok_or_else(|| {
            DataFusionError::Internal("non-null uniform maximum converted to NULL".into())
        })?;
        let seed = if scalar_values.len() == 3 {
            scalar_as_i64(scalar_values[2])?.unwrap_or(0)
        } else {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos() as i64
        };

        let mut rng = SparkXorShiftRandom::new(seed);
        let values = (0..rows)
            .map(|_| min + (max - min) * rng.next_double())
            .collect::<Vec<_>>();
        let doubles: ArrayRef = Arc::new(Float64Array::from(values));
        Ok(ColumnarValue::Array(cast(&doubles, &output_type)?))
    }
}

fn is_numeric_or_null(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
            | DataType::Null
    )
}

fn common_numeric_type(left: &DataType, right: &DataType) -> Result<DataType> {
    use DataType::*;
    match (left, right) {
        (Null, Null) => return Ok(Null),
        (Null, other) | (other, Null) => return Ok(other.clone()),
        _ => {}
    }
    let integral_rank = |data_type: &DataType| match data_type {
        Int8 => Some(0),
        Int16 => Some(1),
        Int32 => Some(2),
        Int64 => Some(3),
        _ => None,
    };
    if let (Some(left_rank), Some(right_rank)) = (integral_rank(left), integral_rank(right)) {
        return Ok(match left_rank.max(right_rank) {
            0 => Int8,
            1 => Int16,
            2 => Int32,
            _ => Int64,
        });
    }
    if left == &Float64 || right == &Float64 {
        return Ok(Float64);
    }
    if left == &Float32 || right == &Float32 {
        return Ok(Float32);
    }
    match (left, right) {
        (Null, Null) => Ok(Null),
        (Null, other) | (other, Null) => Ok(other.clone()),
        (Decimal128(lp, ls), Decimal128(rp, rs)) => {
            // Catalyst returns the wider declared DecimalType, rather than
            // synthesizing a new precision/scale for this expression.
            if lp >= rp && ls >= rs {
                Ok(Decimal128(*lp, *ls))
            } else {
                Ok(Decimal128(*rp, *rs))
            }
        }
        (Decimal128(p, s), _) | (_, Decimal128(p, s)) => Ok(Decimal128(*p, *s)),
        _ => Err(DataFusionError::Plan(format!(
            "uniform bounds must be supported numeric types, got {left} and {right}"
        ))),
    }
}

fn scalar_as_f64(value: &ScalarValue) -> Result<Option<f64>> {
    let array = value.to_array_of_size(1)?;
    let array = cast(&array, &DataType::Float64)?;
    let values = array
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| DataFusionError::Internal("uniform bound cast was not Float64".into()))?;
    Ok((!values.is_null(0)).then(|| values.value(0)))
}

fn scalar_as_i64(value: &ScalarValue) -> Result<Option<i64>> {
    match value {
        ScalarValue::Int32(value) => Ok(value.map(i64::from)),
        ScalarValue::Int64(value) => Ok(*value),
        ScalarValue::Null => Ok(Some(0)),
        _ => Err(DataFusionError::Plan(format!(
            "uniform seed must be INT or BIGINT, got {}",
            value.data_type()
        ))),
    }
}

/// Spark `XORShiftRandom` on a single partition (`seed + partitionIndex`).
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
