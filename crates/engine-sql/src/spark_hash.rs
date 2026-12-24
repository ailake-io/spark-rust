//! Spark `hash(...)`: Murmur3 x86_32 with seed 42, folded over the arguments
//! like Catalyst's `Murmur3Hash`. Each value is hashed with the previous
//! result as seed; NULLs (and NULL array/map elements) leave it unchanged.
//! Byte sequences use Spark's `hashUnsafeBytes`, which mixes each trailing
//! byte on its own instead of the standard Murmur3 tail.

use std::sync::Arc;

use datafusion::arrow::array::{Array, Int32Array};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

const SEED: u32 = 42;

fn mix_k1(k1: u32) -> u32 {
    k1.wrapping_mul(0xcc9e_2d51)
        .rotate_left(15)
        .wrapping_mul(0x1b87_3593)
}

fn mix_h1(h1: u32, k1: u32) -> u32 {
    (h1 ^ k1)
        .rotate_left(13)
        .wrapping_mul(5)
        .wrapping_add(0xe654_6b64)
}

fn fmix(mut h1: u32, length: u32) -> u32 {
    h1 ^= length;
    h1 ^= h1 >> 16;
    h1 = h1.wrapping_mul(0x85eb_ca6b);
    h1 ^= h1 >> 13;
    h1 = h1.wrapping_mul(0xc2b2_ae35);
    h1 ^ (h1 >> 16)
}

fn hash_int(input: i32, seed: u32) -> u32 {
    fmix(mix_h1(seed, mix_k1(input as u32)), 4)
}

fn hash_long(input: i64, seed: u32) -> u32 {
    let low = input as u32;
    let high = (input as u64 >> 32) as u32;
    let h1 = mix_h1(seed, mix_k1(low));
    fmix(mix_h1(h1, mix_k1(high)), 8)
}

pub(crate) fn hash_bytes(bytes: &[u8], seed: u32) -> u32 {
    let aligned = bytes.len() - bytes.len() % 4;
    let mut h1 = seed;
    for chunk in bytes[..aligned].chunks_exact(4) {
        h1 = mix_h1(h1, mix_k1(u32::from_le_bytes(chunk.try_into().unwrap())));
    }
    for &byte in &bytes[aligned..] {
        // Java widens the signed byte to int.
        h1 = mix_h1(h1, mix_k1(i32::from(byte as i8) as u32));
    }
    fmix(h1, bytes.len() as u32)
}

/// `java.math.BigInteger.toByteArray`: minimal big-endian two's complement.
fn big_integer_bytes(value: i128) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let sign = if value < 0 { 0xff } else { 0x00 };
    let mut start = 0;
    while start < bytes.len() - 1
        && bytes[start] == sign
        && (bytes[start + 1] & 0x80 == sign & 0x80)
    {
        start += 1;
    }
    bytes[start..].to_vec()
}

pub(crate) fn hash_value(value: &ScalarValue, seed: u32) -> Result<u32> {
    if value.is_null() {
        return Ok(seed);
    }
    Ok(match value {
        ScalarValue::Boolean(Some(v)) => hash_int(i32::from(*v), seed),
        ScalarValue::Int8(Some(v)) => hash_int(i32::from(*v), seed),
        ScalarValue::Int16(Some(v)) => hash_int(i32::from(*v), seed),
        ScalarValue::Int32(Some(v)) | ScalarValue::Date32(Some(v)) => hash_int(*v, seed),
        ScalarValue::Int64(Some(v))
        | ScalarValue::TimestampMicrosecond(Some(v), _)
        | ScalarValue::Time64Microsecond(Some(v)) => hash_long(*v, seed),
        ScalarValue::Float32(Some(v)) => {
            let v = if *v == 0.0 { 0.0 } else { *v };
            let bits = if v.is_nan() { 0x7fc0_0000 } else { v.to_bits() };
            hash_int(bits as i32, seed)
        }
        ScalarValue::Float64(Some(v)) => {
            let v = if *v == 0.0 { 0.0 } else { *v };
            let bits = if v.is_nan() {
                0x7ff8_0000_0000_0000
            } else {
                v.to_bits()
            };
            hash_long(bits as i64, seed)
        }
        ScalarValue::Decimal128(Some(v), precision, _) => {
            if *precision <= 18 {
                hash_long(*v as i64, seed)
            } else {
                hash_bytes(&big_integer_bytes(*v), seed)
            }
        }
        ScalarValue::Utf8(Some(v))
        | ScalarValue::LargeUtf8(Some(v))
        | ScalarValue::Utf8View(Some(v)) => hash_bytes(v.as_bytes(), seed),
        ScalarValue::Binary(Some(v))
        | ScalarValue::LargeBinary(Some(v))
        | ScalarValue::BinaryView(Some(v))
        | ScalarValue::FixedSizeBinary(_, Some(v)) => hash_bytes(v, seed),
        ScalarValue::List(list) => hash_array(list.value(0), seed)?,
        ScalarValue::LargeList(list) => hash_array(list.value(0), seed)?,
        ScalarValue::FixedSizeList(list) => hash_array(list.value(0), seed)?,
        ScalarValue::Struct(fields) => {
            let mut hash = seed;
            for column in fields.columns() {
                hash = hash_value(&ScalarValue::try_from_array(column, 0)?, hash)?;
            }
            hash
        }
        other => return exec_err!("hash does not support {}", other.data_type()),
    })
}

/// Spark's `Murmur3Hash(columns, 42)` per row (NULLs keep the seed), as
/// `HashPartitioning` uses. Unsigned integers (DataFusion's grouping id)
/// hash as Spark's BIGINT `spark_grouping_id`.
pub(crate) fn hash_rows(columns: &[datafusion::arrow::array::ArrayRef]) -> Result<Vec<u32>> {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes as T;
    let rows = columns.first().map_or(0, |c| c.len());
    let mut hashes = vec![42_u32; rows];
    for column in columns {
        let each = |hashes: &mut [u32], f: &dyn Fn(usize, u32) -> u32| {
            for (row, hash) in hashes.iter_mut().enumerate() {
                if column.is_valid(row) {
                    *hash = f(row, *hash);
                }
            }
        };
        match column.data_type() {
            DataType::Int64 => {
                let a = column.as_primitive::<T::Int64Type>();
                each(&mut hashes, &|row, seed| hash_long(a.value(row), seed));
            }
            DataType::Int32 | DataType::Date32 => {
                let a = datafusion::arrow::compute::cast(column, &DataType::Int32)?;
                let a = a.as_primitive::<T::Int32Type>();
                each(&mut hashes, &|row, seed| hash_int(a.value(row), seed));
            }
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
                let a = datafusion::arrow::compute::cast(column, &DataType::Int64)?;
                let a = a.as_primitive::<T::Int64Type>();
                each(&mut hashes, &|row, seed| hash_long(a.value(row), seed));
            }
            DataType::Utf8 => {
                let a = column.as_string::<i32>();
                each(&mut hashes, &|row, seed| {
                    hash_bytes(a.value(row).as_bytes(), seed)
                });
            }
            DataType::Utf8View => {
                let a = column.as_string_view();
                each(&mut hashes, &|row, seed| {
                    hash_bytes(a.value(row).as_bytes(), seed)
                });
            }
            _ => {
                for (row, hash) in hashes.iter_mut().enumerate() {
                    *hash = hash_value(&ScalarValue::try_from_array(column, row)?, *hash)?;
                }
            }
        }
    }
    Ok(hashes)
}

fn hash_array(array: Arc<dyn Array>, seed: u32) -> Result<u32> {
    let mut hash = seed;
    for index in 0..array.len() {
        hash = hash_value(&ScalarValue::try_from_array(&array, index)?, hash)?;
    }
    Ok(hash)
}

fn contains_map(data_type: &DataType) -> bool {
    match data_type {
        DataType::Map(..) => true,
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            contains_map(field.data_type())
        }
        DataType::Struct(fields) => fields.iter().any(|field| contains_map(field.data_type())),
        _ => false,
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkHashFunction {
    signature: Signature,
}

impl SparkHashFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkHashFunction {
    fn name(&self) -> &str {
        "hash"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if arg_types.is_empty() {
            return plan_err!("hash requires at least one argument");
        }
        if arg_types.iter().any(contains_map) {
            return plan_err!(
                "[DATATYPE_MISMATCH.HASH_MAP_TYPE] Input to the function `hash` cannot contain elements of the \"MAP\" type"
            );
        }
        Ok(DataType::Int32)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let hashes = (0..args.number_rows)
            .map(|row| {
                let mut hash = SEED;
                for array in &arrays {
                    hash = hash_value(&ScalarValue::try_from_array(array, row)?, hash)?;
                }
                Ok(hash as i32)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(ColumnarValue::Array(Arc::new(Int32Array::from(hashes))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn big_integer_bytes_match_java() {
        assert_eq!(big_integer_bytes(0), [0]);
        assert_eq!(big_integer_bytes(127), [0x7f]);
        assert_eq!(big_integer_bytes(128), [0x00, 0x80]);
        assert_eq!(big_integer_bytes(-1), [0xff]);
        assert_eq!(big_integer_bytes(-128), [0x80]);
        assert_eq!(big_integer_bytes(-129), [0xff, 0x7f]);
    }
}
