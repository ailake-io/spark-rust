//! Spark's `count_min_sketch(col, eps, confidence, seed)`, byte-compatible
//! with `org.apache.spark.util.sketch.CountMinSketchImpl` (same hashing,
//! `java.util.Random` hash seeds and big-endian serialisation).

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type};
use datafusion::common::{DataFusionError, Result, ScalarValue, exec_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{Accumulator, AggregateUDFImpl, Signature, Volatility};

const PRIME_MODULUS: i64 = (1 << 31) - 1;
/// Bound on depth * width so a tiny eps cannot allocate unbounded memory.
const MAX_CELLS: i64 = 1 << 24;

#[derive(Clone, Debug, PartialEq)]
struct CountMin {
    depth: i32,
    width: i32,
    total: i64,
    hash_a: Vec<i64>,
    table: Vec<i64>,
}

/// `java.util.Random`, enough for `nextInt(bound)`.
struct JavaRandom(i64);

impl JavaRandom {
    fn new(seed: i64) -> Self {
        Self((seed ^ 0x5DEE_CE66D) & ((1 << 48) - 1))
    }

    fn next(&mut self, bits: u32) -> i32 {
        self.0 = (self.0.wrapping_mul(0x5DEE_CE66D).wrapping_add(0xB)) & ((1 << 48) - 1);
        (self.0 >> (48 - bits)) as i32
    }

    fn next_int(&mut self, bound: i32) -> i32 {
        if bound & bound.wrapping_neg() == bound {
            return ((i64::from(bound) * i64::from(self.next(31))) >> 31) as i32;
        }
        loop {
            let bits = self.next(31);
            let value = bits % bound;
            if bits.wrapping_sub(value).wrapping_add(bound - 1) >= 0 {
                return value;
            }
        }
    }
}

/// Spark's `Murmur3_x86_32.hashUnsafeBytes` (tail bytes are mixed one by one).
fn murmur3_bytes(bytes: &[u8], seed: i32) -> i32 {
    fn mix_k1(k1: i32) -> i32 {
        k1.wrapping_mul(0xcc9e_2d51_u32 as i32)
            .rotate_left(15)
            .wrapping_mul(0x1b87_3593)
    }
    fn mix_h1(h1: i32, k1: i32) -> i32 {
        (h1 ^ k1)
            .rotate_left(13)
            .wrapping_mul(5)
            .wrapping_add(0xe654_6b64_u32 as i32)
    }
    let aligned = bytes.len() - bytes.len() % 4;
    let mut h1 = seed;
    for chunk in bytes[..aligned].chunks_exact(4) {
        h1 = mix_h1(
            h1,
            mix_k1(i32::from_le_bytes(chunk.try_into().expect("4-byte chunk"))),
        );
    }
    for byte in &bytes[aligned..] {
        h1 = mix_h1(h1, mix_k1(i32::from(*byte as i8)));
    }
    let mut h1 = h1 ^ bytes.len() as i32;
    h1 ^= ((h1 as u32) >> 16) as i32;
    h1 = h1.wrapping_mul(0x85eb_ca6b_u32 as i32);
    h1 ^= ((h1 as u32) >> 13) as i32;
    h1 = h1.wrapping_mul(0xc2b2_ae35_u32 as i32);
    h1 ^ ((h1 as u32) >> 16) as i32
}

impl CountMin {
    fn new(eps: f64, confidence: f64, seed: i32) -> Result<Self> {
        if eps.is_nan() || eps <= 0.0 {
            return exec_err!("Relative error must be positive (current value is {eps})");
        }
        if !(confidence > 0.0 && confidence < 1.0) {
            return exec_err!(
                "Confidence must be within range (0.0, 1.0) (current value is {confidence})"
            );
        }
        let width = (2.0 / eps).ceil();
        let depth = (-(1.0 - confidence).ln() / 2_f64.ln()).ceil();
        if width * depth > MAX_CELLS as f64 {
            return exec_err!(
                "count_min_sketch needs {} cells; the local limit is {MAX_CELLS}",
                width * depth
            );
        }
        let (width, depth) = (width as i32, depth as i32);
        let mut random = JavaRandom::new(i64::from(seed));
        let hash_a = (0..depth)
            .map(|_| i64::from(random.next_int(i32::MAX)))
            .collect();
        Ok(Self {
            depth,
            width,
            total: 0,
            hash_a,
            table: vec![0; (depth * width) as usize],
        })
    }

    fn add_long(&mut self, item: i64) {
        for row in 0..self.depth as usize {
            let mut hash = self.hash_a[row].wrapping_mul(item);
            hash = hash.wrapping_add(((hash as u64) >> 32) as i64);
            hash &= PRIME_MODULUS;
            let bucket = (hash as i32) % self.width;
            self.table[row * self.width as usize + bucket as usize] += 1;
        }
        self.total += 1;
    }

    fn add_bytes(&mut self, item: &[u8]) {
        let hash1 = murmur3_bytes(item, 0);
        let hash2 = murmur3_bytes(item, hash1);
        for row in 0..self.depth {
            let bucket = (hash1.wrapping_add(row.wrapping_mul(hash2)) % self.width).abs();
            self.table[(row * self.width + bucket) as usize] += 1;
        }
        self.total += 1;
    }

    fn merge(&mut self, other: &Self) -> Result<()> {
        if self.depth != other.depth || self.width != other.width || self.hash_a != other.hash_a {
            return exec_err!("Cannot merge count-min sketches with different parameters");
        }
        for (cell, other) in self.table.iter_mut().zip(&other.table) {
            *cell += other;
        }
        self.total += other.total;
        Ok(())
    }

    fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(20 + 8 * (self.hash_a.len() + self.table.len()));
        bytes.extend_from_slice(&1_i32.to_be_bytes());
        bytes.extend_from_slice(&self.total.to_be_bytes());
        bytes.extend_from_slice(&self.depth.to_be_bytes());
        bytes.extend_from_slice(&self.width.to_be_bytes());
        for value in self.hash_a.iter().chain(&self.table) {
            bytes.extend_from_slice(&value.to_be_bytes());
        }
        bytes
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let invalid = || DataFusionError::Execution("invalid count-min sketch state".into());
        let int = |at: usize| -> Result<i32> {
            Ok(i32::from_be_bytes(
                bytes
                    .get(at..at + 4)
                    .ok_or_else(invalid)?
                    .try_into()
                    .map_err(|_| invalid())?,
            ))
        };
        let long = |at: usize| -> Result<i64> {
            Ok(i64::from_be_bytes(
                bytes
                    .get(at..at + 8)
                    .ok_or_else(invalid)?
                    .try_into()
                    .map_err(|_| invalid())?,
            ))
        };
        let (total, depth, width) = (long(4)?, int(12)?, int(16)?);
        let cells = i64::from(depth) * i64::from(width);
        if int(0)? != 1 || depth < 0 || width <= 0 || cells > MAX_CELLS {
            return Err(invalid());
        }
        let longs = (0..(i64::from(depth) + cells) as usize)
            .map(|index| long(20 + index * 8))
            .collect::<Result<Vec<_>>>()?;
        let (hash_a, table) = longs.split_at(depth as usize);
        Ok(Self {
            depth,
            width,
            total,
            hash_a: hash_a.to_vec(),
            table: table.to_vec(),
        })
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct CountMinSketchFunction {
    signature: Signature,
}

impl CountMinSketchFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(4, Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for CountMinSketchFunction {
    fn name(&self) -> &str {
        "count_min_sketch"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        // Must not error: an Err here breaks planning of unrelated functions.
        // Unsupported inputs are rejected by the accumulator instead.
        Ok(DataType::Binary)
    }

    // Spark's sketch is never NULL (an empty sketch for no rows).
    fn return_field(&self, _arg_fields: &[FieldRef]) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Binary, false)))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format!("{}_sketch", args.name),
            DataType::Binary,
            true,
        ))])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let empty = datafusion::arrow::array::RecordBatch::new_empty(Arc::new(args.schema.clone()));
        let literal = |index: usize| -> Result<ScalarValue> {
            let expr = args.exprs.get(index).ok_or_else(|| {
                DataFusionError::Plan("count_min_sketch expects four arguments".into())
            })?;
            match expr.evaluate(&empty)? {
                datafusion::logical_expr::ColumnarValue::Scalar(value) => Ok(value),
                datafusion::logical_expr::ColumnarValue::Array(_) => Err(DataFusionError::Plan(
                    "count_min_sketch eps, confidence and seed must be constants".into(),
                )),
            }
        };
        let number = |index: usize| -> Result<f64> {
            match literal(index)?.cast_to(&DataType::Float64)? {
                ScalarValue::Float64(Some(value)) => Ok(value),
                _ => exec_err!("count_min_sketch parameters must be non-NULL"),
            }
        };
        let seed = match literal(3)?.cast_to(&DataType::Int32)? {
            ScalarValue::Int32(Some(seed)) => seed,
            _ => return exec_err!("count_min_sketch seed must be non-NULL"),
        };
        Ok(Box::new(CountMinAccumulator(CountMin::new(
            number(1)?,
            number(2)?,
            seed,
        )?)))
    }
}

#[derive(Debug)]
struct CountMinAccumulator(CountMin);

impl Accumulator for CountMinAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let sketch = &mut self.0;
        let input = &values[0];
        if input.data_type() == &DataType::Null {
            return Ok(());
        }
        let supported = input.data_type().is_integer()
            || matches!(
                input.data_type(),
                DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Utf8View
                    | DataType::Binary
                    | DataType::LargeBinary
                    | DataType::BinaryView
            );
        if !supported {
            return exec_err!(
                "count_min_sketch does not support {} input",
                input.data_type()
            );
        }
        if input.data_type().is_integer() {
            for value in cast(input, &DataType::Int64)?
                .as_primitive::<Int64Type>()
                .iter()
                .flatten()
            {
                sketch.add_long(value);
            }
        } else {
            let bytes = match input.data_type() {
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                    cast(input, &DataType::Binary)?
                }
                _ => cast(&cast(input, &DataType::Utf8)?, &DataType::Binary)?,
            };
            for value in bytes.as_binary::<i32>().iter().flatten() {
                sketch.add_bytes(value);
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for bytes in states[0].as_binary::<i32>().iter().flatten() {
            self.0.merge(&CountMin::decode(bytes)?)?;
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Binary(Some(self.0.encode()))])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Binary(Some(self.0.encode())))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.0.table.len() * 8
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_spark_bytes() {
        let mut sketch = CountMin::new(0.5, 0.5, 1).unwrap();
        for item in [1, 2, 1] {
            sketch.add_long(item);
        }
        let hex = sketch
            .encode()
            .iter()
            .map(|b| format!("{b:02X}"))
            .collect::<String>();
        assert_eq!(
            hex,
            "0000000100000000000000030000000100000004000000005D8D6AB90000000000000000000000000000000200000000000000010000000000000000"
        );
        assert_eq!(CountMin::decode(&sketch.encode()).unwrap(), sketch);
    }
}
