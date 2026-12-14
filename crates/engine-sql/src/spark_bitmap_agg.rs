//! Spark's fixed-size bitmap aggregates: `bitmap_construct_agg`,
//! `bitmap_or_agg` and `bitmap_and_agg`. A bitmap is 4096 bytes (32768 bits),
//! bit `n` at byte `n / 8`, mask `1 << (n % 8)`, exactly as Spark stores it.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{Result, ScalarValue, exec_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{Accumulator, AggregateUDFImpl, Signature, Volatility};

const BITMAP_BYTES: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum BitmapAgg {
    Construct,
    Or,
    And,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct BitmapAggFunction {
    kind: BitmapAgg,
    signature: Signature,
}

impl BitmapAggFunction {
    pub(crate) fn new(kind: BitmapAgg) -> Self {
        Self {
            kind,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for BitmapAggFunction {
    fn name(&self) -> &str {
        match self.kind {
            BitmapAgg::Construct => "bitmap_construct_agg",
            BitmapAgg::Or => "bitmap_or_agg",
            BitmapAgg::And => "bitmap_and_agg",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        // Must not error: an Err here breaks planning of unrelated functions.
        Ok(DataType::Binary)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format!("{}_bitmap", args.name),
            DataType::Binary,
            true,
        ))])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if self.kind == BitmapAgg::Construct {
            let data_type = args.exprs[0].data_type(args.schema)?;
            // Spark casts numbers and strings to BIGINT but rejects BOOLEAN etc.
            let castable = data_type.is_numeric()
                || matches!(
                    data_type,
                    DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                );
            if !castable {
                return datafusion::common::plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] {} requires a numeric input, got {data_type}",
                    self.name()
                );
            }
        } else {
            binary_input(&args, self.name())?;
        }
        let fill = if self.kind == BitmapAgg::And { 0xFF } else { 0 };
        Ok(Box::new(BitmapAccumulator {
            kind: self.kind,
            bitmap: vec![fill; BITMAP_BYTES],
        }))
    }
}

/// Spark rejects these inputs at analysis; the check runs when the
/// accumulator is built so `return_type` stays infallible.
fn binary_input(args: &AccumulatorArgs, name: &str) -> Result<()> {
    let data_type = args.exprs[0].data_type(args.schema)?;
    if matches!(
        data_type,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::Null
    ) {
        Ok(())
    } else {
        datafusion::common::plan_err!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] {name} requires BINARY input, got {data_type}"
        )
    }
}

#[derive(Debug)]
struct BitmapAccumulator {
    kind: BitmapAgg,
    bitmap: Vec<u8>,
}

impl BitmapAccumulator {
    /// OR or AND one input bitmap in. For AND, bytes past a short input are
    /// cleared, as Spark does.
    fn merge(&mut self, input: &[u8], and: bool) {
        for (index, byte) in self.bitmap.iter_mut().enumerate() {
            let other = input.get(index).copied().unwrap_or(0);
            if and {
                *byte &= other;
            } else {
                *byte |= other;
            }
        }
    }

    fn merge_binary(&mut self, array: &ArrayRef, and: bool) -> Result<()> {
        if array.data_type() == &DataType::Null {
            return Ok(());
        }
        let array = cast(array, &DataType::Binary)?;
        for value in array.as_binary::<i32>().iter().flatten() {
            self.merge(value, and);
        }
        Ok(())
    }
}

impl Accumulator for BitmapAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        match self.kind {
            BitmapAgg::Construct => {
                if values[0].data_type() == &DataType::Null {
                    return Ok(());
                }
                let positions = cast(&values[0], &DataType::Int64)?;
                let positions = positions.as_primitive::<datafusion::arrow::datatypes::Int64Type>();
                for position in positions.iter().flatten() {
                    let Some(bit) = usize::try_from(position)
                        .ok()
                        .filter(|bit| *bit < BITMAP_BYTES * 8)
                    else {
                        return exec_err!(
                            "[INVALID_BITMAP_POSITION] The 0-indexed bitmap position {position} is out of bounds. The bitmap has {} bits ({BITMAP_BYTES} bytes).",
                            BITMAP_BYTES * 8
                        );
                    };
                    self.bitmap[bit / 8] |= 1 << (bit % 8);
                }
                Ok(())
            }
            BitmapAgg::Or => self.merge_binary(&values[0], false),
            BitmapAgg::And => self.merge_binary(&values[0], true),
        }
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.merge_binary(&states[0], self.kind == BitmapAgg::And)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Binary(Some(self.bitmap.clone())))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.bitmap.capacity()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{BinaryArray, Int32Array};

    fn run(kind: BitmapAgg, input: ArrayRef) -> Vec<u8> {
        let mut accumulator = BitmapAccumulator {
            kind,
            bitmap: vec![if kind == BitmapAgg::And { 0xFF } else { 0 }; BITMAP_BYTES],
        };
        accumulator.update_batch(&[input]).unwrap();
        let ScalarValue::Binary(Some(bytes)) = accumulator.evaluate().unwrap() else {
            unreachable!()
        };
        bytes
    }

    #[test]
    fn matches_spark_examples() {
        // Spark 4.3: 070000, 300000, 700000 (first three bytes, hex).
        let bits = run(
            BitmapAgg::Construct,
            Arc::new(Int32Array::from(vec![0, 1, 2])),
        );
        assert_eq!(&bits[..3], &[0x07, 0, 0]);
        let and = run(
            BitmapAgg::And,
            Arc::new(BinaryArray::from(vec![&[0xF0u8][..], &[0x70], &[0x30]])),
        );
        assert_eq!(&and[..3], &[0x30, 0, 0]);
        let or = run(
            BitmapAgg::Or,
            Arc::new(BinaryArray::from(vec![&[0x10u8][..], &[0x20], &[0x40]])),
        );
        assert_eq!(&or[..3], &[0x70, 0, 0]);
    }
}
