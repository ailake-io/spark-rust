//! Spark's `kll_*` quantile sketch functions (bigint, float and double).
//!
//! A small KLL sketch: level `i` holds items of weight `2^i`; when a level
//! exceeds `k` items it is sorted and every other item moves up one level.
//! Exact while fewer than `k` items were added. ponytail: the binary is not
//! Apache DataSketches' format (no interop with real Spark sketches), and
//! bigint values are held as f64 (exact up to 2^53).

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type};
use datafusion::common::{DataFusionError, Result, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum ItemType {
    Bigint,
    Float,
    Double,
}

impl ItemType {
    fn suffix(self) -> &'static str {
        match self {
            Self::Bigint => "bigint",
            Self::Float => "float",
            Self::Double => "double",
        }
    }

    fn data_type(self) -> DataType {
        match self {
            Self::Bigint => DataType::Int64,
            Self::Float => DataType::Float32,
            Self::Double => DataType::Float64,
        }
    }

    fn tag(self) -> u8 {
        self as u8
    }
}

const DEFAULT_K: u16 = 200;

fn corrupt() -> DataFusionError {
    DataFusionError::Execution("[KLL_SKETCH_INVALID] the input is not a valid KLL sketch".into())
}

#[derive(Clone, Debug, PartialEq)]
struct Kll {
    item: ItemType,
    k: u16,
    n: u64,
    levels: Vec<Vec<f64>>,
    /// Alternates which half survives a compaction (deterministic).
    flip: bool,
}

impl Kll {
    fn new(item: ItemType, k: i64) -> Result<Self> {
        let Ok(k) = u16::try_from(k) else {
            return exec_err!("[KLL_INVALID_K] k must be between 8 and 65535, got {k}");
        };
        if k < 8 {
            return exec_err!("[KLL_INVALID_K] k must be between 8 and 65535, got {k}");
        }
        Ok(Self {
            item,
            k,
            n: 0,
            levels: vec![Vec::new()],
            flip: false,
        })
    }

    fn update(&mut self, value: f64) {
        if value.is_nan() {
            return;
        }
        self.n += 1;
        self.levels[0].push(value);
        self.compact();
    }

    fn compact(&mut self) {
        let mut level = 0;
        while level < self.levels.len() {
            if self.levels[level].len() > usize::from(self.k) {
                let mut items = std::mem::take(&mut self.levels[level]);
                items.sort_by(f64::total_cmp);
                // An odd item stays at this level so total weight is conserved.
                if items.len() % 2 == 1 {
                    self.levels[level].push(items.pop().expect("odd length is non-empty"));
                }
                let offset = usize::from(self.flip);
                self.flip = !self.flip;
                let promoted = items
                    .into_iter()
                    .skip(offset)
                    .step_by(2)
                    .collect::<Vec<_>>();
                if level + 1 == self.levels.len() {
                    self.levels.push(Vec::new());
                }
                self.levels[level + 1].extend(promoted);
            }
            level += 1;
        }
    }

    fn merge(&mut self, other: &Self) {
        self.n += other.n;
        self.k = self.k.min(other.k);
        for (level, items) in other.levels.iter().enumerate() {
            if level == self.levels.len() {
                self.levels.push(Vec::new());
            }
            self.levels[level].extend_from_slice(items);
        }
        self.compact();
    }

    fn weighted(&self) -> Vec<(f64, u64)> {
        let mut items = self
            .levels
            .iter()
            .enumerate()
            .flat_map(|(level, items)| items.iter().map(move |item| (*item, 1_u64 << level)))
            .collect::<Vec<_>>();
        items.sort_by(|left, right| left.0.total_cmp(&right.0));
        items
    }

    /// Inclusive quantile: smallest item whose normalised rank is >= `rank`.
    fn quantile(&self, rank: f64) -> Result<Option<f64>> {
        if !(0.0..=1.0).contains(&rank) {
            return exec_err!(
                "[KLL_INVALID_QUANTILE_RANK] rank must be between 0 and 1, got {rank}"
            );
        }
        let items = self.weighted();
        let total = items.iter().map(|(_, weight)| *weight).sum::<u64>();
        if total == 0 {
            return Ok(None);
        }
        let target = (rank * total as f64).ceil().max(1.0) as u64;
        let mut cumulative = 0;
        for (item, weight) in &items {
            cumulative += weight;
            if cumulative >= target {
                return Ok(Some(*item));
            }
        }
        Ok(items.last().map(|(item, _)| *item))
    }

    /// Inclusive rank: weight of items `<= value` over the total weight.
    fn rank(&self, value: f64) -> Option<f64> {
        let items = self.weighted();
        let total = items.iter().map(|(_, weight)| *weight).sum::<u64>();
        (total > 0).then(|| {
            items
                .iter()
                .filter(|(item, _)| *item <= value)
                .map(|(_, w)| *w)
                .sum::<u64>() as f64
                / total as f64
        })
    }

    fn describe(&self) -> String {
        let retained = self.levels.iter().map(Vec::len).sum::<usize>();
        let items = self.weighted();
        let (min, max) = (items.first().map(|i| i.0), items.last().map(|i| i.0));
        format!(
            "### KLL sketch summary:\n   K              : {}\n   N              : {}\n   Levels         : {}\n   Retained items : {}\n   Estimation mode: {}\n   Min item       : {}\n   Max item       : {}\n### End sketch summary\n",
            self.k,
            self.n,
            self.levels.len(),
            retained,
            self.levels.len() > 1,
            min.map_or("NaN".into(), |v| self.format(v)),
            max.map_or("NaN".into(), |v| self.format(v)),
        )
    }

    fn format(&self, value: f64) -> String {
        match self.item {
            ItemType::Bigint => (value as i64).to_string(),
            _ => value.to_string(),
        }
    }

    fn encode(&self) -> Vec<u8> {
        let mut bytes = vec![b'L', self.item.tag(), u8::from(self.flip)];
        bytes.extend_from_slice(&self.k.to_le_bytes());
        bytes.extend_from_slice(&self.n.to_le_bytes());
        bytes.push(self.levels.len() as u8);
        for level in &self.levels {
            bytes.extend_from_slice(&(level.len() as u32).to_le_bytes());
            for item in level {
                bytes.extend_from_slice(&item.to_le_bytes());
            }
        }
        bytes
    }

    fn decode(bytes: &[u8], item: ItemType) -> Result<Self> {
        let take = |range: std::ops::Range<usize>| bytes.get(range).ok_or_else(corrupt);
        let header = take(0..14)?;
        if header[0] != b'L' || header[1] != item.tag() {
            return Err(corrupt());
        }
        let k = u16::from_le_bytes([header[3], header[4]]);
        let n = u64::from_le_bytes(header[5..13].try_into().map_err(|_| corrupt())?);
        let mut sketch = Self::new(item, i64::from(k))?;
        sketch.n = n;
        sketch.flip = header[2] != 0;
        sketch.levels.clear();
        let mut offset = 14;
        for _ in 0..header[13] {
            let count = u32::from_le_bytes(
                take(offset..offset + 4)?
                    .try_into()
                    .map_err(|_| corrupt())?,
            ) as usize;
            offset += 4;
            let end = offset
                .checked_add(count.checked_mul(8).ok_or_else(corrupt)?)
                .ok_or_else(corrupt)?;
            let level = take(offset..end)?
                .chunks_exact(8)
                .map(|chunk| f64::from_le_bytes(chunk.try_into().expect("8-byte chunk")))
                .collect();
            sketch.levels.push(level);
            offset = end;
        }
        if offset != bytes.len() || sketch.levels.is_empty() {
            return Err(corrupt());
        }
        Ok(sketch)
    }
}

fn values_f64(array: &ArrayRef) -> Result<Vec<Option<f64>>> {
    if array.data_type() == &DataType::Null {
        return Ok(vec![None; array.len()]);
    }
    Ok(cast(array, &DataType::Float64)?
        .as_primitive::<Float64Type>()
        .iter()
        .collect())
}

fn binary_rows(array: &ArrayRef) -> Result<Vec<Option<Vec<u8>>>> {
    if array.data_type() == &DataType::Null {
        return Ok(vec![None; array.len()]);
    }
    Ok(cast(array, &DataType::Binary)?
        .as_binary::<i32>()
        .iter()
        .map(|v| v.map(<[u8]>::to_vec))
        .collect())
}

fn k_arg(values: &[ArrayRef]) -> Result<i64> {
    match values.get(1).filter(|array| !array.is_empty()) {
        None => Ok(i64::from(DEFAULT_K)),
        Some(array) => match ScalarValue::try_from_array(array, 0)?.cast_to(&DataType::Int64)? {
            ScalarValue::Int64(Some(k)) => Ok(k),
            _ => Ok(i64::from(DEFAULT_K)),
        },
    }
}

// ---------------------------------------------------------------------------
// Aggregates: kll_sketch_agg_* and kll_merge_agg_*
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct KllAggFunction {
    name: String,
    item: ItemType,
    merge: bool,
    signature: Signature,
}

impl AggregateUDFImpl for KllAggFunction {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        if args.is_empty() || args.len() > 2 {
            return plan_err!("{} expects one or two arguments", self.name);
        }
        Ok(DataType::Binary)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format!("{}_sketch", args.name),
            DataType::Binary,
            true,
        ))])
    }

    fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(KllAccumulator {
            item: self.item,
            merge: self.merge,
            sketch: None,
        }))
    }
}

#[derive(Debug)]
struct KllAccumulator {
    item: ItemType,
    merge: bool,
    sketch: Option<Kll>,
}

impl KllAccumulator {
    fn absorb(&mut self, other: Kll) {
        match self.sketch.as_mut() {
            Some(sketch) => sketch.merge(&other),
            None => self.sketch = Some(other),
        }
    }
}

impl Accumulator for KllAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if self.merge {
            for bytes in binary_rows(&values[0])?.into_iter().flatten() {
                self.absorb(Kll::decode(&bytes, self.item)?);
            }
            return Ok(());
        }
        if self.sketch.is_none() {
            self.sketch = Some(Kll::new(self.item, k_arg(values)?)?);
        }
        let sketch = self.sketch.as_mut().expect("initialised above");
        for value in values_f64(&values[0])?.into_iter().flatten() {
            sketch.update(value);
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for bytes in binary_rows(&states[0])?.into_iter().flatten() {
            self.absorb(Kll::decode(&bytes, self.item)?);
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Binary(
            self.sketch.as_ref().map(Kll::encode),
        )])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let sketch = match &self.sketch {
            Some(sketch) => sketch.clone(),
            None => Kll::new(self.item, i64::from(DEFAULT_K))?,
        };
        Ok(ScalarValue::Binary(Some(sketch.encode())))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self
                .sketch
                .as_ref()
                .map_or(0, |s| s.levels.iter().map(Vec::len).sum::<usize>() * 8)
    }
}

// ---------------------------------------------------------------------------
// Scalar functions
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum KllOp {
    GetN,
    Quantile,
    Rank,
    Merge,
    ToString,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct KllScalarFunction {
    name: String,
    item: ItemType,
    op: KllOp,
    signature: Signature,
}

impl ScalarUDFImpl for KllScalarFunction {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(match self.op {
            KllOp::GetN => DataType::Int64,
            KllOp::Quantile => self.item.data_type(),
            KllOp::Rank => DataType::Float64,
            KllOp::Merge => DataType::Binary,
            KllOp::ToString => DataType::Utf8,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let sketches = binary_rows(&arrays[0])?
            .into_iter()
            .map(|bytes| {
                bytes
                    .map(|bytes| Kll::decode(&bytes, self.item))
                    .transpose()
            })
            .collect::<Result<Vec<_>>>()?;
        let result: ArrayRef = match self.op {
            KllOp::GetN => Arc::new(datafusion::arrow::array::Int64Array::from(
                sketches
                    .iter()
                    .map(|s| s.as_ref().map(|s| s.n as i64))
                    .collect::<Vec<_>>(),
            )),
            KllOp::ToString => Arc::new(datafusion::arrow::array::StringArray::from(
                sketches
                    .iter()
                    .map(|s| s.as_ref().map(Kll::describe))
                    .collect::<Vec<_>>(),
            )),
            KllOp::Merge => {
                let others = binary_rows(&arrays[1])?;
                let merged = sketches
                    .iter()
                    .zip(others)
                    .map(|(left, right)| match (left, right) {
                        (Some(left), Some(right)) => {
                            let mut merged = left.clone();
                            merged.merge(&Kll::decode(&right, self.item)?);
                            Ok(Some(merged.encode()))
                        }
                        _ => Ok(None),
                    })
                    .collect::<Result<Vec<_>>>()?;
                Arc::new(BinaryArray::from_iter(merged))
            }
            KllOp::Quantile | KllOp::Rank => {
                let points = values_f64(&arrays[1])?;
                let values = sketches
                    .iter()
                    .zip(points)
                    .map(|(sketch, point)| match (sketch, point) {
                        (Some(sketch), Some(point)) if self.op == KllOp::Quantile => {
                            sketch.quantile(point)
                        }
                        (Some(sketch), Some(point)) => Ok(sketch.rank(point)),
                        _ => Ok(None),
                    })
                    .collect::<Result<Vec<_>>>()?;
                let doubles: ArrayRef =
                    Arc::new(datafusion::arrow::array::Float64Array::from(values));
                cast(&doubles, &self.return_type(&[])?)?
            }
        };
        let scalar = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        Ok(if scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&result, 0)?)
        } else {
            ColumnarValue::Array(result)
        })
    }
}

pub(crate) fn aggregate_functions() -> Vec<KllAggFunction> {
    [ItemType::Bigint, ItemType::Float, ItemType::Double]
        .into_iter()
        .flat_map(|item| {
            [false, true].map(|merge| KllAggFunction {
                name: format!(
                    "kll_{}_agg_{}",
                    if merge { "merge" } else { "sketch" },
                    item.suffix()
                ),
                item,
                merge,
                signature: Signature::variadic_any(Volatility::Immutable),
            })
        })
        .collect()
}

pub(crate) fn scalar_functions() -> Vec<KllScalarFunction> {
    let ops = [
        ("get_n", KllOp::GetN),
        ("get_quantile", KllOp::Quantile),
        ("get_rank", KllOp::Rank),
        ("merge", KllOp::Merge),
        ("to_string", KllOp::ToString),
    ];
    [ItemType::Bigint, ItemType::Float, ItemType::Double]
        .into_iter()
        .flat_map(|item| {
            ops.map(|(name, op)| KllScalarFunction {
                name: format!("kll_sketch_{name}_{}", item.suffix()),
                item,
                op,
                signature: Signature::variadic_any(Volatility::Immutable),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_small_and_close_large() {
        let mut sketch = Kll::new(ItemType::Double, 200).unwrap();
        for value in 1..=5 {
            sketch.update(f64::from(value));
        }
        assert_eq!(sketch.quantile(0.5).unwrap(), Some(3.0));
        assert_eq!(sketch.rank(3.0), Some(0.6));
        assert_eq!(
            Kll::decode(&sketch.encode(), ItemType::Double).unwrap(),
            sketch
        );

        let mut big = Kll::new(ItemType::Double, 200).unwrap();
        for value in 0..100_000 {
            big.update(f64::from(value));
        }
        assert_eq!(big.n, 100_000);
        let median = big.quantile(0.5).unwrap().unwrap();
        assert!((median - 50_000.0).abs() < 3_000.0, "median {median}");
        let weight = big.weighted().iter().map(|(_, w)| *w).sum::<u64>();
        assert_eq!(weight, 100_000);
    }
}
