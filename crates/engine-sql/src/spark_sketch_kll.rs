//! Spark's `kll_*` quantile sketch functions (bigint, float and double).
//!
//! A small KLL sketch: level `i` holds items of weight `2^i`; when a level
//! exceeds `k` items it is sorted and every other item moves up one level.
//! Exact while fewer than `k` items were added. The binary format is
//! Apache DataSketches' compact KLL format (family 15), interoperable
//! with real Spark sketches; bigint values are held as f64 internally
//! (exact up to 2^53).
//!
//! Byte-identical compacted output versus a Spark-produced sketch is
//! unattainable in principle: DataSketches 6.2 compacts through a
//! static, unseeded `java.util.Random` (`KllSketch.random`, no seedable
//! constructor in the public API), so even two DS runs over the same
//! input serialize differently. Exact-mode sketches (no compaction)
//! are byte-identical; compacted ones match on format and estimate
//! quality, which is the parity level Spark itself can rely on.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type};
use datafusion::common::{DataFusionError, Result, ScalarValue, exec_err};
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

    #[allow(dead_code)]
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

fn item_size(item: ItemType) -> usize {
    match item {
        ItemType::Float => 4,
        ItemType::Bigint | ItemType::Double => 8,
    }
}

fn encode_item(item: ItemType, value: f64, out: &mut Vec<u8>) {
    match item {
        ItemType::Bigint => out.extend_from_slice(&(value as i64).to_le_bytes()),
        ItemType::Float => out.extend_from_slice(&(value as f32).to_le_bytes()),
        ItemType::Double => out.extend_from_slice(&value.to_le_bytes()),
    }
}

fn decode_item(item: ItemType, bytes: &[u8]) -> f64 {
    match item {
        ItemType::Bigint => i64::from_le_bytes(bytes.try_into().expect("8-byte item")) as f64,
        ItemType::Float => f32::from_le_bytes(bytes.try_into().expect("4-byte item")) as f64,
        ItemType::Double => f64::from_le_bytes(bytes.try_into().expect("8-byte item")),
    }
}

/// DataSketches KLL level capacity: max(m=8, round(k * (2/3)^level)).
fn ds_level_cap(k: u16, level: usize) -> usize {
    let cap = (f64::from(k) * (2.0_f64 / 3.0).powi(level as i32)).round() as usize;
    cap.max(8)
}

/// DataSketches `computeTotalItemCapacity(k, m=8, numLevels)`.
fn ds_total_cap(k: u16, num_levels: usize) -> usize {
    (0..num_levels).map(|i| ds_level_cap(k, i)).sum()
}

/// One compaction pass over `levels` using DS level capacities.
/// Sorting a level over capacity, the largest item stays (odd sizes)
/// or the smallest and largest stay (even sizes); every other item
/// (alternating by `flip`) is promoted, the rest discarded. Total
/// represented weight is conserved and no level is emptied.
fn compact_levels(levels: &mut Vec<Vec<f64>>, flip: &mut bool, cap_of: &dyn Fn(usize) -> usize) {
    let mut level = 0;
    while level < levels.len() {
        if levels[level].len() > cap_of(level) {
            let mut items = std::mem::take(&mut levels[level]);
            items.sort_by(f64::total_cmp);
            if items.len() % 2 == 1 {
                levels[level].push(items.pop().expect("level over capacity is non-empty"));
            } else {
                let largest = items.pop().expect("level over capacity is non-empty");
                let smallest = items.remove(0);
                levels[level].push(smallest);
                levels[level].push(largest);
            }
            let offset = usize::from(*flip);
            *flip = !*flip;
            let promoted = items
                .into_iter()
                .skip(offset)
                .step_by(2)
                .collect::<Vec<_>>();
            if level + 1 == levels.len() {
                levels.push(Vec::new());
            }
            levels[level + 1].extend(promoted);
        }
        level += 1;
    }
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
        // Internal compaction uses a uniform per-level capacity of k
        // (better retention than DS's decreasing schedule); the DS
        // schedule is applied only when serializing, if needed.
        compact_levels(&mut self.levels, &mut self.flip, &|_| usize::from(self.k));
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

    /// Apache DataSketches compact KLL serialization:
    /// header(20B: preInts, serVer, family=15, flags, k, m=8, N, minK,
    /// numLevels), levelsArr ints, min item, max item, then packed items
    /// level by level. Empty and single-item sketches use the short
    /// 8-byte-header forms (serVer 1/2) exactly as DS writes them.
    fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        let header = |bytes: &mut Vec<u8>, pre_ints: u8, ser_ver: u8, flags: u8| {
            bytes.push(pre_ints);
            bytes.push(ser_ver);
            bytes.push(15); // KLL family id
            bytes.push(flags);
            bytes.extend_from_slice(&self.k.to_le_bytes());
            bytes.push(8); // m (minimum level capacity)
            bytes.push(0);
        };
        if self.n == 0 {
            header(&mut bytes, 2, 1, 1); // EMPTY flag
            return bytes;
        }
        let retained: usize = self.levels.iter().map(Vec::len).sum();
        if self.n == 1 && retained == 1 {
            header(&mut bytes, 2, 2, 4); // SINGLE_ITEM flag
            let item = self.levels.iter().flatten().next().copied().unwrap_or(0.0);
            encode_item(self.item, item, &mut bytes);
            return bytes;
        }
        header(&mut bytes, 5, 1, 0);
        bytes.extend_from_slice(&self.n.to_le_bytes());
        bytes.extend_from_slice(&self.k.to_le_bytes()); // minK
        // DataSketches' compact reader derives the item count from
        // levelsArr and computeTotalItemCapacity(k, m, numLevels):
        // retained must equal totalCap - levelsArr[0]. Choose levelsArr[0]
        // accordingly (this also reproduces the exact-single-level
        // offset k - retained). If our levels hold more than DS capacity
        // allows (only possible for decoded foreign sketches), compact
        // the clone further until they fit.
        let mut owned: Vec<Vec<f64>> = self
            .levels
            .iter()
            .filter(|l| !l.is_empty())
            .cloned()
            .collect();
        let mut flip = self.flip;
        while owned.iter().map(Vec::len).sum::<usize>()
            > ds_total_cap(self.k, owned.len()).saturating_sub(1).max(1)
            && owned.len() > 1
        {
            let before: usize = owned.iter().map(Vec::len).sum();
            compact_levels(&mut owned, &mut flip, &|i| ds_level_cap(self.k, i));
            owned.retain(|l| !l.is_empty());
            if owned.iter().map(Vec::len).sum::<usize>() >= before {
                break;
            }
        }
        let levels: Vec<&Vec<f64>> = owned.iter().collect();
        let retained: usize = levels.iter().map(|l| l.len()).sum();
        bytes.push(levels.len() as u8);
        bytes.push(0);
        let mut offset = (ds_total_cap(self.k, levels.len()) - retained) as i32;
        for level in &levels {
            bytes.extend_from_slice(&offset.to_le_bytes());
            offset += level.len() as i32;
        }
        let items = self.weighted();
        let min = items.first().map_or(0.0, |(v, _)| *v);
        let max = items.last().map_or(0.0, |(v, _)| *v);
        encode_item(self.item, min, &mut bytes);
        encode_item(self.item, max, &mut bytes);
        for level in &levels {
            for item in level.iter() {
                encode_item(self.item, *item, &mut bytes);
            }
        }
        bytes
    }

    fn decode(bytes: &[u8], item: ItemType) -> Result<Self> {
        let take = |range: std::ops::Range<usize>| bytes.get(range).ok_or_else(corrupt);
        let head = take(0..8)?;
        if head[2] != 15 {
            return Err(corrupt());
        }
        let pre_ints = head[0];
        let ser_ver = head[1];
        let flags = head[3];
        let k = u16::from_le_bytes([head[4], head[5]]);
        let mut sketch = Self::new(item, i64::from(k))?;
        if flags & 1 != 0 {
            // EMPTY
            return Ok(sketch);
        }
        if ser_ver == 2 {
            // SINGLE_ITEM: item immediately after the 8-byte header.
            let size = item_size(item);
            if bytes.len() != 8 + size {
                return Err(corrupt());
            }
            sketch.n = 1;
            sketch.levels = vec![vec![decode_item(item, &bytes[8..])]];
            return Ok(sketch);
        }
        if pre_ints != 5 || ser_ver != 1 {
            return Err(corrupt());
        }
        let header20 = take(0..20)?;
        sketch.n = u64::from_le_bytes(header20[8..16].try_into().map_err(|_| corrupt())?);
        let num_levels = usize::from(header20[18]);
        if num_levels == 0 {
            return Err(corrupt());
        }
        let size = item_size(item);
        let levels_start = 20 + num_levels * 4;
        let items_start = levels_start + 2 * size;
        if bytes.len() < items_start || (bytes.len() - items_start) % size != 0 {
            return Err(corrupt());
        }
        let retained = (bytes.len() - items_start) / size;
        let mut offsets = Vec::with_capacity(num_levels);
        for i in 0..num_levels {
            offsets.push(i32::from_le_bytes(
                take(20 + i * 4..24 + i * 4)?
                    .try_into()
                    .map_err(|_| corrupt())?,
            ));
        }
        // Packed level sizes derived from internal offsets: consecutive
        // differences, last level takes the remainder.
        let base = offsets.first().copied().ok_or_else(corrupt)?;
        let mut sizes = Vec::with_capacity(num_levels);
        for i in 0..num_levels {
            let size_i = if i + 1 < num_levels {
                offsets[i + 1] - offsets[i]
            } else {
                retained as i32 - (offsets[i] - base)
            };
            if size_i < 0 {
                return Err(corrupt());
            }
            sizes.push(size_i as usize);
        }
        if sizes.iter().sum::<usize>() != retained {
            return Err(corrupt());
        }
        let mut sketch_levels = Vec::with_capacity(num_levels);
        let mut at = items_start;
        for size_i in sizes {
            let mut level = Vec::with_capacity(size_i);
            for _ in 0..size_i {
                level.push(decode_item(item, &bytes[at..at + size]));
                at += size;
            }
            sketch_levels.push(level);
        }
        sketch.levels = sketch_levels;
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

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        // Must not error: an Err here breaks planning of unrelated functions.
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
