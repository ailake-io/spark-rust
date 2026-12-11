//! Spark's HLL, Theta and Tuple sketch functions on one engine-local sketch.
//!
//! Every sketch is a KMV ("k minimum values") sketch: the `k = 2^lgConfigK`
//! smallest 64-bit hashes of the distinct inputs, plus `theta` (the sampling
//! threshold) and, for tuple sketches, one summary per hash. Below `k`
//! distinct values results are exact and match Spark; above it estimates are
//! approximate. ponytail: the binary is NOT Apache DataSketches' format, so
//! sketches do not interoperate with sketches written by real Spark.

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryArray, Float64Array, Int64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};

// ---------------------------------------------------------------------------
// Sketch
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Family {
    Hll,
    Theta,
    TupleDouble,
    TupleInteger,
}

impl Family {
    fn tag(self) -> u8 {
        match self {
            Self::Hll => b'H',
            Self::Theta => b'T',
            Self::TupleDouble => b'D',
            Self::TupleInteger => b'I',
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Hll => "HLL",
            Self::Theta => "Theta",
            Self::TupleDouble | Self::TupleInteger => "Tuple",
        }
    }

    fn default_lgk(self) -> u8 {
        12
    }

    fn lgk_range(self) -> (u8, u8) {
        match self {
            Self::Hll => (4, 21),
            _ => (4, 26),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Sum,
    Min,
    Max,
    AlwaysOne,
}

impl Mode {
    fn parse(text: &str) -> Result<Self> {
        Ok(match text.to_ascii_lowercase().as_str() {
            "sum" => Self::Sum,
            "min" => Self::Min,
            "max" => Self::Max,
            "alwaysone" => Self::AlwaysOne,
            other => return exec_err!("invalid tuple sketch summary mode '{other}'"),
        })
    }

    fn code(self) -> u8 {
        self as u8
    }

    fn from_code(code: u8) -> Result<Self> {
        [Self::Sum, Self::Min, Self::Max, Self::AlwaysOne]
            .get(usize::from(code))
            .copied()
            .ok_or_else(corrupt)
    }

    fn combine(self, left: f64, right: f64) -> f64 {
        match self {
            Self::Sum => left + right,
            Self::Min => left.min(right),
            Self::Max => left.max(right),
            Self::AlwaysOne => 1.0,
        }
    }
}

fn corrupt() -> DataFusionError {
    DataFusionError::Execution("[SKETCH_INVALID] the input is not a valid sketch binary".into())
}

#[derive(Clone, Debug)]
struct Sketch {
    family: Family,
    lgk: u8,
    mode: Mode,
    /// Hashes `>= theta` are excluded; `u64::MAX` means exact (theta 1.0).
    theta: u64,
    entries: BTreeMap<u64, f64>,
}

impl Sketch {
    fn new(family: Family, lgk: u8, mode: Mode) -> Result<Self> {
        let (low, high) = family.lgk_range();
        if !(low..=high).contains(&lgk) {
            return exec_err!(
                "[{}_INVALID_LG_K] lgConfigK must be between {low} and {high}, got {lgk}",
                family.label().to_ascii_uppercase()
            );
        }
        Ok(Self {
            family,
            lgk,
            mode,
            theta: u64::MAX,
            entries: BTreeMap::new(),
        })
    }

    fn capacity(&self) -> usize {
        1 << self.lgk
    }

    fn insert(&mut self, hash: u64, summary: f64) {
        if hash >= self.theta {
            return;
        }
        let mode = self.mode;
        self.entries
            .entry(hash)
            .and_modify(|existing| *existing = mode.combine(*existing, summary))
            .or_insert(if mode == Mode::AlwaysOne {
                1.0
            } else {
                summary
            });
        self.trim();
    }

    /// Keeps the `k` smallest hashes; the smallest dropped hash becomes theta.
    fn trim(&mut self) {
        while self.entries.len() > self.capacity() {
            if let Some((hash, _)) = self.entries.pop_last() {
                self.theta = self.theta.min(hash);
            }
        }
        let theta = self.theta;
        self.entries.retain(|hash, _| *hash < theta);
    }

    fn theta_fraction(&self) -> f64 {
        if self.theta == u64::MAX {
            1.0
        } else {
            self.theta as f64 / u64::MAX as f64
        }
    }

    fn estimate(&self) -> f64 {
        self.entries.len() as f64 / self.theta_fraction()
    }

    fn union(&mut self, other: &Self) {
        self.theta = self.theta.min(other.theta);
        for (hash, summary) in &other.entries {
            self.insert(*hash, *summary);
        }
        self.trim();
    }

    fn intersect(&mut self, other: &Self) {
        self.theta = self.theta.min(other.theta);
        let mode = self.mode;
        self.entries = std::mem::take(&mut self.entries)
            .into_iter()
            .filter_map(|(hash, summary)| {
                let other = other.entries.get(&hash)?;
                // A theta sketch on the right carries no summaries: keep ours.
                let summary = if other.is_nan() {
                    summary
                } else {
                    mode.combine(summary, *other)
                };
                Some((hash, summary))
            })
            .collect();
        self.trim();
    }

    fn difference(&mut self, other: &Self) {
        self.theta = self.theta.min(other.theta);
        self.entries
            .retain(|hash, _| !other.entries.contains_key(hash));
        self.trim();
    }

    fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(16 + self.entries.len() * 16);
        bytes.extend_from_slice(&[b'K', self.family.tag(), self.lgk, self.mode.code()]);
        bytes.extend_from_slice(&self.theta.to_le_bytes());
        bytes.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        for (hash, summary) in &self.entries {
            bytes.extend_from_slice(&hash.to_le_bytes());
            bytes.extend_from_slice(&summary.to_le_bytes());
        }
        bytes
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let header = bytes.get(..16).ok_or_else(corrupt)?;
        let family = match header[1] {
            b'H' => Family::Hll,
            b'T' => Family::Theta,
            b'D' => Family::TupleDouble,
            b'I' => Family::TupleInteger,
            _ => return Err(corrupt()),
        };
        if header[0] != b'K' {
            return Err(corrupt());
        }
        let mut sketch = Self::new(family, header[2], Mode::from_code(header[3])?)?;
        sketch.theta = u64::from_le_bytes(header[4..12].try_into().map_err(|_| corrupt())?);
        let count = u32::from_le_bytes(header[12..16].try_into().map_err(|_| corrupt())?) as usize;
        let body = &bytes[16..];
        if body.len() != count.checked_mul(16).ok_or_else(corrupt)? || count > sketch.capacity() {
            return Err(corrupt());
        }
        for entry in body.chunks_exact(16) {
            let hash = u64::from_le_bytes(entry[..8].try_into().map_err(|_| corrupt())?);
            let summary = f64::from_le_bytes(entry[8..].try_into().map_err(|_| corrupt())?);
            sketch.entries.insert(hash, summary);
        }
        Ok(sketch)
    }

    /// Accepts this family, or (for tuple set operations) a theta sketch.
    fn decode_as(bytes: &[u8], family: Family, allow_theta: bool) -> Result<Self> {
        let mut sketch = Self::decode(bytes)?;
        if sketch.family == Family::Theta && allow_theta {
            // Theta entries carry no summary.
            sketch
                .entries
                .values_mut()
                .for_each(|summary| *summary = f64::NAN);
            return Ok(sketch);
        }
        if sketch.family != family {
            return exec_err!("[SKETCH_INVALID] expected a {} sketch", family.label());
        }
        Ok(sketch)
    }
}

// ---------------------------------------------------------------------------
// Hashing
// ---------------------------------------------------------------------------

/// Stable 64-bit hash (FNV-1a + splitmix64 finaliser) of a type-tagged value.
fn hash_bytes(tag: u8, bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64 ^ u64::from(tag);
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash = (hash ^ (hash >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    hash = (hash ^ (hash >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^= hash >> 31;
    // Keep u64::MAX free: it is the "exact" theta marker.
    hash.min(u64::MAX - 1)
}

/// Per-row hashes of an input column; NULLs (and empty strings, like
/// DataSketches) are skipped.
fn row_hashes(array: &ArrayRef) -> Result<Vec<Option<u64>>> {
    let data_type = array.data_type();
    if data_type == &DataType::Null {
        return Ok(vec![None; array.len()]);
    }
    if data_type.is_integer() {
        let values = cast(array, &DataType::Int64)?;
        return Ok(values
            .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
            .iter()
            .map(|value| value.map(|value| hash_bytes(0, &value.to_le_bytes())))
            .collect());
    }
    if data_type.is_floating() || matches!(data_type, DataType::Decimal128(..)) {
        let values = cast(array, &DataType::Float64)?;
        return Ok(values
            .as_primitive::<datafusion::arrow::datatypes::Float64Type>()
            .iter()
            .map(|value| {
                value.map(|value| {
                    let canonical = if value == 0.0 { 0.0 } else { value };
                    hash_bytes(1, &canonical.to_bits().to_le_bytes())
                })
            })
            .collect());
    }
    let bytes = match data_type {
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            cast(array, &DataType::Binary)?
        }
        _ => cast(&cast(array, &DataType::Utf8)?, &DataType::Binary)?,
    };
    Ok(bytes
        .as_binary::<i32>()
        .iter()
        .map(|value| {
            value
                .filter(|value| !value.is_empty())
                .map(|value| hash_bytes(2, value))
        })
        .collect())
}

// ---------------------------------------------------------------------------
// Argument helpers
// ---------------------------------------------------------------------------

fn constant(args: &[ArrayRef], index: usize) -> Option<ScalarValue> {
    let array = args.get(index)?;
    (!array.is_empty())
        .then(|| ScalarValue::try_from_array(array, 0).ok())
        .flatten()
}

fn constant_i64(args: &[ArrayRef], index: usize, default: i64) -> Result<i64> {
    match constant(args, index) {
        None => Ok(default),
        Some(value) if value.is_null() => Ok(default),
        Some(value) => match value.cast_to(&DataType::Int64)? {
            ScalarValue::Int64(Some(value)) => Ok(value),
            _ => Ok(default),
        },
    }
}

fn constant_bool(args: &[ArrayRef], index: usize, default: bool) -> Result<bool> {
    match constant(args, index) {
        Some(ScalarValue::Boolean(Some(value))) => Ok(value),
        _ => Ok(default),
    }
}

fn constant_mode(args: &[ArrayRef], index: usize) -> Result<Mode> {
    match constant(args, index) {
        Some(ScalarValue::Utf8(Some(text)) | ScalarValue::Utf8View(Some(text))) => {
            Mode::parse(&text)
        }
        _ => Ok(Mode::Sum),
    }
}

fn lgk_arg(args: &[ArrayRef], index: usize, family: Family) -> Result<u8> {
    let value = constant_i64(args, index, i64::from(family.default_lgk()))?;
    u8::try_from(value).or_else(|_| {
        exec_err!(
            "[{}_INVALID_LG_K] invalid lgConfigK {value}",
            family.label().to_ascii_uppercase()
        )
    })
}

fn binary_rows(array: &ArrayRef) -> Result<Vec<Option<Vec<u8>>>> {
    if array.data_type() == &DataType::Null {
        return Ok(vec![None; array.len()]);
    }
    let array = cast(array, &DataType::Binary)?;
    Ok(array
        .as_binary::<i32>()
        .iter()
        .map(|value| value.map(<[u8]>::to_vec))
        .collect())
}

fn summaries(array: &ArrayRef) -> Result<Vec<Option<f64>>> {
    if array.data_type() == &DataType::Null {
        return Ok(vec![None; array.len()]);
    }
    let array = cast(array, &DataType::Float64)?;
    Ok(array
        .as_primitive::<datafusion::arrow::datatypes::Float64Type>()
        .iter()
        .collect())
}

// ---------------------------------------------------------------------------
// Aggregates
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum AggKind {
    /// `*_sketch_agg(value[, summary][, lgk][, mode])`
    Build,
    /// `*_union_agg(sketch[, lgk|allow][, mode])`
    Union,
    /// `*_intersection_agg(sketch[, mode])`
    Intersection,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SketchAggFunction {
    name: &'static str,
    family: Family,
    kind: AggKind,
    signature: Signature,
}

impl SketchAggFunction {
    fn new(name: &'static str, family: Family, kind: AggKind) -> Self {
        Self {
            name,
            family,
            kind,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

pub(crate) fn aggregate_functions() -> Vec<SketchAggFunction> {
    use AggKind::*;
    use Family::*;
    vec![
        SketchAggFunction::new("hll_sketch_agg", Hll, Build),
        SketchAggFunction::new("hll_union_agg", Hll, Union),
        SketchAggFunction::new("theta_sketch_agg", Theta, Build),
        SketchAggFunction::new("theta_union_agg", Theta, Union),
        SketchAggFunction::new("theta_intersection_agg", Theta, Intersection),
        SketchAggFunction::new("tuple_sketch_agg_double", TupleDouble, Build),
        SketchAggFunction::new("tuple_union_agg_double", TupleDouble, Union),
        SketchAggFunction::new("tuple_intersection_agg_double", TupleDouble, Intersection),
        SketchAggFunction::new("tuple_sketch_agg_integer", TupleInteger, Build),
        SketchAggFunction::new("tuple_union_agg_integer", TupleInteger, Union),
        SketchAggFunction::new("tuple_intersection_agg_integer", TupleInteger, Intersection),
    ]
}

fn is_tuple(family: Family) -> bool {
    matches!(family, Family::TupleDouble | Family::TupleInteger)
}

impl AggregateUDFImpl for SketchAggFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let required = if self.kind == AggKind::Build && is_tuple(self.family) {
            2
        } else {
            1
        };
        if args.len() < required || args.len() > required + 2 {
            return plan_err!("{} does not accept {} arguments", self.name, args.len());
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

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        // Constant parameters are read from the first batch.
        let _ = args;
        Ok(Box::new(SketchAccumulator {
            family: self.family,
            kind: self.kind,
            sketch: None,
            empty_intersection: true,
        }))
    }
}

#[derive(Debug)]
struct SketchAccumulator {
    family: Family,
    kind: AggKind,
    sketch: Option<Sketch>,
    /// Intersection of zero sketches; evaluates to an empty sketch.
    empty_intersection: bool,
}

impl SketchAccumulator {
    fn ensure(&mut self, lgk: u8, mode: Mode) -> Result<&mut Sketch> {
        if self.sketch.is_none() {
            self.sketch = Some(Sketch::new(self.family, lgk, mode)?);
        }
        Ok(self.sketch.as_mut().expect("initialised above"))
    }

    fn absorb(&mut self, other: Sketch, allow_different_lgk: bool) -> Result<()> {
        match self.kind {
            AggKind::Intersection => {
                if self.empty_intersection {
                    self.sketch = Some(other);
                    self.empty_intersection = false;
                } else if let Some(sketch) = self.sketch.as_mut() {
                    sketch.intersect(&other);
                }
            }
            _ => {
                if let Some(sketch) = self.sketch.as_mut() {
                    if self.family == Family::Hll && !allow_different_lgk && sketch.lgk != other.lgk
                    {
                        return exec_err!(
                            "[HLL_UNION_DIFFERENT_LG_K] Sketches have different lgConfigK values: {} and {}. Set the allowDifferentLgConfigK parameter to true to call hll_union_agg with different lgConfigK values.",
                            sketch.lgk,
                            other.lgk
                        );
                    }
                    // Union keeps the smaller k, as DataSketches does.
                    if other.lgk < sketch.lgk {
                        sketch.lgk = other.lgk;
                    }
                    sketch.union(&other);
                } else {
                    self.sketch = Some(other);
                }
            }
        }
        Ok(())
    }
}

impl Accumulator for SketchAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        match self.kind {
            AggKind::Build => {
                let tuple = is_tuple(self.family);
                let lgk = lgk_arg(values, if tuple { 2 } else { 1 }, self.family)?;
                let mode = if tuple {
                    constant_mode(values, 3)?
                } else {
                    Mode::Sum
                };
                let hashes = row_hashes(&values[0])?;
                let summaries = if tuple {
                    summaries(&values[1])?
                } else {
                    vec![Some(0.0); hashes.len()]
                };
                let sketch = self.ensure(lgk, mode)?;
                for (hash, summary) in hashes.into_iter().zip(summaries) {
                    if let (Some(hash), Some(summary)) = (hash, summary) {
                        sketch.insert(hash, summary);
                    }
                }
                Ok(())
            }
            AggKind::Union | AggKind::Intersection => {
                let allow = self.family == Family::Hll && constant_bool(values, 1, false)?;
                for bytes in binary_rows(&values[0])?.into_iter().flatten() {
                    let sketch = Sketch::decode_as(&bytes, self.family, false)?;
                    self.absorb(sketch, allow)?;
                }
                Ok(())
            }
        }
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for bytes in binary_rows(&states[0])?.into_iter().flatten() {
            let sketch = Sketch::decode(&bytes)?;
            // Partial build sketches always union.
            if self.kind == AggKind::Build {
                match self.sketch.as_mut() {
                    Some(current) => current.union(&sketch),
                    None => self.sketch = Some(sketch),
                }
            } else {
                self.absorb(sketch, true)?;
            }
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Binary(
            self.sketch.as_ref().map(Sketch::encode),
        )])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let sketch = match &self.sketch {
            Some(sketch) => sketch.clone(),
            None => Sketch::new(self.family, self.family.default_lgk(), Mode::Sum)?,
        };
        Ok(ScalarValue::Binary(Some(sketch.encode())))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self
                .sketch
                .as_ref()
                .map_or(0, |sketch| sketch.entries.len() * 32)
    }
}

// ---------------------------------------------------------------------------
// Scalar functions
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum ScalarKind {
    Estimate,
    Summary,
    Theta,
    Union,
    Intersection,
    Difference,
    UnionTheta,
    IntersectionTheta,
    DifferenceTheta,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SketchScalarFunction {
    name: &'static str,
    family: Family,
    kind: ScalarKind,
    signature: Signature,
}

pub(crate) fn scalar_functions() -> Vec<SketchScalarFunction> {
    use Family::{Hll, TupleDouble, TupleInteger};
    use ScalarKind::*;
    let mut functions = vec![
        ("hll_sketch_estimate", Hll, Estimate),
        ("hll_union", Hll, Union),
        ("theta_sketch_estimate", Family::Theta, Estimate),
        ("theta_union", Family::Theta, Union),
        ("theta_intersection", Family::Theta, Intersection),
        ("theta_difference", Family::Theta, Difference),
    ];
    for (suffix, family) in [("double", TupleDouble), ("integer", TupleInteger)] {
        let leak = |prefix: &str| -> &'static str {
            Box::leak(format!("{prefix}_{suffix}").into_boxed_str())
        };
        functions.extend([
            (leak("tuple_sketch_estimate"), family, Estimate),
            (leak("tuple_sketch_summary"), family, Summary),
            (leak("tuple_sketch_theta"), family, Theta),
            (leak("tuple_union"), family, Union),
            (leak("tuple_intersection"), family, Intersection),
            (leak("tuple_difference"), family, Difference),
            (leak("tuple_union_theta"), family, UnionTheta),
            (leak("tuple_intersection_theta"), family, IntersectionTheta),
            (leak("tuple_difference_theta"), family, DifferenceTheta),
        ]);
    }
    functions
        .into_iter()
        .map(|(name, family, kind)| SketchScalarFunction {
            name,
            family,
            kind,
            signature: Signature::variadic_any(Volatility::Immutable),
        })
        .collect()
}

impl ScalarUDFImpl for SketchScalarFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(match (self.kind, self.family) {
            (ScalarKind::Estimate, Family::Hll | Family::Theta) => DataType::Int64,
            (ScalarKind::Estimate | ScalarKind::Theta, _) => DataType::Float64,
            (ScalarKind::Summary, Family::TupleInteger) => DataType::Int64,
            (ScalarKind::Summary, _) => DataType::Float64,
            _ => DataType::Binary,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let left = binary_rows(&arrays[0])?;
        let right = match arrays.get(1) {
            Some(array) if self.kind.binary() => binary_rows(array)?,
            _ => vec![None; rows],
        };
        let mut sketches = Vec::with_capacity(rows);
        for (left, right) in left.iter().zip(&right) {
            let Some(left) = left else {
                sketches.push(None);
                continue;
            };
            let mut sketch = Sketch::decode_as(left, self.family, false)?;
            if self.kind.binary() {
                let Some(right) = right else {
                    sketches.push(None);
                    continue;
                };
                let theta = matches!(
                    self.kind,
                    ScalarKind::UnionTheta
                        | ScalarKind::IntersectionTheta
                        | ScalarKind::DifferenceTheta
                );
                let other = Sketch::decode_as(right, self.family, theta)?;
                if theta && other.family != Family::Theta {
                    return exec_err!("[SKETCH_INVALID] {} expects a Theta sketch", self.name);
                }
                if self.family == Family::Hll
                    && !constant_bool(&arrays, 2, false)?
                    && sketch.lgk != other.lgk
                {
                    return exec_err!(
                        "[HLL_UNION_DIFFERENT_LG_K] Sketches have different lgConfigK values: {} and {}. Set the allowDifferentLgConfigK parameter to true to call hll_union with different lgConfigK values.",
                        sketch.lgk,
                        other.lgk
                    );
                }
                match self.kind {
                    ScalarKind::Union | ScalarKind::UnionTheta => {
                        sketch.lgk = sketch.lgk.min(other.lgk);
                        // A theta summary is NaN: union adds the tuple
                        // default summary (0 for sum) instead.
                        let mut other = other;
                        other
                            .entries
                            .values_mut()
                            .filter(|value| value.is_nan())
                            .for_each(|value| *value = 0.0);
                        sketch.union(&other);
                    }
                    ScalarKind::Intersection | ScalarKind::IntersectionTheta => {
                        sketch.intersect(&other)
                    }
                    _ => sketch.difference(&other),
                }
            }
            sketches.push(Some(sketch));
        }
        let result: ArrayRef = match self.return_type(&[])? {
            DataType::Int64 if self.kind == ScalarKind::Estimate => Arc::new(Int64Array::from(
                sketches
                    .iter()
                    .map(|sketch| sketch.as_ref().map(|s| s.estimate().round() as i64))
                    .collect::<Vec<_>>(),
            )),
            DataType::Int64 => Arc::new(Int64Array::from(
                sketches
                    .iter()
                    .map(|sketch| {
                        sketch
                            .as_ref()
                            .map(|s| s.entries.values().sum::<f64>() as i64)
                    })
                    .collect::<Vec<_>>(),
            )),
            DataType::Float64 => Arc::new(Float64Array::from(
                sketches
                    .iter()
                    .map(|sketch| {
                        sketch.as_ref().map(|s| match self.kind {
                            ScalarKind::Estimate => s.estimate(),
                            ScalarKind::Theta => s.theta_fraction(),
                            _ => s.entries.values().sum(),
                        })
                    })
                    .collect::<Vec<_>>(),
            )),
            _ => {
                let encoded = sketches
                    .iter()
                    .map(|sketch| sketch.as_ref().map(Sketch::encode))
                    .collect::<Vec<_>>();
                Arc::new(BinaryArray::from_iter(encoded))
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

impl ScalarKind {
    fn binary(self) -> bool {
        !matches!(self, Self::Estimate | Self::Summary | Self::Theta)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build(family: Family, values: &[i64]) -> Sketch {
        let mut sketch = Sketch::new(family, 12, Mode::Sum).unwrap();
        for value in values {
            sketch.insert(hash_bytes(0, &value.to_le_bytes()), *value as f64);
        }
        sketch
    }

    #[test]
    fn exact_below_k_and_set_operations() {
        let left = build(Family::Theta, &[1, 1, 2, 2, 3]);
        assert_eq!(left.estimate(), 3.0);
        let right = build(Family::Theta, &[2, 3, 4]);
        let mut union = left.clone();
        union.union(&right);
        assert_eq!(union.estimate(), 4.0);
        let mut both = left.clone();
        both.intersect(&right);
        assert_eq!(both.estimate(), 2.0);
        let mut only = left.clone();
        only.difference(&right);
        assert_eq!(only.estimate(), 1.0);
        assert_eq!(
            Sketch::decode(&union.encode()).unwrap().entries,
            union.entries
        );
    }

    #[test]
    fn estimates_above_k_stay_close() {
        let mut sketch = Sketch::new(Family::Hll, 10, Mode::Sum).unwrap();
        for value in 0..100_000_i64 {
            sketch.insert(hash_bytes(0, &value.to_le_bytes()), 0.0);
        }
        let error = (sketch.estimate() - 100_000.0).abs() / 100_000.0;
        assert!(error < 0.1, "relative error {error}");
    }
}
