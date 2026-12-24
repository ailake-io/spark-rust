//! Spark's `hll_*` functions on Apache DataSketches HLL_8 sketches,
//! bit for bit: the same coupons, list/set/array modes, updatable binary
//! format, union rules and estimators as datasketches-java 6.2.0, which
//! Spark 4.3.0 calls. ponytail: only HLL_8 binaries are read (Spark always
//! writes HLL_8); HLL_4/HLL_6 inputs from other tools are rejected.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryArray, Int64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type};
use datafusion::common::{DataFusionError, Result, ScalarValue, plan_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column, Literal};

include!("spark_sketch_hll_tables.rs");

const KEY_MASK: u32 = (1 << 26) - 1;
const DEFAULT_LGK: u8 = 12;
const MIN_LGK: u8 = 4;
const MAX_LGK: u8 = 21;
/// Mode byte target-type bits for HLL_8.
const HLL_8: u8 = 2 << 2;

// ---------------------------------------------------------------------------
// Sketch
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum Hll {
    Coupons(Coupons),
    Array(Array8),
}

/// LIST and SET modes: raw coupons, in insertion order (list) or in an
/// open-addressing hash table (set).
#[derive(Clone, Debug)]
struct Coupons {
    lgk: u8,
    set: bool,
    lg_arr: u8,
    arr: Vec<u32>,
    count: u32,
}

/// HLL mode: one 6-bit register per slot, with the HIP accumulator and the
/// KxQ registers the estimators use.
#[derive(Clone, Debug)]
struct Array8 {
    lgk: u8,
    slots: Vec<u8>,
    hip: f64,
    kxq0: f64,
    kxq1: f64,
    cur_min: u8,
    num_at_cur_min: u32,
    out_of_order: bool,
    rebuild: bool,
}

fn inv_pow2(exponent: u8) -> f64 {
    f64::from_bits((1023 - u64::from(exponent)) << 52)
}

/// DataSketches `coupon`: 26 address bits of the first hash long, and in
/// the top 6 bits one more than the leading zeros of the second (max 63).
fn coupon(data: &[u8]) -> u32 {
    let (h0, h1) = crate::spark_sketch_kmv::murmur3_x64_128(data, 9001);
    let value = h1.leading_zeros().min(62) + 1;
    (value << 26) | (h0 as u32 & KEY_MASK)
}

/// Slot of `coupon` in a coupon hash table: `Ok` if present, `Err` with the
/// empty slot to fill otherwise. A full table (only from a corrupt binary)
/// reports the coupon as present so it is dropped.
fn find(arr: &[u32], lg_arr: u8, coupon: u32) -> std::result::Result<usize, usize> {
    let mask = arr.len() - 1;
    let start = coupon as usize & mask;
    let stride = ((coupon & KEY_MASK) >> lg_arr) as usize | 1;
    let mut probe = start;
    loop {
        match arr[probe] {
            0 => return Err(probe),
            value if value == coupon => return Ok(probe),
            _ => {}
        }
        probe = (probe + stride) & mask;
        if probe == start {
            return Ok(probe);
        }
    }
}

impl Coupons {
    fn list(lgk: u8) -> Self {
        Self {
            lgk,
            set: false,
            lg_arr: 3,
            arr: vec![0; 8],
            count: 0,
        }
    }

    fn set(lgk: u8) -> Self {
        Self {
            lgk,
            set: true,
            lg_arr: 5,
            arr: vec![0; 32],
            count: 0,
        }
    }

    fn coupons(&self) -> impl Iterator<Item = u32> + '_ {
        self.arr.iter().copied().filter(|&value| value != 0)
    }

    /// `None` keeps this mode; `Some` is the promoted sketch.
    fn update(&mut self, coupon: u32) -> Option<Hll> {
        if !self.set {
            for index in 0..self.arr.len() {
                if self.arr[index] == coupon {
                    return None;
                }
                if self.arr[index] == 0 {
                    self.arr[index] = coupon;
                    self.count += 1;
                    if self.count as usize >= self.arr.len() {
                        return Some(if self.lgk < 8 {
                            Hll::Array(self.to_array())
                        } else {
                            let mut set = Self::set(self.lgk);
                            for coupon in self.coupons() {
                                set.update(coupon);
                            }
                            Hll::Coupons(set)
                        });
                    }
                    return None;
                }
            }
            return None;
        }
        let Err(slot) = find(&self.arr, self.lg_arr, coupon) else {
            return None;
        };
        self.arr[slot] = coupon;
        self.count += 1;
        if 4 * self.count as usize > 3 * self.arr.len() {
            if self.lg_arr + 3 == self.lgk {
                return Some(Hll::Array(self.to_array()));
            }
            self.lg_arr += 1;
            let old = std::mem::replace(&mut self.arr, vec![0; 1 << self.lg_arr]);
            for coupon in old.into_iter().filter(|&value| value != 0) {
                if let Err(slot) = find(&self.arr, self.lg_arr, coupon) {
                    self.arr[slot] = coupon;
                }
            }
        }
        None
    }

    fn to_array(&self) -> Array8 {
        let mut array = Array8::new(self.lgk);
        for coupon in self.coupons() {
            array.update(coupon);
        }
        array.hip = self.estimate();
        array.out_of_order = false;
        array
    }

    fn estimate(&self) -> f64 {
        let count = f64::from(self.count);
        interpolate_xy(&COUPON_X, &COUPON_Y, count).max(count)
    }
}

impl Array8 {
    fn new(lgk: u8) -> Self {
        let k = 1usize << lgk;
        Self {
            lgk,
            slots: vec![0; k],
            hip: 0.0,
            kxq0: k as f64,
            kxq1: 0.0,
            cur_min: 0,
            num_at_cur_min: k as u32,
            out_of_order: false,
            rebuild: false,
        }
    }

    fn update(&mut self, coupon: u32) {
        let value = (coupon >> 26) as u8;
        let slot = coupon as usize & (self.slots.len() - 1);
        let old = self.slots[slot] & 63;
        if value <= old {
            return;
        }
        self.slots[slot] = value & 63;
        self.hip += self.slots.len() as f64 / (self.kxq0 + self.kxq1);
        if old < 32 {
            self.kxq0 -= inv_pow2(old);
        } else {
            self.kxq1 -= inv_pow2(old);
        }
        if value < 32 {
            self.kxq0 += inv_pow2(value);
        } else {
            self.kxq1 += inv_pow2(value);
        }
        if old == 0 {
            self.num_at_cur_min = self.num_at_cur_min.saturating_sub(1);
        }
    }

    fn set_out_of_order(&mut self, out_of_order: bool) {
        if out_of_order {
            self.hip = 0.0;
        }
        self.out_of_order = out_of_order;
    }

    /// `Union.checkRebuildCurMinNumKxQ`.
    fn rebuild_if_needed(&mut self) {
        if !self.rebuild {
            return;
        }
        let (mut kxq0, mut kxq1) = (self.slots.len() as f64, 0.0);
        let (mut cur_min, mut count) = (64u8, 0u32);
        for &value in &self.slots {
            let value = value & 63;
            if value > 0 {
                if value < 32 {
                    kxq0 += inv_pow2(value) - 1.0;
                } else {
                    kxq1 += inv_pow2(value) - 1.0;
                }
            }
            if value < cur_min {
                cur_min = value;
                count = 1;
            } else if value == cur_min {
                count += 1;
            }
        }
        (self.kxq0, self.kxq1, self.cur_min, self.num_at_cur_min) = (kxq0, kxq1, cur_min, count);
        self.rebuild = false;
    }

    /// `Union.downsample`: the registers folded into 2^`lgk` slots.
    fn downsample(&self, lgk: u8) -> Self {
        let mut array = Self::new(lgk);
        for (slot, &value) in self.slots.iter().enumerate() {
            let value = value & 63;
            if value != 0 {
                array.update((u32::from(value) << 26) | slot as u32);
            }
        }
        array.hip = self.hip;
        array.set_out_of_order(self.out_of_order);
        array
    }

    /// `mergeHlltoHLLmode` for HLL_8: register-wise max, folding a larger
    /// source onto this sketch's slots.
    fn merge_from(&mut self, source: &Self) {
        let mask = self.slots.len() - 1;
        for (slot, &value) in source.slots.iter().enumerate() {
            let target = &mut self.slots[slot & mask];
            *target = (*target).max(value);
        }
        self.rebuild = true;
    }

    fn estimate(&self) -> f64 {
        if self.out_of_order {
            self.composite_estimate()
        } else {
            self.hip
        }
    }

    fn composite_estimate(&self) -> f64 {
        let lgk = self.lgk;
        let k = self.slots.len() as f64;
        let raw = raw_estimate(lgk, self.kxq0 + self.kxq1);
        let x_arr = &X_ARRS[usize::from(lgk - MIN_LGK)];
        let y_stride = f64::from(Y_STRIDES[usize::from(lgk - MIN_LGK)]);
        let last = x_arr.len() - 1;
        if raw < x_arr[0] {
            return 0.0;
        }
        if raw > x_arr[last] {
            return raw * (y_stride * last as f64 / x_arr[last]);
        }
        let adjusted = interpolate_stride(x_arr, y_stride, raw);
        if adjusted > 3.0 * k {
            return adjusted;
        }
        let linear = bitmap_estimate(lgk, self.cur_min, self.num_at_cur_min);
        let average = (adjusted + linear) / 2.0;
        let crossover = match lgk {
            4 => 0.718,
            5 => 0.672,
            _ => 0.64,
        };
        if average > crossover * k {
            adjusted
        } else {
            linear
        }
    }
}

fn raw_estimate(lgk: u8, kxq: f64) -> f64 {
    let k = (1u32 << lgk) as f64;
    let correction = match lgk {
        4 => 0.673,
        5 => 0.697,
        6 => 0.709,
        _ => 0.7213 / (1.0 + 1.079 / k),
    };
    correction * k * k / kxq
}

fn bitmap_estimate(lgk: u8, cur_min: u8, num_at_cur_min: u32) -> f64 {
    let k = 1u32 << lgk;
    let unhit = if cur_min == 0 { num_at_cur_min } else { 0 };
    if unhit == 0 {
        return f64::from(k) * (f64::from(k) / 0.5).ln();
    }
    let hit = k - unhit;
    f64::from(k) * (harmonic(u64::from(k)) - harmonic(u64::from(k - hit)))
}

fn harmonic(n: u64) -> f64 {
    if n < HARMONIC.len() as u64 {
        return HARMONIC[n as usize];
    }
    let x = n as f64;
    let inv_sq = 1.0 / (x * x);
    let mut sum = x.ln() + 0.577_215_664_901_532_9 + 1.0 / (2.0 * x);
    let mut power = inv_sq;
    sum -= power * 0.083_333_333_333_333_33;
    power *= inv_sq;
    sum += power * 0.008_333_333_333_333_333;
    power *= inv_sq;
    sum -= power * 0.003_968_253_968_253_968;
    power *= inv_sq;
    sum + power * 0.004_166_666_666_666_667
}

/// Lagrange cubic through four points, in DataSketches' operation order.
#[allow(clippy::too_many_arguments)]
fn cubic(x0: f64, y0: f64, x1: f64, y1: f64, x2: f64, y2: f64, x3: f64, y3: f64, x: f64) -> f64 {
    let l0 = (x - x1) * (x - x2) * (x - x3);
    let l1 = (x - x0) * (x - x2) * (x - x3);
    let l2 = (x - x0) * (x - x1) * (x - x3);
    let l3 = (x - x0) * (x - x1) * (x - x2);
    let d0 = (x0 - x1) * (x0 - x2) * (x0 - x3);
    let d1 = (x1 - x0) * (x1 - x2) * (x1 - x3);
    let d2 = (x2 - x0) * (x2 - x1) * (x2 - x3);
    let d3 = (x3 - x0) * (x3 - x1) * (x3 - x2);
    y0 * l0 / d0 + y1 * l1 / d1 + y2 * l2 / d2 + y3 * l3 / d3
}

/// Index `i` with `xs[i] <= x < xs[i + 1]` (binary search as DataSketches).
fn straddle(xs: &[f64], x: f64) -> usize {
    let (mut left, mut right) = (0, xs.len() - 1);
    while left + 1 != right {
        let middle = left + (right - left) / 2;
        if xs[middle] <= x {
            left = middle;
        } else {
            right = middle;
        }
    }
    left
}

/// First of the four points to interpolate between for `x`.
fn window(xs: &[f64], x: f64) -> usize {
    let offset = straddle(xs, x);
    if offset == 0 {
        0
    } else if offset == xs.len() - 2 {
        offset - 2
    } else {
        offset - 1
    }
}

fn interpolate_xy(xs: &[f64], ys: &[f64], x: f64) -> f64 {
    let last = xs.len() - 1;
    if x == xs[last] {
        return ys[last];
    }
    let i = window(xs, x);
    cubic(
        xs[i],
        ys[i],
        xs[i + 1],
        ys[i + 1],
        xs[i + 2],
        ys[i + 2],
        xs[i + 3],
        ys[i + 3],
        x,
    )
}

fn interpolate_stride(xs: &[f64], y_stride: f64, x: f64) -> f64 {
    let last = xs.len() - 1;
    if x == xs[last] {
        return y_stride * last as f64;
    }
    let i = window(xs, x);
    let y = |j: usize| y_stride * j as f64;
    cubic(
        xs[i],
        y(i),
        xs[i + 1],
        y(i + 1),
        xs[i + 2],
        y(i + 2),
        xs[i + 3],
        y(i + 3),
        x,
    )
}

impl Hll {
    fn new(lgk: u8) -> Self {
        Self::Coupons(Coupons::list(lgk))
    }

    fn lgk(&self) -> u8 {
        match self {
            Self::Coupons(coupons) => coupons.lgk,
            Self::Array(array) => array.lgk,
        }
    }

    fn is_empty(&self) -> bool {
        matches!(self, Self::Coupons(coupons) if coupons.count == 0)
    }

    fn update(&mut self, data: &[u8]) {
        self.coupon_update(coupon(data));
    }

    fn coupon_update(&mut self, coupon: u32) {
        if coupon >> 26 == 0 {
            return;
        }
        match self {
            Self::Coupons(coupons) => {
                if let Some(promoted) = coupons.update(coupon) {
                    *self = promoted;
                }
            }
            Self::Array(array) => array.update(coupon),
        }
    }

    fn estimate(&self) -> f64 {
        match self {
            Self::Coupons(coupons) => coupons.estimate(),
            Self::Array(array) => array.estimate(),
        }
    }

    fn rebuild_if_needed(&mut self) {
        if let Self::Array(array) = self {
            array.rebuild_if_needed();
        }
    }

    /// `toUpdatableByteArray`.
    fn to_bytes(&self) -> Vec<u8> {
        match self {
            Self::Coupons(coupons) => {
                let start = if coupons.set { 12 } else { 8 };
                let mut bytes = vec![0u8; start + 4 * coupons.arr.len()];
                bytes[..6].copy_from_slice(&[
                    if coupons.set { 3 } else { 2 },
                    1,
                    7,
                    coupons.lgk,
                    coupons.lg_arr,
                    if coupons.count == 0 { 4 } else { 0 },
                ]);
                bytes[7] = u8::from(coupons.set) | HLL_8;
                if coupons.set {
                    bytes[8..12].copy_from_slice(&coupons.count.to_le_bytes());
                } else {
                    bytes[6] = coupons.count as u8;
                }
                for (chunk, value) in bytes[start..].chunks_exact_mut(4).zip(&coupons.arr) {
                    chunk.copy_from_slice(&value.to_le_bytes());
                }
                bytes
            }
            Self::Array(array) => {
                let mut bytes = vec![0u8; 40 + array.slots.len()];
                bytes[..8].copy_from_slice(&[
                    10,
                    1,
                    7,
                    array.lgk,
                    0,
                    if array.out_of_order { 16 } else { 0 } | if array.rebuild { 32 } else { 0 },
                    array.cur_min,
                    2 | HLL_8,
                ]);
                bytes[8..16].copy_from_slice(&array.hip.to_le_bytes());
                bytes[16..24].copy_from_slice(&array.kxq0.to_le_bytes());
                bytes[24..32].copy_from_slice(&array.kxq1.to_le_bytes());
                bytes[32..36].copy_from_slice(&array.num_at_cur_min.to_le_bytes());
                bytes[40..].copy_from_slice(&array.slots);
                bytes
            }
        }
    }

    /// `HllSketch.heapify`, which also rebuilds stale HLL registers.
    fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let header = bytes.get(..8)?;
        let lgk = header[3];
        let mode = header[7] & 3;
        let compact = header[5] & 8 != 0;
        let pre_ints = [2, 3, 10].get(usize::from(mode)).copied()?;
        if header[0] != pre_ints
            || header[1] != 1
            || header[2] != 7
            || !(MIN_LGK..=MAX_LGK).contains(&lgk)
        {
            return None;
        }
        let ints = |start: usize, count: usize| -> Option<Vec<u32>> {
            let data = bytes.get(start..start.checked_add(count.checked_mul(4)?)?)?;
            Some(
                data.chunks_exact(4)
                    .map(|chunk| u32::from_le_bytes(chunk.try_into().unwrap()))
                    .collect(),
            )
        };
        match mode {
            0 => {
                let mut list = Coupons::list(lgk);
                let count = usize::from(header[6]);
                if count > list.arr.len() {
                    return None;
                }
                list.arr[..count].copy_from_slice(&ints(8, count)?);
                list.count = count as u32;
                Some(Self::Coupons(list))
            }
            1 => {
                let count = u32::from_le_bytes(bytes.get(8..12)?.try_into().ok()?);
                if compact {
                    let mut set = Self::Coupons(Coupons::set(lgk));
                    for coupon in ints(12, count as usize)? {
                        set.coupon_update(coupon);
                    }
                    return Some(set);
                }
                let mut lg_arr = header[4];
                if lg_arr < 5 {
                    lg_arr = 5;
                    while 4 * count as usize > 3 << lg_arr {
                        lg_arr += 1;
                    }
                }
                if lg_arr > MAX_LGK || count as usize > 1 << lg_arr {
                    return None;
                }
                let arr = ints(12, 1 << lg_arr)?;
                Some(Self::Coupons(Coupons {
                    lgk,
                    set: true,
                    lg_arr,
                    arr,
                    count,
                }))
            }
            _ => {
                if header[7] & 12 != HLL_8 {
                    return None;
                }
                let f64_at = |at: usize| -> Option<f64> {
                    Some(f64::from_le_bytes(bytes.get(at..at + 8)?.try_into().ok()?))
                };
                let slots = bytes.get(40..40 + (1usize << lgk))?.to_vec();
                let mut array = Array8 {
                    lgk,
                    slots,
                    hip: f64_at(8)?,
                    kxq0: f64_at(16)?,
                    kxq1: f64_at(24)?,
                    cur_min: header[6],
                    num_at_cur_min: u32::from_le_bytes(bytes.get(32..36)?.try_into().ok()?),
                    out_of_order: header[5] & 16 != 0,
                    rebuild: header[5] & 32 != 0,
                };
                array.rebuild_if_needed();
                Some(Self::Array(array))
            }
        }
    }

    fn merge_coupons_into(&self, target: &mut Self) {
        if let Self::Coupons(coupons) = self {
            for coupon in coupons.coupons() {
                target.coupon_update(coupon);
            }
        }
    }
}

/// DataSketches `Union` (HLL_8 gadget).
#[derive(Clone, Debug)]
struct Union {
    lg_max_k: u8,
    gadget: Hll,
}

impl Union {
    fn new(lgk: u8) -> Self {
        Self {
            lg_max_k: lgk,
            gadget: Hll::new(lgk),
        }
    }

    /// `Union.update(sketch)`; `direct` is a sketch wrapped over memory
    /// (`HllSketch.wrap`), which never takes the set-copy shortcut.
    fn update(&mut self, source: &Hll, direct: bool) {
        if source.is_empty() {
            return;
        }
        let gadget = &mut self.gadget;
        match source {
            Hll::Coupons(coupons) => {
                if coupons.set && gadget.is_empty() && coupons.lgk == gadget.lgk() && !direct {
                    *gadget = source.clone();
                } else {
                    source.merge_coupons_into(gadget);
                }
            }
            Hll::Array(array) => {
                let too_big = array.lgk > self.lg_max_k;
                let fitted = || {
                    if too_big {
                        array.downsample(self.lg_max_k)
                    } else {
                        array.clone()
                    }
                };
                if gadget.is_empty() {
                    *gadget = Hll::Array(fitted());
                    return;
                }
                match gadget {
                    Hll::Coupons(_) => {
                        let mut merged = Hll::Array(fitted());
                        gadget.merge_coupons_into(&mut merged);
                        *gadget = merged;
                    }
                    Hll::Array(target) => {
                        if array.lgk < target.lgk {
                            *target = target.downsample(array.lgk);
                        }
                        target.merge_from(array);
                        target.set_out_of_order(true);
                    }
                }
            }
        }
    }

    /// `Union.getResult(HLL_8)`.
    fn result(&mut self) -> Hll {
        self.gadget.rebuild_if_needed();
        self.gadget.clone()
    }
}

/// `HllSketchAgg.merge`.
fn merge_sketches(buffer: &Hll, input: &Hll) -> Hll {
    let mut union = Union::new(buffer.lgk());
    union.update(buffer, false);
    union.update(input, false);
    union.result()
}

// ---------------------------------------------------------------------------
// Errors and arguments
// ---------------------------------------------------------------------------

fn invalid_buffer(function: &str) -> DataFusionError {
    DataFusionError::Execution(format!(
        "[HLL_INVALID_INPUT_SKETCH_BUFFER] Invalid call to `{function}`; only valid HLL sketch buffers are supported as inputs (such as those produced by the `hll_sketch_agg` function). SQLSTATE: 22546"
    ))
}

fn decode(bytes: &[u8], function: &str) -> Result<Hll> {
    Hll::from_bytes(bytes).ok_or_else(|| invalid_buffer(function))
}

fn different_lgk(left: u8, right: u8, function: &str) -> DataFusionError {
    DataFusionError::Execution(format!(
        "[HLL_UNION_DIFFERENT_LG_K] Sketches have different `lgConfigK` values: {left} and {right}. Set the `allowDifferentLgConfigK` parameter to true to call `{function}` with different `lgConfigK` values. SQLSTATE: 22000"
    ))
}

fn wrong_args(function: &str, expected: &str, actual: usize) -> DataFusionError {
    DataFusionError::Plan(format!(
        "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{function}` requires {expected} parameters but the actual number is {actual}. Please, refer to 'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix. SQLSTATE: 42605"
    ))
}

fn literal(args: &AccumulatorArgs, index: usize) -> Option<Option<ScalarValue>> {
    let expr = args.exprs.get(index)?;
    Some(
        expr.downcast_ref::<Literal>()
            .map(|literal| literal.value().clone()),
    )
}

fn spark_type_name(data_type: &DataType) -> String {
    crate::spark_ddl_type_name(data_type)
        .unwrap_or_else(|_| data_type.to_string())
        .to_uppercase()
}

/// Spark's SQL text for the column and cast arguments error messages show.
fn sql_text(expr: &dyn PhysicalExpr) -> String {
    if let Some(column) = expr.downcast_ref::<Column>() {
        return column.name().to_string();
    }
    if let Some(cast) = expr.downcast_ref::<CastExpr>() {
        return format!(
            "CAST({} AS {})",
            sql_text(cast.expr().as_ref()),
            spark_type_name(cast.cast_type())
        );
    }
    expr.to_string()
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

fn constant_bool(args: &[ArrayRef], index: usize) -> bool {
    args.get(index)
        .filter(|array| !array.is_empty())
        .and_then(|array| ScalarValue::try_from_array(array, 0).ok())
        .is_some_and(|value| value == ScalarValue::Boolean(Some(true)))
}

// ---------------------------------------------------------------------------
// Aggregates
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct HllAggFunction {
    union: bool,
    signature: Signature,
}

pub(crate) fn aggregate_functions() -> Vec<HllAggFunction> {
    [false, true]
        .map(|union| HllAggFunction {
            union,
            signature: Signature::variadic_any(Volatility::Immutable),
        })
        .into()
}

impl AggregateUDFImpl for HllAggFunction {
    fn name(&self) -> &str {
        if self.union {
            "hll_union_agg"
        } else {
            "hll_sketch_agg"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        // Must not error: an Err here breaks planning of unrelated functions.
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
        let name = self.name();
        let arity = args.exprs.len();
        if !(1..=2).contains(&arity) {
            return Err(wrong_args(name, "[1, 2]", arity));
        }
        let data_type = args.exprs[0].data_type(args.schema)?;
        if self.union {
            if !matches!(
                data_type,
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::Null
            ) {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] {name} requires BINARY input, got {data_type}"
                );
            }
            let allow = matches!(
                literal(&args, 1),
                Some(Some(ScalarValue::Boolean(Some(true))))
            );
            return Ok(Box::new(UnionAccumulator { union: None, allow }));
        }
        let lgk = match literal(&args, 1) {
            None => i64::from(DEFAULT_LGK),
            Some(None) => {
                return plan_err!(
                    "[HLL_K_MUST_BE_CONSTANT] Invalid call to `{name}`; the `K` value must be a constant value, but got a non-constant expression. SQLSTATE: 42K0E"
                );
            }
            Some(Some(value)) => match value.cast_to(&DataType::Int64)? {
                ScalarValue::Int64(Some(value)) => value,
                _ => i64::from(DEFAULT_LGK),
            },
        };
        if !matches!(
            data_type,
            DataType::Int32
                | DataType::Int64
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
                | DataType::Null
        ) {
            let arg = sql_text(args.exprs[0].as_ref());
            let type_name = spark_type_name(&data_type);
            return plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{name}({arg}, {lgk})\" due to data type mismatch: The first parameter requires the (\"INT\" or \"BIGINT\" or \"STRING\" or \"BINARY\") type, however \"{arg}\" has the type \"{type_name}\". SQLSTATE: 42K09"
            );
        }
        let lgk = u8::try_from(lgk)
            .ok()
            .filter(|lgk| (MIN_LGK..=MAX_LGK).contains(lgk))
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "[HLL_INVALID_LG_K] Invalid call to `{name}`; the `lgConfigK` value must be between {MIN_LGK} and {MAX_LGK}, inclusive: {lgk}. SQLSTATE: 22546"
                ))
            })?;
        Ok(Box::new(SketchAccumulator { lgk, sketch: None }))
    }
}

#[derive(Debug)]
struct SketchAccumulator {
    lgk: u8,
    /// `None` until rows or partial sketches arrive.
    sketch: Option<Hll>,
}

impl Accumulator for SketchAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let sketch = self.sketch.get_or_insert_with(|| Hll::new(self.lgk));
        let array = &values[0];
        match array.data_type() {
            DataType::Int32 | DataType::Int64 => {
                let values = cast(array, &DataType::Int64)?;
                for value in values.as_primitive::<Int64Type>().iter().flatten() {
                    sketch.update(&value.to_le_bytes());
                }
            }
            DataType::Null => {}
            data_type => {
                let bytes = match data_type {
                    DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                        cast(array, &DataType::Binary)?
                    }
                    _ => cast(&cast(array, &DataType::Utf8)?, &DataType::Binary)?,
                };
                for value in bytes.as_binary::<i32>().iter().flatten() {
                    if !value.is_empty() {
                        sketch.update(value);
                    }
                }
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for bytes in binary_rows(&states[0])?.into_iter().flatten() {
            let input = decode(&bytes, "hll_sketch_agg")?;
            let buffer = self.sketch.take().unwrap_or_else(|| Hll::new(self.lgk));
            self.sketch = Some(merge_sketches(&buffer, &input));
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Binary(
            self.sketch.as_ref().map(Hll::to_bytes),
        )])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let sketch = self.sketch.clone().unwrap_or_else(|| Hll::new(self.lgk));
        Ok(ScalarValue::Binary(Some(sketch.to_bytes())))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + match &self.sketch {
                Some(Hll::Coupons(coupons)) => coupons.arr.len() * 4,
                Some(Hll::Array(array)) => array.slots.len(),
                None => 0,
            }
    }
}

#[derive(Debug)]
struct UnionAccumulator {
    union: Option<Union>,
    /// `allowDifferentLgConfigK`.
    allow: bool,
}

impl UnionAccumulator {
    /// `HllUnionAgg.mergeSketch`.
    fn merge_sketch(&mut self, sketch: &Hll, direct: bool) -> Result<()> {
        let union = match self.union.take() {
            Some(union) if !(union.gadget.is_empty() && !sketch.is_empty()) => union,
            _ => Union::new(sketch.lgk()),
        };
        let union = self.union.insert(union);
        if !union.gadget.is_empty()
            && !sketch.is_empty()
            && !self.allow
            && union.gadget.lgk() != sketch.lgk()
        {
            return Err(different_lgk(
                union.gadget.lgk(),
                sketch.lgk(),
                "hll_union_agg",
            ));
        }
        union.update(sketch, direct);
        Ok(())
    }
}

impl Accumulator for UnionAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for bytes in binary_rows(&values[0])?.into_iter().flatten() {
            let sketch = decode(&bytes, "hll_union_agg")?;
            self.merge_sketch(&sketch, true)?;
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for bytes in binary_rows(&states[0])?.into_iter().flatten() {
            if bytes.is_empty() {
                continue;
            }
            let sketch = decode(&bytes, "hll_union_agg")?;
            if self.union.is_none() {
                self.union = Some(Union {
                    lg_max_k: sketch.lgk(),
                    gadget: sketch,
                });
            } else {
                self.merge_sketch(&sketch, false)?;
            }
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Binary(Some(
            self.union
                .as_mut()
                .map_or_else(Vec::new, |union| union.result().to_bytes()),
        ))])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let mut union = self
            .union
            .clone()
            .unwrap_or_else(|| Union::new(DEFAULT_LGK));
        Ok(ScalarValue::Binary(Some(union.result().to_bytes())))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + match self.union.as_ref().map(|union| &union.gadget) {
                Some(Hll::Coupons(coupons)) => coupons.arr.len() * 4,
                Some(Hll::Array(array)) => array.slots.len(),
                None => 0,
            }
    }
}

// ---------------------------------------------------------------------------
// Scalar functions
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct HllScalarFunction {
    union: bool,
    signature: Signature,
}

pub(crate) fn scalar_functions() -> Vec<HllScalarFunction> {
    [false, true]
        .map(|union| HllScalarFunction {
            union,
            signature: Signature::variadic_any(Volatility::Immutable),
        })
        .into()
}

impl ScalarUDFImpl for HllScalarFunction {
    fn name(&self) -> &str {
        if self.union {
            "hll_union"
        } else {
            "hll_sketch_estimate"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(if self.union {
            DataType::Binary
        } else {
            DataType::Int64
        })
    }

    // NULL only from a NULL sketch.
    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(&[])?,
            args.arg_fields.iter().any(|field| field.is_nullable()),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let name = self.name();
        let arity = args.args.len();
        let (expected, valid) = if self.union {
            ("[2, 3]", (2..=3).contains(&arity))
        } else {
            ("1", arity == 1)
        };
        if !valid {
            return Err(wrong_args(name, expected, arity));
        }
        let scalar = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let left = binary_rows(&arrays[0])?;
        let result: ArrayRef = if self.union {
            let right = binary_rows(&arrays[1])?;
            let allow = constant_bool(&arrays, 2);
            let mut out = Vec::with_capacity(left.len());
            for (left, right) in left.iter().zip(&right) {
                let (Some(left), Some(right)) = (left, right) else {
                    out.push(None);
                    continue;
                };
                let (left, right) = (decode(left, name)?, decode(right, name)?);
                let (empty_left, empty_right) = (left.is_empty(), right.is_empty());
                if !allow && !empty_left && !empty_right && left.lgk() != right.lgk() {
                    return Err(different_lgk(left.lgk(), right.lgk(), name));
                }
                let lgk = match (empty_left, empty_right) {
                    (true, false) => right.lgk(),
                    (false, true) => left.lgk(),
                    _ => left.lgk().min(right.lgk()),
                };
                let mut union = Union::new(lgk);
                union.update(&left, false);
                union.update(&right, false);
                out.push(Some(union.result().to_bytes()));
            }
            Arc::new(BinaryArray::from_iter(out))
        } else {
            let mut out = Vec::with_capacity(left.len());
            for bytes in &left {
                out.push(match bytes {
                    Some(bytes) => Some((decode(bytes, name)?.estimate() + 0.5).floor() as i64),
                    None => None,
                });
            }
            Arc::new(Int64Array::from(out))
        };
        Ok(if scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&result, 0)?)
        } else {
            ColumnarValue::Array(result)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sketch(lgk: u8, values: std::ops::Range<i64>) -> Hll {
        let mut sketch = Hll::new(lgk);
        for value in values {
            sketch.update(&value.to_le_bytes());
        }
        sketch
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02X}")).collect()
    }

    fn fnv(bytes: &[u8]) -> u64 {
        bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, &byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
        })
    }

    /// Spark's final aggregation over `parts` contiguous partitions.
    fn aggregate(lgk: u8, n: i64, parts: i64) -> Hll {
        let mut buffer = Hll::new(lgk);
        for part in 0..parts {
            let partial = sketch(lgk, part * n / parts..(part + 1) * n / parts);
            let partial = Hll::from_bytes(&partial.to_bytes()).unwrap();
            buffer = merge_sketches(&buffer, &partial);
        }
        buffer
    }

    #[test]
    fn list_sketches_match_spark_bytes() {
        assert_eq!(
            hex(&sketch(12, 0..5).to_bytes()),
            "0201070C03000508CBD7C2042BF2FB06862FF90D7581660781BC5D06000000000000000000000000"
        );
        assert_eq!(
            hex(&Hll::new(12).to_bytes()),
            "0201070C030400080000000000000000000000000000000000000000000000000000000000000000"
        );
    }

    #[test]
    fn estimates_and_bytes_match_datasketches() {
        // Expected values from datasketches-java 6.2.0 (fnv1a-64 of the
        // updatable bytes, and Math.round of the estimate).
        for (lgk, n, parts, expected_fnv, expected_estimate) in EXPECTED {
            let result = aggregate(*lgk, *n, *parts);
            let bytes = result.to_bytes();
            assert_eq!(
                (fnv(&bytes), (result.estimate() + 0.5).floor() as i64),
                (*expected_fnv, *expected_estimate),
                "lgK {lgk}, n {n}, partitions {parts}"
            );
            let decoded = Hll::from_bytes(&bytes).unwrap();
            assert_eq!(decoded.to_bytes(), bytes);
        }
    }

    #[test]
    fn unions_match_datasketches() {
        for (left_lgk, left, right_lgk, right, direct, expected_fnv, expected_estimate) in UNIONS {
            let left = sketch(*left_lgk, left.0..left.1);
            let right = sketch(*right_lgk, right.0..right.1);
            let mut union = Union::new((*left_lgk).min(*right_lgk));
            union.update(&left, *direct);
            union.update(&right, *direct);
            let result = union.result();
            assert_eq!(
                (
                    fnv(&result.to_bytes()),
                    (result.estimate() + 0.5).floor() as i64
                ),
                (*expected_fnv, *expected_estimate),
            );
        }
    }

    include!("spark_sketch_hll_expected.rs");
}
