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
use datafusion::common::{DataFusionError, Result, ScalarValue, exec_err};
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
        if self.family == Family::Theta {
            self.ds_trim_if_needed();
        } else {
            self.trim();
        }
    }

    /// DataSketches theta-sketch trimming: the update sketch holds up to
    /// `2 * nominalEntries` hashes and, once occupancy passes 15/16 of
    /// capacity, trims to the `nominalEntries` smallest hashes with
    /// theta set to the next-smallest retained hash. This reproduces
    /// DS retained sets (and serialized bytes) for sequential updates.
    fn ds_trim_if_needed(&mut self) {
        let nominal = 1_usize << self.lgk;
        let capacity = nominal * 2;
        if self.entries.len() > capacity * 15 / 16 {
            if let Some((&theta_new, _)) = self.entries.iter().nth(nominal) {
                self.theta = theta_new;
                self.entries.retain(|hash, _| *hash < theta_new);
            }
        }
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
            // DataSketches hashes live in [0, 2^63) (>>> 1 applied), so
            // theta is a fraction of 2^63 of the hash space.
            self.theta as f64 / 9223372036854775808.0_f64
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
        match self.family {
            Family::Theta => self.encode_ds_theta(),
            Family::TupleDouble | Family::TupleInteger => self.encode_ds_tuple(),
            Family::Hll => self.encode_internal(),
        }
    }

    /// Our own layout, which keeps lgK and the summary mode.
    fn encode_internal(&self) -> Vec<u8> {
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

    /// DataSketches `CompactSketch.toByteArrayCompressed()`, as Spark
    /// serializes theta sketches: empty → v3 8-byte preamble; one hash in
    /// exact mode → v3 single-item; otherwise v4: [preLongs (1, or 2 with
    /// theta), serVer=4, family=3, entryBits, numEntriesBytes, flags 0x1A,
    /// seedHash i16 LE, (thetaLong u64 LE), numEntries LE in
    /// numEntriesBytes] then the deltas between sorted hashes (from 0)
    /// bit-packed MSB first, `entryBits` each.
    fn encode_ds_theta(&self) -> Vec<u8> {
        if self.entries.is_empty() {
            return vec![1, 3, 3, 0, 0, 0x1E, 0, 0];
        }
        let trimmed = self.theta != u64::MAX;
        let seed_hash = ds_seed_hash().to_le_bytes();
        if self.entries.len() == 1 && !trimmed {
            let mut bytes = vec![1, 3, 3, 0, 0, 0x3A, seed_hash[0], seed_hash[1]];
            bytes.extend_from_slice(&self.entries.keys().next().unwrap().to_le_bytes());
            return bytes;
        }
        let count = self.entries.len();
        let mut previous = 0u64;
        let deltas: Vec<u64> = self
            .entries
            .keys()
            .map(|&hash| {
                let delta = hash - previous;
                previous = hash;
                delta
            })
            .collect();
        let entry_bits = 64
            - deltas
                .iter()
                .fold(0, |ored, delta| ored | delta)
                .leading_zeros();
        let count_bytes = (32 - (count as u32).leading_zeros()).div_ceil(8) as usize;
        let mut bytes = vec![
            if trimmed { 2 } else { 1 },
            4,
            3,
            entry_bits as u8,
            count_bytes as u8,
            0x1A,
            seed_hash[0],
            seed_hash[1],
        ];
        if trimmed {
            bytes.extend_from_slice(&self.theta.to_le_bytes());
        }
        bytes.extend_from_slice(&(count as u32).to_le_bytes()[..count_bytes]);
        let start = bytes.len();
        bytes.resize(start + (entry_bits as usize * count).div_ceil(8), 0);
        let mut bit = start * 8;
        for delta in deltas {
            for shift in (0..entry_bits).rev() {
                if (delta >> shift) & 1 == 1 {
                    bytes[bit / 8] |= 0x80 >> (bit % 8);
                }
                bit += 1;
            }
        }
        bytes
    }

    /// Partial-aggregate state: like [`Self::encode`], but a theta sketch
    /// uses the uncompressed v3 layout with lgNomLongs set, so lgK survives.
    fn encode_state(&self) -> Vec<u8> {
        if self.family != Family::Theta {
            return self.encode_internal();
        }
        let seed_hash = ds_seed_hash().to_le_bytes();
        let mut bytes = vec![3, 3, 3, self.lgk, 0, 0x1A, seed_hash[0], seed_hash[1]];
        bytes.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&1.0_f32.to_le_bytes());
        bytes.extend_from_slice(&self.theta.to_le_bytes());
        for hash in self.entries.keys() {
            bytes.extend_from_slice(&hash.to_le_bytes());
        }
        bytes
    }

    fn decode_ds_theta(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 8 || bytes[1] != 3 || bytes[2] != 3 {
            return Err(corrupt());
        }
        let preamble_longs = usize::from(bytes[0]);
        if !(1..=8).contains(&preamble_longs) {
            return Err(corrupt());
        }
        let preamble_bytes = preamble_longs * 8;
        if bytes.len() < preamble_bytes {
            return Err(corrupt());
        }
        // A 1-long preamble is empty, or one hash when the single-item flag is set.
        let retained = if preamble_longs >= 2 {
            u32::from_le_bytes(bytes[8..12].try_into().map_err(|_| corrupt())?) as usize
        } else if bytes[5] & 0x20 != 0 {
            1
        } else {
            0
        };
        if bytes.len() != preamble_bytes + retained * 8 {
            return Err(corrupt());
        }
        // thetaLong slot present only when preamble has >= 3 longs;
        // 1-2 long preambles are empty/exact sketches (theta = 1.0).
        let theta = if preamble_longs >= 3 {
            u64::from_le_bytes(bytes[16..24].try_into().map_err(|_| corrupt())?)
        } else {
            u64::MAX
        };
        let mut sketch = Self::new(Family::Theta, ds_lgk(bytes[3], retained), Mode::AlwaysOne)?;
        sketch.theta = theta;
        for chunk in bytes[preamble_bytes..].chunks_exact(8) {
            let hash = u64::from_le_bytes(chunk.try_into().map_err(|_| corrupt())?);
            sketch.entries.insert(hash, 1.0);
        }
        Ok(sketch)
    }

    /// DataSketches tuple `CompactSketch.toByteArray()` as Spark writes it:
    /// [preLongs (1 empty or one exact entry, 2 exact, 3 with theta),
    /// serVer=3, family=9, type=1 (compact), 0, flags (0x0A, 0x0E empty),
    /// seedHash i16 LE, (count i32 LE, 0 i32, (thetaLong u64 LE))], then
    /// per entry its hash u64 LE and summary (f64 or i32 LE, then the mode
    /// byte), in the slot order of the Union's hash table.
    fn encode_ds_tuple(&self) -> Vec<u8> {
        let seed_hash = ds_seed_hash().to_le_bytes();
        if self.entries.is_empty() {
            return vec![1, 3, 9, 1, 0, 0x0E, seed_hash[0], seed_hash[1]];
        }
        let trimmed = self.theta != u64::MAX;
        let preamble = if trimmed {
            3
        } else if self.entries.len() == 1 {
            1
        } else {
            2
        };
        let mut bytes = vec![preamble, 3, 9, 1, 0, 0x0A, seed_hash[0], seed_hash[1]];
        if preamble >= 2 {
            bytes.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
            bytes.extend_from_slice(&[0; 4]);
        }
        if trimmed {
            bytes.extend_from_slice(&self.theta.to_le_bytes());
        }
        let hashes: Vec<u64> = self.entries.keys().copied().collect();
        for hash in ds_table_order(&hashes, self.lgk) {
            bytes.extend_from_slice(&hash.to_le_bytes());
            let summary = self.entries[&hash];
            if self.family == Family::TupleInteger {
                bytes.extend_from_slice(&(summary as i32).to_le_bytes());
            } else {
                bytes.extend_from_slice(&summary.to_le_bytes());
            }
            bytes.push(self.mode.code());
        }
        bytes
    }

    fn decode_ds_tuple(bytes: &[u8]) -> Result<Self> {
        let header = bytes.get(..8).ok_or_else(corrupt)?;
        let preamble = usize::from(header[0]);
        if !(1..=3).contains(&preamble) || header[3] != 1 {
            return Err(corrupt());
        }
        let empty = header[5] & 0x04 != 0;
        let count = match preamble {
            _ if empty => 0,
            1 => 1,
            _ => u32::from_le_bytes(
                bytes
                    .get(8..12)
                    .ok_or_else(corrupt)?
                    .try_into()
                    .map_err(|_| corrupt())?,
            ) as usize,
        };
        let theta = if preamble == 3 {
            u64::from_le_bytes(
                bytes
                    .get(16..24)
                    .ok_or_else(corrupt)?
                    .try_into()
                    .map_err(|_| corrupt())?,
            )
        } else {
            u64::MAX
        };
        let body = bytes.get(preamble * 8..).ok_or_else(corrupt)?;
        let (family, width) = match (count, body.len().checked_div(count)) {
            (0, _) => (Family::TupleDouble, 0),
            (_, Some(17)) if body.len() == 17 * count => (Family::TupleDouble, 17),
            (_, Some(13)) if body.len() == 13 * count => (Family::TupleInteger, 13),
            _ => return Err(corrupt()),
        };
        let mode = match body.get(width - 1) {
            Some(&code) if width > 0 => Mode::from_code(code)?,
            _ => Mode::Sum,
        };
        let mut sketch = Self::new(family, ds_lgk(0, count), mode)?;
        sketch.theta = theta;
        for entry in body.chunks_exact(width.max(1)).take(count) {
            let hash = u64::from_le_bytes(entry[..8].try_into().map_err(|_| corrupt())?);
            let summary = if family == Family::TupleInteger {
                f64::from(i32::from_le_bytes(
                    entry[8..12].try_into().map_err(|_| corrupt())?,
                ))
            } else {
                f64::from_le_bytes(entry[8..16].try_into().map_err(|_| corrupt())?)
            };
            sketch.entries.insert(hash, summary);
        }
        Ok(sketch)
    }

    /// The compressed (serial version 4) compact theta sketch.
    fn decode_ds_theta_v4(bytes: &[u8]) -> Result<Self> {
        let header = bytes.get(..8).ok_or_else(corrupt)?;
        let (preamble_longs, entry_bits, count_bytes) = (
            usize::from(header[0]),
            u32::from(header[3]),
            usize::from(header[4]),
        );
        if !(1..=2).contains(&preamble_longs)
            || !(1..=64).contains(&entry_bits)
            || !(1..=4).contains(&count_bytes)
        {
            return Err(corrupt());
        }
        let mut at = preamble_longs * 8;
        let theta = if preamble_longs == 2 {
            u64::from_le_bytes(
                bytes
                    .get(8..16)
                    .ok_or_else(corrupt)?
                    .try_into()
                    .map_err(|_| corrupt())?,
            )
        } else {
            u64::MAX
        };
        let mut count = 0usize;
        for (i, byte) in bytes
            .get(at..at + count_bytes)
            .ok_or_else(corrupt)?
            .iter()
            .enumerate()
        {
            count |= usize::from(*byte) << (8 * i);
        }
        at += count_bytes;
        // A compact sketch holds at most 2^26 (largest nominal size) hashes.
        if count > 1 << 26 || bytes.len() != at + (entry_bits as usize * count).div_ceil(8) {
            return Err(corrupt());
        }
        let mut sketch = Self::new(Family::Theta, ds_lgk(0, count), Mode::AlwaysOne)?;
        sketch.theta = theta;
        let (mut bit, mut previous) = (at * 8, 0u64);
        for _ in 0..count {
            let mut delta = 0u64;
            for _ in 0..entry_bits {
                delta = (delta << 1) | u64::from((bytes[bit / 8] >> (7 - bit % 8)) & 1);
                bit += 1;
            }
            // Hashes are distinct and ascending: a zero delta is corrupt.
            if delta == 0 {
                return Err(corrupt());
            }
            previous = previous.checked_add(delta).ok_or_else(corrupt)?;
            sketch.entries.insert(previous, 1.0);
        }
        Ok(sketch)
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() >= 8 && bytes[1] == 3 && bytes[2] == 3 && (1..=8).contains(&bytes[0]) {
            return Self::decode_ds_theta(bytes);
        }
        if bytes.len() >= 8 && bytes[1] == 4 && bytes[2] == 3 {
            return Self::decode_ds_theta_v4(bytes);
        }
        if bytes.len() >= 8 && bytes[1] == 3 && bytes[2] == 9 {
            return Self::decode_ds_tuple(bytes);
        }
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
        // An empty DataSketches tuple sketch does not say its summary type.
        if is_tuple(sketch.family) && is_tuple(family) && sketch.entries.is_empty() {
            sketch.family = family;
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
/// DataSketches MurmurHash3 x64-128 (seed 9001) first long, matching
/// `org.apache.datasketches.hash.MurmurHash3` exactly.
fn murmur3_x64_128(data: &[u8], seed: u64) -> (u64, u64) {
    const C1: u64 = 0x87c3_7b91_1142_53d5;
    const C2: u64 = 0x4cf5_ad43_2745_937f;
    let mut h1 = seed;
    let mut h2 = seed;
    let mut blocks = data.chunks_exact(16);
    for block in &mut blocks {
        let mut k1 = u64::from_le_bytes(block[0..8].try_into().unwrap());
        let mut k2 = u64::from_le_bytes(block[8..16].try_into().unwrap());
        k1 = k1.wrapping_mul(C1);
        k1 = k1.rotate_left(31);
        k1 = k1.wrapping_mul(C2);
        h1 ^= k1;
        h1 = h1.rotate_left(27);
        h1 = h1.wrapping_add(h2);
        h1 = h1.wrapping_mul(5).wrapping_add(0x52dc_e729);
        k2 = k2.wrapping_mul(C2);
        k2 = k2.rotate_left(33);
        k2 = k2.wrapping_mul(C1);
        h2 ^= k2;
        h2 = h2.rotate_left(31);
        h2 = h2.wrapping_add(h1);
        h2 = h2.wrapping_mul(5).wrapping_add(0x3849_5ab5);
    }
    let tail = blocks.remainder();
    let mut k1: u64 = 0;
    let mut k2: u64 = 0;
    let tl = tail.len();
    if tl >= 15 {
        k2 ^= u64::from(tail[14]) << 48;
    }
    if tl >= 14 {
        k2 ^= u64::from(tail[13]) << 40;
    }
    if tl >= 13 {
        k2 ^= u64::from(tail[12]) << 32;
    }
    if tl >= 12 {
        k2 ^= u64::from(tail[11]) << 24;
    }
    if tl >= 11 {
        k2 ^= u64::from(tail[10]) << 16;
    }
    if tl >= 10 {
        k2 ^= u64::from(tail[9]) << 8;
    }
    if tl >= 9 {
        k2 ^= u64::from(tail[8]);
        k2 = k2.wrapping_mul(C2);
        k2 = k2.rotate_left(33);
        k2 = k2.wrapping_mul(C1);
        h2 ^= k2;
    }
    if tl >= 8 {
        k1 ^= u64::from(tail[7]) << 56;
    }
    if tl >= 7 {
        k1 ^= u64::from(tail[6]) << 48;
    }
    if tl >= 6 {
        k1 ^= u64::from(tail[5]) << 40;
    }
    if tl >= 5 {
        k1 ^= u64::from(tail[4]) << 32;
    }
    if tl >= 4 {
        k1 ^= u64::from(tail[3]) << 24;
    }
    if tl >= 3 {
        k1 ^= u64::from(tail[2]) << 16;
    }
    if tl >= 2 {
        k1 ^= u64::from(tail[1]) << 8;
    }
    if tl >= 1 {
        k1 ^= u64::from(tail[0]);
        k1 = k1.wrapping_mul(C1);
        k1 = k1.rotate_left(31);
        k1 = k1.wrapping_mul(C2);
        h1 ^= k1;
    }
    let len = data.len() as u64;
    h1 ^= len;
    h2 ^= len;
    h1 = h1.wrapping_add(h2);
    h2 = h2.wrapping_add(h1);
    let fmix = |mut k: u64| {
        k ^= k >> 33;
        k = k.wrapping_mul(0xff51_afd7_ed55_8ccd);
        k ^= k >> 33;
        k = k.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        k ^= k >> 33;
        k
    };
    h1 = fmix(h1);
    h2 = fmix(h2);
    h1 = h1.wrapping_add(h2);
    h2 = h2.wrapping_add(h1);
    (h1, h2)
}

/// DataSketches theta hash: murmur3 x64-128 first long (seed 9001), logical-shifted right by 1.
fn ds_hash64(data: &[u8]) -> u64 {
    murmur3_x64_128(data, 9001).0 >> 1
}

/// DataSketches seed hash for the default theta seed (9001):
/// `(short)(MurmurHash3.hash(new long[]{seed}, 0)[0] & 0xFFFF)`.
/// `hashes` in the slot order of a DataSketches QuickSelect hash table of
/// nominal size 2^`lg_nominal` that received them in ascending order: the
/// table starts at 2^((lgNom + 1 - 5) % 3 + 5) slots and grows 8x (up to
/// 2^(lgNom + 1)) past half full; slot = hash & mask, probing by
/// 2 * ((hash >> lg) & 127) + 1.
fn ds_table_order(hashes: &[u64], lg_nominal: u8) -> Vec<u64> {
    let max_lg = u32::from(lg_nominal) + 1;
    let mut lg = if max_lg <= 5 { 5 } else { (max_lg - 5) % 3 + 5 };
    while lg < max_lg && hashes.len() > (1usize << lg) / 2 {
        lg = (lg + 3).min(max_lg);
    }
    let mask = (1usize << lg) - 1;
    let mut table = vec![0u64; mask + 1];
    if hashes.len() > mask {
        return hashes.to_vec();
    }
    // Honest hashes need a few probes each; crafted ones fall back to
    // sorted order instead of quadratic probing.
    let mut budget = hashes.len().saturating_mul(64);
    for &hash in hashes {
        let stride = 2 * ((hash >> lg) as usize & 127) + 1;
        let mut slot = hash as usize & mask;
        while table[slot] != 0 {
            if budget == 0 {
                return hashes.to_vec();
            }
            budget -= 1;
            slot = (slot + stride) & mask;
        }
        table[slot] = hash;
    }
    table.into_iter().filter(|&hash| hash != 0).collect()
}

/// lgK for a decoded compact sketch: its lgNomLongs, else enough for `retained`.
fn ds_lgk(lg_nominal: u8, retained: usize) -> u8 {
    if lg_nominal >= 4 {
        lg_nominal
    } else {
        retained
            .next_power_of_two()
            .max(16)
            .trailing_zeros()
            .clamp(4, 26) as u8
    }
}

fn ds_seed_hash() -> u16 {
    (murmur3_x64_128(&9001_i64.to_le_bytes(), 0).0 & 0xFFFF) as u16
}

/// Per-row hashes of an input column; NULLs (and empty strings, like
/// DataSketches) are skipped.
fn row_hashes(array: &ArrayRef, _family: Family) -> Result<Vec<Option<u64>>> {
    // All sketch families share DataSketches' MurmurHash3 hashing in
    // Spark's integration (cross-family intersections require it).
    ds_row_hashes(array)
}

/// DataSketches-compatible per-row hashes for theta sketches.
fn ds_row_hashes(array: &ArrayRef) -> Result<Vec<Option<u64>>> {
    let data_type = array.data_type();
    if data_type == &DataType::Boolean {
        let values = cast(array, &DataType::Int64)?;
        return Ok(values
            .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
            .iter()
            .map(|value| value.map(|value| ds_hash64(&value.to_le_bytes())))
            .collect());
    }
    if data_type.is_integer() {
        let values = cast(array, &DataType::Int64)?;
        return Ok(values
            .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
            .iter()
            .map(|value| value.map(|value| ds_hash64(&value.to_le_bytes())))
            .collect());
    }
    if data_type.is_floating() || matches!(data_type, DataType::Decimal128(..)) {
        let values = cast(array, &DataType::Float64)?;
        return Ok(values
            .as_primitive::<datafusion::arrow::datatypes::Float64Type>()
            .iter()
            .map(|value| {
                value.map(|value| {
                    // DataSketches canonicalizes -0.0 to 0.0, and
                    // Double.doubleToLongBits canonicalizes NaN.
                    let bits = if value.is_nan() {
                        0x7ff8_0000_0000_0000_u64
                    } else if value == 0.0 {
                        0
                    } else {
                        value.to_bits()
                    };
                    ds_hash64(&bits.to_le_bytes())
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
                .map(|value| ds_hash64(value))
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
    let (low, high) = family.lgk_range();
    match u8::try_from(value) {
        Ok(lgk) if (low..=high).contains(&lgk) => Ok(lgk),
        _ => exec_err!(
            "[{}_INVALID_LG_K] lgConfigK must be between {low} and {high}, got {value}",
            family.label().to_ascii_uppercase()
        ),
    }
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

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if self.kind != AggKind::Build {
            binary_input(&args, self.name())?;
        }
        // Constant parameters are read from the first batch.
        Ok(Box::new(SketchAccumulator {
            family: self.family,
            kind: self.kind,
            sketch: None,
            empty_intersection: true,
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
                    // Union keeps the smaller k, as DataSketches does; a
                    // theta union is sized by theta_union_agg's argument.
                    if other.lgk < sketch.lgk && self.family != Family::Theta {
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
                let hashes = row_hashes(&values[0], self.family)?;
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
                let theta_lgk = (self.family == Family::Theta && self.kind == AggKind::Union)
                    .then(|| lgk_arg(values, 1, Family::Theta))
                    .transpose()?;
                for bytes in binary_rows(&values[0])?.into_iter().flatten() {
                    let mut sketch = Sketch::decode_as(&bytes, self.family, false)?;
                    if let Some(lgk) = theta_lgk {
                        sketch.lgk = lgk;
                        sketch.trim();
                    }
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
            self.sketch.as_ref().map(Sketch::encode_state),
        )])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let mut sketch = match &self.sketch {
            Some(sketch) => sketch.clone(),
            None => Sketch::new(self.family, self.family.default_lgk(), Mode::Sum)?,
        };
        // Spark returns the theta Union's result: the k smallest hashes.
        if sketch.family == Family::Theta {
            sketch.trim();
        }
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
                        // Spark's theta_union(a, b, lgNomEntries = 12) sizes
                        // the union by its argument, not by the inputs.
                        sketch.lgk = if self.family == Family::Theta {
                            lgk_arg(&arrays, 2, Family::Theta)?
                        } else {
                            sketch.lgk.min(other.lgk)
                        };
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
            sketch.insert(ds_hash64(&value.to_le_bytes()), *value as f64);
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
        // DataSketches theta sketches are sets: the binary format carries
        // no weights, so a round trip preserves hashes with weight 1.0.
        let decoded = Sketch::decode(&union.encode()).unwrap();
        assert_eq!(
            decoded.entries.keys().collect::<Vec<_>>(),
            union.entries.keys().collect::<Vec<_>>()
        );
        assert!(decoded.entries.values().all(|&w| w == 1.0));
    }

    #[test]
    fn estimates_above_k_stay_close() {
        let mut sketch = Sketch::new(Family::Hll, 10, Mode::Sum).unwrap();
        for value in 0..100_000_i64 {
            sketch.insert(ds_hash64(&value.to_le_bytes()), 0.0);
        }
        let error = (sketch.estimate() - 100_000.0).abs() / 100_000.0;
        assert!(error < 0.1, "relative error {error}");
    }
}
