//! Native Spark SQL `mode` aggregate for orderable scalar Arrow values.
//!
//! NULL values are ignored. Deterministic tie breaking selects the lowest
//! value; the state map is bounded to protect local notebook execution.

use datafusion::arrow::array::{Array, BooleanArray, ListArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, Signature, TypeSignature, Volatility,
};
use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;

const MAX_DISTINCT_VALUES: usize = 100_000;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ModeFunction {
    signature: Signature,
}

impl ModeFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(1), TypeSignature::Any(2)],
                Volatility::Immutable,
            ),
        }
    }
}

impl AggregateUDFImpl for ModeFunction {
    fn name(&self) -> &str {
        "mode"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn supports_within_group_clause(&self) -> bool {
        true
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            // Spark's mode also counts arrays, maps and structs.
            [value] if is_orderable_scalar(value) || value.is_nested() => Ok(value.clone()),
            [value, DataType::Boolean] if is_orderable_scalar(value) || value.is_nested() => {
                Ok(value.clone())
            }
            [_, other] => Err(DataFusionError::Plan(format!(
                "mode deterministic argument must be BOOLEAN, got {other}"
            ))),
            [value] => Err(DataFusionError::Plan(format!(
                "mode requires an orderable scalar value, got {value}"
            ))),
            _ => Err(DataFusionError::Plan(format!(
                "mode expects one or two arguments, got {}",
                args.len()
            ))),
        }
    }
    fn return_field(&self, fields: &[FieldRef]) -> Result<FieldRef> {
        let types = fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect::<Vec<_>>();
        let field = Field::new("mode", self.return_type(&types)?, true);
        let interval_type = fields.first().and_then(|field| {
            field
                .metadata()
                .get(crate::spark_interval_literal_rewrite::SPARK_INTERVAL_TYPE_METADATA)
                .cloned()
        });
        let field = if let Some(interval_type) = interval_type {
            field.with_metadata(
                [(
                    crate::spark_interval_literal_rewrite::SPARK_INTERVAL_TYPE_METADATA.to_owned(),
                    interval_type,
                )]
                .into_iter()
                .collect::<HashMap<_, _>>(),
            )
        } else {
            field
        };
        Ok(Arc::new(field))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let value_type = args.return_field.data_type().clone();
        Ok(vec![
            Arc::new(Field::new(
                format!("{}_values", args.name),
                DataType::List(Arc::new(Field::new("item", value_type, true))),
                false,
            )),
            Arc::new(Field::new(
                format!("{}_counts", args.name),
                DataType::List(Arc::new(Field::new("item", DataType::UInt64, false))),
                false,
            )),
            Arc::new(Field::new(
                format!("{}_deterministic", args.name),
                DataType::Boolean,
                true,
            )),
        ])
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let value_type = args.return_field.data_type().clone();
        Ok(Box::new(ModeAccumulator {
            value_type,
            counts: HashMap::new(),
            inserted: Vec::new(),
            deterministic: None,
            order_by_descending: args.order_bys.first().map(|sort| sort.options.descending),
        }))
    }
}

fn is_orderable_scalar(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Null
            | DataType::Boolean
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
            | DataType::Duration(_)
            | DataType::Interval(_)
    )
}

#[derive(Debug)]
struct ModeAccumulator {
    value_type: DataType,
    counts: HashMap<ScalarValue, u64>,
    /// Distinct values in first-seen order (Spark's map insertion order).
    inserted: Vec<ScalarValue>,
    deterministic: Option<bool>,
    order_by_descending: Option<bool>,
}

impl ModeAccumulator {
    fn add(&mut self, value: ScalarValue, count: u64) -> Result<()> {
        let value = normalize_mode_key(value)?;
        if value.is_null() {
            return Ok(());
        }
        if !self.counts.contains_key(&value) && self.counts.len() >= MAX_DISTINCT_VALUES {
            return Err(DataFusionError::Execution(format!(
                "mode exceeds the local distinct-value limit of {MAX_DISTINCT_VALUES}"
            )));
        }
        if !self.counts.contains_key(&value) {
            self.inserted.push(value.clone());
        }
        let current = self.counts.entry(value).or_default();
        *current = current.checked_add(count).ok_or_else(|| {
            DataFusionError::Execution("mode frequency exceeds UINT64 range".into())
        })?;
        Ok(())
    }
    fn observe_deterministic(&mut self, value: bool) -> Result<()> {
        if self.deterministic.is_some_and(|existing| existing != value) {
            return Err(DataFusionError::Execution(
                "mode deterministic argument must be constant".into(),
            ));
        }
        self.deterministic = Some(value);
        Ok(())
    }
}

/// Spark normalizes floating point values before using them as mode frequency
/// keys: signed zeroes share a bucket and all NaN payloads share a bucket.
/// ScalarValue's Hash/Eq intentionally uses the raw floating point bits, so do
/// this normalization at the aggregate boundary.
fn normalize_mode_key(value: ScalarValue) -> Result<ScalarValue> {
    let value = value.normalize();
    match value {
        ScalarValue::Float16(Some(value)) if value.is_nan() => {
            ScalarValue::Float32(Some(f32::NAN)).cast_to(&DataType::Float16)
        }
        ScalarValue::Float32(Some(value)) if value.is_nan() => {
            Ok(ScalarValue::Float32(Some(f32::NAN)))
        }
        ScalarValue::Float64(Some(value)) if value.is_nan() => {
            Ok(ScalarValue::Float64(Some(f64::NAN)))
        }
        value => Ok(value),
    }
}

impl Accumulator for ModeAccumulator {
    fn update_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let (values, deterministic) = match arrays {
            [values] => (values, None),
            // Ordered-set planning supplies the WITHIN GROUP value as a
            // normal argument and may also retain the ordering expression in
            // the accumulator's input array list. It is not the regular
            // `mode(value, deterministic)` boolean argument.
            [values, _ordering_value] if self.order_by_descending.is_some() => (values, None),
            [values, deterministic] => (
                values,
                Some(
                    deterministic
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal(
                                "mode deterministic input was not BOOLEAN".into(),
                            )
                        })?,
                ),
            ),
            _ => {
                return Err(DataFusionError::Internal(
                    "mode expects one or two input arrays".into(),
                ));
            }
        };
        for row in 0..values.len() {
            if let Some(flags) = deterministic {
                if flags.is_null(row) {
                    return Err(DataFusionError::Execution(
                        "mode deterministic argument must be a non-NULL constant BOOLEAN".into(),
                    ));
                }
                self.observe_deterministic(flags.value(row))?;
            }
            self.add(ScalarValue::try_from_array(values, row)?, 1)?;
        }
        Ok(())
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        let Some((candidate, _max_count)) = self.counts.iter().max_by(|(ka, ca), (kb, cb)| {
            ca.cmp(cb).then_with(|| {
                if let Some(descending) = self.order_by_descending {
                    let ordering = compare_values(ka, kb).unwrap_or(Ordering::Equal);
                    if descending {
                        ordering
                    } else {
                        ordering.reverse()
                    }
                } else {
                    compare_values(ka, kb).unwrap_or(Ordering::Equal).reverse()
                }
            })
        }) else {
            return ScalarValue::try_from(&self.value_type);
        };
        if self.order_by_descending.is_none() && !self.deterministic.unwrap_or(false) {
            // Spark: `buffer.maxBy(_._2)` over its OpenHashMap, i.e. the
            // first most frequent value in hash-slot order.
            let max_count = self.counts[candidate];
            if let Some(first) = open_hash_order(&self.inserted)
                .unwrap_or_default()
                .into_iter()
                .find(|key| self.counts.get(key) == Some(&max_count))
            {
                return Ok(first);
            }
        }
        Ok(candidate.clone())
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self
                .counts
                .iter()
                .map(|(v, _)| v.size() + std::mem::size_of::<u64>())
                .sum::<usize>()
            + self.inserted.iter().map(ScalarValue::size).sum::<usize>()
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let entries = self
            .inserted
            .iter()
            .map(|value| (value, &self.counts[value]))
            .collect::<Vec<_>>();
        let values = entries
            .iter()
            .map(|(v, _)| (*v).clone())
            .collect::<Vec<_>>();
        let counts = entries
            .iter()
            .map(|(_, c)| ScalarValue::UInt64(Some(**c)))
            .collect::<Vec<_>>();
        Ok(vec![
            ScalarValue::List(ScalarValue::new_list(&values, &self.value_type, true)),
            ScalarValue::List(ScalarValue::new_list(&counts, &DataType::UInt64, false)),
            ScalarValue::Boolean(self.deterministic),
        ])
    }
    fn merge_batch(&mut self, states: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let [values, counts, deterministic] = states else {
            return Err(DataFusionError::Internal(
                "mode merge expects values, counts, and deterministic state".into(),
            ));
        };
        let values = values
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| DataFusionError::Internal("mode values state was not a list".into()))?;
        let counts = counts
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| DataFusionError::Internal("mode counts state was not a list".into()))?;
        let deterministic = deterministic
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("mode deterministic state was not BOOLEAN".into())
            })?;
        for row in 0..values.len() {
            if values.is_null(row) || counts.is_null(row) {
                continue;
            }
            if !deterministic.is_null(row) {
                self.observe_deterministic(deterministic.value(row))?;
            }
            let value_array = values.value(row);
            let count_array = counts.value(row);
            if value_array.len() != count_array.len() {
                return Err(DataFusionError::Internal(
                    "mode state lists have different lengths".into(),
                ));
            }
            for i in 0..value_array.len() {
                let count = match ScalarValue::try_from_array(&count_array, i)? {
                    ScalarValue::UInt64(Some(value)) => value,
                    _ => {
                        return Err(DataFusionError::Internal(
                            "mode count state was not UINT64".into(),
                        ));
                    }
                };
                self.add(ScalarValue::try_from_array(&value_array, i)?, count)?;
            }
        }
        Ok(())
    }
}

fn compare_values(a: &ScalarValue, b: &ScalarValue) -> Option<Ordering> {
    match (a, b) {
        (ScalarValue::Float16(Some(a)), ScalarValue::Float16(Some(b)))
            if a.is_nan() || b.is_nan() =>
        {
            Some(a.is_nan().cmp(&b.is_nan()))
        }
        (ScalarValue::Float32(Some(a)), ScalarValue::Float32(Some(b)))
            if a.is_nan() || b.is_nan() =>
        {
            Some(a.is_nan().cmp(&b.is_nan()))
        }
        (ScalarValue::Float64(Some(a)), ScalarValue::Float64(Some(b)))
            if a.is_nan() || b.is_nan() =>
        {
            Some(a.is_nan().cmp(&b.is_nan()))
        }
        _ => a.partial_cmp(b),
    }
}

fn mix_k1(k1: u32) -> u32 {
    k1.wrapping_mul(0xcc9e_2d51).rotate_left(15).wrapping_mul(0x1b87_3593)
}

fn mix_h1(h1: u32, k1: u32) -> u32 {
    (h1 ^ k1).rotate_left(13).wrapping_mul(5).wrapping_add(0xe654_6b64)
}

fn fmix(mut h: u32, length: u32) -> u32 {
    h ^= length;
    h ^= h >> 16;
    h = h.wrapping_mul(0x85eb_ca6b);
    h ^= h >> 13;
    h = h.wrapping_mul(0xc2b2_ae35);
    h ^ (h >> 16)
}

/// Java `hashCode` of the boxed Catalyst value Spark keeps in the map
/// (`UTF8String` hashes its bytes with Spark's Murmur3, seed 42).
fn java_hash(value: &ScalarValue) -> Option<u32> {
    let long = |v: i64| (v ^ ((v as u64) >> 32) as i64) as i32 as u32;
    Some(match value {
        ScalarValue::Int8(Some(v)) => *v as i32 as u32,
        ScalarValue::Int16(Some(v)) => *v as i32 as u32,
        ScalarValue::Int32(Some(v)) | ScalarValue::Date32(Some(v)) => *v as u32,
        ScalarValue::Int64(Some(v))
        | ScalarValue::TimestampMicrosecond(Some(v), _)
        | ScalarValue::Time64Microsecond(Some(v)) => long(*v),
        ScalarValue::Boolean(Some(v)) => if *v { 1231 } else { 1237 },
        ScalarValue::Float32(Some(v)) => {
            if v.is_nan() { 0x7fc0_0000 } else { v.to_bits() }
        }
        ScalarValue::Float64(Some(v)) => {
            long(if v.is_nan() { 0x7ff8_0000_0000_0000 } else { v.to_bits() as i64 })
        }
        ScalarValue::Utf8(Some(text))
        | ScalarValue::LargeUtf8(Some(text))
        | ScalarValue::Utf8View(Some(text)) => {
            let bytes = text.as_bytes();
            let aligned = bytes.len() - bytes.len() % 4;
            let mut h1 = 42_u32;
            for word in bytes[..aligned].chunks_exact(4) {
                h1 = mix_h1(h1, mix_k1(u32::from_le_bytes([word[0], word[1], word[2], word[3]])));
            }
            for &byte in &bytes[aligned..] {
                h1 = mix_h1(h1, mix_k1(byte as i8 as i32 as u32));
            }
            fmix(h1, bytes.len() as u32)
        }
        _ => return None,
    })
}

/// Iteration order of Spark's `OpenHashMap` holding `keys` (inserted in the
/// given order): slot `murmur3_32(hashCode) & mask` with triangular probing,
/// capacity 64 doubling past a 0.7 load factor. `None` for types without a
/// modelled hash or when probing degenerates (crafted collisions), so the
/// caller falls back to the lowest value.
fn open_hash_order(keys: &[ScalarValue]) -> Option<Vec<ScalarValue>> {
    let mut capacity = 64_usize;
    while keys.len() > (capacity as f64 * 0.7) as usize {
        capacity *= 2;
    }
    let mut slots: Vec<Option<&ScalarValue>> = vec![None; capacity];
    let mut probes_left = keys.len().saturating_mul(64);
    for key in keys {
        let hash = fmix(mix_h1(0, mix_k1(java_hash(key)?)), 4) as usize;
        let mut position = hash & (capacity - 1);
        let mut delta = 1;
        while slots[position].is_some() {
            probes_left = probes_left.checked_sub(1)?;
            position = (position + delta) & (capacity - 1);
            delta += 1;
        }
        slots[position] = Some(key);
    }
    Some(slots.into_iter().flatten().cloned().collect())
}

#[cfg(test)]
mod tests {
    use super::normalize_mode_key;
    use datafusion::common::ScalarValue;

    #[test]
    fn ties_follow_spark_open_hash_map_order() {
        // Spark 4.3.0: mode of (1),(2),(2),(3),(3) is 3.
        let order = super::open_hash_order(&[
            ScalarValue::Int32(Some(1)),
            ScalarValue::Int32(Some(2)),
            ScalarValue::Int32(Some(3)),
        ])
        .unwrap();
        let two = order.iter().position(|v| v == &ScalarValue::Int32(Some(2)));
        let three = order.iter().position(|v| v == &ScalarValue::Int32(Some(3)));
        assert!(three < two);
    }

    #[test]
    fn mode_key_canonicalizes_distinct_nan_payloads() {
        let first = normalize_mode_key(ScalarValue::Float64(Some(f64::from_bits(
            0x7ff8_0000_0000_0001,
        ))))
        .expect("first NaN should normalize");
        let second = normalize_mode_key(ScalarValue::Float64(Some(f64::from_bits(
            0x7ff8_0000_0000_0010,
        ))))
        .expect("second NaN should normalize");

        assert_eq!(first, second);
    }
}
