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
            [value] if is_orderable_scalar(value) => Ok(value.clone()),
            [value, DataType::Boolean] if is_orderable_scalar(value) => Ok(value.clone()),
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
                } else if self.deterministic.unwrap_or(false) {
                    compare_values(ka, kb).unwrap_or(Ordering::Equal).reverse()
                } else {
                    Ordering::Equal
                }
            })
        }) else {
            return ScalarValue::try_from(&self.value_type);
        };
        Ok(candidate.clone())
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self
                .counts
                .iter()
                .map(|(v, _)| v.size() + std::mem::size_of::<u64>())
                .sum::<usize>()
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let mut entries = self.counts.iter().collect::<Vec<_>>();
        entries.sort_by(|(a, _), (b, _)| compare_values(a, b).unwrap_or(Ordering::Equal));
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

#[cfg(test)]
mod tests {
    use super::normalize_mode_key;
    use datafusion::common::ScalarValue;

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
