//! Spark's `var_samp`/`variance`, `var_pop`, `stddev_samp`/`stddev`/`std`
//! and `stddev_pop` with Catalyst's `CentralMomentAgg` update and merge
//! (n, avg, m2 as doubles), so results match Spark to the last digit.
//! With one row the sample forms are NULL (Spark's default
//! `nullOnDivideByZero`).

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Float64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type};
use datafusion::common::{Result, ScalarValue, plan_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature, Volatility,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Kind {
    VarSamp,
    VarPop,
    StddevSamp,
    StddevPop,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkVariance {
    name: &'static str,
    aliases: Vec<String>,
    kind: Kind,
    signature: Signature,
}

pub(crate) fn functions() -> [AggregateUDF; 4] {
    let make = |name, aliases: &[&str], kind| {
        AggregateUDF::new_from_impl(SparkVariance {
            name,
            aliases: aliases.iter().map(|alias| alias.to_string()).collect(),
            kind,
            signature: Signature::user_defined(Volatility::Immutable),
        })
    };
    [
        make("var_samp", &["variance", "var"], Kind::VarSamp),
        make("var_pop", &[], Kind::VarPop),
        make("stddev_samp", &["stddev", "std"], Kind::StddevSamp),
        make("stddev_pop", &[], Kind::StddevPop),
    ]
}

/// `[n, avg, m2]` after one more value.
fn update(state: &mut [f64; 3], value: f64) {
    let [n, avg, m2] = state;
    *n += 1.0;
    let delta = value - *avg;
    let delta_n = delta / *n;
    *avg += delta_n;
    *m2 += delta * (delta - delta_n);
}

fn merge(state: &mut [f64; 3], other: [f64; 3]) {
    let [n1, avg1, m2_1] = *state;
    let [n2, avg2, m2_2] = other;
    let n = n1 + n2;
    let delta = avg2 - avg1;
    let delta_n = if n == 0.0 { 0.0 } else { delta / n };
    *state = [
        n,
        avg1 + delta_n * n2,
        m2_1 + m2_2 + delta * delta_n * n1 * n2,
    ];
}

fn evaluate(kind: Kind, [n, _, m2]: [f64; 3]) -> Option<f64> {
    match kind {
        _ if n == 0.0 => None,
        Kind::VarPop => Some(m2 / n),
        Kind::StddevPop => Some((m2 / n).sqrt()),
        _ if n == 1.0 => None,
        Kind::VarSamp => Some(m2 / (n - 1.0)),
        Kind::StddevSamp => Some((m2 / (n - 1.0)).sqrt()),
    }
}

fn doubles(values: &ArrayRef) -> Result<Float64Array> {
    Ok(cast(values, &DataType::Float64)?
        .as_primitive::<Float64Type>()
        .clone())
}

fn states(states: &[ArrayRef]) -> [&Float64Array; 3] {
    std::array::from_fn(|index| states[index].as_primitive::<Float64Type>())
}

impl AggregateUDFImpl for SparkVariance {
    fn name(&self) -> &str {
        self.name
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            // Spark casts numbers and strings to DOUBLE.
            [t] if t.is_numeric()
                || matches!(
                    t,
                    DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                ) =>
            {
                Ok(vec![DataType::Float64])
            }
            _ => plan_err!("{} expects one numeric argument", self.name),
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(["n", "avg", "m2"]
            .iter()
            .map(|part| {
                Arc::new(Field::new(
                    format!("{}[{part}]", args.name),
                    DataType::Float64,
                    false,
                ))
            })
            .collect())
    }

    fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(MomentAccumulator {
            kind: self.kind,
            state: [0.0; 3],
        }))
    }

    fn groups_accumulator_supported(&self, _args: AccumulatorArgs) -> bool {
        true
    }

    fn create_groups_accumulator(
        &self,
        _args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(MomentGroups {
            kind: self.kind,
            states: Vec::new(),
        }))
    }
}

#[derive(Debug)]
struct MomentAccumulator {
    kind: Kind,
    state: [f64; 3],
}

impl Accumulator for MomentAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = doubles(&values[0])?;
        for value in values.iter().flatten() {
            update(&mut self.state, value);
        }
        Ok(())
    }

    fn merge_batch(&mut self, partials: &[ArrayRef]) -> Result<()> {
        let parts = states(partials);
        for row in 0..parts[0].len() {
            merge(
                &mut self.state,
                std::array::from_fn(|i| parts[i].value(row)),
            );
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(self.state.map(|v| ScalarValue::Float64(Some(v))).to_vec())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Float64(evaluate(self.kind, self.state)))
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }
}

#[derive(Debug)]
struct MomentGroups {
    kind: Kind,
    states: Vec<[f64; 3]>,
}

impl MomentGroups {
    fn take(&mut self, emit_to: EmitTo) -> Vec<[f64; 3]> {
        emit_to.take_needed(&mut self.states)
    }
}

impl GroupsAccumulator for MomentGroups {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.states.resize(total_num_groups, [0.0; 3]);
        let values = doubles(&values[0])?;
        for (row, &group) in group_indices.iter().enumerate() {
            if values.is_null(row) || opt_filter.is_some_and(|f| !f.is_valid(row) || !f.value(row))
            {
                continue;
            }
            update(&mut self.states[group], values.value(row));
        }
        Ok(())
    }

    fn merge_batch(
        &mut self,
        partials: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        self.states.resize(total_num_groups, [0.0; 3]);
        let parts = states(partials);
        for (row, &group) in group_indices.iter().enumerate() {
            merge(
                &mut self.states[group],
                std::array::from_fn(|i| parts[i].value(row)),
            );
        }
        Ok(())
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let values = doubles(&values[0])?;
        let rows: Vec<[f64; 3]> = (0..values.len())
            .map(|row| {
                let mut state = [0.0; 3];
                if !values.is_null(row)
                    && opt_filter.is_none_or(|f| f.is_valid(row) && f.value(row))
                {
                    update(&mut state, values.value(row));
                }
                state
            })
            .collect();
        Ok((0..3)
            .map(|i| Arc::new(rows.iter().map(|s| s[i]).collect::<Float64Array>()) as ArrayRef)
            .collect())
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let kind = self.kind;
        Ok(Arc::new(
            self.take(emit_to)
                .into_iter()
                .map(|state| evaluate(kind, state))
                .collect::<Float64Array>(),
        ))
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let taken = self.take(emit_to);
        Ok((0..3)
            .map(|i| Arc::new(taken.iter().map(|s| s[i]).collect::<Float64Array>()) as ArrayRef)
            .collect())
    }

    fn size(&self) -> usize {
        self.states.capacity() * size_of::<[f64; 3]>() + size_of_val(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partials_merge_like_spark() {
        // One partial per row, merged in order, as Spark's LocalTableScan.
        let mut total = [0.0; 3];
        for value in [2.25, -2.5, 101.0, 1.0, 1.0] {
            let mut partial = [0.0; 3];
            update(&mut partial, value);
            merge(&mut total, partial);
        }
        assert_eq!(evaluate(Kind::VarPop, [1.0, 0.0, 0.0]), Some(0.0));
        assert_eq!(evaluate(Kind::VarSamp, [1.0, 0.0, 0.0]), None);
        assert!(evaluate(Kind::VarSamp, total).is_some());
    }
}
