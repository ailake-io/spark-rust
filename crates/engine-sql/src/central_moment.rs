//! Spark `skewness` and `kurtosis`. Mirrors Catalyst's `CentralMomentAgg`
//! update/merge formulas so results match Spark bit for bit; with
//! `spark.sql.legacy.statisticalAggregate=false` (the default) a zero second
//! moment yields NULL instead of NaN.

use std::collections::VecDeque;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, Float64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{Result, ScalarValue, plan_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Signature, Volatility,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Moment {
    Skewness,
    Kurtosis,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct CentralMomentFunction {
    moment: Moment,
    signature: Signature,
}

pub(crate) fn skewness() -> AggregateUDF {
    AggregateUDF::new_from_impl(CentralMomentFunction {
        moment: Moment::Skewness,
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

pub(crate) fn kurtosis() -> AggregateUDF {
    AggregateUDF::new_from_impl(CentralMomentFunction {
        moment: Moment::Kurtosis,
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

const STATE: [&str; 5] = ["n", "avg", "m2", "m3", "m4"];

impl AggregateUDFImpl for CentralMomentFunction {
    fn name(&self) -> &str {
        match self.moment {
            Moment::Skewness => "skewness",
            Moment::Kurtosis => "kurtosis",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [data_type] if data_type.is_numeric() || data_type.is_null() => {
                Ok(vec![DataType::Float64])
            }
            [DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View] => {
                Ok(vec![DataType::Float64])
            }
            _ => plan_err!("{} expects one numeric argument", self.name()),
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(STATE
            .iter()
            .map(|field| {
                Arc::new(Field::new(
                    format!("{}[{field}]", args.name),
                    DataType::Float64,
                    false,
                ))
            })
            .collect())
    }

    fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(CentralMomentAccumulator {
            moment: self.moment,
            ..Default::default()
        }))
    }

    /// Spark recomputes a sliding frame from its rows instead of retracting,
    /// so keep the frame's values and replay them to match its rounding.
    fn create_sliding_accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(SlidingCentralMomentAccumulator {
            moment: self.moment,
            values: VecDeque::new(),
        }))
    }
}

#[derive(Debug)]
struct SlidingCentralMomentAccumulator {
    moment: Moment,
    values: VecDeque<Option<f64>>,
}

fn doubles(values: &ArrayRef) -> Result<Vec<Option<f64>>> {
    let values = cast(values, &DataType::Float64)?;
    Ok(values
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("cast to Float64")
        .iter()
        .collect())
}

impl Accumulator for SlidingCentralMomentAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.values.extend(doubles(&values[0])?);
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        // Frames slide forward, so retracted rows are the oldest ones.
        let count = values[0].len().min(self.values.len());
        self.values.drain(..count);
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn merge_batch(&mut self, _states: &[ArrayRef]) -> Result<()> {
        datafusion::common::not_impl_err!("sliding central moment accumulators are not merged")
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        datafusion::common::not_impl_err!("sliding central moment accumulators have no state")
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let mut accumulator = CentralMomentAccumulator {
            moment: self.moment,
            ..Default::default()
        };
        for value in self.values.iter().flatten() {
            accumulator.update(*value);
        }
        accumulator.evaluate()
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.values.capacity() * size_of::<Option<f64>>()
    }
}

#[derive(Debug)]
struct CentralMomentAccumulator {
    moment: Moment,
    n: f64,
    avg: f64,
    m2: f64,
    m3: f64,
    m4: f64,
}

impl Default for CentralMomentAccumulator {
    fn default() -> Self {
        Self {
            moment: Moment::Skewness,
            n: 0.0,
            avg: 0.0,
            m2: 0.0,
            m3: 0.0,
            m4: 0.0,
        }
    }
}

impl CentralMomentAccumulator {
    fn update(&mut self, value: f64) {
        let n = self.n + 1.0;
        let delta = value - self.avg;
        let delta_n = delta / n;
        let m2 = self.m2 + delta * (delta - delta_n);
        let delta2 = delta * delta;
        let delta_n2 = delta_n * delta_n;
        let m3 = self.m3 - 3.0 * delta_n * m2 + delta * (delta2 - delta_n2);
        let m4 = self.m4 - 4.0 * delta_n * m3 - 6.0 * delta_n2 * m2
            + delta * (delta * delta2 - delta_n * delta_n2);
        self.n = n;
        self.avg += delta_n;
        self.m2 = m2;
        self.m3 = m3;
        self.m4 = m4;
    }

    fn merge(&mut self, [n2, avg2, m2_2, m3_2, m4_2]: [f64; 5]) {
        let n1 = self.n;
        let n = n1 + n2;
        let delta = avg2 - self.avg;
        let delta_n = if n == 0.0 { 0.0 } else { delta / n };
        let m2 = self.m2 + m2_2 + delta * delta_n * n1 * n2;
        let m3 = self.m3
            + m3_2
            + delta_n * delta_n * delta * n1 * n2 * (n1 - n2)
            + 3.0 * delta_n * (n1 * m2_2 - n2 * self.m2);
        let m4 = self.m4
            + m4_2
            + delta_n * delta_n * delta_n * delta * n1 * n2 * (n1 * n1 - n1 * n2 + n2 * n2)
            + 6.0 * delta_n * delta_n * (n1 * n1 * m2_2 + n2 * n2 * self.m2)
            + 4.0 * delta_n * (n1 * m3_2 - n2 * self.m3);
        self.avg += delta_n * n2;
        self.n = n;
        self.m2 = m2;
        self.m3 = m3;
        self.m4 = m4;
    }
}

impl Accumulator for CentralMomentAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for value in doubles(&values[0])?.into_iter().flatten() {
            self.update(value);
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let columns = states
            .iter()
            .map(|state| {
                state
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .expect("Float64 state")
            })
            .collect::<Vec<_>>();
        for row in 0..columns[0].len() {
            self.merge(std::array::from_fn(|field| columns[field].value(row)));
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok([self.n, self.avg, self.m2, self.m3, self.m4]
            .map(|value| ScalarValue::Float64(Some(value)))
            .to_vec())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.n == 0.0 || self.m2 == 0.0 {
            return Ok(ScalarValue::Float64(None));
        }
        let value = match self.moment {
            Moment::Skewness => self.n.sqrt() * self.m3 / (self.m2 * self.m2 * self.m2).sqrt(),
            Moment::Kurtosis => self.n * self.m4 / (self.m2 * self.m2) - 3.0,
        };
        Ok(ScalarValue::Float64(Some(value)))
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }
}
