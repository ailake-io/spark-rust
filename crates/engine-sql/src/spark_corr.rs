//! Spark's `corr(x, y)`, `regr_r2`, `regr_sxx`, `regr_syy`, `regr_sxy`, `regr_slope` and
//! `regr_intercept` with Catalyst's
//! `PearsonCorrelation` update/merge, so results match Spark to the last
//! digit. Rows with a NULL in either argument are skipped; zero variance
//! yields NULL (Spark's default `nullOnDivideByZero`), and `regr_r2` is 1
//! when only the dependent variable is constant.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type};
use datafusion::common::{Result, ScalarValue, plan_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Signature, Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkPearson {
    name: &'static str,
    signature: Signature,
}

pub(crate) fn regr_sums() -> [AggregateUDF; 5] {
    [
        pearson("regr_sxx"),
        pearson("regr_syy"),
        pearson("regr_sxy"),
        pearson("regr_slope"),
        pearson("regr_intercept"),
    ]
}

pub(crate) fn corr() -> AggregateUDF {
    pearson("corr")
}

pub(crate) fn regr_r2() -> AggregateUDF {
    pearson("regr_r2")
}

fn pearson(name: &'static str) -> AggregateUDF {
    AggregateUDF::new_from_impl(SparkPearson {
        name,
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

const STATE: [&str; 8] = ["n", "x_avg", "y_avg", "ck", "x_mk", "y_mk", "x_m2", "y_m2"];

impl AggregateUDFImpl for SparkPearson {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [a, b]
                if [a, b].iter().all(|t| {
                    // Spark casts STRING inputs to DOUBLE.
                    t.is_numeric()
                        || matches!(
                            t,
                            DataType::Null
                                | DataType::Utf8
                                | DataType::LargeUtf8
                                | DataType::Utf8View
                        )
                }) =>
            {
                Ok(vec![DataType::Float64, DataType::Float64])
            }
            _ => plan_err!("{} expects two numeric arguments", self.name),
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(STATE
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
        Ok(Box::new(PearsonAccumulator {
            name: self.name,
            state: [0.0; 8],
        }))
    }
}

#[derive(Debug)]
struct PearsonAccumulator {
    name: &'static str,
    /// n, x_avg, y_avg, ck, x_mk, y_mk (PearsonCorrelation) and x_m2, y_m2
    /// (CentralMomentAgg's update, used by regr_sxx/regr_syy).
    state: [f64; 8],
}

impl Accumulator for PearsonAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let xs = cast(&values[0], &DataType::Float64)?;
        let ys = cast(&values[1], &DataType::Float64)?;
        let (xs, ys) = (
            xs.as_primitive::<Float64Type>(),
            ys.as_primitive::<Float64Type>(),
        );
        let [n, x_avg, y_avg, ck, x_mk, y_mk, x_m2, y_m2] = &mut self.state;
        for row in 0..xs.len() {
            if xs.is_null(row) || ys.is_null(row) {
                continue;
            }
            let (x, y) = (xs.value(row), ys.value(row));
            *n += 1.0;
            let dx = x - *x_avg;
            let dy = y - *y_avg;
            let (dx_n, dy_n) = (dx / *n, dy / *n);
            *x_m2 += dx * (dx - dx_n);
            *y_m2 += dy * (dy - dy_n);
            *x_avg += dx_n;
            *y_avg += dy_n;
            *ck += dx * (y - *y_avg);
            *x_mk += dx * (x - *x_avg);
            *y_mk += dy * (y - *y_avg);
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let parts = states
            .iter()
            .map(|state| state.as_primitive::<Float64Type>())
            .collect::<Vec<_>>();
        for row in 0..parts[0].len() {
            let other: [f64; 8] = std::array::from_fn(|index| parts[index].value(row));
            let [n1, x1, y1, ck1, xm1, ym1, xc1, yc1] = self.state;
            let [n2, x2, y2, ck2, xm2, ym2, xc2, yc2] = other;
            let n = n1 + n2;
            let dx = x2 - x1;
            let dy = y2 - y1;
            let (dx_n, dy_n) = if n == 0.0 {
                (0.0, 0.0)
            } else {
                (dx / n, dy / n)
            };
            self.state = [
                n,
                x1 + dx_n * n2,
                y1 + dy_n * n2,
                ck1 + ck2 + dx * dy_n * n1 * n2,
                xm1 + xm2 + dx * dx_n * n1 * n2,
                ym1 + ym2 + dy * dy_n * n1 * n2,
                xc1 + xc2 + dx * dx_n * n1 * n2,
                yc1 + yc2 + dy * dy_n * n1 * n2,
            ];
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(self
            .state
            .iter()
            .map(|v| ScalarValue::Float64(Some(*v)))
            .collect())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let [n, x_avg, y_avg, ck, x_mk, y_mk, x_m2, y_m2] = self.state;
        // regr_*(y, x): the first argument is y.
        let value = if n == 0.0 {
            None
        } else if self.name == "regr_slope" || self.name == "regr_intercept" {
            // Spark's RegrSlope/RegrIntercept: ck / m2(x) with no division
            // by n, and the intercept avg(y) - slope * avg(x).
            (y_m2 != 0.0).then(|| {
                let slope = ck / y_m2;
                if self.name == "regr_slope" {
                    slope
                } else {
                    x_avg - slope * y_avg
                }
            })
        } else if self.name == "regr_sxx" {
            Some(y_m2)
        } else if self.name == "regr_syy" {
            Some(x_m2)
        } else if self.name == "regr_sxy" {
            Some(ck)
        } else if self.name == "regr_r2" {
            // regr_r2(y, x): x is the second argument.
            if y_mk == 0.0 {
                None
            } else if x_mk == 0.0 {
                Some(1.0)
            } else {
                let corr = ck / (x_mk * y_mk).sqrt();
                Some(corr.powf(2.0))
            }
        } else {
            let denominator = (x_mk * y_mk).sqrt();
            (denominator != 0.0).then(|| ck / denominator)
        };
        Ok(ScalarValue::Float64(value))
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }
}
